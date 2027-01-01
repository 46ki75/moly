//! Typed saved turn decisions across real durable receipts. No model or tool.
use super::super::mailbox::{
    Access, Activation, Cancellation, MAX_SUBMISSIONS, Mailbox, Progress, Reject, Submission,
    tests::{allow, queued},
};
use super::super::{Failure, Refusal};
use super::Fixture;
use crate::core::{Connection, reconstruction::project};
use moly_protocol::{
    RunId,
    history::{
        Attribution,
        v2::{Disposition, EntryData},
    },
    model::{ModelMessage, ProviderMetadata},
};
use std::num::NonZeroU64;

#[path = "idle_close_linux.rs"]
mod idle_close;
#[path = "queued_start_linux.rs"]
mod queued_start;
#[path = "selection_linux.rs"]
mod selection;
#[path = "tool_replies.rs"]
mod tool_replies;

type Test<T = ()> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

fn target<'a>(activation: &'a Activation, connection: &'a Connection, n: usize) -> Submission<'a> {
    Submission {
        activation,
        connection,
        id: NonZeroU64::new(n as u64).expect("positive"),
    }
}

fn source() -> Attribution {
    Attribution {
        provider: "fixture".into(),
        binding: "local".into(),
        model: "synthetic".into(),
    }
}

#[tokio::test]
async fn cancellation_rights_and_run_addresses_do_not_survive_reactivation() -> Test {
    let f = Fixture::seed(&[]).await?;
    let (origin, _out) = Connection::new();
    let (peer, _other) = Connection::new();
    let mut old = Mailbox::new(f.open().await?)?;
    let stale = old.activation();
    allow(&mut old, &peer)?;
    let mut writer = old.take_writer()?;
    let mut m = Mailbox::new(f.reopen(&mut writer).await?)?;
    let current = m.activation();
    let key = target(&current, &origin, 1);
    m.start(key, "x".into(), 1)?;
    let Progress::Accepted {
        run,
        work: Some(work),
        ..
    } = m.next().await.take()?
    else {
        return Err("expected run".into());
    };
    assert_eq!(
        m.cancel_accepted(&current, &peer, run, 2),
        Err(Reject::Stale)
    );
    assert_eq!(
        m.set_access(&stale, &peer, Access::Attached { can_cancel: true }),
        Err(Reject::Stale)
    );
    assert_eq!(
        m.cancel_accepted(&current, &peer, run, 2),
        Err(Reject::Stale)
    );
    allow(&mut m, &peer)?;
    assert_eq!(
        m.set_access(&stale, &peer, Access::Detached),
        Err(Reject::Stale)
    );
    assert_eq!(m.cancel_accepted(&stale, &peer, run, 2), Err(Reject::Stale));
    assert_eq!(
        m.cancel_accepted(&current, &peer, RunId::new(), 2),
        Err(Reject::TooLate)
    );
    // Submission is not an implicit grant. Nor can a second attachment
    // revoke the peer's authority.
    assert_eq!(m.cancel(key, 2), Err(Reject::Stale));
    assert_eq!(
        m.cancel_accepted(&current, &origin, run, 2),
        Err(Reject::Stale)
    );
    allow(&mut m, &origin)?;
    m.set_access(&current, &origin, Access::Detached)?;
    assert!(!work.is_cancelled());
    assert_eq!(
        m.cancel_accepted(&current, &peer, run, 3)?,
        Cancellation::Stopping
    );
    assert!(work.is_cancelled());
    assert!(matches!(m.next().await.take()?, Progress::Ended {
        run: ended, disposition: Disposition::Cancelled, answer: None,
    } if ended == run));
    assert_eq!(
        m.cancel_accepted(&current, &peer, run, 4),
        Err(Reject::TooLate)
    );
    let mut w = m.take_writer()?;
    let mut fresh = f.reopen(&mut w).await?;
    let h = &fresh.view.recording.history;
    assert_eq!(h.entries.len(), 2);
    assert_eq!(h.entries[1].timestamp_ms, 3);
    assert!(matches!(h.entries[1].data, EntryData::End {
        run_id, disposition: Disposition::Cancelled
    } if run_id == h.entries[0].id));
    let p = project(h).expect("settled");
    assert!(matches!(&p.messages[..], [ModelMessage::User { text }] if text == "x"));
    fresh.release().await?;
    Ok(())
}

#[tokio::test]
async fn detaching_cannot_recycle_ids_or_make_a_denied_cancellation_effective() -> Test {
    let f = Fixture::seed(&[]).await?;
    let mut m = Mailbox::new(f.open().await?)?;
    let (c, _out) = Connection::new();
    let a = m.activation();
    let blocked = target(&a, &c, 1);
    let key = target(&a, &c, 2);
    allow(&mut m, &c)?;
    assert_eq!(m.cancel(blocked, 1)?, Cancellation::Preempted);
    m.set_access(&a, &c, Access::Detached)?;
    assert_eq!(m.cancel(key, 2), Err(Reject::Stale));
    allow(&mut m, &c)?;
    assert_eq!(m.start(blocked, "x".into(), 3), Err(Reject::Preempted));
    m.start(key, "x".into(), 3)?;
    let Progress::Accepted {
        run,
        work: Some(work),
        ..
    } = m.next().await.take()?
    else {
        return Err("expected run".into());
    };
    for n in 3..=MAX_SUBMISSIONS {
        assert_eq!(m.cancel(target(&a, &c, n), 4)?, Cancellation::Preempted);
    }
    m.set_access(&a, &c, Access::Attached { can_cancel: false })?;
    assert_eq!(m.cancel(key, 5), Err(Reject::Stale));
    allow(&mut m, &c)?;
    assert_eq!(
        m.cancel(target(&a, &c, MAX_SUBMISSIONS + 1), 6),
        Err(Reject::Limit)
    );
    assert_eq!(m.start(key, "x".into(), 6), Err(Reject::Reused));
    assert!(!work.is_cancelled());
    assert_eq!(m.cancel_accepted(&a, &c, run, 7)?, Cancellation::Stopping);
    assert!(work.is_cancelled());
    assert!(matches!(m.next().await.take()?, Progress::Ended {
        run: ended, disposition: Disposition::Cancelled, answer: None,
    } if ended == run));
    m.take_writer()?.release().await?;
    Ok(())
}

#[tokio::test]
async fn fences_are_single_use_and_scoped_even_at_the_identity_limit() -> Test {
    let server = crate::core::Server::with_local_executor(None)?;
    let f = Fixture::seed(&[]).await?;
    let mut m = Mailbox::on_server(&server, f.open().await?)?;
    let a = m.activation();
    let (first, _rx) = Connection::new();
    let (second, _other) = Connection::new();
    allow(&mut m, &first)?;
    allow(&mut m, &second)?;
    let one = target(&a, &first, 1);
    for n in 1..=MAX_SUBMISSIONS {
        assert_eq!(m.cancel(target(&a, &first, n), 1)?, Cancellation::Preempted);
    }
    let over = target(&a, &first, MAX_SUBMISSIONS + 1);
    assert_eq!(m.cancel(over, 2), Err(Reject::Limit));
    assert_eq!(m.start(over, "x".into(), 2), Err(Reject::Limit));
    assert_eq!(m.start(one, "x".into(), 2), Err(Reject::Preempted));

    let two = target(&a, &second, 1);
    m.start(two, "y".into(), 3)?;
    assert_eq!(m.start(two, "y".into(), 3), Err(Reject::Reused));
    let busy = target(&a, &second, 2);
    assert_eq!(m.start(busy, "x".into(), 3), Err(Reject::Busy));
    assert_eq!(m.cancel(one, 4)?, Cancellation::Preempted);
    // Both scopes now have a submitted ID equal to the active one.
    let (third, _third_rx) = Connection::new();
    allow(&mut m, &third)?;
    let collision = target(&a, &third, 1);
    assert_eq!(m.start(collision, "x".into(), 4), Err(Reject::Busy));
    assert_eq!(m.cancel(collision, 4), Err(Reject::TooLate));
    for n in 3..=MAX_SUBMISSIONS {
        m.cancel(target(&a, &second, n), 4)?;
    }
    assert_eq!(
        m.cancel(target(&a, &second, MAX_SUBMISSIONS + 1), 4),
        Err(Reject::Limit)
    );
    let Progress::Accepted {
        run,
        work: Some(work),
        ..
    } = m.next().await.take()?
    else {
        return Err("foreign cancellation".into());
    };
    assert!(!work.is_cancelled());
    assert_eq!(m.cancel(two, 5)?, Cancellation::Stopping);
    assert!(work.is_cancelled());
    assert_eq!(m.cancel(two, 6), Err(Reject::TooLate));
    assert_eq!(
        m.answer(run, "late".into(), None, source(), 6),
        Err(Reject::Stale)
    );
    assert!(matches!(m.next().await.take()?, Progress::Ended {
        run: r, disposition: Disposition::Cancelled, answer: None,
    } if r == run));
    assert_eq!(m.start(busy, "x".into(), 7), Err(Reject::Reused));
    assert_eq!(m.start(two, "x".into(), 7), Err(Reject::Reused));

    let mut w = m.take_writer()?;
    let mut next = Mailbox::on_server(&server, f.reopen(&mut w).await?)?;
    assert!(next.accepted_inputs().is_empty());
    let b = next.activation();
    allow(&mut next, &first)?;
    let fresh = target(&b, &first, 1);
    assert_eq!(next.start(one, "x".into(), 8), Err(Reject::Stale));
    next.start(fresh, "z".into(), 9)?;
    assert_eq!(next.cancel(one, 9), Err(Reject::Stale));
    assert_eq!(next.cancel(fresh, 10)?, Cancellation::Stopping);
    assert!(matches!(
        next.next().await.take()?,
        Progress::Accepted { work: None, .. }
    ));
    assert!(matches!(
        next.next().await.take()?,
        Progress::Ended {
            disposition: Disposition::Cancelled,
            answer: None,
            ..
        }
    ));
    let mut w = next.take_writer()?;
    let mut w = f.reopen(&mut w).await?;
    let entries = &w.view.recording.history.entries;
    assert_eq!(
        entries.iter().map(|e| e.timestamp_ms).collect::<Vec<_>>(),
        [3, 5, 9, 10]
    );
    let ([prior], [new]) = (m.accepted_inputs(), next.accepted_inputs()) else {
        return Err("expected one input per activation".into());
    };
    assert_eq!(
        (prior.entry_id, new.entry_id),
        (entries[0].id, entries[2].id)
    );
    assert_eq!(prior.compare(new), Some(std::cmp::Ordering::Less));
    assert!(entries[2].parent_id == Some(entries[1].id));
    assert_eq!(w.view.grant.guaranteed_commits, 99996);
    w.release().await?;
    Ok(())
}

#[tokio::test]
async fn disconnect_does_not_cancel_and_only_durable_completion_promotes_the_answer() -> Test {
    let f = Fixture::seed(&[]).await?;
    let mut m = Mailbox::new(f.open().await?)?;
    let (c, _rx) = Connection::new();
    let a = m.activation();
    let key = target(&a, &c, 1);
    m.start(key, "x".into(), 1)?;
    c.close();
    m.disconnect(&c);
    assert_eq!(m.cancel(key, 2), Err(Reject::Stale));
    assert_eq!(m.start(key, "x".into(), 2), Err(Reject::Stale));
    let Progress::Accepted {
        run,
        work: Some(work),
        ..
    } = m.next().await.take()?
    else {
        return Err("not accepted".into());
    };
    assert!(!work.is_cancelled());
    assert_eq!(
        m.answer(RunId::new(), String::new(), None, source(), 3),
        Err(Reject::Stale)
    );
    let meta = ProviderMetadata {
        format: "synthetic".into(),
        value: serde_json::json!({"n":-0.0}),
    };
    m.answer(run, "answer".into(), Some(meta), source(), 4)?;
    assert_eq!(
        m.answer(run, String::new(), None, source(), 4),
        Err(Reject::Stale)
    );
    assert!(matches!(m.next().await.take()?, Progress::Frozen));
    assert!(matches!(m.take_writer(), Err(Reject::Busy)));
    assert!(matches!(m.next().await.take()?, Progress::Closing));
    assert!(matches!(m.take_writer(), Err(Reject::Busy)));
    assert!(matches!(m.next().await.take()?, Progress::Ended {
        run: r, disposition: Disposition::Completed, answer: Some(s),
    } if r == run && s == "answer"));
    let mut w = m.take_writer()?;
    let mut fresh = f.reopen(&mut w).await?;
    let h = &fresh.view.recording.history;
    let p = project(h).expect("settled");
    assert!(matches!(&p.messages[..], [
        ModelMessage::User { text: u },
        ModelMessage::Assistant { text: Some(s), metadata: Some(m), .. },
    ] if u == "x" && s == "answer" && m.format == "synthetic"));
    assert!(
        p.assistants[0]
            .attribution
            .is_some_and(|a| a.model == "synthetic")
    );
    assert!(
        matches!(h.entries[2].data, EntryData::End { run_id, .. } if run_id == h.entries[0].id)
    );
    assert!(h.entries[2].parent_id == Some(h.entries[1].id));
    fresh.release().await?;
    Ok(())
}

#[tokio::test]
async fn cancellation_before_accepting_the_checked_answer_discards_only_the_candidate() -> Test {
    let f = Fixture::seed(&[]).await?;
    let mut m = Mailbox::new(f.open().await?)?;
    let (c, _rx) = Connection::new();
    let a = m.activation();
    allow(&mut m, &c)?;
    let mut previous = None;
    // Cancel during validation of both a valid and an invalid candidate.
    for i in 1..=5 {
        let key = target(&a, &c, i);
        m.start(key, "x".into(), 1)?;
        let Progress::Accepted {
            run,
            work: Some(work),
            ..
        } = m.next().await.take()?
        else {
            return Err("not accepted".into());
        };
        if let Some(old) = previous {
            assert_eq!(
                m.answer(old, String::new(), None, source(), 2),
                Err(Reject::Stale)
            );
            assert_eq!(m.cancel(target(&a, &c, i - 1), 2), Err(Reject::TooLate));
            assert!(!work.is_cancelled());
        }
        previous = Some(run);
        let mut attribution = source();
        if matches!(i, 2 | 5) {
            attribution.provider.clear()
        }
        let text = if i == 3 {
            "x".repeat(1 << 20)
        } else {
            "y".into()
        };
        let metadata = (i == 4).then(|| ProviderMetadata {
            format: "synthetic".into(),
            value: (0..65).fold(serde_json::Value::Null, |v, _| {
                serde_json::Value::Array(vec![v])
            }),
        });
        m.answer(run, text, metadata, attribution, 3)?;
        let expected = if matches!(i, 1 | 5) {
            // Worker completion alone must not freeze the terminal outcome.
            queued(&m).await?;
            assert_eq!(m.cancel(key, 4)?, Cancellation::Stopping);
            assert_eq!(m.cancel(key, 5), Err(Reject::TooLate));
            assert!(work.is_cancelled());
            assert!(matches!(m.next().await.take()?, Progress::Closing));
            Disposition::Cancelled
        } else {
            assert!(matches!(m.next().await.take()?, Progress::InvalidAnswer));
            Disposition::Failed
        };
        assert_eq!(m.cancel(key, 5), Err(Reject::TooLate));
        assert!(matches!(m.next().await.take()?, Progress::Ended {
            answer: None, disposition, ..
        } if disposition == expected));
    }
    let mut w = m.take_writer()?;
    let mut fresh = f.reopen(&mut w).await?;
    let history = &fresh.view.recording.history;
    assert_eq!(history.entries.len(), 10);
    assert!(matches!(
        history.entries.last().map(|e| &e.data),
        Some(EntryData::End {
            disposition: Disposition::Cancelled,
            ..
        })
    ));
    let candidate = project(history).expect("settled");
    assert_eq!(candidate.messages.len(), 5);
    assert!(
        candidate
            .messages
            .iter()
            .all(|m| matches!(m, ModelMessage::User { .. }))
    );
    fresh.release().await?;
    Ok(())
}

#[tokio::test]
async fn a_join_on_the_last_cooperative_tick_cannot_lose_the_writer() -> Test {
    use super::super::mailbox::tests::accept_without_work_on_last_tick;

    let f = Fixture::seed(&[]).await?;
    let mut m = Mailbox::new(f.open().await?)?;
    let (c, _rx) = Connection::new();
    let a = m.activation();
    let key = target(&a, &c, 1);
    allow(&mut m, &c)?;
    m.start(key, "x".into(), 1)?;
    queued(&m).await?;
    m.cancel(key, 2)?;
    let mut m = accept_without_work_on_last_tick(m).await?;
    assert!(matches!(
        m.next().await.take()?,
        Progress::Ended {
            disposition: Disposition::Cancelled,
            ..
        }
    ));
    m.take_writer()?.release().await?;
    Ok(())
}

#[tokio::test]
async fn a_checked_change_cannot_cross_even_a_head_only_commit() -> Test {
    let f = Fixture::seed(&[]).await?;
    let mut w = f.open().await?;
    let start = super::entry(1, &serde_json::json!({"kind":"start","text":"x"}));
    let old = w.proposal(Some(super::id(1)), vec![start])?;
    w.commit(None, vec![]).await?;
    assert!(matches!(w.publish(old).await, Err(Failure::Inconsistent)));
    assert!(!w.is_fenced() && w.pending.is_none());
    assert_eq!(w.view.grant.guaranteed_commits, 99_999);
    w.release().await?;
    Ok(())
}

#[tokio::test]
async fn activation_refusal_preserves_hidden_work_for_explicit_recovery() -> Test {
    let start = super::entry(1, &serde_json::json!({"kind":"start","text":"x"}));
    let f = Fixture::seed(&[start]).await?;
    let Err(refused) = Mailbox::new(f.open().await?) else {
        return Err("activated an unfinished run".into());
    };
    let mut w = refused.writer;
    let review = w.inspect_recovery()?.expect("still interrupted");
    assert!(review.open_run == Some(super::id(1)));
    assert!(review.history.selection.head.is_none());
    w.release().await?;
    Ok(())
}

#[tokio::test]
async fn closed_history_still_requires_a_boundary_and_no_unacknowledged_dispatch() -> Test {
    let records: Vec<_> = super::run(1)
        .iter()
        .enumerate()
        .map(|(i, data)| super::entry(i + 1, data))
        .collect();
    let f = Fixture::seed_at(&records, Some(super::id(2))).await?;
    let Err(mut refused) = Mailbox::new(f.open().await?) else {
        return Err("activated an interior entry".into());
    };
    assert!(refused.writer.inspect_recovery()?.is_none());
    refused.writer.release().await?;

    let mut unresolved = records[..4].to_vec();
    unresolved.push(super::entry(
        5,
        &serde_json::json!({
            "kind":"end", "disposition":"cancelled", "run_id":super::id(1),
        }),
    ));
    let hidden = Fixture::seed(&unresolved).await?;
    let Err(mut refused) = Mailbox::new(hidden.open().await?) else {
        return Err("activated with an unknown tool outcome".into());
    };
    let review = refused
        .writer
        .inspect_recovery()?
        .expect("outstanding attempt");
    assert!(review.open_run.is_none());
    assert!(review.attempt.expect("dispatch").dispatch_id == super::id(4));
    refused.writer.release().await?;
    Ok(())
}

#[tokio::test]
async fn refusal_debits_no_grant_and_does_not_unconsume_the_id() -> Test {
    let f = Fixture::seed(&[]).await?;
    let mut writer = f.open().await?;
    writer.view.grant.guaranteed_commits = 2;
    writer.view.recording.space.commits = 2;
    let mut m = Mailbox::new(writer)?;
    let (c, _rx) = Connection::new();
    let a = m.activation();
    allow(&mut m, &c)?;
    let bad = target(&a, &c, 1);
    assert_eq!(m.start(bad, String::new(), 1), Err(Reject::Invalid));
    assert_eq!(m.start(bad, "x".into(), 1), Err(Reject::Reused));
    let key = target(&a, &c, 2);
    m.start(key, "x".into(), 1)?;
    m.cancel(key, 2)?;
    assert!(matches!(
        m.next().await.take(),
        Err(Failure::Refused(Refusal::Capacity))
    ));
    assert_eq!(m.start(key, "x".into(), 3), Err(Reject::Reused));
    let mut w = m.take_writer()?;
    assert!(w.view.entries.is_empty() && w.pending.is_none());
    assert_eq!(w.view.grant.guaranteed_commits, 2);
    let mut fresh = f.reopen(&mut w).await?;
    assert_eq!(fresh.view.grant.guaranteed_commits, 100000);
    fresh.release().await?;
    Ok(())
}
