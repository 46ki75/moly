//! Synthetic queued starts across real JSONL receipts. No inference or tools.
use super::*;
use crate::core::queued_tools::config;
use moly_protocol::{
    ConfigSnapshot,
    MessageMode::{self, FollowUp, Steer},
    MessageSend, SessionId,
};

pub(super) fn input(
    f: &Fixture,
    mode: MessageMode,
    text: &str,
    expected_run_id: Option<RunId>,
) -> MessageSend {
    MessageSend {
        session_id: f.session_id,
        mode,
        message: text.into(),
        expected_run_id,
    }
}

async fn start(
    m: &mut Mailbox,
    key: Submission<'_>,
    time: u64,
) -> Result<RunId, Box<dyn std::error::Error + Send + Sync>> {
    m.start(key, "direct".into(), time)?;
    let Progress::Accepted {
        run,
        work: Some(work),
        ..
    } = m.next().await.take()?
    else {
        return Err("missing direct acceptance".into());
    };
    assert!(!work.is_cancelled());
    Ok(run)
}

pub(super) async fn complete(m: &mut Mailbox, run: RunId, time: u64) -> Test {
    m.answer(run, "done".into(), None, source(), time)?;
    assert!(matches!(m.next().await.take()?, Progress::Frozen));
    assert!(matches!(m.next().await.take()?, Progress::Closing));
    assert!(m.reserved().is_none());
    assert!(matches!(m.next().await.take()?, Progress::Ended {
        run: ended, disposition: Disposition::Completed, answer: Some(_),
    } if ended == run));
    Ok(())
}

#[tokio::test]
async fn queue_admission_never_redirects_delayed_input_after_a_head_change_or_return() -> Test {
    use super::super::{fork::records, id};
    let entries = records(26);
    for back in [false, true] {
        let f = Fixture::seed_at(&entries, Some(id(15))).await?;
        let mut m = Mailbox::new(f.open().await?)?;
        let (origin, _rx) = Connection::new();
        let (sender, _out) = Connection::new();
        let old = m.activation();
        let follow = input(&f, FollowUp, "queued", None);
        let steer = input(&f, Steer, "late", None);
        // Keep the same Store claim and connection throughout.
        m.select_head(&old, &origin, 26, None)?;
        assert!(matches!(m.next().await.take()?, Progress::Selected));
        m = Mailbox::new(*m.take_writer()?)?;
        if back {
            m.select_head(&m.activation(), &origin, 27, Some(id(15)))?;
            assert!(matches!(m.next().await.take()?, Progress::Selected));
            m = Mailbox::new(*m.take_writer()?)?;
        }
        let current = m.activation();
        let run = start(&mut m, target(&current, &origin, 1), 1).await?;
        let mut snapshot = config()?;
        snapshot.revision = 50;
        let queued = m.enqueue(&current, &sender, follow.clone(), snapshot)?;
        for request in [steer, follow.clone()] {
            assert!(matches!(
                m.enqueue(&old, &sender, request, config()?),
                Err(e) if e.code == "stale_target"
            ));
        }
        sender.close();
        m.disconnect(&sender);
        assert!(matches!(
            m.enqueue(&current, &sender, follow, config()?),
            Err(e) if e.code == "stale_target"
        ));
        assert!(m.pending().map(|p| p.message_id).eq([queued]));
        complete(&mut m, run, 2).await?;
        assert_eq!(m.reserved(), Some(queued));
        let Progress::Delivered {
            message_id,
            config_revision: 50,
            run,
            work: Some(_),
            ..
        } = m.next().await.take()?
        else {
            return Err("missing queued start".into());
        };
        assert_eq!(message_id, queued);
        complete(&mut m, run, 3).await?;
        let mut writer = m.take_writer()?;
        let mut fresh = f.reopen(&mut writer).await?;
        assert!(fresh.view.entries.starts_with(&entries));
        let tail = &fresh.view.recording.history.entries[entries.len()..];
        assert_eq!(tail.len(), 6);
        assert!(tail[0].parent_id == back.then(|| id(15)));
        assert!(matches!(&tail[3].data, EntryData::Start { text } if text == "queued"));
        fresh.release().await?;
    }
    Ok(())
}

#[tokio::test]
async fn tool_turn_scope_rejects_pending_steering_queued_delivery_and_later_direct_turns() -> Test {
    use crate::core::Registry;
    let f = Fixture::seed(&[]).await?;
    let mut m = Mailbox::new(f.open().await?)?;
    let (c, _rx) = Connection::new();
    let a = m.activation();
    let first = start(&mut m, target(&a, &c, 1), 1).await?;
    let mut cfg = config()?.config.ok_or("missing config")?;
    cfg.provider.command.executable = std::env::current_exe()?
        .join("missing")
        .to_str()
        .ok_or("path")?
        .into();
    let id = m.enqueue(&a, &c, input(&f, Steer, "queued", None), config()?)?;
    assert_eq!(
        m.enable_tools(first, Registry::default(), cfg.clone()),
        Err(Reject::Busy)
    );
    complete(&mut m, first, 2).await?;
    let Progress::Delivered {
        run,
        message_id,
        work: Some(work),
        ..
    } = m.next().await.take()?
    else {
        return Err("delivery".into());
    };
    assert_eq!(message_id, id);
    assert_eq!(
        m.enable_tools(run, Registry::default(), cfg.clone()),
        Err(Reject::Stale)
    );
    assert!(!work.is_cancelled());
    complete(&mut m, run, 3).await?;
    let last = start(&mut m, target(&a, &c, 2), 4).await?;
    assert_eq!(
        m.enable_tools(last, Registry::default(), cfg),
        Err(Reject::Invalid)
    );
    complete(&mut m, last, 5).await?;
    let mut w = m.take_writer()?;
    let mut fresh = f.reopen(&mut w).await?;
    let view = project(&fresh.view.recording.history).expect("settled");
    assert_eq!(view.messages.len(), 6);
    assert!(matches!(&view.messages[2], ModelMessage::User { text } if text == "queued"));
    fresh.release().await?;
    Ok(())
}

#[tokio::test]
async fn a_queued_model_failure_holds_later_input_without_losing_the_delivered_user() -> Test {
    let f = Fixture::seed(&[]).await?;
    let mut m = Mailbox::new(f.open().await?)?;
    let (c, _rx) = Connection::new();
    let a = m.activation();
    let first = start(&mut m, target(&a, &c, 1), 1).await?;
    let queued = m.enqueue(&a, &c, input(&f, FollowUp, "next", None), config()?)?;
    let later = m.enqueue(&a, &c, input(&f, FollowUp, "later", None), config()?)?;
    complete(&mut m, first, 2).await?;
    let Progress::Delivered {
        message_id,
        run,
        entry_id,
        work: Some(work),
        ..
    } = m.next().await.take()?
    else {
        return Err("missing delivery".into());
    };
    assert_eq!(message_id, queued);
    assert_eq!(m.model_failed(first, None, 3), Err(Reject::Stale));
    assert!(!work.is_cancelled());
    m.model_failed(run, None, 4)?;
    assert!(matches!(m.next().await.take()?, Progress::Ended {
        run: ended, disposition: Disposition::Failed, answer: None
    } if ended == run));
    assert!(work.is_cancelled() && m.reserved().is_none());
    assert!(m.pending().any(|p| p.message_id == later && p.held));
    assert!(matches!(m.take_writer(), Err(Reject::Busy)));
    let fresh = start(&mut m, target(&a, &c, 2), 5).await?;
    assert_eq!(m.model_failed(run, None, 6), Err(Reject::Stale));
    complete(&mut m, fresh, 7).await?;
    assert!(m.reserved().is_none());
    m.discard(later)?;

    let mut w = m.take_writer()?;
    let mut fresh = f.reopen(&mut w).await?;
    let h = &fresh.view.recording.history;
    assert_eq!(h.entries.len(), 8);
    assert!(matches!(h.entries[4].data, EntryData::End {
        run_id, disposition: Disposition::Failed
    } if run_id == entry_id));
    let view = project(h).expect("settled");
    assert!(matches!(view.messages.as_slice(), [
        ModelMessage::User { .. }, ModelMessage::Assistant { .. },
        ModelMessage::User { text }, ModelMessage::User { .. }, ModelMessage::Assistant { .. }
    ] if text == "next"));
    fresh.release().await?;
    Ok(())
}

#[tokio::test]
async fn priority_fifo_preserves_send_time_config_and_reopens_in_delivery_order() -> Test {
    let f = Fixture::seed(&[]).await?;
    let mut m = Mailbox::new(f.open().await?)?;
    let (c, _rx) = Connection::new();
    let a = m.activation();
    let first = start(&mut m, target(&a, &c, 1), 1).await?;
    let old = config()?;
    let mut new = old.clone();
    new.revision += 1;
    new.config.as_mut().ok_or("missing config")?.workspace = "other".into();

    let follow = m.enqueue(&a, &c, input(&f, FollowUp, "f1", None), old.clone())?;
    let removed = m.enqueue(&a, &c, input(&f, Steer, "discard", None), old.clone())?;
    let steer = m.enqueue(&a, &c, input(&f, Steer, " β\n", None), old.clone())?;
    let later_follow = m.enqueue(&a, &c, input(&f, FollowUp, "f2", None), new.clone())?;
    let later_steer = m.enqueue(&a, &c, input(&f, Steer, "s2", None), new.clone())?;
    m.discard(removed)?;
    assert!(matches!(m.discard(removed), Err(e) if e.code == "not_pending"));
    complete(&mut m, first, 2).await?;

    let order = [
        (steer, &old),
        (later_steer, &new),
        (follow, &old),
        (later_follow, &new),
    ];
    for (i, (id, sent)) in order.into_iter().enumerate() {
        assert_eq!(m.reserved(), Some(id));
        assert_eq!(m.pending().next().map(|p| p.message_id), Some(id));
        assert!(matches!(m.discard(id), Err(e) if e.code == "delivery_unresolved"));
        let Progress::Delivered {
            message_id,
            run,
            work: Some(work),
            config_revision,
            config,
            ..
        } = m.next().await.take()?
        else {
            return Err("missing queued delivery".into());
        };
        assert_eq!(message_id, id);
        assert_eq!(config_revision, sent.revision);
        assert!(Some(&*config) == sent.config.as_ref());
        assert!(m.reserved().is_none());
        assert!(matches!(m.discard(id), Err(e) if e.code == "not_pending"));
        assert!(!work.is_cancelled());
        complete(&mut m, run, 3 + i as u64).await?;
    }
    assert!(m.reserved().is_none() && m.pending().next().is_none());
    let mut w = m.take_writer()?;
    let mut fresh = f.reopen(&mut w).await?;
    let h = &fresh.view.recording.history;
    let p = project(h).expect("settled");
    let expected = ["direct", " β\n", "s2", "f1", "f2"];
    let reply = "done";
    assert_eq!(h.entries.len(), 3 * expected.len());
    assert_eq!(p.messages.len(), 2 * expected.len());
    for (pair, input) in p.messages.as_chunks::<2>().0.iter().zip(expected) {
        assert!(matches!(pair, [
            ModelMessage::User { text }, ModelMessage::Assistant { text: Some(answer), .. },
        ] if text == input && answer == reply));
    }
    fresh.release().await?;
    Ok(())
}

#[tokio::test]
async fn targets_expire_together_and_direct_cancellation_cannot_stop_the_next_run() -> Test {
    let f = Fixture::seed(&[]).await?;
    let mut m = Mailbox::new(f.open().await?)?;
    let (c, _rx) = Connection::new();
    let (other, _other_rx) = Connection::new();
    let a = m.activation();
    allow(&mut m, &c)?;
    allow(&mut m, &other)?;
    let key = target(&a, &c, 1);
    let first = start(&mut m, key, 1).await?;
    let targeted = input(&f, Steer, "only first", Some(first));
    let before = m.enqueue(&a, &c, targeted.clone(), config()?)?;
    let untargeted = input(&f, Steer, "next", None);
    let next = m.enqueue(&a, &c, untargeted.clone(), config()?)?;
    let behind = m.enqueue(&a, &c, targeted.clone(), config()?)?;
    complete(&mut m, first, 2).await?;
    assert_eq!(m.reserved(), Some(next));
    let expected = [
        (next, false, None),
        (before, true, Some(first)),
        (behind, true, Some(first)),
    ];
    assert!(
        m.pending()
            .map(|p| (p.message_id, p.held, p.expected_run_id))
            .eq(expected)
    );
    assert_eq!(m.cancel(key, 3), Err(Reject::TooLate));
    c.close();
    m.disconnect(&c);
    let collision = target(&a, &other, 1);
    assert_eq!(m.start(collision, "busy".into(), 3), Err(Reject::Busy));
    let Progress::Delivered {
        message_id,
        run,
        work: Some(work),
        ..
    } = m.next().await.take()?
    else {
        return Err("disconnect lost queued work".into());
    };
    assert_eq!(message_id, next);
    assert_ne!(run, first);
    let current = input(&f, Steer, "only next", Some(run));
    assert!(matches!(
        m.enqueue(&a, &c, current.clone(), config()?),
        Err(e) if e.code == "stale_target"
    ));
    let id = m.enqueue(&a, &other, current, config()?)?;
    m.discard(id)?;
    assert!(matches!(m.enqueue(&a, &other, targeted, config()?), Err(e) if e.code == "stale_run"));
    assert_eq!(m.cancel(collision, 4), Err(Reject::TooLate));
    assert_eq!(m.cancel(target(&a, &other, 2), 4)?, Cancellation::Preempted);
    assert!(m.cancel_run(first, 4).is_err());
    assert!(!work.is_cancelled());
    assert_eq!(m.cancel_run(run, 5)?, Cancellation::Stopping);
    assert!(work.is_cancelled());
    assert!(matches!(m.next().await.take()?, Progress::Ended {
        run: ended, disposition: Disposition::Cancelled, answer: None,
    } if ended == run));
    m.discard(before)?;
    m.discard(behind)?;
    let mut w = m.take_writer()?;
    let mut fresh = f.reopen(&mut w).await?;
    let p = project(&fresh.view.recording.history).expect("settled");
    assert!(matches!(&p.messages[..], [
        ModelMessage::User { .. }, ModelMessage::Assistant { .. }, ModelMessage::User { text },
    ] if text == &untargeted.message));
    fresh.release().await?;
    Ok(())
}

#[tokio::test]
async fn invalid_or_unconfigured_sends_never_enter_the_queue() -> Test {
    let f = Fixture::seed(&[]).await?;
    let mut m = Mailbox::new(f.open().await?)?;
    let (c, _rx) = Connection::new();
    let a = m.activation();
    let valid = input(&f, FollowUp, "x", None);
    assert!(
        matches!(m.enqueue(&a, &c, valid.clone(), config()?), Err(e) if e.code == "not_active")
    );
    let run = start(&mut m, target(&a, &c, 1), 1).await?;
    let mut foreign = valid.clone();
    foreign.session_id = SessionId::new();
    assert!(matches!(m.enqueue(&a, &c, foreign, config()?), Err(e) if e.code == "unknown_session"));
    let unset = ConfigSnapshot {
        revision: 0,
        config: None,
    };
    assert!(matches!(m.enqueue(&a, &c, valid, unset), Err(e) if e.code == "not_configured"));
    let over = "β".repeat(32 * 1024) + "x";
    for bad in [
        input(&f, Steer, "", None),
        input(&f, Steer, &over, None),
        input(&f, FollowUp, "x", Some(run)),
    ] {
        assert!(matches!(m.enqueue(&a, &c, bad, config()?), Err(e) if e.code == "invalid_params"));
    }
    assert!(m.pending().next().is_none());
    complete(&mut m, run, 2).await?;
    m.take_writer()?.release().await?;
    Ok(())
}

#[tokio::test]
async fn held_inputs_still_count_toward_both_limits_but_never_restart() -> Test {
    let f = Fixture::seed(&[]).await?;
    let mut m = Mailbox::new(f.open().await?)?;
    let (c, _rx) = Connection::new();
    let a = m.activation();
    allow(&mut m, &c)?;
    let full = "β".repeat(32 * 1024);
    let assert_full = |m: &mut Mailbox| -> Test {
        let extra = input(&f, FollowUp, "x", None);
        assert!(matches!(m.enqueue(&a, &c, extra, config()?), Err(e) if e.code == "queue_full"));
        Ok(())
    };
    for (n, text, limit) in [(1, "x", 16), (3, full.as_str(), 2)] {
        let key = target(&a, &c, n);
        let run = start(&mut m, key, 1).await?;
        let mut ids = Vec::new();
        for _ in 0..limit {
            ids.push(m.enqueue(&a, &c, input(&f, Steer, text, None), config()?)?);
        }
        assert_full(&mut m)?;
        let expected = if n == 1 {
            assert_eq!(m.cancel(key, 2)?, Cancellation::Stopping);
            Disposition::Cancelled
        } else {
            let mut invalid = source();
            invalid.model.clear();
            m.answer(run, "bad".into(), None, invalid, 2)?;
            assert!(matches!(m.next().await.take()?, Progress::InvalidAnswer));
            Disposition::Failed
        };
        assert!(matches!(m.next().await.take()?, Progress::Ended {
            run: ended, disposition, answer: None,
        } if ended == run && disposition == expected));
        assert!(m.reserved().is_none());
        assert!(m.pending().map(|p| p.message_id).eq(ids.iter().copied()));
        assert!(m.pending().all(|p| p.held && p.message == text));
        assert!(matches!(m.take_writer(), Err(Reject::Busy)));

        let fresh = start(&mut m, target(&a, &c, n + 1), 3).await?;
        assert_full(&mut m)?;
        m.discard(ids.pop().ok_or("missing held input")?)?;
        let replacement = m.enqueue(&a, &c, input(&f, Steer, text, None), config()?)?;
        assert_full(&mut m)?;
        m.discard(replacement)?;
        complete(&mut m, fresh, 4).await?;
        assert!(m.reserved().is_none());
        assert!(m.pending().all(|p| p.held));
        for id in ids {
            m.discard(id)?;
        }
    }
    m.take_writer()?.release().await?;
    Ok(())
}
