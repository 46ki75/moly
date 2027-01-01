//! A mailbox decision and continued Store ownership are separate facts.
use super::*;
use crate::core::recording::owned::peer::handoff::{close_armed, lose_idle};

fn fenced_writer(m: &mut Mailbox, count: usize) -> Test {
    let w = m.take_writer()?;
    assert!(!w.retired && w.pending.is_none());
    assert!(w.view.entries.len() == count && w.view.grant.summary.revision.0 == count as u64);
    assert!(w.is_fenced(), "handed off a lost claim");
    assert!(matches!(w.inspect_recovery(), Err(Failure::Fenced)));
    assert!(matches!(w.fork_evidence(), Err(Failure::Fenced)));
    assert!(Mailbox::new(*w).is_err());
    Ok(())
}

async fn completed_before_loss(scenario: &str) -> Test<(Mailbox, TcpListener)> {
    let (mut m, listener) = gated(scenario).await?;
    let (a, b) = first(&mut m).await?;
    m.discard(a)?;
    m.discard(b)?;
    drop(timeout(LIMIT, child::cancel(m.next(), &listener)).await??);
    assert!(matches!(next(&mut m).await?, Progress::Ended { .. }));
    Ok((m, listener))
}

#[tokio::test]
async fn collecting_buffered_input_rechecks_ownership_without_losing_acceptance() -> Test {
    let (mut m, listener) = gated("stdout_loss").await?;
    let (c, _rx) = Connection::new();
    let key = Submission {
        activation: &m.activation(),
        connection: &c,
        id: NonZeroU64::MIN,
    };
    m.start(key, "fixture".into(), 10)?;
    drop(timeout(LIMIT, child::ready(&listener)).await??);
    abandon_after_ready(m.next()).await?;
    let turn = m.turn.as_ref().ok_or("missing turn")?;
    let (run, start) = (turn.run, turn.start);
    assert_eq!(answer(&mut m, run), Err(Reject::Busy));
    let Lane::Ready(w) = &mut m.lane else {
        return Err("lost writer".into());
    };
    let _closed = timeout(LIMIT, lose_idle(w, &listener)).await??;
    assert!(matches!(buffered(&mut m).await?, Progress::Accepted {
        run: accepted, entry_id, work: None,
    } if accepted == run && entry_id == start));
    assert_eq!(m.start(key, "late".into(), 11), Err(Reject::Fenced));
    assert!(matches!(m.accepted_inputs(), [input] if input.entry_id == start));
    fenced_writer(&mut m, 1)
}

#[tokio::test]
async fn activation_rechecks_loss_after_healthy_extraction() -> Test {
    let (mut m, listener) = completed_before_loss("queue_end_eof").await?;
    let mut w = m.take_writer()?;
    let binding = w.binding.clone();
    let view = w.view.identity.clone();
    let claim = w.view.grant.claim;
    let _closed = timeout(LIMIT, lose_idle(&mut w, &listener)).await??;
    // The peer closed stdout but is still alive. Only the constructor
    // can poll the writer after the readiness notification.
    let Err(refused) = Mailbox::new(*w) else {
        return Err("activated a writer after stdout loss".into());
    };
    assert!(matches!(refused.reason, Failure::Fenced));
    let w = refused.writer;
    assert!(w.is_fenced() && !w.retired && w.pending.is_none());
    assert!(Arc::ptr_eq(&binding, &w.binding) && Arc::ptr_eq(&view, &w.view.identity));
    assert!(w.view.grant.claim == claim && w.claims.contains(&claim));
    assert_eq!(w.view.grant.summary.revision.0, 3);
    assert_eq!(w.view.entries.len(), 3);
    assert!(matches!(w.fork_evidence(), Err(Failure::Fenced)));
    Ok(())
}

#[tokio::test]
async fn activation_refusal_fences_a_lost_channel_even_with_unfinished_work() -> Test {
    use crate::core::recording::{live::id, owned::peer};

    let dir = tempfile::tempdir()?;
    let binding = peer::config("idle", &dir.path().join("idle")).await?;
    let mut w = Writer::open(binding, None, SessionId(id(100).0)).await?;
    let claim = w.view.grant.claim;
    // Retire the inner channel without polling the outer writer.
    let client = w.client.as_mut().ok_or("missing channel")?;
    assert_eq!(
        timeout(LIMIT, client.wait_for_loss()).await?,
        Error::Unavailable
    );
    assert!(!w.is_fenced());
    let Err(refused) = Mailbox::new(w) else {
        return Err("activated an unfinished run".into());
    };
    assert!(matches!(refused.reason, Failure::Refused(Refusal::Invalid)));
    let mut w = refused.writer;
    assert!(w.is_fenced(), "returned a lost claim after history refusal");
    assert!(matches!(w.inspect_recovery(), Err(Failure::Fenced)));
    assert_eq!(w.reconcile(None).await?, Reconciled::Reloaded);
    assert!(w.view.grant.claim != claim);
    assert_eq!(
        w.inspect_recovery()?.ok_or("missing open run")?.open_run,
        Some(id(1))
    );
    w.release().await?;
    Ok(())
}

#[tokio::test]
async fn extraction_rechecks_a_ready_writer_before_another_activation() -> Test {
    let (mut m, _) = closed_channel().await?;
    fenced_writer(&mut m, 0)?;

    let (mut m, listener) = completed_before_loss("queue_end_eof").await?;
    let Lane::Ready(w) = &mut m.lane else {
        return Err("lost healthy writer".into());
    };
    let _closed = timeout(LIMIT, lose_idle(w, &listener)).await??;
    fenced_writer(&mut m, 3)
}

async fn refused_after_loss(m: &mut Mailbox, expected: Refusal) -> Test {
    let a = m.activation();
    fenced_before_collection(m).await?;
    let Err(Failure::Refused(reason)) = buffered(m).await else {
        return Err("lost local refusal".into());
    };
    assert_eq!(reason, expected);
    // Neither another wait nor extraction should be needed to fence the writer.
    let (c, _rx) = Connection::new();
    let late = Submission {
        activation: &a,
        connection: &c,
        id: NonZeroU64::MIN,
    };
    assert_eq!(m.start(late, "late".into(), 40), Err(Reject::Fenced));
    assert!(m.turn.is_none() && m.reserved().is_none());
    let Lane::Stopped(Some(w)) = &m.lane else {
        return Err("lost stopped writer".into());
    };
    assert!(w.is_fenced() && w.pending.is_none() && !w.retired);
    assert_eq!(
        w.view.grant.summary.head,
        Some(w.view.recording.history.entries[2].id)
    );
    timeout(LIMIT, a.retired()).await?;
    Ok(())
}

#[tokio::test]
async fn a_buffered_refusal_preserves_its_reason_but_not_a_lost_claim() -> Test {
    let (mut m, listener) = completed_before_loss("queue_full_eof").await?;
    let (c, _rx) = Connection::new();
    let a = m.activation();
    m.select_head(&a, &c, 3, None)?;
    abandon_after_ready(m.next()).await?;
    let Lane::Ready(w) = &mut m.lane else {
        return Err("retired on refusal".into());
    };
    let _closed = timeout(LIMIT, lose_idle(w, &listener)).await??;
    assert!(matches!(
        buffered(&mut m).await,
        Err(Failure::Refused(Refusal::Capacity))
    ));
    assert_eq!(m.close_idle(&a, &c, 3), Err(Reject::Fenced));
    fenced_writer(&mut m, 3)
}

#[tokio::test]
async fn selection_refusal_fences_loss_while_the_decision_waits() -> Test {
    for (scenario, expected) in [
        ("queue_end_eof", Refusal::Invalid),
        ("queue_full_eof", Refusal::Capacity),
    ] {
        let (mut m, listener) = completed_before_loss(scenario).await?;
        let (c, _rx) = Connection::new();
        let Lane::Ready(w) = &m.lane else {
            return Err("missing writer".into());
        };
        // A start is not a boundary. The root is valid but needs one commit.
        let head = (expected == Refusal::Invalid).then_some(w.view.recording.history.entries[0].id);
        let loss = observe(&mut m);
        m.select_head(&m.activation(), &c, 3, head)?;
        queued(&m).await?;
        let _closed = timeout(LIMIT, close_armed(&listener, loss)).await??;
        refused_after_loss(&mut m, expected).await?;
        fenced_writer(&mut m, 3)?;
    }
    Ok(())
}

#[tokio::test]
async fn start_refusal_fences_loss_already_observable_during_preflight() -> Test {
    let (mut m, listener) = completed_before_loss("queue_full_eof").await?;
    let Lane::Ready(w) = &mut m.lane else {
        return Err("missing writer".into());
    };
    let _closed = timeout(LIMIT, lose_idle(w, &listener)).await??;
    let (c, _rx) = Connection::new();
    let key = Submission {
        activation: &m.activation(),
        connection: &c,
        id: NonZeroU64::MIN,
    };
    m.start(key, "direct".into(), 31)?;
    refused_after_loss(&mut m, Refusal::Capacity).await?;
    fenced_writer(&mut m, 3)
}

#[tokio::test]
async fn queued_start_refusal_holds_input_and_fences_loss_while_waiting() -> Test {
    let (mut m, listener) = gated("queue_full_eof").await?;
    let (id, other) = first(&mut m).await?;
    drop(timeout(LIMIT, child::cancel(m.next(), &listener)).await??);
    // Observe the queued start worker, not the preceding end.
    let loss = observe(&mut m);
    assert!(matches!(next(&mut m).await?, Progress::Ended { .. }));
    queued(&m).await?;
    let _closed = timeout(LIMIT, close_armed(&listener, loss)).await??;
    unresolved(&mut m, id);
    refused_after_loss(&mut m, Refusal::Capacity).await?;
    assert!(m.pending().map(|p| p.message_id).eq([id, other]));
    assert!(m.pending().all(|p| p.held));
    assert!(matches!(m.take_writer(), Err(Reject::Busy)));
    m.discard(id)?;
    m.discard(other)?;
    fenced_writer(&mut m, 3)
}

#[tokio::test]
async fn completed_end_fences_loss_even_if_the_queue_empties() -> Test {
    for discard_during_write in [true, false] {
        let (mut m, listener) = gated("queue_end_eof").await?;
        let (a, b) = prepare(&mut m).await?;
        if !discard_during_write {
            m.discard(a)?;
            m.discard(b)?;
        }
        let loss = observe(&mut m);
        assert!(matches!(next(&mut m).await?, Progress::Closing));
        let _closed = close_before_next(&mut m, &listener, loss).await?;
        if discard_during_write {
            m.discard(a)?;
            m.discard(b)?;
        }
        fenced_before_collection(&mut m).await?;
        assert!(matches!(
            buffered(&mut m).await?,
            Progress::Ended {
                disposition: Disposition::Completed,
                answer: Some(_),
                ..
            }
        ));
        stopped(&mut m).await;
        fenced_writer(&mut m, 3)?;
    }
    Ok(())
}

#[tokio::test]
async fn unsuccessful_end_holds_input_and_fences_a_lost_writer() -> Test {
    for (scenario, expected) in [
        ("cancel_eof", Disposition::Cancelled),
        ("failed_eof", Disposition::Failed),
    ] {
        let (mut m, listener) = gated(scenario).await?;
        let (c, _out) = Connection::new();
        m.start(
            Submission {
                activation: &m.activation(),
                connection: &c,
                id: NonZeroU64::MIN,
            },
            "fixture".into(),
            10,
        )?;
        let Progress::Accepted {
            run,
            work: Some(work),
            ..
        } = next(&mut m).await?
        else {
            return Err("missing start".into());
        };
        let id = add(&mut m, &c, "queued")?;
        let loss = observe(&mut m);
        if expected == Disposition::Cancelled {
            assert_eq!(m.cancel_run(run, 20)?, Cancellation::Stopping);
        } else {
            let invalid = Attribution {
                provider: String::new(),
                binding: "fixture".into(),
                model: "synthetic".into(),
            };
            m.answer(run, "bad".into(), None, invalid, 20)?;
            assert!(matches!(next(&mut m).await?, Progress::InvalidAnswer));
        }
        assert!(work.is_cancelled());
        let _closed = close_before_next(&mut m, &listener, loss).await?;
        fenced_before_collection(&mut m).await?;
        assert!(matches!(
            buffered(&mut m).await?,
            Progress::Ended { run: ended, disposition, answer: None } if ended == run && disposition == expected
        ));
        stopped(&mut m).await;
        assert!(m.pending().any(|p| p.message_id == id && p.held));
        m.discard(id)?;
        fenced_writer(&mut m, 2)?;
    }
    Ok(())
}

async fn resolving(
    dir: &tempfile::TempDir,
    published: bool,
) -> Test<(Mailbox, TcpListener, MessageId, RunId)> {
    let scenario = if published {
        "retry_queued_eof"
    } else {
        "base_queued_eof"
    };
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let marker = dir.path().join(scenario);
    let mut m = open_with_marker(
        scenario,
        listener.local_addr()?.port().to_string(),
        Some(&marker),
    )
    .await?;
    let (id, other) = first(&mut m).await?;
    assert!(matches!(next(&mut m).await?, Progress::Ended { .. }));
    m.discard(other)?;
    let run = m.turn.as_ref().ok_or("missing queued turn")?.run;
    assert!(matches!(
        timeout(LIMIT, m.next()).await?.take(),
        Err(Failure::Store(Error::Uncertain))
    ));
    assert!(marker.is_file(), "missing lost-write marker");
    unresolved(&mut m, id);
    Ok((m, listener, id, run))
}

#[tokio::test]
async fn reconciliation_preserves_the_outcome_but_not_a_lost_claim() -> Test {
    let dir = tempfile::tempdir()?;
    for published in [true, false] {
        let (mut m, listener, id, run) = resolving(&dir, published).await?;
        let loss = observe(&mut m);
        m.reconcile(None)?;
        let _closed = close_before_next(&mut m, &listener, loss).await?;
        unresolved(&mut m, id);
        fenced_before_collection(&mut m).await?;
        let Progress::Settled {
            outcome,
            delivery: Some((message, state)),
        } = next(&mut m).await?
        else {
            return Err("missing settlement".into());
        };
        assert_eq!(message, id);
        assert!(m.reserved().is_none());
        stopped(&mut m).await;
        assert!(matches!(&m.lane, Lane::Stopped(Some(w)) if w.is_fenced()));
        if published {
            assert_eq!(outcome, Reconciled::Published);
            assert!(matches!(state, MessageState::Delivered { run_id } if run_id == run));
            assert!(m.pending().next().is_none());
            fenced_writer(&mut m, 4)?;
        } else {
            assert_eq!(outcome, Reconciled::NotPublished);
            assert!(matches!(state, MessageState::Held));
            assert!(m.pending().any(|p| p.message_id == id && p.held));
            m.discard(id)?;
            fenced_writer(&mut m, 3)?;
        }
    }
    Ok(())
}

#[tokio::test]
async fn collecting_a_buffered_settlement_fences_a_lost_reacquisition() -> Test {
    let dir = tempfile::tempdir()?;
    let (mut m, listener, id, run) = resolving(&dir, true).await?;
    m.reconcile(None)?;
    drop(timeout(LIMIT, child::ready(&listener)).await??);
    abandon_after_ready(m.next()).await?;
    assert!(matches!(m.take_writer(), Err(Reject::Busy)));
    let Lane::Stopped(Some(w)) = &mut m.lane else {
        return Err("missing reacquisition".into());
    };
    let _closed = timeout(LIMIT, lose_idle(w, &listener)).await??;
    assert!(matches!(buffered(&mut m).await?, Progress::Settled {
        outcome: Reconciled::Published,
        delivery: Some((message, MessageState::Delivered { run_id })),
    } if message == id && run_id == run));
    assert!(matches!(&m.lane, Lane::Stopped(Some(w)) if w.is_fenced()));
    fenced_writer(&mut m, 4)
}

#[tokio::test]
async fn extraction_rechecks_loss_while_input_is_held_after_settlement() -> Test {
    let dir = tempfile::tempdir()?;
    let (mut m, listener, id, _) = resolving(&dir, false).await?;
    m.reconcile(None)?;
    drop(timeout(LIMIT, child::cancel(m.next(), &listener)).await??);
    assert!(matches!(next(&mut m).await?, Progress::Settled {
        outcome: Reconciled::NotPublished,
        delivery: Some((msg, MessageState::Held)),
    } if msg == id));
    assert!(matches!(m.take_writer(), Err(Reject::Busy)));
    let Lane::Stopped(Some(w)) = &mut m.lane else {
        return Err("missing stopped writer".into());
    };
    let _closed = timeout(LIMIT, lose_idle(w, &listener)).await??;
    m.discard(id)?;
    fenced_writer(&mut m, 3)
}
