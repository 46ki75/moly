//! Pending inputs stay volatile even while real MSSP requests are in flight.
use super::*;
use crate::core::{queued_tools::config, recording::Refusal};
use moly_protocol::{MessageId, MessageMode, MessageSend, MessageState};

#[path = "idle_handoff.rs"]
mod idle_handoff;

fn add(m: &mut Mailbox, sender: &Connection, text: &str) -> Test<MessageId> {
    let Lane::Ready(writer) = &m.lane else {
        return Err("no running turn".into());
    };
    let request = MessageSend {
        session_id: writer.view.grant.summary.session_id,
        mode: MessageMode::FollowUp,
        message: text.into(),
        expected_run_id: None,
    };
    Ok(m.enqueue(&m.activation(), sender, request, config()?)?)
}

#[tokio::test]
async fn queue_admission_requires_the_exact_activation_even_with_the_current_run() -> Test {
    let (mut m, listener) = gated("cancel").await?;
    let (sender, _rx) = Connection::new();
    let old = m.activation();
    // Same session, writer, claim, revision and connection. Only the
    // activation changes. A different *live* address is invalid too.
    let (foreign, _gate) = gated("cancel").await?;
    let (closed, _out) = Connection::new();
    m = Mailbox::new(*m.take_writer()?)?;
    let current = m.activation();
    // The adapter can signal closure before the host removes access.
    allow(&mut m, &closed)?;
    let delayed = closed.clone();
    closed.close();
    let key = Submission {
        activation: &current,
        connection: &sender,
        id: NonZeroU64::MIN,
    };
    m.start(key, "fixture".into(), 10)?;
    drop(timeout(LIMIT, child::cancel(m.next(), &listener)).await??);
    let Progress::Accepted {
        run,
        work: Some(work),
        ..
    } = next(&mut m).await?
    else {
        return Err("expected direct input".into());
    };
    let Lane::Ready(w) = &m.lane else {
        return Err("expected writer".into());
    };
    let session_id = w.view.grant.summary.session_id;
    let request = |mode, expected_run_id| MessageSend {
        session_id,
        mode,
        message: "queued".into(),
        expected_run_id,
    };
    for (mode, expected_run_id) in [
        (MessageMode::FollowUp, None),
        (MessageMode::Steer, None),
        (MessageMode::Steer, Some(run)),
    ] {
        let request = request(mode, expected_run_id);
        for (activation, connection) in [
            (&current, &delayed),
            (&old, &sender),
            (&foreign.activation(), &sender),
        ] {
            assert!(matches!(
                m.enqueue(activation, connection, request.clone(), config()?),
                Err(e) if e.code == "stale_target"
            ));
        }
        assert!(m.pending().next().is_none());
        let id = m.enqueue(&current, &sender, request, config()?)?;
        m.discard(id)?;
    }
    assert_eq!(
        m.cancel_accepted(&current, &sender, run, 19),
        Err(Reject::Stale)
    );
    assert!(!work.is_cancelled() && m.reserved().is_none());
    let late = request(MessageMode::FollowUp, None);
    m.cancel_run(run, 20)?;
    assert!(matches!(
        m.enqueue(&current, &sender, late.clone(), config()?),
        Err(e) if e.code == "not_active"
    ));
    cancelled(&mut m, &listener, run).await?;
    m.take_writer()?.release().await?;
    assert!(matches!(
        m.enqueue(&current, &sender, late, config()?),
        Err(e) if e.code == "stale_target"
    ));
    Ok(())
}

async fn prepare(m: &mut Mailbox) -> Test<(MessageId, MessageId)> {
    let (conn, _out) = Connection::new();
    let key = Submission {
        activation: &m.activation(),
        connection: &conn,
        id: NonZeroU64::MIN,
    };
    m.start(key, "fixture".into(), 10)?;
    let Progress::Accepted {
        run, work: Some(_), ..
    } = next(m).await?
    else {
        return Err("first turn not accepted".into());
    };
    let first = add(m, &conn, "queued")?;
    let other = add(m, &conn, "other")?;
    conn.close();
    m.disconnect(&conn);
    answer(m, run)?;
    assert!(matches!(next(m).await?, Progress::Frozen));
    Ok((first, other))
}

pub(super) async fn first(m: &mut Mailbox) -> Test<(MessageId, MessageId)> {
    let ids = prepare(m).await?;
    assert!(matches!(next(m).await?, Progress::Closing));
    assert_eq!(m.reserved(), None);
    Ok(ids)
}

fn unresolved(m: &mut Mailbox, id: MessageId) {
    assert_eq!(m.reserved(), Some(id));
    assert!(
        m.pending()
            .any(|p| p.message_id == id && !p.held && p.message == "queued")
    );
    assert_eq!(
        m.discard(id).expect_err("reserved").code,
        "delivery_unresolved"
    );
    assert!(matches!(m.take_writer(), Err(Reject::Busy)));
}

pub(super) async fn stopped(m: &mut Mailbox) {
    // Polling a retired writer can itself stop a mistakenly ready mailbox.
    assert!(matches!(m.lane, Lane::Stopped(_)));
    // A mistakenly revived mailbox could wait for idle loss forever.
    tokio::select! {
        biased;
        result = m.next() => assert!(matches!(result.take(), Err(Failure::Fenced))),
        () = std::future::ready(()) => panic!("expected an immediate fence"),
    }
}

#[tokio::test]
async fn a_closed_channel_before_dispatch_holds_instead_of_stranding_the_reservation() -> Test {
    let (mut m, session_id) = closed_channel().await?;
    let previous = RunId::new();
    let request = MessageSend {
        session_id,
        mode: MessageMode::FollowUp,
        message: "queued".into(),
        expected_run_id: None,
    };
    let first = m.queue.enqueue(previous, request.clone(), config()?)?;
    let other = m.queue.enqueue(previous, request, config()?)?;
    let (run, text) = m.queue.next_start().ok_or("reservation")?;
    m.begin(None, run, text, 1);
    unresolved(&mut m, first);
    assert!(matches!(
        timeout(LIMIT, m.next()).await?.take(),
        Err(Failure::Store(Error::Closed))
    ));
    stopped(&mut m).await;
    assert!(m.reserved().is_none());
    assert!(
        m.pending()
            .filter(|p| p.held)
            .map(|p| p.message_id)
            .eq([first, other])
    );
    m.discard(first)?;
    m.discard(other)?;
    let w = m.take_writer()?;
    assert!(w.is_fenced() && w.pending.is_none() && w.view.entries.is_empty());
    Ok(())
}

#[tokio::test]
async fn only_a_confirmed_end_reserves_and_only_a_confirmed_start_delivers() -> Test {
    let (mut m, listener) = gated("queue").await?;
    let (id, other) = first(&mut m).await?;
    let end = timeout(LIMIT, child::cancel(m.next(), &listener)).await??;
    still_waiting(&mut m).await;
    assert_eq!(m.reserved(), None);
    assert_eq!(m.pending().count(), 2);
    m.discard(other)?;
    drop(end);
    let Progress::Ended {
        disposition: Disposition::Completed,
        run: previous,
        ..
    } = next(&mut m).await?
    else {
        return Err("expected completed end".into());
    };
    unresolved(&mut m, id);
    let input = timeout(LIMIT, child::cancel(m.next(), &listener)).await??;
    // Synthetic internal control. Neither a Client address nor a published run.
    let turn = m.turn.as_ref().ok_or("missing queued start")?;
    let (reserved, start) = (turn.run, turn.start);
    assert_ne!(previous, reserved);
    assert_eq!(m.cancel_run(previous, 39), Err(Reject::TooLate));
    assert_eq!(m.cancel_run(reserved, 40)?, Cancellation::Stopping);
    unresolved(&mut m, id);
    still_waiting(&mut m).await;
    assert_eq!(m.accepted_inputs().len(), 1);
    drop(input);
    let snapshot = config()?;
    assert!(matches!(next(&mut m).await?, Progress::Delivered {
        message_id, entry_id, run, work: None, config, config_revision
    } if message_id == id && entry_id == start && run == reserved
        && config_revision == snapshot.revision
        && Some(config.as_ref()) == snapshot.config.as_ref()));
    assert!(matches!(m.accepted_inputs(), [first, second]
        if second.entry_id == start && first.compare(second) == Some(std::cmp::Ordering::Less)));
    assert_eq!(m.reserved(), None);
    assert_eq!(m.discard(id).expect_err("delivered").code, "not_pending");
    let cancelled = timeout(LIMIT, child::cancel(m.next(), &listener)).await??;
    still_waiting(&mut m).await;
    drop(cancelled);
    assert!(matches!(next(&mut m).await?, Progress::Ended {
        run, disposition: Disposition::Cancelled, answer: None,
    } if run == reserved));
    m.take_writer()?.release().await?;
    Ok(())
}

#[tokio::test]
async fn a_buffered_end_precedes_the_queued_receipt_and_its_revocable_work() -> Test {
    let (mut m, listener) = gated("queue").await?;
    let (id, other) = first(&mut m).await?;
    m.discard(other)?;
    drop(timeout(LIMIT, child::ready(&listener)).await??);
    abandon_after_ready(m.next()).await?;
    unresolved(&mut m, id);
    let run = m.turn.as_ref().ok_or("reservation")?.run;
    drop(timeout(LIMIT, child::ready(&listener)).await??);
    queued(&m).await?;
    assert!(matches!(buffered(&mut m).await?, Progress::Ended {
        run: previous, disposition: Disposition::Completed, answer: Some(text)
    } if run != previous && text == "result"));
    unresolved(&mut m, id);
    abandon_after_ready(m.next()).await?;
    assert_eq!(m.accepted_inputs().len(), 2);
    assert!(m.reserved().is_none() && m.pending().next().is_none());
    let (peer, _out) = Connection::new();
    allow(&mut m, &peer)?;
    assert_eq!(
        m.cancel_accepted(&m.activation(), &peer, run, 40)?,
        Cancellation::Stopping
    );
    let snapshot = config()?;
    assert!(matches!(buffered(&mut m).await?, Progress::Delivered {
        run: accepted, message_id, entry_id, work: None, config_revision, config
    } if accepted == run && message_id == id && entry_id == m.accepted_inputs()[1].entry_id
        && config_revision == snapshot.revision && Some(config.as_ref()) == snapshot.config.as_ref()));
    cancelled(&mut m, &listener, run).await?;
    m.take_writer()?.release().await?;
    Ok(())
}

#[test]
fn an_unresolved_item_stays_charged_and_cannot_be_replaced_by_a_steer() -> Test {
    // Isolate queue accounting from the mailbox's admission window.
    use crate::core::messages::saved::Deliveries;
    let session_id = SessionId::new();
    let active = RunId::new();
    for (n, size) in [(16, 1), (2, 65_536)] {
        let mut q = Deliveries::default();
        let input = MessageSend {
            session_id,
            mode: MessageMode::FollowUp,
            message: "x".repeat(size),
            expected_run_id: None,
        };
        let mut ids = Vec::new();
        for _ in 0..n {
            ids.push(q.enqueue(active, input.clone(), config()?)?);
        }
        let (reserved, _) = q.next_start().ok_or("missing reservation")?;
        let steer = MessageSend {
            mode: MessageMode::Steer,
            message: "s".into(),
            ..input
        };
        assert_eq!(
            q.enqueue(reserved, steer.clone(), config()?)
                .expect_err("full")
                .code,
            "queue_full"
        );
        q.discard(ids[1])?;
        let new = q.enqueue(reserved, steer, config()?)?;
        assert_eq!(q.pending().next().map(|p| p.message_id), Some(new));
        assert_eq!(q.deliver().0.message_id, ids[0]);
        assert_eq!(q.pending().count(), n - 1);
        assert_eq!(q.pending().next().map(|p| p.message_id), Some(new));
    }
    Ok(())
}

#[test]
fn stopping_preserves_queue_order_and_charges_even_with_an_expired_target() -> Test {
    use crate::core::messages::saved::Deliveries;
    let session_id = SessionId::new();
    let run = RunId::new();
    for (n, bytes) in [(16, 1), (4, 32_768)] {
        let mut q = Deliveries::default();
        let input = MessageSend {
            session_id,
            mode: MessageMode::Steer,
            message: "x".repeat(bytes),
            expected_run_id: Some(run),
        };
        let expired = q.enqueue(run, input.clone(), config()?)?;
        let follow = MessageSend {
            mode: MessageMode::FollowUp,
            expected_run_id: None,
            ..input
        };
        let mut ids = Vec::new();
        for _ in 1..n {
            ids.push(q.enqueue(run, follow.clone(), config()?)?);
        }
        let (next, _) = q.next_start().ok_or("reservation")?;
        ids.push(expired);
        for _ in 0..2 {
            q.hold_unreserved();
            assert_eq!(q.reserved(), Some((ids[0], next)));
            assert!(q.pending().map(|p| p.message_id).eq(ids.iter().copied()));
            assert!(q.pending().all(|p| p.held == (p.message_id != ids[0])
                && p.expected_run_id == (p.message_id == expired).then_some(run)
                && p.message == follow.message));
            assert_eq!(
                q.enqueue(
                    next,
                    MessageSend {
                        message: "x".into(),
                        ..follow.clone()
                    },
                    config()?
                )
                .expect_err("full")
                .code,
                "queue_full"
            );
        }
        q.discard(ids.remove(1))?;
        q.hold_after_nonpublication();
        assert!(q.reserved().is_none() && q.pending().all(|p| p.held));
        assert!(q.pending().map(|p| p.message_id).eq(ids));
    }
    Ok(())
}

#[tokio::test]
async fn a_lost_start_worker_is_not_a_confirmed_nonpublication() -> Test {
    let (mut m, listener) = gated("queue").await?;
    let (id, other) = first(&mut m).await?;
    drop(timeout(LIMIT, child::ready(&listener)).await??);
    assert!(matches!(next(&mut m).await?, Progress::Ended { .. }));
    let gate = timeout(LIMIT, child::cancel(m.next(), &listener)).await??;
    // Lose the actual worker's output *after* the child saw the full commit.
    let Lane::Pending(Step::Start, worker) = std::mem::replace(&mut m.lane, Lane::Stopped(None))
    else {
        return Err("expected queued start".into());
    };
    m.lane = Lane::Pending(
        Step::Start,
        tokio::spawn(async move {
            let _ = worker.await;
            panic!("synthetic loss of worker output")
        }),
    );
    drop(gate);
    assert!(matches!(
        timeout(LIMIT, m.next()).await?.take(),
        Err(Failure::WorkerLost)
    ));
    assert!(
        m.pending()
            .map(|p| (p.message_id, p.held))
            .eq([(id, false), (other, true)])
    );
    m.discard(other)?;
    unresolved(&mut m, id);
    assert_eq!(m.reconcile(None), Err(Reject::Fenced));
    stopped(&mut m).await;
    Ok(())
}

#[tokio::test]
async fn observed_loss_blocks_the_next_reservation_or_work_but_not_confirmed_delivery() -> Test {
    for during_end in [true, false] {
        let (mut m, listener) = gated(if during_end {
            "queue_end_eof"
        } else {
            "queue_start_eof"
        })
        .await?;
        let (id, other) = prepare(&mut m).await?;
        if !during_end {
            assert!(matches!(next(&mut m).await?, Progress::Closing));
        }
        let loss = observe(&mut m);
        if during_end {
            assert!(matches!(next(&mut m).await?, Progress::Closing));
        } else {
            assert!(matches!(next(&mut m).await?, Progress::Ended { .. }));
            unresolved(&mut m, id);
        }
        let _after_close = close_before_next(&mut m, &listener, loss).await?;
        if during_end {
            assert!(matches!(
                next(&mut m).await?,
                Progress::Ended {
                    disposition: Disposition::Completed,
                    answer: Some(_),
                    ..
                }
            ));
            assert!(m.pending().any(|p| p.message_id == id && p.held));
            m.discard(id)?;
        } else {
            let start = m.turn.as_ref().ok_or("missing queued start")?.start;
            fenced_before_collection(&mut m).await?;
            assert!(matches!(buffered(&mut m).await?, Progress::Delivered {
                message_id, entry_id, work: None, ..
            } if message_id == id && entry_id == start));
            assert_eq!(m.discard(id).expect_err("confirmed").code, "not_pending");
        }
        assert_eq!(m.reserved(), None);
        assert!(m.pending().any(|p| p.message_id == other && p.held));
        m.discard(other)?;
        stopped(&mut m).await;
        let w = m.take_writer()?;
        assert!(w.is_fenced() && w.pending.is_none());
        assert_eq!(w.view.entries.len(), if during_end { 3 } else { 4 });
        assert_eq!(m.accepted_inputs().len(), if during_end { 1 } else { 2 });
    }
    Ok(())
}

#[tokio::test]
async fn insufficient_recording_capacity_holds_without_a_phantom_run_or_bypass() -> Test {
    let mut m = open("queue_full", "unused".into()).await?;
    let a = m.activation();
    let (id, other) = first(&mut m).await?;
    assert!(matches!(next(&mut m).await?, Progress::Ended { .. }));
    unresolved(&mut m, id);
    assert!(matches!(
        timeout(LIMIT, m.next()).await?.take(),
        Err(Failure::Refused(Refusal::Capacity))
    ));
    assert!(m.turn.is_none() && m.reserved().is_none());
    assert_eq!(m.accepted_inputs().len(), 1);
    assert_eq!(m.pending().filter(|p| p.held).count(), 2);
    // Held input prevents closing, but the original address is still live.
    let (c, _rx) = Connection::new();
    assert_eq!(m.close_idle(&a, &c, 3), Err(Reject::Busy));
    assert!(matches!(m.take_writer(), Err(Reject::Busy)));
    m.discard(id)?;
    m.discard(other)?;
    let mut w = m.take_writer()?;
    assert!(w.pending.is_none() && w.view.entries.len() == 3);
    assert_eq!(w.view.grant.guaranteed_commits, 2);
    w.release().await?;
    Ok(())
}

#[tokio::test]
async fn an_unconfirmed_model_failure_holds_the_queue_through_reconciliation() -> Test {
    let dir = tempfile::tempdir()?;
    for (scenario, expected) in [
        ("lose_failed", Reconciled::Published),
        ("miss_failed", Reconciled::NotPublished),
    ] {
        let marker = dir.path().join(scenario);
        let mut m = open(scenario, marker.to_str().ok_or("marker")?.into()).await?;
        let (c, _rx) = Connection::new();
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
            entry_id,
        } = next(&mut m).await?
        else {
            return Err("missing acceptance".into());
        };
        let id = add(&mut m, &c, "queued")?;
        c.close();
        m.disconnect(&c);
        m.model_failed(run, None, 20)?;
        assert!(work.is_cancelled() && m.reserved().is_none());
        abandon_after_ready(m.next()).await?;
        assert_eq!(m.reconcile(None), Err(Reject::Busy));
        assert!(matches!(
            buffered(&mut m).await,
            Err(Failure::Store(Error::Uncertain))
        ));
        assert!(m.pending().any(|p| p.message_id == id && p.held));
        assert_eq!(m.model_failed(run, None, 21), Err(Reject::Fenced));
        m.reconcile(None)?;
        assert!(matches!(next(&mut m).await?, Progress::Settled {
            outcome, delivery: None
        } if outcome == expected));
        stopped(&mut m).await;
        assert!(matches!(m.accepted_inputs(), [a] if a.entry_id == entry_id));
        assert!(m.reserved().is_none() && m.pending().any(|p| p.message_id == id && p.held));
        m.discard(id)?;
        let mut w = m.take_writer()?;
        assert_eq!(
            w.inspect_recovery()?.is_some(),
            expected == Reconciled::NotPublished
        );
        w.release().await?;
    }
    Ok(())
}

#[tokio::test]
async fn held_text_does_not_have_to_be_discarded_to_reconcile_a_terminal_write() -> Test {
    let dir = tempfile::tempdir()?;
    for scenario in ["lose_end", "miss_end"] {
        let path = dir.path().join(scenario);
        let mut m = open(scenario, path.to_str().ok_or("marker")?.into()).await?;
        let (id, other) = first(&mut m).await?;
        assert!(matches!(
            timeout(LIMIT, m.next()).await?.take(),
            Err(Failure::Store(Error::Uncertain))
        ));
        assert!(m.pending().all(|p| p.held));
        assert!(matches!(m.take_writer(), Err(Reject::Busy)));
        m.reconcile(None)?;
        let discard_early = scenario == "lose_end";
        if discard_early {
            m.discard(id)?;
            m.discard(other)?;
        }
        // A pending reconciliation has no live turn and may now have
        // no queued input. Never detach its sole writer during retirement.
        let blocked = matches!(m.take_writer(), Err(Reject::Busy));
        let expected = if scenario == "lose_end" {
            Reconciled::Published
        } else {
            Reconciled::NotPublished
        };
        assert!(matches!(next(&mut m).await?, Progress::Settled {
            outcome, delivery: None
        } if outcome == expected));
        stopped(&mut m).await;
        assert_eq!(m.reserved(), None);
        assert!(blocked);
        if !discard_early {
            assert!(m.pending().map(|p| p.message_id).eq([id, other]));
            m.discard(id)?;
            m.discard(other)?;
        }
        let mut writer = m.take_writer()?;
        assert_eq!(writer.inspect_recovery()?.is_some(), scenario == "miss_end");
        writer.release().await?;
    }
    Ok(())
}

#[tokio::test]
async fn a_base_pin_proves_nonpublication_even_if_the_pending_read_fails() -> Test {
    let dir = tempfile::tempdir()?;
    let marker = dir.path().join("lost_page");
    let mut m = open("miss_queued_page", marker.to_str().ok_or("marker")?.into()).await?;
    let (id, other) = first(&mut m).await?;
    assert!(matches!(next(&mut m).await?, Progress::Ended { .. }));
    assert!(matches!(
        timeout(LIMIT, m.next()).await?.take(),
        Err(Failure::Store(Error::Uncertain))
    ));
    unresolved(&mut m, id);
    m.reconcile(None)?;
    assert!(matches!(
        timeout(LIMIT, m.next()).await?.take(),
        Err(Failure::Store(Error::Unavailable))
    ));
    assert!(marker.with_extension("retry").exists());
    assert!(m.reserved().is_none());
    assert!(
        m.pending()
            .filter(|p| p.held)
            .map(|p| p.message_id)
            .eq([id, other])
    );
    m.discard(id)?;
    // No automatic continuation, retry or duplicate delivery transition.
    stopped(&mut m).await;
    m.reconcile(None)?;
    assert!(matches!(
        next(&mut m).await?,
        Progress::Settled {
            outcome: Reconciled::NotPublished,
            delivery: None
        }
    ));
    m.discard(other)?;
    let mut w = m.take_writer()?;
    assert!(w.pending.is_none() && w.view.entries.len() == 3);
    w.release().await?;
    Ok(())
}

#[tokio::test]
async fn a_successor_head_change_leaves_only_the_uncertain_start_reserved() -> Test {
    let dir = tempfile::tempdir()?;
    let marker = dir.path().join("advanced");
    let mut m = open("advanced_queued", marker.to_str().ok_or("marker")?.into()).await?;
    let (id, other) = first(&mut m).await?;
    assert!(matches!(next(&mut m).await?, Progress::Ended { .. }));
    assert!(matches!(
        timeout(LIMIT, m.next()).await?.take(),
        Err(Failure::Store(Error::Uncertain))
    ));
    unresolved(&mut m, id);
    m.reconcile(None)?;
    assert!(matches!(
        timeout(LIMIT, m.next()).await?.take(),
        Err(Failure::Inconsistent)
    ));
    assert_eq!(m.reconcile(None), Err(Reject::Fenced));
    assert!(
        m.pending()
            .map(|p| (p.message_id, p.held))
            .eq([(id, false), (other, true)])
    );
    m.discard(other)?;
    unresolved(&mut m, id);
    assert_eq!(m.pending().count(), 1);
    stopped(&mut m).await;
    Ok(())
}

#[tokio::test]
async fn a_lost_queued_receipt_requires_the_stopped_writers_exact_outcome() -> Test {
    let dir = tempfile::tempdir()?;
    for scenario in ["lose_queued", "miss_queued"] {
        let path = dir.path().join(scenario);
        let mut m = open(scenario, path.to_str().ok_or("marker")?.into()).await?;
        let (id, other) = first(&mut m).await?;
        assert!(matches!(next(&mut m).await?, Progress::Ended { .. }));
        let run = m.turn.as_ref().ok_or("missing queued start")?.run;
        let pending = |m: &Mailbox, held| {
            assert_eq!(
                m.pending()
                    .map(|p| (p.message_id, p.held))
                    .collect::<Vec<_>>(),
                [(id, false), (other, held)]
            );
        };
        pending(&m, false);
        abandon_after_ready(m.next()).await?;
        pending(&m, true);
        assert_eq!(m.reconcile(None), Err(Reject::Busy));
        assert!(matches!(
            buffered(&mut m).await,
            Err(Failure::Store(Error::Uncertain))
        ));
        unresolved(&mut m, id);
        stopped(&mut m).await;
        m.reconcile(None)?;
        pending(&m, true);
        unresolved(&mut m, id);
        let published = scenario == "lose_queued";
        assert_eq!(m.cancel_run(run, 60), Err(Reject::Fenced));
        assert_eq!(m.reconcile(None), Err(Reject::Fenced));
        if published {
            // Lose the first exact-retry receipt as well. The same message
            // must remain reserved through a second reacquisition.
            assert!(matches!(
                timeout(LIMIT, m.next()).await?.take(),
                Err(Failure::Store(Error::Uncertain))
            ));
            pending(&m, true);
            unresolved(&mut m, id);
            m.reconcile(None)?;
        }
        let expected = if published {
            MessageState::Delivered { run_id: run }
        } else {
            MessageState::Held
        };
        abandon_after_ready(m.next()).await?;
        assert!(
            matches!(buffered(&mut m).await?, Progress::Settled {delivery: Some((message_id, state)), ..}
            if message_id == id && state == expected)
        );
        assert_eq!(m.reserved(), None);
        // Even a verified publication settles the reservation only.
        assert_eq!(m.accepted_inputs().len(), 1);
        let expected = if published {
            vec![other]
        } else {
            vec![id, other]
        };
        assert!(m.pending().map(|p| p.message_id).eq(expected));
        assert!(m.pending().all(|p| p.held));
        stopped(&mut m).await;
        assert_eq!(answer(&mut m, run), Err(Reject::Fenced));
        if published {
            assert_eq!(m.discard(id).expect_err("delivered").code, "not_pending");
        } else {
            m.discard(id)?;
        }
        m.discard(other)?;
        let mut writer = m.take_writer()?;
        assert_eq!(writer.inspect_recovery()?.is_some(), published);
        writer.release().await?;
    }
    Ok(())
}
