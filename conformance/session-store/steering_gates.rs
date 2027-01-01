//! A completed result does not itself deliver the next steering input.
use super::super::queued_start::stopped;
use super::*;
use crate::core::reconstruction::project;
use crate::core::recording::owned::mailbox::Defer;
use moly_protocol::{
    MessageId, MessageMode, MessageSend, MessageState, history::EntryId, model::ModelMessage,
};

struct SteerGate {
    m: Mailbox,
    listener: TcpListener,
    run: RunId,
    first: ModelCallId,
    id: MessageId,
    preview_loss: Arc<Signal>,
}

async fn checking_steer(scenario: &str, marker: Option<&Path>) -> Test<SteerGate> {
    Ok(checking_queue(scenario, marker, &[]).await?.0)
}

async fn checking_queue(
    scenario: &str,
    marker: Option<&Path>,
    extra: &[MessageMode],
) -> Test<(SteerGate, Vec<MessageId>)> {
    let (executor, _out) = Connection::new();
    let (mut m, listener, run, first) = proposed(scenario, marker, &executor).await?;
    drop(intent(&mut m, &listener).await?);
    let Progress::Dispatched(dispatch) = next(&mut m).await? else {
        return Err("expected confirmed intent".into());
    };
    let Lane::Ready(w) = &m.lane else {
        return Err("assignment not active".into());
    };
    let request = MessageSend {
        session_id: w.view.grant.summary.session_id,
        mode: MessageMode::Steer,
        message: "queued".into(),
        expected_run_id: Some(run),
    };
    let (sender, _rx) = Connection::new();
    let id = m.enqueue(&m.activation(), &sender, request.clone(), config()?)?;
    let mut others = Vec::new();
    for &mode in extra {
        let sibling = MessageSend {
            mode,
            expected_run_id: (mode == MessageMode::Steer).then_some(run),
            ..request.clone()
        };
        others.push(m.enqueue(&m.activation(), &sender, sibling, config()?)?);
    }
    let lease = dispatch.lease.clone();
    let returned = dispatch.returned(Ok(ToolResult {
        lease,
        output: json!(null),
    }));
    m.tool_done(returned, 30)?;
    assert!(matches!(next(&mut m).await?, Progress::SavingResult));
    let result = timeout(LIMIT, child::cancel(m.next(), &listener)).await??;
    still_waiting(&mut m).await;
    assert!(m.reserved().is_none());
    drop(result);
    let preview_loss = observe(&mut m);
    assert!(matches!(next(&mut m).await?, Progress::CheckingSteer(i) if i == id));
    assert!(m.reserved().is_none() && m.working_messages(first).is_none());
    Ok((
        SteerGate {
            m,
            listener,
            run,
            first,
            id,
            preview_loss,
        },
        others,
    ))
}

impl SteerGate {
    fn pending(&self, held: bool) {
        assert_eq!(self.m.pending().count(), 1);
        assert!(self.m.pending().any(|p| p.message_id == self.id
            && p.expected_run_id == Some(self.run)
            && p.mode == MessageMode::Steer
            && p.message == "queued"
            && p.held == held));
    }

    fn unresolved(&mut self) {
        assert_eq!(self.m.accepted_inputs().len(), 1);
        self.pending(false);
        assert_eq!(self.m.reserved(), Some(self.id));
        assert_eq!(
            self.m.discard(self.id).expect_err("reserved").code,
            "delivery_unresolved"
        );
        assert!(matches!(self.m.take_writer(), Err(Reject::Busy)));
    }

    fn delivered(&mut self) {
        assert!(self.m.reserved().is_none() && self.m.pending().next().is_none());
        assert_eq!(
            self.m.discard(self.id).expect_err("delivered").code,
            "not_pending"
        );
    }

    async fn saving(&mut self) -> Test {
        assert!(matches!(next(&mut self.m).await?, Progress::SavingSteer(i) if i == self.id));
        assert!(self.m.working_messages(self.first).is_none());
        self.unresolved();
        Ok(())
    }

    async fn writing(&mut self) -> Test<BufReader<TcpStream>> {
        self.saving().await?;
        let gate = timeout(LIMIT, child::cancel(self.m.next(), &self.listener)).await??;
        still_waiting(&mut self.m).await;
        self.unresolved();
        Ok(gate)
    }

    async fn steered(&mut self) -> Test<(EntryId, Option<ModelCallId>)> {
        let Progress::Steered {
            message_id,
            entry_id,
            run,
            call,
        } = next(&mut self.m).await?
        else {
            return Err("expected confirmed steering input".into());
        };
        assert_eq!((message_id, run), (self.id, self.run));
        self.delivered();
        assert!(matches!(self.m.accepted_inputs(), [start, steer]
            if steer.entry_id == entry_id && start.compare(steer) == Some(std::cmp::Ordering::Less)));
        assert!(self.m.working_messages(self.first).is_none());
        Ok((entry_id, call))
    }

    async fn finish(mut self, steer: Option<EntryId>) -> Test {
        cancelled(&mut self.m, &self.listener, self.run).await?;
        if steer.is_none() {
            self.pending(true);
            self.m.discard(self.id)?;
        }
        let mut w = self.m.take_writer()?;
        assert!(w.inspect_recovery()?.is_none());
        assert_eq!(w.view.grant.guaranteed_commits, 1);
        assert_eq!(w.view.entries.len(), if steer.is_some() { 7 } else { 6 });
        let view = project(&w.view.recording.history).expect("settled");
        let [ModelMessage::User { text }, rest @ ..] = view.messages.as_slice() else {
            return Err("missing initial input".into());
        };
        assert!(text == "fixture");
        if let Some(entry_id) = steer {
            assert_eq!(entry_id, w.view.recording.history.entries[5].id);
            assert!(matches!(rest, [ModelMessage::User { text }] if text == "queued"));
        } else {
            assert!(rest.is_empty());
        }
        w.release().await?;
        Ok(())
    }
}

#[tokio::test]
async fn cancellation_during_steer_write_or_queued_receipt_keeps_input_without_work() -> Test {
    for after_receipt in [false, true] {
        let mut t = checking_steer("steer", None).await?;
        let mut gate = Some(t.writing().await?);
        if after_receipt {
            drop(gate.take());
            queued(&t.m).await?;
        }
        let work = t.m.turn.as_ref().ok_or("missing turn")?.work.child_token();
        assert!(!work.is_cancelled());
        let (peer, _out) = Connection::new();
        allow(&mut t.m, &peer)?;
        assert_eq!(
            t.m.cancel_accepted(&t.m.activation(), &peer, t.run, 40)?,
            Cancellation::Stopping
        );
        assert!(work.is_cancelled());
        t.unresolved();
        if gate.is_some() {
            still_waiting(&mut t.m).await;
        }
        drop(gate);
        let (entry_id, call) = t.steered().await?;
        assert!(call.is_none());
        t.finish(Some(entry_id)).await?;
    }
    Ok(())
}

#[tokio::test]
async fn a_buffered_deferral_remains_pending_without_authorizing_cancelled_work() -> Test {
    let mut t = checking_steer("known", None).await?;
    abandon_after_ready(t.m.next()).await?;
    assert_eq!(t.m.cancel_run(t.run, 40)?, Cancellation::Stopping);
    assert!(matches!(buffered(&mut t.m).await?, Progress::Deferred {
        message_id, call: None, reason: Defer::RecordingCapacity,
    } if message_id == t.id));
    t.pending(false);
    t.finish(None).await
}

#[tokio::test]
async fn cancellation_revokes_a_buffered_steer_call_but_not_its_delivery() -> Test {
    let mut t = checking_steer("steer", None).await?;
    drop(t.writing().await?);
    abandon_after_ready(t.m.next()).await?;
    t.delivered();
    assert_eq!(t.m.cancel_run(t.run, 40)?, Cancellation::Stopping);
    let Progress::Steered {
        message_id,
        entry_id,
        run,
        call: None,
    } = buffered(&mut t.m).await?
    else {
        return Err("expected delivery without work".into());
    };
    assert_eq!((message_id, run), (t.id, t.run));
    t.finish(Some(entry_id)).await
}

#[tokio::test]
async fn loss_during_preview_neither_reserves_nor_signals_a_bare_continuation() -> Test {
    // The peer holds stdout open after the result. Close only after the
    // fitting or capacity-limited preview has armed its own handoff.
    for scenario in ["preview_loss", "result_loss"] {
        let mut t = checking_steer(scenario, None).await?;
        queued(&t.m).await?;
        drop(timeout(LIMIT, child::ready(&t.listener)).await??);
        let _after_close = timeout(LIMIT, child::ready(&t.listener)).await??;
        timeout(LIMIT, t.preview_loss.0.notified()).await?;
        assert!(matches!(
            timeout(LIMIT, t.m.next()).await?.take(),
            Err(Failure::Fenced)
        ));
        assert!(t.m.reserved().is_none());
        t.pending(true);
        t.m.discard(t.id)?;
        let w = t.m.take_writer()?;
        assert!(w.is_fenced() && w.pending.is_none() && w.view.entries.len() == 5);
    }
    Ok(())
}

#[tokio::test]
async fn a_retired_channel_before_steer_dispatch_holds_the_input() -> Test {
    let mut t = checking_steer("preview_loss", None).await?;
    // Simulate loss immediately after the mailbox handoff probe, before
    // dispatch. Retire only the StoreClient so the real publish sees Closed.
    let Lane::Pending(step, job) = std::mem::replace(&mut t.m.lane, Lane::Stopped(None)) else {
        return Err("preview".into());
    };
    let (mut w, result) = timeout(LIMIT, job).await??;
    drop(timeout(LIMIT, child::ready(&t.listener)).await??);
    let _after_close = timeout(LIMIT, child::ready(&t.listener)).await??;
    let client = w.client.as_mut().ok_or("channel")?;
    assert_eq!(
        timeout(LIMIT, client.wait_for_loss()).await?,
        Error::Unavailable
    );
    t.m.lane = Lane::Ready(w);
    assert!(matches!(t.m.advance(step, result)?, Progress::SavingSteer(id) if id == t.id));
    t.unresolved();
    assert!(matches!(
        timeout(LIMIT, t.m.next()).await?.take(),
        Err(Failure::Store(Error::Closed))
    ));
    stopped(&mut t.m).await;
    assert!(t.m.reserved().is_none());
    t.pending(true);
    t.m.discard(t.id)?;
    let w = t.m.take_writer()?;
    assert!(w.is_fenced() && w.pending.is_none() && w.view.entries.len() == 5);
    Ok(())
}

#[tokio::test]
async fn loss_at_steer_handoff_delivers_once_without_continuation_or_end() -> Test {
    let mut t = checking_steer("steer_loss", None).await?;
    let loss = observe(&mut t.m);
    t.saving().await?;
    let _after_close = close_before_next(&mut t.m, &t.listener, loss).await?;
    t.unresolved();
    fenced_before_collection(&mut t.m).await?;
    let (entry_id, call) = t.steered().await?;
    assert!(call.is_none());
    stopped(&mut t.m).await;
    assert_eq!(t.m.cancel_run(t.run, 40), Err(Reject::Fenced));
    let w = t.m.take_writer()?;
    assert!(w.is_fenced() && w.pending.is_none());
    let h = &w.view.recording.history;
    assert_eq!(h.entries.len(), 6);
    assert_eq!(entry_id, h.entries[5].id);
    let evidence = h.inspect()?;
    assert_eq!(evidence.open_run, Some(h.entries[0].id));
    assert!(evidence.unacknowledged.is_none());
    Ok(())
}

#[tokio::test]
async fn an_uncertain_steer_holds_other_steers_and_follow_ups_before_collection() -> Test {
    use MessageMode::{FollowUp, Steer};
    let dir = tempfile::tempdir()?;
    for scenario in ["lose_steer", "miss_steer"] {
        let marker = dir.path().join(scenario);
        let (mut t, others) = checking_queue(scenario, Some(&marker), &[FollowUp, Steer]).await?;
        let [follow, second] = others[..] else {
            return Err("expected two more messages".into());
        };
        assert!(matches!(next(&mut t.m).await?, Progress::SavingSteer(i) if i == t.id));
        let gate = timeout(LIMIT, child::cancel(t.m.next(), &t.listener)).await??;
        let pending = |m: &Mailbox, held| {
            assert_eq!(m.reserved(), Some(t.id));
            assert_eq!(
                m.pending()
                    .map(|p| (p.message_id, p.held, p.expected_run_id))
                    .collect::<Vec<_>>(),
                [
                    (t.id, false, Some(t.run)),
                    (second, held, Some(t.run)),
                    (follow, held, None),
                ]
            );
        };
        pending(&t.m, false);
        drop(gate);
        abandon_after_ready(t.m.next()).await?;
        pending(&t.m, true);
        assert_eq!(
            t.m.discard(t.id).expect_err("reserved").code,
            "delivery_unresolved"
        );
        t.m.discard(second)?;
        assert!(matches!(
            buffered(&mut t.m).await,
            Err(Failure::Store(Error::Uncertain))
        ));
        t.m.reconcile(None)?;
        assert!(t.m.pending().any(|p| p.message_id == follow && p.held));
        t.m.discard(follow)?;
        t.unresolved();
        let published = scenario == "lose_steer";
        let expected = if published {
            MessageState::Delivered { run_id: t.run }
        } else {
            MessageState::Held
        };
        assert!(
            matches!(next(&mut t.m).await?, Progress::Settled { delivery, .. }
            if delivery == Some((t.id, expected)))
        );
        if published {
            t.delivered();
        } else {
            t.pending(true);
            t.m.discard(t.id)?;
        }
        t.m.take_writer()?.release().await?;
    }
    Ok(())
}

#[tokio::test]
async fn uncertain_steer_stays_reserved_until_explicit_settlement_without_resuming() -> Test {
    let dir = tempfile::tempdir()?;
    for (scenario, expected) in [
        ("miss_steer", Reconciled::NotPublished),
        ("lose_steer", Reconciled::Published),
    ] {
        let marker = dir.path().join(scenario);
        let mut t = checking_steer(scenario, Some(&marker)).await?;
        drop(t.writing().await?);
        assert!(matches!(
            timeout(LIMIT, t.m.next()).await?.take(),
            Err(Failure::Store(Error::Uncertain))
        ));
        let Lane::Stopped(Some(w)) = &t.m.lane else {
            return Err("expected retained writer".into());
        };
        assert!(w.is_fenced() && w.view.entries.len() == 5);
        assert!(
            matches!(&w.pending, Some(Command::Commit { base_revision, revision, .. })
            if base_revision.0 == 5 && revision.0 == 6)
        );
        t.unresolved();
        stopped(&mut t.m).await;
        t.m.reconcile(None)?;
        t.unresolved();
        let published = expected == Reconciled::Published;
        let state = if published {
            MessageState::Delivered { run_id: t.run }
        } else {
            MessageState::Held
        };
        assert!(
            matches!(next(&mut t.m).await?, Progress::Settled { outcome, delivery }
            if outcome == expected && delivery == Some((t.id, state)))
        );
        stopped(&mut t.m).await;
        assert_eq!(t.m.cancel_run(t.run, 40), Err(Reject::Fenced));
        assert!(t.m.reserved().is_none());
        assert_eq!(t.m.accepted_inputs().len(), 1);
        if published {
            t.delivered();
        } else {
            t.pending(true);
            t.m.discard(t.id)?;
        }
        let mut w = t.m.take_writer()?;
        assert!(!w.is_fenced() && w.pending.is_none());
        let recovery = w.inspect_recovery()?.ok_or("expected open run")?;
        let entries = &recovery.history.entries;
        assert_eq!(entries.len(), if published { 6 } else { 5 });
        assert_eq!(recovery.open_run, Some(entries[0].id));
        assert!(recovery.attempt.is_none());
        w.release().await?;
    }
    Ok(())
}

#[tokio::test]
async fn seven_commits_defer_the_steer_but_eight_allow_a_steered_continuation() -> Test {
    for (scenario, published) in [("known", false), ("steer", true)] {
        let mut t = checking_steer(scenario, None).await?;
        let (steer, call) = if published {
            drop(t.writing().await?);
            let (entry_id, call) = t.steered().await?;
            (Some(entry_id), call.ok_or("missing steered continuation")?)
        } else {
            let Progress::Deferred {
                message_id,
                call: Some(call),
                reason: Defer::RecordingCapacity,
            } = next(&mut t.m).await?
            else {
                return Err("expected capacity deferral".into());
            };
            assert_eq!(message_id, t.id);
            assert!(t.m.reserved().is_none());
            t.pending(false);
            assert_eq!(t.m.accepted_inputs().len(), 1);
            (None, call)
        };
        assert_ne!(call, t.first);
        assert!(t.m.working_messages(t.first).is_none());
        let messages = t.m.working_messages(call).ok_or("missing current step")?;
        let [
            ModelMessage::User { text },
            ModelMessage::Assistant { .. },
            ModelMessage::ToolResult { call_id, output },
            rest @ ..,
        ] = messages
        else {
            return Err("missing completed batch".into());
        };
        assert!(text == "fixture" && call_id == "c0" && output.is_null());
        if published {
            assert!(matches!(rest, [ModelMessage::User { text }] if text == "queued"));
        } else {
            assert!(rest.is_empty());
        }
        assert_eq!(t.m.cancel_run(t.run, 40)?, Cancellation::Stopping);
        t.finish(steer).await?;
    }
    Ok(())
}
