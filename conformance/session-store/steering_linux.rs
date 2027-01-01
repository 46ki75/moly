//! Steering inside a synthetic tool turn, with actual JSONL receipts.
use super::super::queued_start::input;
use super::*;
use crate::core::recording::owned::mailbox::Defer;
use moly_protocol::{
    MessageId,
    MessageMode::{FollowUp, Steer},
};

impl Trial {
    async fn reply(&mut self, d: Dispatch, output: serde_json::Value) -> Test {
        let lease = d.lease.clone();
        self.m
            .tool_done(d.returned(Ok(ToolResult { lease, output })), 3)?;
        assert!(matches!(
            self.m.next().await.take()?,
            Progress::SavingResult
        ));
        Ok(())
    }

    async fn preview(&mut self, id: MessageId) -> Test {
        assert!(matches!(self.m.next().await.take()?, Progress::CheckingSteer(head) if head == id));
        assert!(self.m.reserved().is_none());
        Ok(())
    }

    async fn receive_steer(&mut self, id: MessageId) -> Test<EntryId> {
        assert!(matches!(self.m.next().await.take()?, Progress::SavingSteer(head) if head == id));
        assert_eq!(self.m.reserved(), Some(id));
        assert_eq!(
            self.m.discard(id).expect_err("reserved").code,
            "delivery_unresolved"
        );
        let Progress::Steered {
            message_id,
            entry_id,
            run,
            call: Some(call),
        } = self.m.next().await.take()?
        else {
            return Err("steer".into());
        };
        assert_eq!((message_id, run), (id, self.run));
        assert_ne!(call, self.call);
        assert!(self.m.working_messages(self.call).is_none());
        self.call = call;
        assert!(self.m.reserved().is_none());
        assert_eq!(
            self.m.discard(id).expect_err("delivered").code,
            "not_pending"
        );
        Ok(entry_id)
    }
}

#[tokio::test]
async fn repeated_text_links_each_live_input_to_its_own_reopened_source() -> Test {
    let mut t = trial().await?;
    // The same text as the initial input. Send order differs from delivery
    // order, and both steers share a live run ID.
    let follow = t.send(input(&t.f, FollowUp, "x", None), config()?)?;
    let mut ids = vec![t.start];
    for target in [None, Some(t.run)] {
        let id = t.send(input(&t.f, Steer, "x", target), config()?)?;
        let d = t.dispatch(&["echo"]).await?;
        t.reply(d, json!(1)).await?;
        t.preview(id).await?;
        ids.push(t.receive_steer(id).await?);
    }
    t.m.model_done(t.run, t.call, answer(), source(), 6)?;
    assert!(matches!(t.m.next().await.take()?, Progress::Frozen));
    assert!(matches!(t.m.next().await.take()?, Progress::Closing));
    t.ended(Disposition::Completed).await?;
    let Progress::Delivered {
        run,
        message_id,
        entry_id,
        work: Some(_),
        ..
    } = t.m.next().await.take()?
    else {
        return Err("expected follow-up".into());
    };
    assert_eq!(message_id, follow);
    ids.push(entry_id);
    t.m.cancel_run(run, 7)?;
    assert!(
        matches!(t.m.next().await.take()?, Progress::Ended { run: id, disposition: Disposition::Cancelled, .. } if id == run)
    );

    let mut w = t.reopen().await?;
    let history = &w.view.recording.history;
    let view = project(history).expect("settled");
    assert_eq!(view.session_id, t.f.session_id);
    assert_eq!(view.users.len(), ids.len());
    let accepted = t.m.accepted_inputs();
    assert!(
        accepted
            .iter()
            .map(|input| input.entry_id)
            .eq(ids.iter().copied())
    );
    assert!(
        accepted
            .windows(2)
            .all(|pair| pair[0].compare(&pair[1]) == Some(std::cmp::Ordering::Less))
    );
    for ((source, receipt), (position, index)) in
        view.users
            .iter()
            .zip(ids)
            .zip([(0, 0), (3, 5), (6, 10), (8, 13)])
    {
        assert_eq!(source.position, position);
        assert!(matches!(&view.messages[position], ModelMessage::User { text } if text == "x"));
        assert!(std::ptr::eq(source.entry, &history.entries[index]));
        assert_eq!(source.entry.id, receipt);
    }
    w.release().await?;
    Ok(())
}

#[tokio::test]
async fn model_failure_after_steering_retains_tool_evidence_but_projects_only_users() -> Test {
    let mut t = trial().await?;
    let first = t.call;
    let id = t.send(input(&t.f, Steer, "first", Some(t.run)), config()?)?;
    let later = t.send(input(&t.f, Steer, "later", None), config()?)?;
    let d = t.dispatch(&["echo"]).await?;
    for call in [None, Some(first)] {
        assert_eq!(t.m.model_failed(t.run, call, 3), Err(Reject::Stale));
    }
    t.reply(d, json!(1)).await?;
    t.preview(id).await?;
    let steer = t.receive_steer(id).await?;
    assert_eq!(t.m.model_failed(t.run, Some(first), 4), Err(Reject::Stale));
    assert_eq!(t.m.model_failed(t.run, None, 4), Err(Reject::Stale));
    assert!(t.m.working_messages(t.call).is_some() && !t.work.is_cancelled());
    t.m.model_failed(t.run, Some(t.call), 5)?;
    assert!(t.m.working_messages(t.call).is_none() && t.work.is_cancelled());
    assert_eq!(t.propose(&["echo"]), Err(Reject::Stale));
    t.ended(Disposition::Failed).await?;
    assert!(t.m.reserved().is_none() && t.m.pending().any(|p| p.message_id == later && p.held));
    t.m.discard(later)?;

    let mut w = t.reopen().await?;
    let h = &w.view.recording.history;
    assert_eq!(h.entries.len(), 7);
    assert!(
        matches!(&h.entries[4].data, EntryData::ToolResult { dispatch_id, output }
        if *dispatch_id == h.entries[3].id && *output == json!(1))
    );
    assert_eq!(h.entries[5].id, steer);
    assert_eq!(h.entries[6].timestamp_ms, 5);
    assert!(matches!(h.entries[6].data, EntryData::End {
        run_id, disposition: Disposition::Failed
    } if run_id == t.start));
    let view = project(h).expect("settled");
    assert!(matches!(view.messages.as_slice(), [
        ModelMessage::User { text: x }, ModelMessage::User { text: y }
    ] if x == "x" && y == "first"));
    assert!(view.users.iter().map(|u| u.entry.id).eq([t.start, steer]));
    w.release().await?;
    Ok(())
}

#[tokio::test]
async fn only_a_confirmed_steer_enters_the_run_after_the_full_batch() -> Test {
    let mut t = trial().await?;
    // The deliberately unusable send-time binding cannot replace this run's configuration.
    let first = t.send(input(&t.f, Steer, "first", Some(t.run)), config()?)?;
    let second = t.send(input(&t.f, Steer, "second", Some(t.run)), config()?)?;
    let d = t.dispatch(&["echo", "large"]).await?;
    t.reply(d, json!(1)).await?;
    assert!(matches!(t.m.next().await.take()?, Progress::ToolRecorded));
    assert!(t.m.reserved().is_none());
    let Progress::Dispatched(d) = t.m.next().await.take()? else {
        return Err("second dispatch".into());
    };
    t.reply(d, json!(2)).await?;
    t.preview(first).await?;
    assert!(
        t.m.pending()
            .map(|item| item.message_id)
            .eq([first, second])
    );
    t.receive_steer(first).await?;
    assert!(matches!(t.m.working_messages(t.call), Some([
        _, _, ModelMessage::ToolResult { .. }, ModelMessage::ToolResult { .. }, ModelMessage::User { text }
    ]) if text == "first"));
    t.m.cancel_run(t.run, 5)?;
    t.ended(Disposition::Cancelled).await?;
    assert!(t.m.pending().any(|p| p.message_id == second && p.held));
    t.m.discard(second)?;
    let mut w = t.reopen().await?;
    let h = &w.view.recording.history;
    assert_eq!(h.entries.len(), 9);
    assert!(matches!(&h.entries[7].data, EntryData::Steer { text } if text == "first"));
    let view = project(h).expect("settled");
    assert!(matches!(view.messages.as_slice(), [
        ModelMessage::User { text: x }, ModelMessage::User { text: y }
    ] if x == "x" && y == "first"));
    w.release().await?;
    Ok(())
}

#[tokio::test]
async fn discarded_or_cancelled_steer_previews_cannot_accept_another_item() -> Test {
    for cancel in [true, false] {
        let mut t = trial().await?;
        let d = t.dispatch(&["echo"]).await?;
        let first = t.send(input(&t.f, Steer, "one", None), config()?)?;
        let second = t.send(input(&t.f, Steer, "two", None), config()?)?;
        t.reply(d, json!(true)).await?;
        t.preview(first).await?;
        queued(&t.m).await?;
        assert!(t.m.reserved().is_none());
        if cancel {
            t.m.cancel_run(t.run, 4)?;
            assert!(matches!(t.m.next().await.take()?, Progress::Closing));
        } else {
            t.m.discard(first)?;
            let Progress::Continue(next) = t.m.next().await.take()? else {
                return Err("lost continuation".into());
            };
            assert!(matches!(
                t.m.working_messages(next),
                Some([_, _, ModelMessage::ToolResult { .. }])
            ));
            assert!(t.m.pending().map(|p| p.message_id).eq([second]));
            t.m.cancel_run(t.run, 4)?;
        }
        t.ended(Disposition::Cancelled).await?;
        assert!(t.m.pending().all(|p| p.held));
        if cancel {
            t.m.discard(first)?;
        }
        t.m.discard(second)?;
        let mut w = t.reopen().await?;
        let h = &w.view.recording.history;
        assert_eq!(h.entries.len(), 6);
        assert!(
            !h.entries
                .iter()
                .any(|e| matches!(e.data, EntryData::Steer { .. }))
        );
        assert_eq!(project(h).expect("settled").messages.len(), 1);
        w.release().await?;
    }
    Ok(())
}

#[tokio::test]
async fn a_nonfitting_head_defers_without_failing_the_checked_continuation() -> Test {
    let mut t = trial().await?;
    let d = t.dispatch(&["large"]).await?;
    let mut alternate = config()?;
    alternate.config.as_mut().ok_or("send config")?.secret_ref = None;
    let head = t.send(input(&t.f, Steer, &"\0".repeat(65_536), None), alternate)?;
    let smaller = t.send(input(&t.f, Steer, "small", None), config()?)?;
    t.reply(d, json!("x".repeat(349_998))).await?;
    t.preview(head).await?;
    let Progress::Deferred {
        message_id,
        call: Some(call),
        reason: Defer::Continuation,
    } = t.m.next().await.take()?
    else {
        return Err("no bare continuation".into());
    };
    assert_eq!(message_id, head);
    assert!(t.m.pending().map(|p| p.message_id).eq([head, smaller]));
    assert!(t.m.reserved().is_none());
    assert!(matches!(
        t.m.working_messages(call),
        Some([_, _, ModelMessage::ToolResult { .. }])
    ));
    t.m.cancel_run(t.run, 4)?;
    t.ended(Disposition::Cancelled).await?;
    t.m.discard(head)?;
    t.m.discard(smaller)?;
    let mut w = t.reopen().await?;
    assert_eq!(w.view.entries.len(), 6);
    w.release().await?;
    Ok(())
}

#[tokio::test]
async fn completed_batches_take_one_steer_each_but_never_a_follow_up() -> Test {
    let mut t = trial().await?;
    let follow = t.send(input(&t.f, FollowUp, "later", None), config()?)?;
    let first = t.send(input(&t.f, Steer, "one", None), config()?)?;
    let second = t.send(input(&t.f, Steer, "two", Some(t.run)), config()?)?;
    for (id, text) in [(first, "one"), (second, "two")] {
        let d = t.dispatch(&["echo"]).await?;
        t.reply(d, json!(1)).await?;
        t.preview(id).await?;
        t.receive_steer(id).await?;
        let messages = t.m.working_messages(t.call).ok_or("no continuation")?;
        assert!(matches!(messages.last(), Some(ModelMessage::User { text: s }) if s == text));
    }
    let d = t.dispatch(&["echo"]).await?;
    t.reply(d, json!(2)).await?;
    let Progress::Continue(call) = t.m.next().await.take()? else {
        return Err("expected bare continuation".into());
    };
    let working = t.m.working_messages(call).ok_or("working")?.to_vec();
    assert_eq!(working.len(), 9);
    let target = t.send(input(&t.f, Steer, "too late", Some(t.run)), config()?)?;
    t.m.model_done(t.run, call, answer(), source(), 6)?;
    assert!(matches!(t.m.next().await.take()?, Progress::Frozen));
    assert!(matches!(t.m.next().await.take()?, Progress::Closing));
    assert!(t.m.reserved().is_none());
    t.ended(Disposition::Completed).await?;
    assert_eq!(t.m.reserved(), Some(follow));
    assert!(t.m.pending().any(|p| p.message_id == target && p.held));
    let Progress::Delivered {
        run,
        message_id,
        work: Some(_),
        ..
    } = t.m.next().await.take()?
    else {
        return Err("missing follow-up".into());
    };
    assert_ne!(run, t.run);
    assert_eq!(message_id, follow);
    t.m.discard(target)?;
    t.m.cancel_run(run, 7)?;
    assert!(
        matches!(t.m.next().await.take()?, Progress::Ended { run: id, disposition: Disposition::Cancelled, .. } if id == run)
    );
    let mut w = t.reopen().await?;
    let view = project(&w.view.recording.history).expect("settled");
    assert_eq!(view.messages.len(), 11);
    assert!(serde_json::to_vec(&view.messages[..9])? == serde_json::to_vec(&working)?);
    assert!(matches!(&view.messages[9..], [
        ModelMessage::Assistant { text: Some(a), .. }, ModelMessage::User { text: f }
    ] if a == "final" && f == "later"));
    w.release().await?;
    Ok(())
}

#[tokio::test]
async fn steering_neither_consumes_nor_grants_a_model_step() -> Test {
    let mut t = trial().await?;
    let limit = crate::core::MAX_MODEL_STEPS;
    for n in 1..limit {
        let d = t.dispatch(&["echo"]).await?;
        let id = t.send(input(&t.f, Steer, &n.to_string(), None), config()?)?;
        t.reply(d, json!(n)).await?;
        t.preview(id).await?;
        t.receive_steer(id).await?;
    }
    t.propose(&["echo"])?;
    assert!(matches!(t.m.next().await.take()?, Progress::Proposed));
    assert!(matches!(t.m.next().await.take()?, Progress::Closing));
    t.ended(Disposition::Failed).await?;
    let mut w = t.reopen().await?;
    let h = &w.view.recording.history;
    assert_eq!(h.entries.len(), 3 + 5 * (limit - 1));
    let view = project(h).expect("settled");
    assert_eq!(view.messages.len(), limit);
    for (n, m) in view.messages.iter().enumerate().skip(1) {
        assert!(matches!(m, ModelMessage::User { text } if *text == n.to_string()));
    }
    w.release().await?;
    Ok(())
}
