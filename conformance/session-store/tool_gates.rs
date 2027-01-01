//! One synthetic guarded call. Only the scripted Store crosses a process boundary.
use super::*;
use crate::core::{Registry, queued_tools::config};
use moly_protocol::{
    ModelCallId, ToolResult,
    model::{HostToolCall, ModelStep},
};
use std::path::Path;
use tokio::{io::BufReader, net::TcpStream};

#[path = "steering_gates.rs"]
mod steering;

fn offline() -> Test<moly_protocol::ResolvedConfig> {
    let mut config = config()?.config.ok_or("config")?;
    config.provider.command.executable = std::env::current_exe()?
        .join("missing")
        .to_str()
        .ok_or("executable path")?
        .to_owned();
    config.secret_ref = None;
    Ok(config)
}

#[tokio::test]
async fn model_failure_and_cancellation_compete_for_one_terminal_write() -> Test {
    for tools in [false, true] {
        for scenario in ["failed", "cancel"] {
            let (mut m, listener) = gated(scenario).await?;
            let (c, _rx) = Connection::new();
            let key = Submission {
                activation: &m.activation(),
                connection: &c,
                id: NonZeroU64::MIN,
            };
            allow(&mut m, &c)?;
            m.start(key, "fixture".into(), 10)?;
            let start = timeout(LIMIT, child::cancel(m.next(), &listener)).await??;
            let run = m.turn.as_ref().ok_or("reservation")?.run;
            assert_eq!(m.model_failed(run, None, 11), Err(Reject::Stale));
            drop(start);
            abandon_after_ready(m.next()).await?;
            assert_eq!(m.model_failed(run, None, 12), Err(Reject::Busy));
            let Progress::Accepted {
                run: accepted,
                work: Some(work),
                ..
            } = buffered(&mut m).await?
            else {
                return Err("missing acceptance".into());
            };
            assert_eq!(run, accepted);
            let call = if tools {
                Some(m.enable_tools(run, Registry::default(), offline()?)?)
            } else {
                None
            };
            assert_eq!(m.model_failed(RunId::new(), call, 13), Err(Reject::Stale));
            assert_eq!(
                m.model_failed(run, Some(ModelCallId::new()), 14),
                Err(Reject::Stale)
            );
            if tools {
                assert_eq!(m.model_failed(run, None, 15), Err(Reject::Stale));
            }
            assert!(!work.is_cancelled());

            let expected = if scenario == "failed" {
                m.model_failed(run, call, 20)?;
                Disposition::Failed
            } else {
                assert_eq!(m.cancel(key, 20)?, Cancellation::Stopping);
                Disposition::Cancelled
            };
            assert!(work.is_cancelled());
            assert_eq!(m.model_failed(run, call, 21), Err(Reject::Stale));
            assert_eq!(answer(&mut m, run), Err(Reject::Stale));
            assert_eq!(m.cancel(key, 22), Err(Reject::TooLate));
            let end = timeout(LIMIT, child::cancel(m.next(), &listener)).await??;
            assert_eq!(
                m.cancel_accepted(key.activation, &c, run, 23),
                Err(Reject::TooLate)
            );
            still_waiting(&mut m).await;
            drop(end);
            abandon_after_ready(m.next()).await?;
            assert!(matches!(buffered(&mut m).await?, Progress::Ended {
                run: ended, disposition, answer: None
            } if ended == run && disposition == expected));
            let mut w = m.take_writer()?;
            assert_eq!(w.view.entries.len(), 2);
            assert!(w.inspect_recovery()?.is_none());
            w.release().await?;
        }
    }
    Ok(())
}

#[tokio::test]
async fn an_already_lost_store_cannot_issue_the_first_tool_enabled_model_step() -> Test {
    let (mut m, listener) = gated("idle_loss").await?;
    let (client, _rx) = Connection::new();
    let key = Submission {
        activation: &m.activation(),
        connection: &client,
        id: NonZeroU64::MIN,
    };
    m.start(key, "fixture".into(), 10)?;
    abandon_after_ready(m.next()).await?;
    let run = m.turn.as_ref().ok_or("missing accepted turn")?.run;
    assert_eq!(
        m.enable_tools(run, Registry::default(), offline()?),
        Err(Reject::Busy)
    );
    let Progress::Accepted {
        run,
        work: Some(work),
        ..
    } = buffered(&mut m).await?
    else {
        return Err("accept".into());
    };
    drop(timeout(LIMIT, child::ready(&listener)).await??);
    // Establish observed channel loss before polling the mailbox again.
    let Lane::Ready(w) = &mut m.lane else {
        return Err("writer".into());
    };
    let client = w.client.as_mut().ok_or("channel")?;
    assert_eq!(
        timeout(LIMIT, client.wait_for_loss()).await?,
        Error::Unavailable
    );
    assert_eq!(
        m.enable_tools(run, Registry::default(), offline()?),
        Err(Reject::Fenced)
    );
    assert!(work.is_cancelled());
    assert!(m.take_writer()?.is_fenced());
    Ok(())
}

#[tokio::test]
async fn one_missing_commit_prevents_admission_while_preserving_closure() -> Test {
    let (executor, _out) = Connection::new();
    let (mut m, _listener, run, _) = proposed("full", None, &executor).await?;
    assert!(matches!(
        next(&mut m).await?,
        Progress::RecordingLimited(super::super::Refusal::Capacity)
    ));
    assert!(matches!(next(&mut m).await?, Progress::Ended {
            run: ended, disposition: Disposition::Failed, answer: None
        } if ended == run));
    let mut w = m.take_writer()?;
    assert_eq!(w.view.entries.len(), 3);
    assert!(w.inspect_recovery()?.is_none());
    w.release().await?;
    Ok(())
}

async fn proposed(
    scenario: &str,
    marker: Option<&Path>,
    executor: &Connection,
) -> Test<(Mailbox, TcpListener, RunId, ModelCallId)> {
    let session = SessionId::new();
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let mut command = child::fixture("tool_gates.py").await?;
    command.args.extend([
        session.to_string(),
        scenario.into(),
        listener.local_addr()?.port().to_string(),
    ]);
    if let Some(path) = marker {
        command
            .args
            .push(path.to_str().ok_or("marker path")?.into());
    }
    let binding = Config {
        command,
        namespace: "fixture".into(),
        options: json!({}),
        durability: Durability::ProcessCrash,
    };
    let mut m = Mailbox::new(Writer::open(binding, None, session).await?)?;
    let (client, _rx) = Connection::new();
    let turn = Submission {
        activation: &m.activation(),
        connection: &client,
        id: NonZeroU64::MIN,
    };
    m.start(turn, "fixture".into(), 10)?;
    let Progress::Accepted {
        run,
        work: Some(work),
        ..
    } = next(&mut m).await?
    else {
        return Err("expected initial model work".into());
    };
    assert!(!work.is_cancelled());
    let mut registry = Registry::default();
    registry.register(
        executor.clone(),
        json!({"session_id":session,"tools":[{
            "definition":{"name":"echo","description":"fixture","input_schema":{"type":"object"}},
            "effect":"mutation","max_output_bytes":32
        }]}),
        true,
    )?;
    let call = m.enable_tools(run, registry, offline()?)?;
    let step = ModelStep::AwaitHostTools {
        text: None,
        calls: vec![HostToolCall {
            id: "c0".into(),
            name: "echo".into(),
            arguments: json!({}),
        }],
        metadata: None,
    };
    let source = Attribution {
        provider: "mock".into(),
        binding: "fixture".into(),
        model: "synthetic".into(),
    };
    m.model_done(run, call, step, source, 20)?;
    assert!(matches!(next(&mut m).await?, Progress::Proposed));
    Ok((m, listener, run, call))
}

async fn intent(m: &mut Mailbox, listener: &TcpListener) -> Test<BufReader<TcpStream>> {
    assert!(matches!(next(m).await?, Progress::Admitted));
    let gate = timeout(LIMIT, child::cancel(m.next(), listener)).await??;
    still_waiting(m).await;
    Ok(gate)
}

async fn valid_reply(
    scenario: &str,
    marker: Option<&Path>,
) -> Test<(Mailbox, TcpListener, RunId, ModelCallId)> {
    let (executor, _out) = Connection::new();
    let (mut m, listener, run, call) = proposed(scenario, marker, &executor).await?;
    drop(intent(&mut m, &listener).await?);
    let Progress::Dispatched(dispatch) = next(&mut m).await? else {
        return Err("expected confirmed intent".into());
    };
    let lease = dispatch.lease.clone();
    let returned = dispatch.returned(Ok(ToolResult {
        lease,
        output: json!(null),
    }));
    // Capture the reply while connected, then retire the route before validation.
    executor.close();
    m.disconnect(&executor);
    m.tool_done(returned, 30)?;
    Ok((m, listener, run, call))
}

#[tokio::test]
async fn a_confirmed_model_failure_survives_store_loss_after_a_tool_batch() -> Test {
    let (mut m, listener, run, first) = valid_reply("failed_eof", None).await?;
    // The worker holds the tool state. An empty slot does not imply
    // that a plain model call is outstanding.
    assert_eq!(m.model_failed(run, None, 31), Err(Reject::Stale));
    assert!(matches!(next(&mut m).await?, Progress::SavingResult));
    drop(timeout(LIMIT, child::cancel(m.next(), &listener)).await??);
    abandon_after_ready(m.next()).await?;
    let Some(Ok(Progress::Continue(call))) = &m.report else {
        return Err("missing continuation".into());
    };
    let call = *call;
    assert_eq!(m.model_failed(run, Some(call), 32), Err(Reject::Busy));
    assert!(matches!(buffered(&mut m).await?, Progress::Continue(id) if id == call));
    assert_eq!(m.model_failed(run, Some(first), 33), Err(Reject::Stale));
    assert!(m.working_messages(call).is_some());

    let loss = observe(&mut m);
    m.model_failed(run, Some(call), 40)?;
    let _closed = close_before_next(&mut m, &listener, loss).await?;
    fenced_before_collection(&mut m).await?;
    assert!(matches!(buffered(&mut m).await?, Progress::Ended {
        run: ended, disposition: Disposition::Failed, answer: None
    } if ended == run));
    assert_eq!(m.model_failed(run, Some(call), 41), Err(Reject::Fenced));
    let w = m.take_writer()?;
    assert!(w.is_fenced() && w.pending.is_none());
    assert_eq!(w.view.entries.len(), 6);
    let evidence = w.view.recording.history.inspect()?;
    assert!(evidence.open_run.is_none() && evidence.unacknowledged.is_none());
    Ok(())
}

#[tokio::test]
async fn accepted_reply_survives_cancellation_but_only_a_receipt_can_continue() -> Test {
    enum At {
        Validation,
        Write,
        Buffered,
        Continued,
    }
    for at in [At::Validation, At::Write, At::Buffered, At::Continued] {
        let (mut m, listener, run, call) = valid_reply("known", None).await?;
        if matches!(at, At::Validation) {
            // No next() since tool_done: even a finished join is still unconsumed.
            assert!(matches!(m.lane, Lane::Pending(..)));
            let (peer, _out) = Connection::new();
            allow(&mut m, &peer)?;
            assert_eq!(
                m.cancel_accepted(&m.activation(), &peer, run, 40)?,
                Cancellation::Stopping
            );
        }
        assert!(matches!(next(&mut m).await?, Progress::SavingResult));
        let result = timeout(LIMIT, child::cancel(m.next(), &listener)).await??;
        if matches!(at, At::Write) {
            assert_eq!(m.cancel_run(run, 40)?, Cancellation::Stopping);
        }
        still_waiting(&mut m).await;
        drop(result);
        if matches!(at, At::Buffered) {
            abandon_after_ready(m.next()).await?;
            let Some(Ok(Progress::Continue(id))) = m.report.as_ref() else {
                return Err("missing continuation".into());
            };
            assert!(m.working_messages(*id).is_none());
            assert_eq!(m.cancel_run(run, 40)?, Cancellation::Stopping);
        }
        if matches!(at, At::Continued) {
            let Progress::Continue(id) = next(&mut m).await? else {
                return Err("expected continuation".into());
            };
            assert_ne!(id, call);
            assert!(m.working_messages(call).is_none());
            assert!(matches!(m.working_messages(id), Some([_, _,
                moly_protocol::model::ModelMessage::ToolResult { call_id, output }
            ]) if call_id == "c0" && output.is_null()));
            assert_eq!(m.cancel_run(run, 40)?, Cancellation::Stopping);
        } else {
            assert!(matches!(next(&mut m).await?, Progress::Closing));
        }
        cancelled(&mut m, &listener, run).await?;
        let mut w = m.take_writer()?;
        assert_eq!(w.view.entries.len(), 6);
        assert!(w.inspect_recovery()?.is_none());
        w.release().await?;
    }
    Ok(())
}

#[tokio::test]
async fn cancellation_before_intent_receipt_or_reply_leaves_the_attempt_unanswered() -> Test {
    for before_receipt in [true, false] {
        let (executor, _out) = Connection::new();
        let (mut m, listener, run, _) = proposed("unanswered", None, &executor).await?;
        let gate = intent(&mut m, &listener).await?;
        if before_receipt {
            assert_eq!(m.cancel_run(run, 40)?, Cancellation::Stopping);
            still_waiting(&mut m).await;
            drop(gate);
            assert!(matches!(next(&mut m).await?, Progress::Closing));
        } else {
            drop(gate);
            let Progress::Dispatched(dispatch) = next(&mut m).await? else {
                return Err("expected confirmed intent".into());
            };
            let lease = dispatch.lease.clone();
            let returned = dispatch.returned(Ok(ToolResult {
                lease,
                output: json!(null),
            }));
            assert_eq!(m.cancel_run(run, 40)?, Cancellation::Stopping);
            assert_eq!(m.tool_done(returned, 30), Err(Reject::Stale));
        }
        cancelled(&mut m, &listener, run).await?;
        assert_eq!(m.cancel_run(run, 42), Err(Reject::Fenced));
        let mut w = m.take_writer()?;
        let review = w.inspect_recovery()?.ok_or("expected unresolved intent")?;
        assert!(review.open_run.is_none());
        assert_eq!(review.history.entries.len(), 5);
        assert_eq!(
            review.attempt.map(|a| a.dispatch_id),
            Some(review.history.entries[3].id)
        );
        w.release().await?;
    }
    Ok(())
}

#[tokio::test]
async fn uncertain_result_requires_explicit_settlement_without_resuming_the_turn() -> Test {
    let dir = tempfile::tempdir()?;
    for (scenario, expected) in [
        ("lose_result", Reconciled::Published),
        ("miss_result", Reconciled::NotPublished),
    ] {
        let marker = dir.path().join(scenario);
        let (mut m, listener, run, _) = valid_reply(scenario, Some(&marker)).await?;
        assert!(matches!(next(&mut m).await?, Progress::SavingResult));
        let result = timeout(LIMIT, child::cancel(m.next(), &listener)).await??;
        assert_eq!(m.cancel_run(run, 40)?, Cancellation::Stopping);
        still_waiting(&mut m).await;
        drop(result);
        assert!(matches!(
            timeout(LIMIT, m.next()).await?.take(),
            Err(Failure::Store(Error::Uncertain))
        ));
        let Lane::Stopped(Some(w)) = &m.lane else {
            return Err("expected retained writer".into());
        };
        assert!(w.is_fenced() && w.view.entries.len() == 4);
        assert!(
            matches!(&w.pending, Some(Command::Commit { base_revision, revision, .. })
            if base_revision.0 == 4 && revision.0 == 5)
        );
        assert!(matches!(
            timeout(LIMIT, m.next()).await?.take(),
            Err(Failure::Fenced)
        ));
        m.reconcile(None)?;
        assert!(matches!(m.take_writer(), Err(Reject::Busy)));
        assert!(matches!(next(&mut m).await?, Progress::Settled {
            outcome, delivery: None,
        } if outcome == expected));
        assert!(matches!(
            timeout(LIMIT, m.next()).await?.take(),
            Err(Failure::Fenced)
        ));
        let mut w = m.take_writer()?;
        assert!(w.pending.is_none() && !w.is_fenced());
        let review = w.inspect_recovery()?.ok_or("expected open run")?;
        let entries = &review.history.entries;
        let published = expected == Reconciled::Published;
        assert_eq!(entries.len(), if published { 5 } else { 4 });
        assert_eq!(review.open_run, Some(entries[0].id));
        assert_eq!(
            review.attempt.map(|a| a.dispatch_id),
            (!published).then_some(entries[3].id)
        );
        w.release().await?;
    }
    Ok(())
}

#[tokio::test]
async fn neither_a_buffered_dispatch_nor_continuation_can_outlive_store_loss() -> Test {
    for dispatch in [true, false] {
        let (executor, _out) = Connection::new();
        let (mut m, listener, run, _) = if dispatch {
            let (mut m, listener, run, call) = proposed("dispatch_loss", None, &executor).await?;
            assert!(matches!(next(&mut m).await?, Progress::Admitted));
            (m, listener, run, call)
        } else {
            let (mut m, listener, run, call) = valid_reply("result_loss", None).await?;
            assert!(matches!(next(&mut m).await?, Progress::SavingResult));
            (m, listener, run, call)
        };
        drop(timeout(LIMIT, child::ready(&listener)).await??);
        abandon_after_ready(m.next()).await?;
        let Lane::Ready(w) = &mut m.lane else {
            return Err("missing writer".into());
        };
        let _closed = timeout(
            LIMIT,
            super::super::super::peer::handoff::lose_idle(w, &listener),
        )
        .await??;
        assert!(matches!(buffered(&mut m).await, Err(Failure::Fenced)));
        assert_eq!(m.cancel_run(run, 40), Err(Reject::Fenced));
        let w = m.take_writer()?;
        assert!(w.is_fenced() && w.pending.is_none());
        assert_eq!(w.view.entries.len(), if dispatch { 4 } else { 5 });
    }
    Ok(())
}

#[tokio::test]
async fn loss_at_result_handoff_never_authorizes_continuation() -> Test {
    let (mut m, listener, run, _) = valid_reply("result_loss", None).await?;
    let loss = observe(&mut m);
    assert!(matches!(next(&mut m).await?, Progress::SavingResult));
    let _after_close = close_before_next(&mut m, &listener, loss).await?;
    fenced_before_collection(&mut m).await?;
    assert!(matches!(
        timeout(LIMIT, m.next()).await?.take(),
        Err(Failure::Fenced)
    ));
    assert_eq!(m.cancel_run(run, 40), Err(Reject::Fenced));
    let w = m.take_writer()?;
    assert!(w.is_fenced() && w.pending.is_none());
    let history = &w.view.recording.history;
    assert_eq!(history.entries.len(), 5);
    assert!(history.inspect()?.unacknowledged.is_none());
    Ok(())
}

#[tokio::test]
async fn store_loss_at_intent_handoff_preserves_the_dispatch_without_authorizing_it() -> Test {
    let (executor, _out) = Connection::new();
    let (mut m, listener, run, _) = proposed("dispatch_loss", None, &executor).await?;
    let loss = observe(&mut m);
    assert!(matches!(next(&mut m).await?, Progress::Admitted));
    let _after_close = close_before_next(&mut m, &listener, loss).await?;
    fenced_before_collection(&mut m).await?;
    assert!(matches!(
        timeout(LIMIT, m.next()).await?.take(),
        Err(Failure::Fenced)
    ));
    assert_eq!(m.cancel_run(run, 40), Err(Reject::Fenced));
    let w = m.take_writer()?;
    assert!(w.is_fenced() && w.pending.is_none());
    let history = &w.view.recording.history;
    assert_eq!(history.entries.len(), 4);
    assert_eq!(
        history.inspect()?.unacknowledged,
        Some(history.entries[3].id)
    );
    Ok(())
}
