//! Synthetic invocations only; exercise real admission and JSONL publication.
use super::super::super::{Writer, mailbox::tools::Dispatch, recovery::Decision};
use super::*;
use crate::core::{Output, Registry, queued_tools::config};
use moly_protocol::{
    ConfigSnapshot, ExecutorId, MessageId, MessageMode, MessageSend, ModelCallId, ProtocolError,
    ToolResult, ToolRunId,
    history::EntryId,
    model::{HostToolCall, ModelStep},
};
use serde_json::json;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

#[path = "steering_linux.rs"]
mod steering;

struct Trial {
    f: Fixture,
    m: Mailbox,
    activation: Activation,
    start: EntryId,
    sender: Connection,
    run: RunId,
    call: ModelCallId,
    work: CancellationToken,
    executor: Connection,
    echo_id: ExecutorId,
    large_id: ExecutorId,
    output: mpsc::Receiver<Output>,
    large_output: mpsc::Receiver<Output>,
}

async fn trial() -> Test<Trial> {
    let f = Fixture::seed(&[]).await?;
    let mut m = Mailbox::new(f.open().await?)?;
    let (executor, output) = Connection::new();
    let (c, _out) = Connection::new();
    let activation = m.activation();
    m.start(target(&activation, &c, 1), "x".into(), 1)?;
    let Progress::Accepted {
        entry_id: start,
        run,
        work: Some(work),
    } = m.next().await.take()?
    else {
        return Err("accept".into());
    };
    let mut registry = Registry::default();
    let echo_id = registry.register(
        executor.clone(),
        json!({"session_id":f.session_id,"tools":[{
            "definition":{"name":"echo","description":"fixture","input_schema":{"type":"object"}},
            "effect":"mutation","max_output_bytes":256
        }]}),
        true,
    )?;
    let (other, large_output) = Connection::new();
    let large_id = registry.register(
        other,
        json!({"session_id":f.session_id,"tools":[{
            "definition":{"name":"large","description":"fixture","input_schema":{"type":"object"}},
            "effect":"mutation","max_output_bytes":350_000
        }]}),
        true,
    )?;
    registry.register(
        c.clone(),
        json!({"session_id":f.session_id,"tools":[{
            "name":"unbounded","description":"fixture","input_schema":{},"max_output_bytes":1
        }]}),
        false,
    )?;
    let mut cfg = config()?.config.ok_or("config")?;
    cfg.provider.command.executable = std::env::current_exe()?
        .join("missing")
        .to_str()
        .ok_or("path")?
        .to_owned();
    let call = m.enable_tools(run, registry, cfg)?;
    Ok(Trial {
        f,
        m,
        activation,
        start,
        sender: c,
        run,
        call,
        work,
        executor,
        echo_id,
        large_id,
        output,
        large_output,
    })
}

fn batch(names: &[&str]) -> ModelStep {
    ModelStep::AwaitHostTools {
        text: Some("provisional".into()),
        calls: names
            .iter()
            .enumerate()
            .map(|(i, name)| HostToolCall {
                id: i.to_string(),
                name: (*name).into(),
                arguments: json!({}),
            })
            .collect(),
        metadata: Some(ProviderMetadata {
            format: "fixture".into(),
            value: json!({"opaque":1}),
        }),
    }
}

fn answer() -> ModelStep {
    ModelStep::Completed {
        text: "final".into(),
        metadata: None,
    }
}

impl Trial {
    fn send(&mut self, request: MessageSend, snapshot: ConfigSnapshot) -> Test<MessageId> {
        Ok(self
            .m
            .enqueue(&self.activation, &self.sender, request, snapshot)?)
    }

    fn propose(&mut self, names: &[&str]) -> Result<(), Reject> {
        self.m
            .model_done(self.run, self.call, batch(names), source(), 2)
    }

    async fn dispatch(&mut self, names: &[&str]) -> Test<Dispatch> {
        self.propose(names)?;
        assert!(matches!(self.m.next().await.take()?, Progress::Proposed));
        assert!(matches!(self.m.next().await.take()?, Progress::Admitted));
        let Progress::Dispatched(d) = self.m.next().await.take()? else {
            return Err("dispatch".into());
        };
        assert!(
            !self.work.is_cancelled() && self.output.is_empty() && self.large_output.is_empty()
        );
        let expected = match names[0] {
            "echo" => self.echo_id,
            "large" => self.large_id,
            _ => return Err("unexpected assignment".into()),
        };
        assert_eq!(d.lease.executor_id, expected);
        assert_eq!(d.lease.generation, 1);
        Ok(d)
    }

    async fn ended(&mut self, expected: Disposition) -> Test {
        let Progress::Ended {
            disposition,
            run,
            answer,
        } = self.m.next().await.take()?
        else {
            return Err("end".into());
        };
        assert_eq!((self.run, expected), (run, disposition));
        assert_eq!(
            answer.as_deref(),
            (expected == Disposition::Completed).then_some("final")
        );
        assert!(self.output.is_empty() && self.large_output.is_empty() && self.work.is_cancelled());
        Ok(())
    }

    async fn reopen(&mut self) -> Test<Writer> {
        let mut w = self.m.take_writer()?;
        let fresh = self.f.reopen(&mut w).await?;
        assert!(fresh.view.entries == w.view.entries);
        assert_eq!(
            fresh.view.grant.guaranteed_commits,
            100_000 - fresh.view.entries.len() as u32
        );
        Ok(fresh)
    }

    async fn blocked(&mut self) -> Test {
        let (c, _rx) = Connection::new();
        assert_eq!(
            self.m
                .start(target(&self.m.activation(), &c, 1), "blocked".into(), 6),
            Err(Reject::Fenced)
        );
        let mut fresh = self.reopen().await?;
        let h = &fresh.view.recording.history;
        assert_eq!(h.entries.len(), 5);
        assert!(project(h).is_err());
        let review = fresh.inspect_recovery()?.expect("unanswered");
        assert!(review.open_run.is_none());
        let dispatch_id = review.attempt.expect("attempt").dispatch_id;
        assert_eq!(dispatch_id, h.entries[3].id);
        fresh
            .recover(
                review.pin,
                Decision::AcknowledgeAfterInspection { dispatch_id },
                7,
            )
            .await?;
        let candidate = project(&fresh.view.recording.history).expect("settled");
        assert!(
            matches!(candidate.messages.as_slice(), [ModelMessage::User { text }] if text == "x")
        );
        fresh.release().await?;
        Ok(())
    }
}

#[tokio::test]
async fn buffered_tool_reports_retain_the_only_assignment_and_continuation() -> Test {
    use super::super::abandon_after_ready;
    use crate::core::recording::owned::mailbox::tests::buffered;
    let mut t = trial().await?;
    t.propose(&["echo"])?;
    assert!(matches!(t.m.next().await.take()?, Progress::Proposed));
    assert!(matches!(t.m.next().await.take()?, Progress::Admitted));
    abandon_after_ready(t.m.next()).await?;
    abandon_after_ready(t.m.next()).await?;
    let Progress::Dispatched(d) = buffered(&mut t.m).await? else {
        return Err("assignment".into());
    };
    assert_eq!(d.lease.executor_id, t.echo_id);
    let lease = d.lease.clone();
    t.m.tool_done(
        d.returned(Ok(ToolResult {
            lease,
            output: json!(null),
        })),
        3,
    )?;
    assert!(matches!(t.m.next().await.take()?, Progress::SavingResult));
    abandon_after_ready(t.m.next()).await?;
    assert_eq!(t.propose(&["echo"]), Err(Reject::Busy));
    let Progress::Continue(call) = buffered(&mut t.m).await? else {
        return Err("continuation".into());
    };
    assert_ne!(call, t.call);
    assert!(t.m.working_messages(call).is_some());
    t.m.model_done(t.run, call, answer(), source(), 4)?;
    assert!(matches!(t.m.next().await.take()?, Progress::Frozen));
    assert!(matches!(t.m.next().await.take()?, Progress::Closing));
    t.ended(Disposition::Completed).await?;
    let mut w = t.reopen().await?;
    assert_eq!(w.view.entries.len(), 7);
    assert!(w.inspect_recovery()?.is_none());
    w.release().await?;
    Ok(())
}

#[tokio::test]
async fn a_buffered_assignment_checks_cancellation_and_the_original_route() -> Test {
    use super::super::abandon_after_ready;
    use crate::core::recording::owned::mailbox::tests::buffered;
    for cancel in [true, false] {
        let mut t = trial().await?;
        t.propose(&["echo"])?;
        assert!(matches!(t.m.next().await.take()?, Progress::Proposed));
        assert!(matches!(t.m.next().await.take()?, Progress::Admitted));
        abandon_after_ready(t.m.next()).await?;
        let disposition = if cancel {
            assert_eq!(t.m.cancel_run(t.run, 4)?, Cancellation::Stopping);
            Disposition::Cancelled
        } else {
            t.executor.close();
            Disposition::Failed
        };
        assert!(matches!(buffered(&mut t.m).await?, Progress::Closing));
        t.ended(disposition).await?;
        t.blocked().await?;
    }
    Ok(())
}

#[tokio::test]
async fn cancellation_during_validation_keeps_a_reply_returned_before_disconnect() -> Test {
    let mut t = trial().await?;
    let d = t.dispatch(&["echo", "echo"]).await?;
    let lease = d.lease.clone();
    let reply = d.returned(Ok(ToolResult {
        lease,
        output: json!({"error":"opaque"}),
    }));
    t.executor.close();
    t.m.disconnect(&t.executor);
    t.m.tool_done(reply, 3)?;
    queued(&t.m).await?;
    assert_eq!(t.m.cancel_run(t.run, 4)?, Cancellation::Stopping);
    assert!(t.work.is_cancelled());
    assert!(matches!(t.m.next().await.take()?, Progress::SavingResult));
    assert!(matches!(t.m.next().await.take()?, Progress::Closing));
    t.ended(Disposition::Cancelled).await?;
    let mut fresh = t.reopen().await?;
    let h = &fresh.view.recording.history;
    assert_eq!(
        h.entries.iter().map(|e| e.timestamp_ms).collect::<Vec<_>>(),
        [1, 2, 2, 2, 3, 4]
    );
    assert!(
        matches!(&h.entries[4].data, EntryData::ToolResult { dispatch_id, output }
        if *dispatch_id == h.entries[3].id && *output == json!({ "error":"opaque" }))
    );
    assert!(
        matches!(project(h).expect("settled").messages.as_slice(), [ModelMessage::User { text }] if text == "x")
    );
    assert!(fresh.inspect_recovery()?.is_none());
    fresh.release().await?;
    Ok(())
}

#[tokio::test]
async fn cancel_before_intake_never_waits_for_or_accepts_the_reply() -> Test {
    for late in [true, false] {
        let mut t = trial().await?;
        let d = t.dispatch(&["echo"]).await?;
        let lease = d.lease.clone();
        let reply = d.returned(Ok(ToolResult {
            lease,
            output: json!(1),
        }));
        assert_eq!(t.m.cancel_run(t.run, 4)?, Cancellation::Stopping);
        assert!(t.work.is_cancelled());
        if late {
            t.ended(Disposition::Cancelled).await?;
            assert_eq!(t.m.tool_done(reply, 5), Err(Reject::Fenced));
        } else {
            assert_eq!(t.m.tool_done(reply, 5), Err(Reject::Stale));
            t.ended(Disposition::Cancelled).await?;
        }
        t.blocked().await?;
    }
    Ok(())
}

#[tokio::test]
async fn no_result_for_a_lost_route_stale_lease_or_unrecordable_reply() -> Test {
    enum Fault {
        Disconnected,
        Generation,
        Executor,
        ToolRun,
        TooLarge,
        TooDeep,
        Assignment,
        Rpc,
    }
    use Fault::*;
    for case in [
        Disconnected,
        Generation,
        Executor,
        ToolRun,
        TooLarge,
        TooDeep,
        Assignment,
        Rpc,
    ] {
        for cancel in [false, true] {
            let mut t = trial().await?;
            let mut d = t.dispatch(&["echo"]).await?;
            let mut lease = d.lease.clone();
            let mut output = json!(null);
            match case {
                Disconnected => t.executor.close(),
                Generation => lease.generation += 1,
                Executor => lease.executor_id = ExecutorId::new(),
                ToolRun => lease.tool_run_id = ToolRunId::new(),
                TooLarge => output = json!("x".repeat(255)),
                TooDeep => {
                    for _ in 0..65 {
                        output = serde_json::Value::Array(vec![output]);
                    }
                }
                Assignment => d.lease.generation += 1,
                Rpc => (),
            }
            let result = if matches!(case, Rpc) {
                Err(ProtocolError::new("unavailable", "fixture"))
            } else {
                Ok(ToolResult { lease, output })
            };
            t.m.tool_done(d.returned(result), 3)?;
            queued(&t.m).await?;
            if cancel {
                t.m.cancel_run(t.run, 4)?;
            }
            assert!(matches!(t.m.next().await.take()?, Progress::Closing));
            t.ended(if cancel {
                Disposition::Cancelled
            } else {
                Disposition::Failed
            })
            .await?;
            t.blocked().await?;
        }
    }
    Ok(())
}

#[tokio::test]
async fn a_returned_result_cannot_authorize_the_next_call_after_disconnect() -> Test {
    let mut t = trial().await?;
    let d = t.dispatch(&["echo", "echo"]).await?;
    let lease = d.lease.clone();
    let result = d.returned(Ok(ToolResult {
        lease,
        output: json!(true),
    }));
    t.executor.close();
    t.m.tool_done(result, 3)?;
    assert!(matches!(t.m.next().await.take()?, Progress::SavingResult));
    assert!(matches!(t.m.next().await.take()?, Progress::ToolRecorded));
    assert!(matches!(t.m.next().await.take()?, Progress::Closing));
    t.ended(Disposition::Failed).await?;
    let mut w = t.reopen().await?;
    assert_eq!(w.view.entries.len(), 6);
    assert!(
        matches!(&w.view.recording.history.entries[4].data, EntryData::ToolResult { output, .. } if *output == json!(true))
    );
    assert!(w.inspect_recovery()?.is_none());
    w.release().await?;
    Ok(())
}

#[tokio::test]
async fn cancellation_or_disconnect_between_receipts_cannot_start_another_effect() -> Test {
    for cancel in [false, true] {
        for captured in 1..=3 {
            let mut t = trial().await?;
            t.propose(&["echo"])?;
            if captured >= 2 {
                assert!(matches!(t.m.next().await.take()?, Progress::Proposed));
            }
            if captured >= 3 {
                assert!(matches!(t.m.next().await.take()?, Progress::Admitted));
            }
            queued(&t.m).await?;
            if cancel {
                t.m.cancel_run(t.run, 3)?;
            } else {
                t.executor.close();
                if captured == 1 {
                    assert!(matches!(t.m.next().await.take()?, Progress::Proposed));
                }
                if captured == 2 {
                    assert!(matches!(t.m.next().await.take()?, Progress::Admitted));
                }
            }
            assert!(matches!(t.m.next().await.take()?, Progress::Closing));
            t.ended(if cancel {
                Disposition::Cancelled
            } else {
                Disposition::Failed
            })
            .await?;
            if captured == 3 {
                t.blocked().await?;
            } else {
                let mut w = t.reopen().await?;
                assert_eq!(w.view.entries.len(), captured + 2);
                assert!(w.inspect_recovery()?.is_none());
                w.release().await?;
            }
        }
    }
    Ok(())
}

#[tokio::test]
async fn unbounded_sibling_blocks_admission_before_even_the_first_intent() -> Test {
    let mut t = trial().await?;
    t.propose(&["echo", "unbounded"])?;
    assert!(matches!(t.m.next().await.take()?, Progress::Proposed));
    assert!(matches!(t.m.next().await.take()?, Progress::Closing));
    t.ended(Disposition::Failed).await?;
    let mut w = t.reopen().await?;
    assert_eq!(w.view.entries.len(), 3);
    assert!(
        matches!(&w.view.recording.history.entries[1].data, EntryData::Assistant { tool_calls, .. } if tool_calls.len() == 2)
    );
    w.release().await?;
    Ok(())
}

#[tokio::test]
async fn every_batch_and_reused_call_id_gets_fresh_correlation() -> Test {
    let mut t = trial().await?;
    assert_eq!(
        t.m.model_done(t.run, ModelCallId::new(), answer(), source(), 2),
        Err(Reject::Stale)
    );
    assert_eq!(
        t.m.answer(t.run, "wrong step".into(), None, source(), 2),
        Err(Reject::Stale)
    );
    let mut leases = std::collections::HashSet::new();
    let exact = json!("x".repeat(254));
    let mut calls = std::collections::HashSet::from([t.call]);
    for _ in 0..2 {
        let mut d = t.dispatch(&["echo", "echo"]).await?;
        for i in 0..2 {
            assert_eq!(
                t.m.model_done(t.run, t.call, answer(), source(), 3),
                Err(Reject::Stale)
            );
            let lease = d.lease.clone();
            assert!(leases.insert(lease.tool_run_id));
            let output = if i == 0 {
                exact.clone()
            } else {
                json!({"error":"opaque"})
            };
            t.m.tool_done(d.returned(Ok(ToolResult { lease, output })), 3)?;
            assert!(matches!(t.m.next().await.take()?, Progress::SavingResult));
            if i == 1 {
                break;
            }
            assert!(matches!(t.m.next().await.take()?, Progress::ToolRecorded));
            let Progress::Dispatched(next) = t.m.next().await.take()? else {
                return Err("second call".into());
            };
            d = next;
        }
        let Progress::Continue(next) = t.m.next().await.take()? else {
            return Err("next model".into());
        };
        assert!(calls.insert(next));
        assert!(t.m.working_messages(t.call).is_none());
        let messages = t.m.working_messages(next).ok_or("current context")?;
        assert_eq!(messages.len(), 1 + 3 * (calls.len() - 1));
        assert!(matches!(messages, [.., ModelMessage::Assistant { .. },
            ModelMessage::ToolResult { call_id: first, output: a },
            ModelMessage::ToolResult { call_id: second, output: b }
        ] if first == "0" && *a == exact && second == "1" && *b == json!({"error":"opaque"})));
        assert_eq!(
            t.m.model_done(t.run, t.call, answer(), source(), 3),
            Err(Reject::Stale)
        );
        t.call = next;
    }
    t.m.model_done(t.run, t.call, answer(), source(), 4)?;
    assert!(matches!(t.m.next().await.take()?, Progress::Frozen));
    assert_eq!(t.m.cancel_run(t.run, 5), Err(Reject::TooLate));
    assert!(matches!(t.m.next().await.take()?, Progress::Closing));
    t.ended(Disposition::Completed).await?;
    let mut w = t.reopen().await?;
    let h = &w.view.recording.history;
    let view = project(h).expect("settled");
    assert_eq!((h.entries.len(), view.messages.len()), (15, 8));
    for offset in [1, 7] {
        let e = &h.entries[offset..offset + 6];
        assert!(matches!(&e[0].data, EntryData::Assistant {
            attribution: Some(origin), metadata: Some(meta), text: Some(text), ..
        } if origin.provider == "fixture" && origin.binding == "local" && origin.model == "synthetic"
            && meta.format == "fixture" && meta.value == json!({ "opaque":1 }) && text == "provisional"));
        assert!(
            matches!(&e[1].data, EntryData::Admit { assistant_id, max_output_bytes }
            if *assistant_id == e[0].id && max_output_bytes == &[256, 256])
        );
        for i in [2, 4] {
            assert!(
                matches!(&e[i].data, EntryData::Dispatch { assistant_id, call_index }
                if *assistant_id == e[0].id && *call_index == (i / 2 - 1) as u32)
            );
            assert!(
                matches!(&e[i + 1].data, EntryData::ToolResult { dispatch_id, .. } if *dispatch_id == e[i].id)
            );
        }
    }
    for i in [2, 5] {
        assert!(
            matches!(&view.messages[i], ModelMessage::ToolResult { call_id, output } if call_id == "0" && *output == exact)
        );
        assert!(
            matches!(&view.messages[i + 1], ModelMessage::ToolResult { call_id, output } if call_id == "1" && *output == json!({ "error":"opaque" }))
        );
    }
    w.release().await?;
    Ok(())
}

#[tokio::test]
async fn a_later_disconnect_preserves_one_return_without_revoking_another_executor() -> Test {
    let mut t = trial().await?;
    assert_ne!(t.echo_id, t.large_id);
    let first = t.dispatch(&["echo", "large"]).await?;
    let lease = first.lease.clone();
    let first_run = lease.tool_run_id;
    let returned = first.returned(Ok(ToolResult {
        lease,
        output: json!(1),
    }));
    t.executor.close();
    t.m.disconnect(&t.executor);
    t.m.tool_done(returned, 3)?;
    assert!(matches!(t.m.next().await.take()?, Progress::SavingResult));
    assert!(matches!(t.m.next().await.take()?, Progress::ToolRecorded));
    let Progress::Dispatched(second) = t.m.next().await.take()? else {
        return Err("second Executor".into());
    };
    let lease = second.lease.clone();
    assert_eq!(lease.executor_id, t.large_id);
    assert_eq!(lease.generation, 1);
    assert_ne!(lease.tool_run_id, first_run);
    // A valid result for this registration would overflow the first.
    let output = json!("x".repeat(300));
    let next = second.returned(Ok(ToolResult {
        lease,
        output: output.clone(),
    }));
    t.m.tool_done(next, 4)?;
    assert!(matches!(t.m.next().await.take()?, Progress::SavingResult));
    let Progress::Continue(call) = t.m.next().await.take()? else {
        return Err("confirmed batch".into());
    };
    let working = t.m.working_messages(call).ok_or("context")?.to_vec();
    assert!(matches!(working.as_slice(), [_, _,
        ModelMessage::ToolResult { call_id: a, output: x },
        ModelMessage::ToolResult { call_id: b, output: y }
    ] if a == "0" && *x == json!(1) && b == "1" && y == &output));
    t.m.model_done(t.run, call, answer(), source(), 5)?;
    assert!(matches!(t.m.next().await.take()?, Progress::Frozen));
    assert!(matches!(t.m.next().await.take()?, Progress::Closing));
    t.ended(Disposition::Completed).await?;
    let mut w = t.reopen().await?;
    let h = &w.view.recording.history;
    assert!(
        matches!(&h.entries[2].data, EntryData::Admit { max_output_bytes, .. }
        if max_output_bytes == &[256, 350_000])
    );
    let projection = project(h).expect("settled");
    assert_eq!(projection.messages.len(), working.len() + 1);
    assert!(projection.messages.starts_with(&working));
    w.release().await?;
    Ok(())
}

#[tokio::test]
async fn a_foreign_return_cannot_consume_the_current_assignment() -> Test {
    let mut a = trial().await?;
    let mut b = trial().await?;
    let original = a.dispatch(&["echo"]).await?;
    let current = b.dispatch(&["echo"]).await?;
    let lease = current.lease.clone();
    // Even a matching inner lease cannot transfer an old return slot.
    let reply = original.returned(Ok(ToolResult {
        lease: lease.clone(),
        output: json!(false),
    }));
    assert_eq!(b.m.tool_done(reply, 3), Err(Reject::Stale));
    a.m.cancel_run(a.run, 4)?;
    a.ended(Disposition::Cancelled).await?;
    a.blocked().await?;
    b.m.tool_done(
        current.returned(Ok(ToolResult {
            lease,
            output: json!(true),
        })),
        3,
    )?;
    assert!(matches!(b.m.next().await.take()?, Progress::SavingResult));
    assert!(matches!(b.m.next().await.take()?, Progress::Continue(_)));
    b.m.cancel_run(b.run, 4)?;
    b.ended(Disposition::Cancelled).await?;
    let mut w = b.reopen().await?;
    assert!(
        matches!(&w.view.recording.history.entries[4].data, EntryData::ToolResult { output, .. } if *output == json!(true))
    );
    w.release().await?;
    Ok(())
}

#[tokio::test]
async fn admission_counts_prior_results_against_the_next_continuation_frame() -> Test {
    // Each bound fits alone with the worst credential (~384 KiB). Two
    // full outputs cannot. Keep the second proposed batch identical.
    for full in [false, true] {
        let mut t = trial().await?;
        let d = t.dispatch(&["large"]).await?;
        let lease = d.lease.clone();
        let output = if full {
            json!("x".repeat(349_998))
        } else {
            json!(0)
        };
        t.m.tool_done(d.returned(Ok(ToolResult { lease, output })), 3)?;
        assert!(matches!(t.m.next().await.take()?, Progress::SavingResult));
        let Progress::Continue(next) = t.m.next().await.take()? else {
            return Err("continuation".into());
        };
        t.call = next;
        t.propose(&["large"])?;
        assert!(matches!(t.m.next().await.take()?, Progress::Proposed));
        if full {
            assert!(matches!(t.m.next().await.take()?, Progress::Closing));
            t.ended(Disposition::Failed).await?;
        } else {
            assert!(matches!(t.m.next().await.take()?, Progress::Admitted));
            let Progress::Dispatched(d) = t.m.next().await.take()? else {
                return Err("second dispatch".into());
            };
            let lease = d.lease.clone();
            t.m.tool_done(
                d.returned(Ok(ToolResult {
                    lease,
                    output: json!(0),
                })),
                4,
            )?;
            t.m.cancel_run(t.run, 5)?;
            assert!(matches!(t.m.next().await.take()?, Progress::SavingResult));
            assert!(matches!(t.m.next().await.take()?, Progress::Closing));
            t.ended(Disposition::Cancelled).await?;
        }
        let mut w = t.reopen().await?;
        assert_eq!(w.view.entries.len(), if full { 7 } else { 10 });
        assert!(w.inspect_recovery()?.is_none());
        w.release().await?;
    }
    Ok(())
}

#[tokio::test]
async fn the_last_model_step_can_propose_but_never_dispatch_another_batch() -> Test {
    let mut t = trial().await?;
    let limit = crate::core::MAX_MODEL_STEPS;
    for _ in 1..limit {
        let d = t.dispatch(&["echo"]).await?;
        let lease = d.lease.clone();
        t.m.tool_done(
            d.returned(Ok(ToolResult {
                lease,
                output: json!(0),
            })),
            3,
        )?;
        assert!(matches!(t.m.next().await.take()?, Progress::SavingResult));
        let Progress::Continue(next) = t.m.next().await.take()? else {
            return Err("continuation".into());
        };
        t.call = next;
    }
    t.propose(&["echo"])?;
    assert!(matches!(t.m.next().await.take()?, Progress::Proposed));
    assert!(matches!(t.m.next().await.take()?, Progress::Closing));
    t.ended(Disposition::Failed).await?;
    let mut w = t.reopen().await?;
    assert_eq!(w.view.entries.len(), 3 + 4 * (limit - 1));
    let candidate = project(&w.view.recording.history).expect("settled");
    assert!(matches!(candidate.messages.as_slice(), [ModelMessage::User { text }] if text == "x"));
    w.release().await?;
    Ok(())
}

#[tokio::test]
async fn unresolved_dispatch_holds_a_follow_up_until_discard_not_replay() -> Test {
    let mut t = trial().await?;
    let mut request = MessageSend {
        session_id: t.f.session_id,
        mode: MessageMode::Steer,
        message: "next".into(),
        expected_run_id: None,
    };
    let steer = t.send(request.clone(), config()?)?;
    request.mode = MessageMode::FollowUp;
    let id = t.send(request, config()?)?;
    let _d = t.dispatch(&["echo"]).await?;
    t.m.cancel_run(t.run, 4)?;
    t.ended(Disposition::Cancelled).await?;
    assert!(t.m.pending().any(|p| p.message_id == id && p.held));
    assert!(matches!(t.m.take_writer(), Err(Reject::Busy)));
    t.m.discard(id)?;
    assert!(t.m.pending().any(|p| p.message_id == steer && p.held));
    t.m.discard(steer)?;
    t.blocked().await
}
