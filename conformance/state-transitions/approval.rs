//! Invocation ownership through the real Client dispatcher. The only effect is a marker.
use super::*;
use crate::{GuardedTool, Preparation};
use moly_protocol::{ProtocolError, ToolEffect, ToolLease, ToolRegistration, ToolRunId};

const BASE: Snapshot<'static> = Snapshot {
    path: TARGET,
    version: 1,
    bytes: ORIGINAL.as_bytes(),
};

#[derive(Debug, PartialEq, Eq)]
enum Trace {
    Prepared(ToolRunId),
    Recorded {
        caller: ToolRunId,
        origin: ToolRunId,
    },
    Discarded(ToolRunId),
}

struct Tagged {
    origin: ToolRunId,
    value: Option<Prepared<'static>>,
    log: mpsc::UnboundedSender<Trace>,
}

impl Drop for Tagged {
    fn drop(&mut self) {
        if self.value.is_some() {
            let _ = self.log.send(Trace::Discarded(self.origin));
        }
    }
}

fn instrumented(
    current: Snapshot<'static>,
    log: mpsc::UnboundedSender<Trace>,
    lose_reply: bool,
) -> GuardedTool {
    GuardedTool::prepared(
        ToolRegistration {
            definition: preview_definition(),
            effect: ToolEffect::Mutation,
            max_output_bytes: MAX_OUTPUT as u64,
        },
        move |call| {
            let log = log.clone();
            async move {
                let value = prepare(BASE, call.arguments)
                    .map_err(|_| ProtocolError::new("invalid_params", "Cannot prepare"))?;
                let origin = call.lease.tool_run_id;
                log.send(Trace::Prepared(origin)).expect("recorder");
                Ok(Tagged {
                    origin,
                    value: Some(value),
                    log,
                })
            }
        },
        |tag| tag.value.as_ref().expect("not consumed").output.clone(),
        move |mut tag, lease: ToolLease| async move {
            let output = tag
                .value
                .take()
                .expect("consume once")
                .checked_preview(current);
            if output.get("error").is_some() {
                return Ok(output);
            }
            assert!(output["after"] == "ééé 🌳\n");
            tag.log
                .send(Trace::Recorded {
                    caller: lease.tool_run_id,
                    origin: tag.origin,
                })
                .expect("recorder");
            if lose_reply {
                std::future::pending::<()>().await;
            }
            Ok(json!("recorded"))
        },
    )
}

fn arguments() -> Value {
    batch(&[("🌱", "🌳")])
}

#[tokio::test]
async fn rejected_edit_skips_review_and_can_be_corrected_only_within_bound() -> TestResult {
    bounded(async {
        let mut fixture = Fixture::new().await?;
        let (client, mut events) = fixture.client().await?;
        fixture.configure(&client).await?;
        let rejection = failure("invalid_params", "Expected a nonempty batch of exact edits");
        let exact = rejection.to_string().len() as u64;
        for max_output_bytes in [exact, exact - 1] {
            let session = client.create_session().await?;
            client.subscribe(session, 0).await?;
            let (log, mut trace) = mpsc::unbounded_channel();
            let preview = log.clone();
            let execute = log.clone();
            let tool = GuardedTool::try_prepared(
                ToolRegistration {
                    definition: preview_definition(),
                    effect: ToolEffect::Mutation,
                    max_output_bytes,
                },
                |call| async move {
                    Ok(prepare(BASE, call.arguments)
                        .map_or_else(Preparation::Rejected, Preparation::Ready))
                },
                move |edit| {
                    preview.send("preview").expect("recorder");
                    edit.output.clone()
                },
                move |edit, _| {
                    execute.send("execute").expect("recorder");
                    assert!(edit.checked_preview(BASE)["after"] == "ééé 🌳\n");
                    std::future::ready(Ok(json!("recorded")))
                },
            );
            client.register_guarded_tools_with_approval(session, vec![tool], move |_, preview| {
                log.send("approve").expect("recorder");
                assert!(preview == Some(super::preview(BASE.version, BASE.bytes, arguments())));
                std::future::ready(Ok(ToolApproval::Allow))
            }).await?;
            let run = client.start_run(session, "edit".into()).await?;
            fixture.next_request().await?.respond(tool_batch_response(&[
                ("invalid", TOOL, batch(&[("", "🌳")])),
            ])).await?;
            if max_output_bytes < exact {
                let ended = tokio::select! {
                    events = until_terminal(&mut events, run) => events?,
                    _ = fixture.next_request() => return Err("oversized rejection resumed inference".into()),
                };
                assert!(matches!(ended.last().map(|e| &e.kind),
                    Some(EventKind::RunFailed { error, .. }) if error.code == "result_contract"));
                assert!(!ended.iter().any(|e| matches!(e.kind, EventKind::ToolCompleted { .. })));
                assert!(trace.is_empty());
                continue;
            }
            let next = fixture.next_request().await?;
            assert_tool_output(&next.body["messages"][2], "invalid", rejection.clone())?;
            assert!(trace.is_empty());
            next.respond(tool_batch_response(&[("corrected", TOOL, arguments())])).await?;
            let next = fixture.next_request().await?;
            assert_tool_output(&next.body["messages"][4], "corrected", json!("recorded"))?;
            assert_eq!(trace.try_recv()?, "preview");
            assert_eq!(trace.try_recv()?, "approve");
            assert_eq!(trace.try_recv()?, "execute");
            assert!(trace.is_empty());
            next.respond(final_response("done")).await?;
            let ended = until_terminal(&mut events, run).await?;
            assert_tool_leases(&ended, 2);
            assert!(matches!(ended.last().map(|e| &e.kind), Some(EventKind::RunCompleted { .. })));
        }
        fixture.stop().await
    }).await
}

#[tokio::test]
async fn identical_preparations_keep_their_origin_across_cancellation() -> TestResult {
    bounded(async {
        let mut fixture = Fixture::new().await?;
        let (client, mut events) = fixture.client().await?;
        fixture.configure(&client).await?;
        for allow_first in [false, true] {
            let session = client.create_session().await?;
            client.subscribe(session, 0).await?;
            let (log, mut trace) = mpsc::unbounded_channel();
            let (ask, mut reviews) = mpsc::unbounded_channel();
            let executor = client.register_guarded_tools_with_approval(
                session, vec![instrumented(BASE, log, false)], move |request, preview| {
                    let (tx, rx) = oneshot::channel();
                    ask.send((request, preview, tx)).expect("reviewer");
                    async move { Ok(rx.await.expect("decision")) }
                },
            ).await?;

            // Both prompts must be outstanding before either decision. A canceled
            // run loses its reply, not necessarily its already dispatched callback.
            let mut start = async |label: &str| -> Result<_, TestError> {
                let run = client.start_run(session, label.into()).await?;
                fixture.next_request().await?.respond(tool_response(TOOL, arguments())).await?;
                let (call, preview, reply) = reviews.recv().await.ok_or("missing review")?;
                assert_eq!(call.session_id, session);
                assert_eq!(call.name, TOOL);
                assert_eq!(call.lease.executor_id, executor);
                assert!(call.arguments == arguments());
                assert!(preview == Some(super::preview(BASE.version, BASE.bytes, arguments())));
                let id = call.lease.tool_run_id;
                assert_eq!(trace.try_recv()?, Trace::Prepared(id));
                Ok((run, id, reply))
            };
            let (old, a, decide_a) = start("first").await?;
            client.cancel_run(session, old).await?;
            let ended = until_terminal(&mut events, old).await?;
            assert!(matches!(ended.last().map(|e| &e.kind), Some(EventKind::RunCancelled { .. })));
            assert!(ended.iter().any(|e| matches!(&e.kind, EventKind::ToolStarted { lease, .. } if lease.tool_run_id == a)));
            let (new, b, decide_b) = start("second").await?;
            assert_ne!(a, b);
            assert!(trace.is_empty());
            let (allow, deny, winner, loser) = if allow_first {
                (decide_a, decide_b, a, b)
            } else {
                (decide_b, decide_a, b, a)
            };
            allow.send(ToolApproval::Allow).map_err(|_| "allow dropped")?;
            assert_eq!(trace.recv().await, Some(Trace::Recorded { caller: winner, origin: winner }));
            deny.send(ToolApproval::Deny).map_err(|_| "denial dropped")?;
            assert_eq!(trace.recv().await, Some(Trace::Discarded(loser)));

            let next = fixture.next_request().await?;
            let messages = next.body["messages"].as_array().ok_or("messages")?;
            assert_eq!(messages.len(), 4);
            let expected = if allow_first {
                failure("tool_permission_denied", "Tool execution denied")
            } else {
                json!("recorded")
            };
            assert_tool_output(&messages[3], "call-1", expected)?;
            next.respond(final_response("done")).await?;
            let ended = until_terminal(&mut events, new).await?;
            assert_tool_leases(&ended, 1);
            assert!(ended.iter().any(|e| matches!(&e.kind, EventKind::ToolCompleted { lease, .. } if lease.tool_run_id == b)));
            assert!(matches!(ended.last().map(|e| &e.kind), Some(EventKind::RunCompleted { .. })));
            assert!(trace.is_empty() && reviews.is_empty());
        }
        fixture.stop().await
    }).await
}

#[tokio::test]
async fn the_executor_checks_the_prepared_snapshot_even_without_a_prompt() -> TestResult {
    bounded(async {
        let mut fixture = Fixture::new().await?;
        let (client, mut events) = fixture.client().await?;
        fixture.configure(&client).await?;
        for current in [
            BASE,
            Snapshot {
                path: "other.txt",
                ..BASE
            },
            Snapshot { version: 2, ..BASE },
            Snapshot {
                bytes: CHANGED.as_bytes(),
                ..BASE
            },
        ] {
            for prompt in [false, true] {
                let session = client.create_session().await?;
                client.subscribe(session, 0).await?;
                let (log, mut trace) = mpsc::unbounded_channel();
                let tool = instrumented(current, log, false);
                let (review, mut reviews) = mpsc::unbounded_channel();
                if prompt {
                    client
                        .register_guarded_tools_with_approval(
                            session,
                            vec![tool],
                            move |mut call, preview| {
                                // These local copies cannot replace the operation or its lease.
                                review.send(call.lease.tool_run_id).expect("reviewer");
                                call.lease.tool_run_id = ToolRunId::new();
                                call.arguments = Value::Null;
                                let mut preview = preview.expect("prepared");
                                preview["after"] = json!("substitute");
                                std::future::ready(Ok(ToolApproval::Allow))
                            },
                        )
                        .await?;
                } else {
                    client.register_guarded_tools(session, vec![tool]).await?;
                }
                let run = client.start_run(session, "check".into()).await?;
                fixture
                    .next_request()
                    .await?
                    .respond(tool_response(TOOL, arguments()))
                    .await?;
                let next = fixture.next_request().await?;
                let Trace::Prepared(id) = trace.try_recv()? else {
                    return Err("missing preparation".into());
                };
                if prompt {
                    assert_eq!(reviews.try_recv()?, id);
                }
                let expected = if current == BASE {
                    assert_eq!(
                        trace.try_recv()?,
                        Trace::Recorded {
                            caller: id,
                            origin: id
                        }
                    );
                    json!("recorded")
                } else {
                    failure("stale_snapshot", "Target, version or contents differ")
                };
                assert_tool_output(&next.body["messages"][2], "call-1", expected)?;
                next.respond(final_response("done")).await?;
                let ended = until_terminal(&mut events, run).await?;
                assert_tool_leases(&ended, 1);
                assert!(matches!(
                    ended.last().map(|e| &e.kind),
                    Some(EventKind::RunCompleted { .. })
                ));
                assert!(trace.is_empty() && reviews.is_empty());
            }
        }
        fixture.stop().await
    })
    .await
}

#[tokio::test]
async fn faults_and_a_lost_prepared_reply_do_not_trigger_retries() -> TestResult {
    bounded(async {
        let mut fixture = Fixture::new().await?;
        let (observer, mut events) = fixture.client().await?;
        fixture.configure(&observer).await?;
        enum Fault { Prepare, Hook, Reply }
        for fault in [Fault::Prepare, Fault::Hook, Fault::Reply] {
            let (executor, _events) = fixture.client().await?;
            let session = observer.create_session().await?;
            observer.subscribe(session, 0).await?;
            let (log, mut trace) = mpsc::unbounded_channel();
            let lose_reply = matches!(fault, Fault::Reply);
            let (review, mut reviews) = mpsc::unbounded_channel();
            executor.register_guarded_tools_with_approval(
                session, vec![instrumented(BASE, log, lose_reply)], move |call, _| {
                    review.send(call.lease.tool_run_id).expect("reviewer");
                    std::future::ready(if lose_reply {
                        Ok(ToolApproval::Allow)
                    } else {
                        Err(ProtocolError::new("unavailable", "Review failed"))
                    })
                },
            ).await?;
            let run = observer.start_run(session, "fault".into()).await?;
            let args = if matches!(fault, Fault::Prepare) { json!({}) } else { arguments() };
            fixture.next_request().await?.respond(tool_response(TOOL, args)).await?;
            if lose_reply {
                let id = reviews.recv().await.ok_or("missing review")?;
                assert_eq!(trace.recv().await, Some(Trace::Prepared(id)));
                assert_eq!(trace.recv().await, Some(Trace::Recorded { caller: id, origin: id }));
                executor.close();
            }
            let ended = until_terminal(&mut events, run).await?;
            assert!(matches!(ended.last().map(|e| &e.kind), Some(EventKind::RunFailed { error, .. }) if error.code == "executor_lost"));
            assert_eq!(ended.iter().filter(|e| matches!(e.kind, EventKind::ToolStarted { .. })).count(), 1);
            assert!(!ended.iter().any(|e| matches!(e.kind, EventKind::ToolCompleted { .. })));
            if matches!(fault, Fault::Hook) {
                let id = reviews.try_recv()?;
                assert_eq!(trace.try_recv()?, Trace::Prepared(id));
                assert_eq!(trace.try_recv()?, Trace::Discarded(id));
            }
            assert!(fixture.requests.is_empty() && trace.is_empty() && reviews.is_empty());
        }
        fixture.stop().await
    }).await
}
