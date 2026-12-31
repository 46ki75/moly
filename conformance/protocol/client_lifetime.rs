//! Connection lifetime and concurrent tool registration over a duplex stream.
use crate::transport::{Inbox, Incoming, Peer, read_frame};
use crate::{Client, GuardedTool, Tool, ToolApproval};
use moly_protocol::{
    ExecutorId, SERVER_VERSION, ServerId, SessionId, ToolDefinition, ToolEffect, ToolRegistration,
};
use serde_json::{Value, json};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use std::task::{Context, Wake, Waker};
use tokio::io::{AsyncReadExt, BufReader};

#[path = "file.rs"]
mod file;
#[path = "memory.rs"]
mod memory;
#[path = "prepared.rs"]
mod prepared;
#[path = "saved_client.rs"]
mod saved_client;

type TestError = Box<dyn std::error::Error + Send + Sync>;

async fn request_id(inbox: &mut Inbox) -> Result<u64, TestError> {
    match inbox.recv().await {
        Some(Incoming::Request { id, .. }) => Ok(id),
        _ => Err("expected request".into()),
    }
}

async fn connected() -> Result<(Client, crate::Events, Peer, Inbox), TestError> {
    let (client_stream, server_stream) = tokio::io::duplex(8192);
    connected_over(client_stream, server_stream).await
}

async fn connected_over(
    client_stream: impl tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
    server_stream: tokio::io::DuplexStream,
) -> Result<(Client, crate::Events, Peer, Inbox), TestError> {
    let (peer, mut inbox) = Peer::spawn(server_stream);
    let connecting = tokio::spawn(Client::from_stream(client_stream));
    peer.respond(
        request_id(&mut inbox).await?,
        Ok(json!({"server_id":ServerId::new(),"role":"server","protocol_version":SERVER_VERSION})),
    )
    .await?;
    let (client, events) = connecting.await??;
    Ok((client, events, peer, inbox))
}

#[tokio::test]
async fn malformed_message_event_fails_closed() -> Result<(), TestError> {
    use moly_protocol::{MessageId, RunId};
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        for state in ["queued", "held", "canceled"] {
            let (_client, mut events, peer, _inbox) = connected().await?;
            peer.event(
                "message.event",
                json!({
                    "session_id":SessionId::new(),"message_id":MessageId::new(),
                    "revision":1,"state":state,"run_id":RunId::new()
                }),
            )
            .await?;
            assert!(
                events.recv_update().await.is_none(),
                "accepted spurious run ID"
            );
        }
        Ok::<_, TestError>(())
    })
    .await?
}

#[tokio::test]
async fn malformed_message_acknowledgments_are_not_acceptance() -> Result<(), TestError> {
    use moly_protocol::{MessageId, MessageMode, MessageSend, RunId};
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        let session = SessionId::new();
        let run = RunId::new();
        for (target, extra) in [
            (None, json!({"state":"held"})),
            (None, json!({"state":"canceled"})),
            (None, json!({"state":"queued","run_id":run})),
            (
                None,
                json!({"state":"queued","session_id":SessionId::new()}),
            ),
            (None, json!({"state":"queued","revision":0})),
            (
                Some(run),
                json!({"state":"delivered","run_id":RunId::new()}),
            ),
        ] {
            let (client, _events, peer, mut inbox) = connected().await?;
            let request = MessageSend {
                session_id: session,
                mode: MessageMode::Steer,
                message: "test".into(),
                expected_run_id: target,
            };
            let mut response =
                json!({"session_id":session,"message_id":MessageId::new(),"revision":1});
            response
                .as_object_mut()
                .ok_or("object")?
                .extend(extra.as_object().ok_or("extra fields")?.clone());
            let serve = async {
                peer.respond(request_id(&mut inbox).await?, Ok(response))
                    .await?;
                Ok::<_, TestError>(())
            };
            let (sent, served) = tokio::join!(client.send_message(request), serve);
            served?;
            assert!(sent.is_err(), "invalid acknowledgment accepted");
        }
        Ok::<_, TestError>(())
    })
    .await?
}

#[tokio::test]
async fn reconciliation_rejects_foreign_or_incomplete_receipt_suffixes() -> Result<(), TestError> {
    let session = SessionId::new();
    let receipt = |session_id, revision| {
        json!({
            "session_id":session_id,"revision":revision,
            "state":"canceled","message_id":moly_protocol::MessageId::new()
        })
    };
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        for recent in [
            vec![receipt(SessionId::new(), 1), receipt(session, 2)],
            vec![receipt(session, 1), receipt(session, 1)],
            vec![receipt(session, 1), receipt(session, 3)],
            vec![receipt(session, 2)],
            vec![],
        ] {
            let (client, _events, peer, mut inbox) = connected().await?;
            let serve = async {
                let response =
                    json!({"active_run_id":null,"revision":2,"pending":[],"recent":recent});
                peer.respond(request_id(&mut inbox).await?, Ok(response))
                    .await?;
                Ok::<_, TestError>(())
            };
            let (snapshot, served) = tokio::join!(client.list_pending(session), serve);
            served?;
            assert!(snapshot.is_err(), "accepted foreign or incomplete suffix");
        }
        Ok::<_, TestError>(())
    })
    .await?
}

fn probe(label: &'static str) -> Tool {
    counted_probe(label, Arc::default())
}

fn counted_probe(label: &'static str, entries: Arc<AtomicUsize>) -> Tool {
    Tool::new(
        ToolDefinition {
            name: "probe".into(),
            description: "probe".into(),
            input_schema: json!({}),
        },
        move |_| {
            entries.fetch_add(1, Ordering::SeqCst);
            async move { Ok(json!(label)) }
        },
    )
}

fn guarded_probe(entries: Arc<AtomicUsize>) -> GuardedTool {
    GuardedTool::new(
        ToolRegistration {
            definition: ToolDefinition {
                name: "probe".into(),
                description: "guarded probe".into(),
                input_schema: json!({"type":"object"}),
            },
            effect: ToolEffect::Mutation,
            max_output_bytes: 64,
        },
        move |_| {
            entries.fetch_add(1, Ordering::SeqCst);
            async { Ok(json!("guarded")) }
        },
    )
}

fn call(session: SessionId, executor: ExecutorId) -> Value {
    json!({"session_id":session, "name":"probe", "arguments":{},
        "lease":{"tool_run_id":moly_protocol::ToolRunId::new(),
                 "executor_id":executor,"generation":1}})
}

async fn dispatch(
    client: &Client,
    session: SessionId,
    executor: ExecutorId,
) -> Result<Value, moly_protocol::ProtocolError> {
    super::execute(
        &client.0.peer,
        &client.0.tools,
        "tool.execute",
        call(session, executor),
    )
    .await
}

async fn register(
    client: &Client,
    peer: &Peer,
    inbox: &mut Inbox,
    session: SessionId,
    label: &'static str,
) -> Result<ExecutorId, TestError> {
    let id = ExecutorId::new();
    let accept = async {
        peer.respond(request_id(inbox).await?, Ok(json!({"executor_id":id})))
            .await?;
        Ok::<_, TestError>(())
    };
    let (registered, result) =
        tokio::join!(client.register_tools(session, vec![probe(label)]), accept);
    result?;
    assert_eq!(registered?, id);
    Ok(id)
}

#[derive(Default)]
struct WakeFlag(std::sync::atomic::AtomicBool);
impl Wake for WakeFlag {
    fn wake(self: Arc<Self>) {
        self.0.store(true, Ordering::SeqCst);
    }
}

fn poll_waiting(call: std::pin::Pin<&mut impl Future>) -> Arc<WakeFlag> {
    let flag = Arc::<WakeFlag>::default();
    let waker = Waker::from(flag.clone());
    assert!(call.poll(&mut Context::from_waker(&waker)).is_pending());
    assert!(!flag.0.load(Ordering::SeqCst));
    flag
}

#[tokio::test]
async fn reverse_calls_use_only_confirmed_registrations() -> Result<(), TestError> {
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        let (client, _events, peer, mut inbox) = connected().await?;
        let session = SessionId::new();
        let other = SessionId::new();
        let old = register(&client, &peer, &mut inbox, session, "original").await?;
        let independent = register(&client, &peer, &mut inbox, other, "unrelated").await?;

        let entries = Arc::<AtomicUsize>::default();
        for approved in [false, true] {
            let replacement = counted_probe("replacement", entries.clone());
            let registering = client.clone();
            let pending = tokio::spawn(async move {
                registering.register_tools(session, vec![replacement]).await
            });
            let id = request_id(&mut inbox).await?;
            let executor = if approved { ExecutorId::new() } else { old };
            // Poll the actual dispatcher to its wait point. Observing another
            // RPC complete would not prove this assignment had been polled.
            let reverse = dispatch(&client, session, executor);
            tokio::pin!(reverse);
            let wake = poll_waiting(reverse.as_mut());
            let stale = dispatch(&client, session, old);
            tokio::pin!(stale);
            let stale_wake = poll_waiting(stale.as_mut());
            assert_eq!(entries.load(Ordering::SeqCst), 0);
            assert_eq!(
                peer.request("tool.execute", call(other, independent))
                    .await?["output"],
                "unrelated"
            );
            if approved {
                peer.respond(id, Ok(json!({"executor_id":executor})))
                    .await?;
                assert_eq!(pending.await??, executor);
            } else {
                peer.respond(
                    id,
                    Err(moly_protocol::ProtocolError::new("run_busy", "active")),
                )
                .await?;
                assert!(
                    matches!(pending.await?, Err(crate::Error::Remote(e)) if e.code == "run_busy")
                );
            }
            assert!(wake.0.load(Ordering::SeqCst));
            assert!(stale_wake.0.load(Ordering::SeqCst));
            if approved {
                assert!(matches!(stale.await, Err(e) if e.code == "stale_lease"));
            } else {
                assert_eq!(stale.await?["output"], "original");
            }
            let expected = if approved { "replacement" } else { "original" };
            assert_eq!(reverse.await?["output"], expected);
            assert_eq!(entries.load(Ordering::SeqCst), usize::from(approved));
            assert_eq!(
                peer.request("tool.execute", call(session, executor))
                    .await?["output"],
                expected
            );
        }
        // An old assignment must never run a different callback with the same name.
        let stale = peer.request("tool.execute", call(session, old)).await;
        assert!(
            matches!(stale, Err(crate::transport::Error::Remote(e)) if e.code == "stale_lease")
        );
        assert_eq!(entries.load(Ordering::SeqCst), 2);
        client.close();
        Ok::<_, TestError>(())
    })
    .await?
}

#[tokio::test]
async fn approval_cannot_authorize_a_retired_registration() -> Result<(), TestError> {
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        enum Change {
            Close,
            Ordinary,
            Guarded,
        }
        for change in [Change::Close, Change::Ordinary, Change::Guarded] {
            let (client, _events, peer, mut inbox) = connected().await?;
            let session = SessionId::new();
            let executor = ExecutorId::new();
            let entries = Arc::<AtomicUsize>::default();
            let tool = counted_probe("original", entries.clone());
            let (approve, mut pending) = tokio::sync::mpsc::unbounded_channel();
            let registration =
                client.register_tools_with_approval(session, vec![tool], move |_| {
                    let (tx, rx) = tokio::sync::oneshot::channel();
                    approve.send(tx).expect("reviewer open");
                    async move { Ok(rx.await.expect("decision sent")) }
                });
            let accept = async |inbox: &mut Inbox| -> Result<(), TestError> {
                peer.respond(
                    request_id(inbox).await?,
                    Ok(json!({"executor_id":executor})),
                )
                .await?;
                Ok(())
            };
            let (registered, response) = tokio::join!(registration, accept(&mut inbox));
            response?;
            assert_eq!(registered?, executor);
            let stale = dispatch(&client, session, ExecutorId::new()).await;
            assert!(matches!(stale, Err(e) if e.code == "stale_lease"));
            assert!(pending.try_recv().is_err());

            let execution = dispatch(&client, session, executor);
            tokio::pin!(execution);
            poll_waiting(execution.as_mut());
            let decision = pending.try_recv()?;
            match change {
                Change::Close => client.0.peer.close(),
                Change::Ordinary => {
                    let new = register(&client, &peer, &mut inbox, session, "ordinary").await?;
                    assert_eq!(dispatch(&client, session, new).await?["output"], "ordinary");
                }
                Change::Guarded => {
                    // Approval arrives during replacement. It must wait for the
                    // acknowledgment and must not move to the guarded callback.
                    let tool = guarded_probe(entries.clone());
                    let replacement = client.register_guarded_tools(session, vec![tool]);
                    tokio::pin!(replacement);
                    poll_waiting(replacement.as_mut());
                    let id = request_id(&mut inbox).await?;
                    decision
                        .send(ToolApproval::Allow)
                        .map_err(|_| "approval dropped")?;
                    let wake = poll_waiting(execution.as_mut());
                    let new = ExecutorId::new();
                    peer.respond(id, Ok(json!({"executor_id":new,"guarded":true})))
                        .await?;
                    assert_eq!(replacement.await?, new);
                    assert!(wake.0.load(Ordering::SeqCst));
                    assert!(matches!(execution.await, Err(e) if e.code == "stale_lease"));
                    assert_eq!(entries.load(Ordering::SeqCst), 0);
                    assert_eq!(dispatch(&client, session, new).await?["output"], "guarded");
                    assert!(pending.try_recv().is_err());
                    continue;
                }
            }
            decision
                .send(ToolApproval::Allow)
                .map_err(|_| "approval dropped")?;
            assert!(execution.await.is_err());
            assert_eq!(entries.load(Ordering::SeqCst), 0);
            if matches!(change, Change::Ordinary) {
                // A retired ID is rejected even after an intervening registration.
                let replacement = counted_probe("replacement", entries.clone());
                let (registered, response) = tokio::join!(
                    client.register_tools(session, vec![replacement]),
                    accept(&mut inbox)
                );
                response?;
                assert!(matches!(
                    registered,
                    Err(crate::Error::Frame("reused executor id"))
                ));
                client.closed().await;
                assert_eq!(entries.load(Ordering::SeqCst), 0);
            }
        }
        Ok::<_, TestError>(())
    })
    .await?
}

#[tokio::test]
async fn close_between_ack_and_dispatch_revokes_waiting_callback() -> Result<(), TestError> {
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        for explicit in [true, false] {
            let (client, _events, peer, mut inbox) = connected().await?;
            let session = SessionId::new();
            let entries = Arc::<AtomicUsize>::default();
            let tool = counted_probe("never started", entries.clone());
            let registering = client.clone();
            let pending =
                tokio::spawn(async move { registering.register_tools(session, vec![tool]).await });
            let id = request_id(&mut inbox).await?;
            let executor = ExecutorId::new();
            let reverse = dispatch(&client, session, executor);
            tokio::pin!(reverse);
            let wake = poll_waiting(reverse.as_mut());
            peer.respond(id, Ok(json!({"executor_id":executor})))
                .await?;
            pending.await??;
            assert!(wake.0.load(Ordering::SeqCst));
            if explicit {
                client.close();
            } else {
                // Simulate reader teardown before the dispatcher gets its next poll.
                client.0.peer.close();
            }
            assert!(reverse.await.is_err());
            assert_eq!(entries.load(Ordering::SeqCst), 0);
        }
        Ok::<_, TestError>(())
    })
    .await?
}

#[tokio::test]
async fn disconnect_releases_confirmed_callbacks() -> Result<(), TestError> {
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        let (client, mut events, peer, mut inbox) = connected().await?;
        let entries = Arc::<AtomicUsize>::default();
        let tool = counted_probe("unused", entries.clone());
        let accept = async {
            peer.respond(
                request_id(&mut inbox).await?,
                Ok(json!({"executor_id":ExecutorId::new()})),
            )
            .await?;
            Ok::<_, TestError>(())
        };
        let (registration, response) =
            tokio::join!(client.register_tools(SessionId::new(), vec![tool]), accept);
        response?;
        registration?;
        peer.close();
        assert!(events.recv().await.is_none());
        assert_eq!(
            Arc::strong_count(&entries),
            1,
            "closed dispatcher retained callbacks"
        );
        Ok::<_, TestError>(())
    })
    .await?
}

#[tokio::test]
async fn ambiguous_registration_acknowledgment_closes_uncertain_connection() -> Result<(), TestError>
{
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        for case in 0..4 {
            let (client, mut events, peer, mut inbox) = connected().await?;
            let session = SessionId::new();
            let previous = register(&client, &peer, &mut inbox, session, "original").await?;
            if case == 3 {
                // Older Servers also returned the connection ID for an empty set.
                let unregister = async {
                    peer.respond(
                        request_id(&mut inbox).await?,
                        Ok(json!({"executor_id":previous})),
                    )
                    .await?;
                    Ok::<_, TestError>(())
                };
                let (removed, response) =
                    tokio::join!(client.register_tools(session, vec![]), unregister);
                response?;
                removed?;
            }
            let bad = match case {
                0 | 3 => json!({"executor_id":previous}),
                1 => Value::Null,
                _ => json!([ExecutorId::new()]),
            };
            let reject = async {
                peer.respond(request_id(&mut inbox).await?, Ok(bad)).await?;
                Ok::<_, TestError>(())
            };
            let (registration, response) = tokio::join!(
                client.register_tools(session, vec![probe("replacement")]),
                reject
            );
            response?;
            assert!(registration.is_err(), "ambiguous registration was accepted");
            client.closed().await;
            assert!(events.recv().await.is_none());
            assert!(inbox.recv().await.is_none());
        }
        Ok::<_, TestError>(())
    })
    .await?
}

#[tokio::test]
async fn guarded_registration_waits_for_confirmation_and_never_falls_back() -> Result<(), TestError>
{
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        let (client, _events, peer, mut inbox) = connected().await?;
        let session = SessionId::new();
        let old = register(&client, &peer, &mut inbox, session, "original").await?;
        let entries = Arc::<AtomicUsize>::default();
        for supported in [false, true] {
            let registering = client.clone();
            let tool = guarded_probe(entries.clone());
            let pending = tokio::spawn(async move {
                registering.register_guarded_tools(session, vec![tool]).await
            });
            let Some(Incoming::Request { id, method, params }) = inbox.recv().await else {
                return Err("expected guarded registration".into());
            };
            assert_eq!(method, "tools.register_guarded");
            assert_eq!(params, json!({"session_id":session,"tools":[{
                "definition":{"name":"probe","description":"guarded probe","input_schema":{"type":"object"}},
                "effect":"mutation","max_output_bytes":64
            }]}));
            let fresh = ExecutorId::new();
            let previous = dispatch(&client, session, old);
            let proposed = dispatch(&client, session, fresh);
            tokio::pin!(previous, proposed);
            let previous_wake = poll_waiting(previous.as_mut());
            let proposed_wake = poll_waiting(proposed.as_mut());
            assert_eq!(entries.load(Ordering::SeqCst), 0);
            // An ordinary replacement on another clone must queue behind this one.
            let queued = client.register_tools(session, vec![]);
            tokio::pin!(queued);
            let queued_wake = poll_waiting(queued.as_mut());
            if supported {
                peer.respond(id, Ok(json!({"guarded":true,"executor_id":fresh}))).await?;
                assert_eq!(pending.await??, fresh);
                assert!(matches!(previous.await, Err(e) if e.code == "stale_lease"));
                assert_eq!(proposed.await?["output"], "guarded");
                assert_eq!(entries.load(Ordering::SeqCst), 1);
                let request = call(session, fresh);
                let result = peer.request("tool.execute", request.clone()).await?;
                assert_eq!(result, json!({"lease":request["lease"],"output":"guarded"}));
            } else {
                peer.respond(id, Err(moly_protocol::ProtocolError::new("unknown_method", "unsupported"))).await?;
                assert!(matches!(pending.await?, Err(crate::Error::Remote(e)) if e.code == "unknown_method"));
                assert_eq!(previous.await?["output"], "original");
                assert!(matches!(proposed.await, Err(e) if e.code == "stale_lease"));
                assert_eq!(entries.load(Ordering::SeqCst), 0);
            }
            for flag in [previous_wake, proposed_wake, queued_wake] {
                assert!(flag.0.load(Ordering::SeqCst));
            }
        }
        client.close();
        Ok::<_, TestError>(())
    })
    .await?
}

#[tokio::test]
async fn duplicate_guarded_ack_fields_close_without_publishing() -> Result<(), TestError> {
    use tokio::io::AsyncWriteExt;
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        for duplicate in [r#""guarded":false,"gu\u0061rded":true"#, r#""executor_id":null,"guarded":true"#] {
            let (client, server) = tokio::io::duplex(4096);
            let mut wire = BufReader::new(server);
            let entries = Arc::<AtomicUsize>::default();
            let executor = ExecutorId::new();
            let session = SessionId::new();
            let serve = async {
                let Some(moly_protocol::Message {body: moly_protocol::Body::Request {id,..},..}) = read_frame(&mut wire).await? else {
                    return Err("missing handshake".into());
                };
                let init = json!({"version":1,"type":"response","id":id,"result":{
                    "server_id":ServerId::new(),"role":"server","protocol_version":SERVER_VERSION}});
                wire.get_mut().write_all(format!("{init}\n").as_bytes()).await?;
                let Some(moly_protocol::Message {body: moly_protocol::Body::Request {id,..},..}) = read_frame(&mut wire).await? else {
                    return Err("missing registration".into());
                };
                let ack = format!(r#"{{"version":1,"type":"response","id":{id},"result":{{{duplicate},"executor_id":"{executor}"}}}}"#);
                wire.get_mut().write_all(format!("{ack}\n").as_bytes()).await?;
                Ok::<_, TestError>(())
            };
            let register = async {
                let (client, _events) = Client::from_stream(client).await?;
                let result = client.register_guarded_tools(session,vec![guarded_probe(entries.clone())]).await;
                assert!(result.is_err(), "accepted ambiguous acknowledgment");
                client.closed().await;
                assert!(dispatch(&client,session,executor).await.is_err());
                assert_eq!(entries.load(Ordering::SeqCst),0);
                Ok::<_, TestError>(())
            };
            tokio::try_join!(serve,register)?;
        }
        Ok::<_,TestError>(())
    }).await?
}

#[tokio::test]
async fn raw_registration_cannot_leave_a_guarded_callback_behind() -> Result<(), TestError> {
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        for method in ["tools.register", "tools.register_guarded"] {
            let (client, _events, peer, mut inbox) = connected().await?;
            let session = SessionId::new();
            let old = ExecutorId::new();
            let entries = Arc::<AtomicUsize>::default();
            let replacement = json!({"executor_id":ExecutorId::new(),"guarded":true,"extra":42});
            let respond = async {
                peer.respond(
                    request_id(&mut inbox).await?,
                    Ok(json!({"executor_id":old,"guarded":true})),
                )
                .await?;
                let Some(Incoming::Request {
                    id,
                    method: received,
                    params,
                }) = inbox.recv().await
                else {
                    return Err("expected raw registration".into());
                };
                assert_eq!(received, method);
                assert_eq!(params["extra"], 17);
                peer.respond(id, Ok(replacement.clone())).await?;
                Ok::<_, TestError>(())
            };
            let replace = async {
                client
                    .register_guarded_tools(session, vec![guarded_probe(entries.clone())])
                    .await?;
                let ack: Value = client
                    .request(method, json!({"session_id":session,"tools":[],"extra":17}))
                    .await?;
                assert_eq!(ack, replacement);
                let stale = dispatch(&client, session, old).await;
                assert_eq!(entries.load(Ordering::SeqCst), 0);
                assert!(stale.is_err());
                Ok::<_, TestError>(())
            };
            tokio::try_join!(replace, respond)?;
        }
        Ok::<_, TestError>(())
    })
    .await?
}

#[tokio::test]
async fn guarded_registration_requires_explicit_ack_and_fresh_id_even_when_empty()
-> Result<(), TestError> {
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        for empty in [false, true] {
            for case in 0..7 {
                let (client, mut events, peer, mut inbox) = connected().await?;
                let session = SessionId::new();
                let old = register(&client, &peer, &mut inbox, session, "original").await?;
                let fresh = ExecutorId::new();
                let reply = match case {
                    0 => json!({"executor_id":fresh}),
                    1 => json!({"executor_id":fresh,"guarded":false}),
                    2 => json!({"executor_id":fresh,"guarded":"true"}),
                    3 => json!({"guarded":true}),
                    4 => json!({"executor_id":"invalid","guarded":true}),
                    5 => json!([fresh, true]),
                    _ => json!({"executor_id":old,"guarded":true}),
                };
                let entries = Arc::<AtomicUsize>::default();
                let tools = if empty {
                    vec![]
                } else {
                    vec![guarded_probe(entries.clone())]
                };
                let registering = client.clone();
                let pending = tokio::spawn(async move {
                    registering.register_guarded_tools(session, tools).await
                });
                let id = request_id(&mut inbox).await?;
                let reverse = dispatch(&client, session, fresh);
                tokio::pin!(reverse);
                let wake = poll_waiting(reverse.as_mut());
                peer.respond(id, Ok(reply)).await?;
                assert!(pending.await?.is_err(), "accepted ambiguous acknowledgment");
                client.closed().await;
                assert!(wake.0.load(Ordering::SeqCst));
                assert!(reverse.await.is_err());
                assert_eq!(entries.load(Ordering::SeqCst), 0);
                assert!(events.recv().await.is_none());
                assert!(inbox.recv().await.is_none());
            }
        }
        Ok::<_, TestError>(())
    })
    .await?
}

#[tokio::test]
async fn guarded_unregistration_retires_both_ids_for_ordinary_replacement() -> Result<(), TestError>
{
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        for reuse_empty in [false, true] {
            let (client, _events, peer, mut inbox) = connected().await?;
            let session = SessionId::new();
            let first = ExecutorId::new();
            let empty = ExecutorId::new();
            let respond = async {
                for executor in [first, empty] {
                    let Some(Incoming::Request { id, method, params }) = inbox.recv().await else {
                        return Err("expected guarded registration".into());
                    };
                    assert_eq!(method, "tools.register_guarded");
                    if executor == empty {
                        assert_eq!(params, json!({"session_id":session,"tools":[]}));
                    }
                    peer.respond(id, Ok(json!({"executor_id":executor,"guarded":true})))
                        .await?;
                }
                let reused = if reuse_empty { empty } else { first };
                peer.respond(
                    request_id(&mut inbox).await?,
                    Ok(json!({"executor_id":reused})),
                )
                .await?;
                Ok::<_, TestError>(())
            };
            let replace = async {
                client
                    .register_guarded_tools(session, vec![guarded_probe(Arc::default())])
                    .await?;
                assert_eq!(client.register_guarded_tools(session, vec![]).await?, empty);
                assert!(dispatch(&client, session, first).await.is_err());
                let result = client
                    .register_tools(session, vec![probe("replacement")])
                    .await;
                assert!(matches!(result, Err(crate::Error::Frame(_))));
                client.closed().await;
                Ok::<_, TestError>(())
            };
            tokio::try_join!(replace, respond)?;
        }
        Ok::<_, TestError>(())
    })
    .await?
}

#[tokio::test]
async fn legacy_empty_ordinary_sets_before_first_use_do_not_block_registration()
-> Result<(), TestError> {
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        for guarded in [false, true] {
            let (client, _events, peer, mut inbox) = connected().await?;
            let session = SessionId::new();
            let id = ExecutorId::new();
            let respond = async {
                for i in 0..3 {
                    let mut ack = json!({"executor_id":id});
                    if i == 2 && guarded {
                        ack["guarded"] = json!(true);
                    }
                    peer.respond(request_id(&mut inbox).await?, Ok(ack)).await?;
                }
                Ok::<_, TestError>(())
            };
            let register = async {
                for _ in 0..2 {
                    client.register_tools(session, vec![]).await?;
                }
                if guarded {
                    let result = client
                        .register_guarded_tools(session, vec![guarded_probe(Arc::default())])
                        .await;
                    assert!(matches!(result, Err(crate::Error::Frame(_))));
                    client.closed().await;
                } else {
                    client.register_tools(session, vec![probe("first")]).await?;
                    assert_eq!(dispatch(&client, session, id).await?["output"], "first");
                }
                Ok::<_, TestError>(())
            };
            tokio::try_join!(register, respond)?;
        }
        Ok::<_, TestError>(())
    })
    .await?
}

#[tokio::test]
async fn unregistering_cannot_make_a_retired_executor_fresh() -> Result<(), TestError> {
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        let (client, _events, peer, mut inbox) = connected().await?;
        let session = SessionId::new();
        let old = register(&client, &peer, &mut inbox, session, "original").await?;
        let respond = async {
            for executor in [ExecutorId::new(), old] {
                peer.respond(
                    request_id(&mut inbox).await?,
                    Ok(json!({"executor_id":executor})),
                )
                .await?;
            }
            Ok::<_, TestError>(())
        };
        let replace = async {
            client.register_tools(session, vec![]).await?;
            let result = client
                .register_tools(session, vec![probe("replacement")])
                .await;
            assert!(matches!(result, Err(crate::Error::Frame(_))));
            client.closed().await;
            Ok::<_, TestError>(())
        };
        tokio::try_join!(replace, respond)?;
        Ok::<_, TestError>(())
    })
    .await?
}

#[tokio::test]
async fn blocked_callback_does_not_retain_retired_siblings() -> Result<(), TestError> {
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        let (client, _events, peer, mut inbox) = connected().await?;
        let session = SessionId::new();
        let marker = Arc::new(());
        let weak = Arc::downgrade(&marker);
        let sibling = Tool::new(
            ToolDefinition {
                name: "sibling".into(),
                description: "".into(),
                input_schema: json!({}),
            },
            move |_| {
                let _ = &marker;
                async { Ok(Value::Null) }
            },
        );
        let entered = Arc::new(tokio::sync::Notify::new());
        let signal = entered.clone();
        let blocked = Tool::new(
            ToolDefinition {
                name: "probe".into(),
                description: "".into(),
                input_schema: json!({}),
            },
            move |_| {
                signal.notify_one();
                std::future::pending()
            },
        );
        let id = ExecutorId::new();
        let accept = async {
            for executor in [id, ExecutorId::new()] {
                peer.respond(
                    request_id(&mut inbox).await?,
                    Ok(json!({"executor_id":executor})),
                )
                .await?;
            }
            Ok::<_, TestError>(())
        };
        let policy = Arc::new(());
        let retired = Arc::downgrade(&policy);
        let exercise = async {
            client
                .register_tools_with_approval(session, vec![blocked, sibling], move |_| {
                    let _ = &policy;
                    async { Ok(ToolApproval::Allow) }
                })
                .await?;
            let call = peer.request("tool.execute", call(session, id));
            tokio::pin!(call);
            tokio::select! {
                _ = &mut call => return Err("expected a blocked callback".into()),
                _ = entered.notified() => {}
            }
            client.register_tools(session, vec![]).await?;
            assert!(weak.upgrade().is_none(), "unrelated handler retained");
            assert!(retired.upgrade().is_none(), "retired hook retained");
            client.close();
            Ok::<_, TestError>(())
        };
        tokio::try_join!(exercise, accept)?;
        Ok::<_, TestError>(())
    })
    .await?
}

#[tokio::test]
async fn closing_during_registration_cannot_resurrect_captured_clients()
-> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        let (client, _events, peer, mut inbox) = connected().await?;
        let marker = Arc::new(());
        let weak = Arc::downgrade(&marker);
        let captured = client.clone();
        let tool = Tool::new(
            ToolDefinition {
                name: "probe".into(),
                description: "probe".into(),
                input_schema: json!({}),
            },
            move |_| {
                let _ = (&captured, &marker);
                async { Ok(Value::Null) }
            },
        );
        let session = SessionId::new();
        let initial_client = client.clone();
        let initial =
            tokio::spawn(async move { initial_client.register_tools(session, vec![tool]).await });
        let id = request_id(&mut inbox).await?;
        peer.respond(id, Ok(json!({"executor_id":ExecutorId::new()})))
            .await?;
        initial.await??;
        let replacing_client = client.clone();
        let replacing =
            tokio::spawn(async move { replacing_client.register_tools(session, vec![]).await });
        request_id(&mut inbox).await?;
        client.close();
        assert!(replacing.await?.is_err());
        drop(client);
        assert!(
            weak.upgrade().is_none(),
            "rollback must not recreate a callback ownership cycle after close"
        );
        peer.close();
        Ok::<_, Box<dyn std::error::Error + Send + Sync>>(())
    })
    .await?
}
#[tokio::test]
async fn canceling_registration_closes_uncertain_connection_and_releases_callbacks()
-> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        let (client, mut events, _peer, mut inbox) = connected().await?;
        let marker = Arc::new(());
        let weak = Arc::downgrade(&marker);
        let captured = client.clone();
        let tool = Tool::new(
            ToolDefinition {
                name: "probe".into(),
                description: "probe".into(),
                input_schema: json!({}),
            },
            move |_| {
                let _ = (&captured, &marker);
                async { Ok(Value::Null) }
            },
        );
        let registering = client.clone();
        let registration = tokio::spawn(async move {
            registering
                .register_tools(SessionId::new(), vec![tool])
                .await
        });
        request_id(&mut inbox).await?;
        registration.abort();
        assert!(registration.await.is_err());
        assert!(
            weak.upgrade().is_none(),
            "canceled registration must not retain callback cycles"
        );
        client.closed().await;
        assert!(events.recv().await.is_none());
        assert!(inbox.recv().await.is_none());
        Ok::<_, Box<dyn std::error::Error + Send + Sync>>(())
    })
    .await?
}
#[tokio::test]
async fn aborting_handshake_closes_stream() -> Result<(), Box<dyn std::error::Error>> {
    let (client, server) = tokio::io::duplex(4096);
    let connecting = tokio::spawn(Client::from_stream(client));
    let mut server = BufReader::new(server);
    assert!(read_frame(&mut server).await?.is_some());
    connecting.abort();
    assert!(connecting.await.is_err());
    let mut byte = [0];
    let read = tokio::time::timeout(
        std::time::Duration::from_millis(100),
        server.read(&mut byte),
    )
    .await;
    assert_eq!(
        read.expect("cancelled handshake must close its dispatcher")?,
        0
    );
    Ok(())
}
