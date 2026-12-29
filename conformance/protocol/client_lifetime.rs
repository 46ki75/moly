//! Connection lifetime and concurrent tool registration over a duplex stream.
use crate::client::{Client, Tool, ToolApproval};
use crate::transport::{Inbox, Incoming, Peer, read_frame};
use moly_protocol::{ExecutorId, SERVER_VERSION, ServerId, SessionId, ToolDefinition};
use serde_json::{Value, json};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use std::task::{Context, Wake, Waker};
use tokio::io::{AsyncReadExt, BufReader};

type TestError = Box<dyn std::error::Error + Send + Sync>;

async fn request_id(inbox: &mut Inbox) -> Result<u64, TestError> {
    match inbox.recv().await {
        Some(Incoming::Request { id, .. }) => Ok(id),
        _ => Err("expected request".into()),
    }
}

async fn connected() -> Result<(Client, crate::Events, Peer, Inbox), TestError> {
    let (client_stream, server_stream) = tokio::io::duplex(8192);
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
        for close in [false, true] {
            let (client, _events, peer, mut inbox) = connected().await?;
            let session = SessionId::new();
            let executor = ExecutorId::new();
            let entries = Arc::<AtomicUsize>::default();
            let tool = counted_probe("guarded", entries.clone());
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
            if close {
                client.0.peer.close();
            } else {
                let new = register(&client, &peer, &mut inbox, session, "unguarded").await?;
                assert_eq!(
                    dispatch(&client, session, new).await?["output"],
                    "unguarded"
                );
                // Even a peer recycling the original ID after an intervening
                // registration must not transfer approval to a new callback.
                let replacement = counted_probe("replacement", entries.clone());
                let (registered, response) = tokio::join!(
                    client.register_tools(session, vec![replacement]),
                    accept(&mut inbox)
                );
                response?;
                assert_eq!(registered?, executor);
            }
            decision
                .send(ToolApproval::Allow)
                .map_err(|_| "approval dropped")?;
            assert!(execution.await.is_err());
            assert_eq!(entries.load(Ordering::SeqCst), 0);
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
        let exercise = async {
            client
                .register_tools(session, vec![blocked, sibling])
                .await?;
            let call = peer.request("tool.execute", call(session, id));
            tokio::pin!(call);
            tokio::select! {
                _ = &mut call => return Err("expected a blocked callback".into()),
                _ = entered.notified() => {}
            }
            client.register_tools(session, vec![]).await?;
            assert!(weak.upgrade().is_none(), "unrelated handler retained");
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
