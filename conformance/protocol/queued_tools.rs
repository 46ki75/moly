//! Cancellation at the last Server-owned dispatch points, without a Provider or subscription.
use super::*;
use crate::transport::{Incoming, Peer, serve_connection};
use std::{
    io,
    pin::Pin,
    task::{Context, Poll},
    time::Duration,
};
use tokio::io::{AsyncWrite, DuplexStream, WriteHalf};

#[path = "admission.rs"]
mod admission;

type TestError = Box<dyn std::error::Error + Send + Sync>;

// Keep the first reverse frame pending without accepting a single byte.
struct Gate {
    writer: WriteHalf<DuplexStream>,
    entered: Option<oneshot::Sender<()>>,
    release: oneshot::Receiver<()>,
}
impl AsyncWrite for Gate {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        if buf
            .windows(b"tool.execute".len())
            .any(|w| w == b"tool.execute")
        {
            if let Some(entered) = self.entered.take() {
                let _ = entered.send(());
            }
            if !self.release.is_terminated() && Pin::new(&mut self.release).poll(cx).is_pending() {
                return Poll::Pending;
            }
        }
        Pin::new(&mut self.writer).poll_write(cx, buf)
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.writer).poll_flush(cx)
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.writer).poll_shutdown(cx)
    }
}

pub(super) fn config() -> Result<ConfigSnapshot, ProtocolError> {
    decode(json!({"revision":1, "config":{
        "provider":{"command":{"executable":""},"options":{}},
        "workspace":"relative", "secret_ref":"gate"
    }}))
}

fn registration(session: SessionId) -> Value {
    json!({"session_id":session,"tools":[{"name":"probe","description":"probe","input_schema":{}}]})
}

fn tool_step(name: &str) -> ModelStep {
    ModelStep::AwaitHostTools {
        text: None,
        calls: ["first", "second"]
            .map(|id| HostToolCall {
                id: id.into(),
                name: name.into(),
                arguments: json!({}),
            })
            .into(),
        metadata: None,
    }
}

#[tokio::test]
async fn dropping_a_reverse_rpc_skips_queued_but_finishes_partial_frames() -> Result<(), TestError>
{
    tokio::time::timeout(Duration::from_secs(5), async {
        use crate::transport::read_frame;
        use tokio::io::{AsyncBufReadExt, BufReader};
        for partial in [false, true] {
            let (stream, remote) = tokio::io::duplex(1);
            let (peer, _inbox) = Peer::spawn(stream);
            let mut reader = BufReader::new(remote);
            let mut call = Box::pin(peer.request("tool.execute", Value::Null));
            // One poll enqueues the frame. Optionally admit one byte before cancellation.
            assert!(
                call.as_mut()
                    .poll(&mut Context::from_waker(std::task::Waker::noop()))
                    .is_pending()
            );
            if partial {
                assert_eq!(reader.fill_buf().await?.len(), 1);
            }
            drop(call);
            peer.event("barrier", Value::Null).await?;
            if partial {
                assert!(matches!(
                    read_frame(&mut reader).await?.ok_or("missing frame")?.body,
                    Body::Request { .. }
                ));
            }
            assert!(
                matches!(
                    read_frame(&mut reader)
                        .await?
                        .ok_or("missing barrier")?
                        .body,
                    Body::Event { .. }
                ),
                "unsent frame survived cancellation"
            );
            peer.close();
        }
        Ok::<_, TestError>(())
    })
    .await?
}

#[tokio::test]
async fn writer_observes_cancel_without_another_rpc_poll() -> Result<(), TestError> {
    use crate::transport::read_frame;
    use tokio::io::BufReader;
    tokio::time::timeout(Duration::from_secs(5), async {
        let (stream, remote) = tokio::io::duplex(4096);
        let (reader, writer) = tokio::io::split(stream);
        let (entered, blocked) = oneshot::channel();
        let (release, wait) = oneshot::channel();
        let stream = tokio::io::join(
            reader,
            Gate {
                writer,
                entered: Some(entered),
                release: wait,
            },
        );
        let (peer, _inbox) = Peer::spawn(stream);
        let run = CancellationToken::new();
        let mut rpc = Box::pin(peer.tool_request(Value::Null, &run));
        assert!(
            rpc.as_mut()
                .poll(&mut Context::from_waker(std::task::Waker::noop()))
                .is_pending()
        );
        blocked.await?;
        run.cancel();
        peer.event("barrier", Value::Null).await?;
        release.send(()).map_err(|_| "writer dropped")?;
        let frame = read_frame(&mut BufReader::new(remote))
            .await?
            .ok_or("missing barrier")?;
        assert!(
            matches!(frame.body, Body::Event { .. }),
            "obsolete frame escaped"
        );
        drop(rpc);
        Ok::<_, TestError>(())
    })
    .await?
}

#[tokio::test]
async fn eof_frees_registration_before_dispatcher_cleanup() -> Result<(), TestError> {
    use crate::transport::{encode_frame, read_frame};
    use tokio::io::{AsyncWriteExt, BufReader};

    tokio::time::timeout(Duration::from_secs(5), async {
        let server = Server::new()?;
        let (admin, _out) = Connection::new();
        let session: SessionRef = decode(server.request(&admin, "session.create", Value::Null).await?)?;
        let params = registration(session.session_id);
        let (stream, remote) = tokio::io::duplex(4096);
        let mut peer = BufReader::new(remote);
        let mut serve = Box::pin(serve_connection(server.clone(), stream));
        for (id, method, params) in [
            (1, "initialize", json!({"protocol_version":SERVER_VERSION})),
            (2, "tools.register", params.clone()),
        ] {
            peer.get_mut().write_all(&encode_frame(&Message::new(Body::Request {
                id, method: method.into(), params
            }))?).await?;
            tokio::select! {
                _ = &mut serve => return Err::<(), TestError>("dispatcher stopped".into()),
                result = read_frame(&mut peer) => {
                    assert!(matches!(result?.ok_or("missing response")?.body, Body::Response { .. }));
                }
            }
        }
        assert!(server.request(&admin, "tools.register", params.clone()).await.is_err());
        // Stop polling the dispatcher. Only the reader and writer tasks can
        // observe the half-close and respond with EOF.
        peer.get_mut().shutdown().await?;
        assert!(read_frame(&mut peer).await?.is_none());
        server.request(&admin, "tools.register", params).await?;
        serve.await;
        server.shutdown();
        Ok(())
    }).await?
}

fn session_fixture() -> (Session, mpsc::Receiver<Command>) {
    let (tx, rx) = mpsc::channel(MAILBOX);
    (
        Session {
            id: SessionId::new(),
            seq: 0,
            events: VecDeque::new(),
            subscribers: HashMap::new(),
            registry: Registry::new(Some(&Arc::new(LocalExecutor::new()))),
            messages: Vec::new(),
            queue: Default::default(),
            active: None,
            provider: Arc::new(ModelProvider),
            secrets: SecretStore::default(),
            tx,
            shutdown: CancellationToken::new(),
        },
        rx,
    )
}

#[tokio::test]
async fn closed_registration_is_not_advertised_while_disconnect_is_queued() -> Result<(), TestError>
{
    let (mut session, _rx) = session_fixture();
    let (client, _out) = Connection::new();
    let (admin, _effects) = Connection::new();
    session.handle(
        client.clone(),
        "tools.register",
        registration(session.id),
        config()?,
    )?;
    client.close();
    session.handle(
        admin,
        "run.start",
        json!({"session_id":session.id,"message":"test"}),
        config()?,
    )?;
    let active = session.active.as_ref().ok_or("missing run")?;
    assert!(!active.tools.iter().any(|tool| tool.name == "probe"));
    Ok(())
}

#[tokio::test]
async fn bundled_output_is_checked_after_lease_and_before_advancing() -> Result<(), TestError> {
    // Inject completions synchronously, before any spawned worker can run.
    for (extra, stale, failure) in [
        ("", false, None),
        ("x", false, Some("result_contract")),
        ("x", true, Some("stale_tool_result")),
    ] {
        let (mut session, _rx) = session_fixture();
        let (admin, _out) = Connection::new();
        session.handle(
            admin,
            "run.start",
            json!({"session_id":session.id,"message":"test"}),
            config()?,
        )?;
        session.model_done(Ok(tool_step("read_file")));
        let lease = session
            .active
            .as_ref()
            .and_then(|a| a.expected.as_ref())
            .ok_or("missing first assignment")?
            .lease
            .clone();
        let mut returned = lease.clone();
        if stale {
            returned.executor_id = ExecutorId::new();
        }
        let output = json!({"content":"\0".repeat(workspace::MAX_FILE_BYTES as usize) + extra});
        session.tool_done(
            lease,
            Ok(ToolResult {
                lease: returned,
                output,
            }),
        );
        let mut events = session.events.iter().rev().map(|event| &event.kind);
        if let Some(code) = failure {
            assert!(
                matches!(events.next(), Some(EventKind::RunFailed { error, .. }) if error.code == code)
            );
            assert!(matches!(events.next(), Some(EventKind::ToolStarted { .. })));
            assert!(session.active.is_none());
        } else {
            assert!(matches!(events.next(), Some(EventKind::ToolStarted { .. })));
            assert!(matches!(
                events.next(),
                Some(EventKind::ToolCompleted { .. })
            ));
        }
    }
    Ok(())
}

#[tokio::test]
async fn unpolled_local_effect_is_fenced_on_cancel_or_shutdown() -> Result<(), TestError> {
    for fence in ["cancel", "shutdown", "live"] {
        let (mut session, mut rx) = session_fixture();
        let local = session.registry.entries["read_file"].authority;
        assert!(matches!(local.output, OutputPolicy::Bundled(_)));
        let (admin, _out) = Connection::new();
        let run = session.handle(
            admin.clone(),
            "run.start",
            json!({"session_id":session.id,"message":"test"}),
            config()?,
        )?;
        session.model_done(Ok(tool_step("read_file")));
        // Current-thread runtime: no worker can poll before this synchronous fence.
        if fence == "shutdown" {
            session.shutdown.cancel();
        } else if fence == "cancel" {
            session.handle(
                admin,
                "run.cancel",
                json!({"session_id":session.id,"run_id":run["run_id"]}),
                config()?,
            )?;
        }
        // Keep the actor alive but wait for every worker sender to drop. The relative
        // workspace would return synchronously on entry, without any filesystem I/O.
        drop(session.tx);
        let mut entries = 0;
        while let Some(command) = tokio::time::timeout(Duration::from_secs(2), rx.recv()).await? {
            if let Command::ToolDone(_, lease, result) = command {
                assert_eq!(lease.executor_id, local.executor_id);
                assert_eq!(
                    result.expect_err("relative workspace").code,
                    "invalid_config"
                );
                entries += 1;
            }
        }
        assert_eq!(entries, usize::from(fence == "live"), "fence: {fence}");
    }
    Ok(())
}

#[tokio::test]
async fn cancellation_skips_unsent_callbacks_and_releases_unanswered_rpc_slots()
-> Result<(), TestError> {
    tokio::time::timeout(Duration::from_secs(5), async {
        let server = Server::new()?;
        let (admin, _output) = Connection::new();
        // Hold the empty, in-memory slot so no Provider starts. Inject steps via the actor mailbox.
        let _slot = server.0.secrets.acquire("gate").await;
        *server.0.config.lock().expect("config lock") = config()?;
        let session: SessionRef = decode(
            server
                .request(&admin, "session.create", Value::Null)
                .await?,
        )?;
        let session = session.session_id;
        let tx = server.0.sessions.lock().expect("sessions lock")[&session].clone();
        let start = async || -> Result<RunId, TestError> {
            let run = server
                .request(
                    &admin,
                    "run.start",
                    json!({"session_id":session,"message":"test"}),
                )
                .await?;
            let id = decode(run["run_id"].clone())?;
            tx.send(Command::ModelDone(id, Ok(tool_step("probe"))))
                .await?;
            Ok(id)
        };
        let (stream, remote) = tokio::io::duplex(4096);
        let (reader, writer) = tokio::io::split(stream);
        let (entered, blocked) = oneshot::channel();
        let (release, wait) = oneshot::channel();
        let stream = tokio::io::join(
            reader,
            Gate {
                writer,
                entered: Some(entered),
                release: wait,
            },
        );
        let serving = tokio::spawn(serve_connection(server.clone(), stream));
        let (client, mut inbox) = Peer::spawn(remote);
        client
            .request("initialize", json!({"protocol_version":SERVER_VERSION}))
            .await?;
        let old = client
            .request("tools.register", registration(session))
            .await?;
        let cancelled = start().await?;
        blocked.await?;
        server
            .request(
                &admin,
                "run.cancel",
                json!({"session_id":session,"run_id":cancelled}),
            )
            .await?;
        release.send(()).map_err(|_| "writer dropped")?;
        let fresh = client
            .request("tools.register", registration(session))
            .await?;
        let executor = decode::<ExecutorId>(fresh["executor_id"].clone())?;
        assert_ne!(old["executor_id"], fresh["executor_id"]);
        // Deliberately leave more assignments unanswered than the 128 outstanding
        // RPC slots. Cancellation must free each slot without the 60 s timeout.
        for _ in 0..129 {
            let run = start().await?;
            let Some(Incoming::Request { method, params, .. }) = inbox.recv().await else {
                return Err("connection lost after unanswered callbacks".into());
            };
            assert_eq!(method, "tool.execute");
            let request: ToolExecute = decode(params)?;
            assert_eq!(request.lease.executor_id, executor);
            server
                .request(
                    &admin,
                    "run.cancel",
                    json!({"session_id": session, "run_id": run}),
                )
                .await?;
        }
        let replacement = start().await?;
        // Count even assignments a Client might reject. The second fresh lease
        // proves Core accepted the first result, without consulting any event stream.
        let mut obsolete_entries = 0;
        let mut fresh_calls = HashSet::new();
        while fresh_calls.len() < 2 {
            let Some(Incoming::Request { id, method, params }) = inbox.recv().await else {
                return Err("missing assignment".into());
            };
            assert_eq!(method, "tool.execute");
            let request: ToolExecute = decode(params)?;
            assert_eq!(request.session_id, session);
            assert_eq!(request.name, "probe");
            client.request("config.get", Value::Null).await?;
            client
                .respond(id, Ok(json!({"lease":request.lease,"output":null})))
                .await?;
            if request.lease.executor_id == executor {
                assert!(fresh_calls.insert(request.lease.tool_run_id));
            } else {
                obsolete_entries += 1;
            }
        }
        assert_eq!(obsolete_entries, 0, "cancelled assignment reached callback");
        server
            .request(
                &admin,
                "run.cancel",
                json!({"session_id":session,"run_id":replacement}),
            )
            .await?;
        client.close();
        serving.await?;
        server.shutdown();
        Ok::<_, TestError>(())
    })
    .await?
}
