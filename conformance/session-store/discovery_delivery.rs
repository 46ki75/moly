//! Exercise the real single writer, not just the registry's local handoff.
use super::*;
use crate::transport::{Peer, read_frame};
use moly_protocol::Body;
use std::{
    io,
    pin::Pin,
    task::{Context, Poll, Waker},
};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWrite, BufReader, DuplexStream, WriteHalf, duplex},
    sync::oneshot,
    time::{Instant, timeout},
};

fn pending<F: Future>(job: &mut std::pin::Pin<Box<F>>) {
    assert!(
        job.as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending(),
        "enqueue alone acknowledged delivery"
    );
}

#[tokio::test]
async fn dropping_a_queued_reply_retires_its_position_not_the_connection() -> Test {
    let server = Discovery::new();
    let (stream, remote) = duplex(1);
    let (wire, _inbox) = Peer::spawn(stream);
    let (peer, _) = Connection::with_close(wire.close_token());
    let mut reader = BufReader::new(remote);
    wire.event("earlier", Value::Null).await?;
    assert_eq!(reader.fill_buf().await?.len(), 1);
    let reply = server.stage_offer(&peer, offer(V2))?;
    let mut waiting = Box::pin(wire.deliver(1, reply));
    pending(&mut waiting);
    drop(waiting);
    wire.event("later", Value::Null).await?;
    for expected in ["earlier", "later"] {
        let frame = read_frame(&mut reader).await?.ok_or("missing event")?;
        assert!(matches!(frame.body, Body::Event { event, .. } if event == expected));
    }
    assert!(server.sweep().is_empty());
    server.shutdown().await?;
    Ok(())
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Block {
    First,
    Partial,
    Flush,
    Zero,
    WriteError,
    FlushError,
}

struct Gate {
    writer: WriteHalf<DuplexStream>,
    initialize: bool,
    block: Block,
    entered: Option<oneshot::Sender<()>>,
    release: oneshot::Receiver<()>,
    cancel_on_flush: Option<tokio_util::sync::CancellationToken>,
}

impl Gate {
    fn blocked(&mut self, cx: &mut Context<'_>) -> bool {
        if let Some(tx) = self.entered.take() {
            let _ = tx.send(());
        }
        !self.release.is_terminated() && Pin::new(&mut self.release).poll(cx).is_pending()
    }
}

impl AsyncWrite for Gate {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        if self.initialize {
            return Pin::new(&mut self.writer).poll_write(cx, buf);
        }
        if self.block == Block::Zero {
            return Poll::Ready(Ok(0));
        }
        if self.block == Block::WriteError {
            return Poll::Ready(Err(io::ErrorKind::BrokenPipe.into()));
        }
        if self.block == Block::Partial && self.entered.is_some() {
            let n = std::task::ready!(Pin::new(&mut self.writer).poll_write(cx, &buf[..1]))?;
            self.block = Block::First;
            return Poll::Ready(Ok(n));
        }
        if self.block == Block::First && self.blocked(cx) {
            return Poll::Pending;
        }
        Pin::new(&mut self.writer).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        if self.initialize {
            std::task::ready!(Pin::new(&mut self.writer).poll_flush(cx))?;
            self.initialize = false;
            return Poll::Ready(Ok(()));
        }
        if self.block == Block::FlushError {
            return Poll::Ready(Err(io::ErrorKind::BrokenPipe.into()));
        }
        if self.block == Block::Flush && self.blocked(cx) {
            return Poll::Pending;
        }
        if let Some(stop) = self.cancel_on_flush.take() {
            stop.cancel();
        }
        Pin::new(&mut self.writer).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.writer).poll_shutdown(cx)
    }
}

struct Gated {
    wire: Peer,
    _inbox: crate::transport::Inbox,
    peer: Connection,
    reader: BufReader<DuplexStream>,
    blocked: oneshot::Receiver<()>,
    release: oneshot::Sender<()>,
}

fn gated(block: Block) -> Gated {
    with_flush_stop(block, None)
}

fn with_flush_stop(
    block: Block,
    cancel_on_flush: Option<tokio_util::sync::CancellationToken>,
) -> Gated {
    let (local, remote) = duplex(1 << 20);
    let (reader, writer) = tokio::io::split(local);
    let (entered, blocked) = oneshot::channel();
    let (release, wait) = oneshot::channel();
    let (wire, inbox) = Peer::spawn(tokio::io::join(
        reader,
        Gate {
            writer,
            initialize: false,
            block,
            entered: Some(entered),
            release: wait,
            cancel_on_flush,
        },
    ));
    let (peer, _) = Connection::with_close(wire.close_token());
    Gated {
        wire,
        _inbox: inbox,
        peer,
        reader: BufReader::new(remote),
        blocked,
        release,
    }
}

#[tokio::test(start_paused = true)]
async fn routed_delivery_must_resolve_the_rpc_or_close_without_a_second_reply() -> Test {
    use crate::transport::{encode_frame, serve_connection};
    use moly_protocol::Message;
    use tokio::io::AsyncWriteExt;

    for (block, recover) in [
        (Block::First, true),
        (Block::First, false),
        (Block::Partial, false),
        (Block::Flush, false),
    ] {
        let server = super::lifecycle::enabled()?;
        let state = &server.discovery().ok_or("disabled")?.state;
        let (local, remote) = duplex(4096);
        let (reader, writer) = tokio::io::split(local);
        let (entered, blocked) = oneshot::channel();
        let (release, wait) = oneshot::channel();
        let stream = tokio::io::join(
            reader,
            Gate {
                writer,
                initialize: true,
                block,
                entered: Some(entered),
                release: wait,
                cancel_on_flush: None,
            },
        );
        let service = tokio::spawn(serve_connection(server.clone(), stream));
        let mut reader = BufReader::new(remote);
        let frame = |id, method: &str, params| {
            encode_frame(&Message::new(Body::Request {
                id,
                method: method.into(),
                params,
            }))
        };
        reader
            .get_mut()
            .write_all(&frame(1, "initialize", json!({"protocol_version":3}))?)
            .await?;
        response(&mut reader, 1).await?;
        reader
            .get_mut()
            .write_all(&frame(2, "saved.discovery.negotiate", offer(V1))?)
            .await?;
        timeout(Duration::from_secs(1), blocked).await??;
        assert_eq!(state.replies.available_permits(), 7);
        tokio::time::advance(Duration::from_secs(10)).await;
        released(state).await?;
        assert!(state.sweep().is_empty());
        if recover {
            release.send(()).map_err(|_| "lost writer")?;
            let reply = timeout(Duration::from_secs(1), read_frame(&mut reader)).await??;
            assert!(matches!(reply.ok_or("no refusal")?.body,
                Body::Error {id: Some(2),error} if error.code == "discovery_unavailable"));
            reader
                .get_mut()
                .write_all(&frame(3, "config.get", Value::Null)?)
                .await?;
            assert_eq!(response(&mut reader, 3).await?["revision"], 0);
            drop(reader);
        } else {
            timeout(Duration::from_secs(2), async {
                if block == Block::Partial {
                    assert_eq!(reader.read_u8().await?, b'{');
                } else if block == Block::Flush {
                    response(&mut reader, 2).await?;
                }
                assert!(read_frame(&mut reader).await?.is_none());
                Test::Ok(())
            })
            .await??;
        }
        timeout(Duration::from_secs(1), service).await??;
        server.shutdown();
        assert!(server.discovery().ok_or("disabled")?.settled().await);
    }
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn refusal_deadline_covers_queue_admission_and_flush() -> Test {
    for block in [Block::First, Block::Flush] {
        let server = Discovery::new();
        let mut g = gated(block);
        g.wire.event("prior", Value::Null).await?;
        g.blocked.await?;
        for _ in 0..128 {
            g.wire.respond(9, Ok(Value::Null)).await?;
        }
        let reply = server.stage_offer(&g.peer, offer(V2))?;
        let mut send = Box::pin(g.wire.answer_discovery(7, Ok(reply)));
        pending(&mut send);
        released(&server).await?;
        assert!(server.sweep().is_empty());
        if block == Block::First {
            assert!(timeout(Duration::from_secs(2), send).await?.is_err());
        } else {
            g.release.send(()).map_err(|_| "lost writer")?;
            timeout(Duration::from_secs(1), send).await??;
            assert!(matches!(
                read_frame(&mut g.reader).await?.ok_or("event")?.body,
                Body::Event { .. }
            ));
            for _ in 0..128 {
                response(&mut g.reader, 9).await?;
            }
            assert!(
                matches!(read_frame(&mut g.reader).await?.ok_or("refusal")?.body,
                Body::Error{id:Some(7),error} if error.code == "discovery_unavailable")
            );
        }
        server.shutdown().await?;
    }
    let g = gated(Block::Flush);
    let mut refusal = Box::pin(g.wire.answer_discovery(8, Err(Refusal::Full.into())));
    pending(&mut refusal);
    g.blocked.await?;
    assert!(timeout(Duration::from_secs(2), refusal).await?.is_err());
    Ok(())
}

async fn released(server: &Discovery) -> Test {
    let all = server.replies.clone().acquire_many_owned(8);
    drop(timeout(Duration::from_secs(1), all).await??);
    assert_eq!(server.replies.available_permits(), 8);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn first_byte_fences_do_not_depend_on_polling_the_request() -> Test {
    for cause in ["dropped", "timeout", "shutdown", "disconnect"] {
        let server = Discovery::new();
        let mut g = gated(Block::First);
        let reply = server.stage_offer(&g.peer, offer(V1))?;
        let start = Instant::now();
        let mut wait = Box::pin(g.wire.deliver(1, reply));
        pending(&mut wait);
        g.blocked.await?;
        assert_eq!(server.replies.available_permits(), 7);
        g.wire.event("barrier", Value::Null).await?;
        match cause {
            "dropped" => drop(wait),
            "timeout" => tokio::time::sleep(Duration::from_secs(10)).await,
            "shutdown" => server.shutdown().await?,
            _ => g.peer.close(),
        }
        released(&server).await?;
        assert!(start.elapsed() <= Duration::from_secs(if cause == "timeout" { 11 } else { 1 }));
        assert!(server.sweep().is_empty());
        if cause == "disconnect" {
            assert!(read_frame(&mut g.reader).await?.is_none());
        } else {
            g.release.send(()).map_err(|_| "lost writer")?;
            let frame = read_frame(&mut g.reader).await?.ok_or("missing barrier")?;
            assert!(matches!(frame.body, Body::Event { event, .. } if event == "barrier"));
        }
    }
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn interrupted_partial_or_unflushed_replies_close_only_their_peer() -> Test {
    for block in [Block::Partial, Block::Flush] {
        for cause in ["dropped", "timeout", "shutdown", "disconnect"] {
            let server = Discovery::new();
            let mut g = gated(block);
            let other = gated(Block::First);
            let reply = server.stage_offer(&g.peer, offer(V2))?;
            let mut wait = Box::pin(g.wire.deliver(1, reply));
            pending(&mut wait);
            g.blocked.await?;
            assert_eq!(server.replies.available_permits(), 7);
            g.wire.event("must_not_follow", Value::Null).await?;
            match cause {
                "dropped" => drop(wait),
                "shutdown" => server.shutdown().await?,
                "timeout" => tokio::time::sleep(Duration::from_secs(10)).await,
                _ => g.peer.close(),
            }
            timeout(Duration::from_secs(1), g.peer.closed()).await?;
            released(&server).await?;
            assert!(server.sweep().is_empty());
            if block == Block::Partial {
                assert_eq!(g.reader.read_u8().await?, b'{');
            } else {
                assert!(matches!(
                    read_frame(&mut g.reader)
                        .await?
                        .ok_or("missing reply")?
                        .body,
                    Body::Response { id: 1, .. }
                ));
            }
            assert!(read_frame(&mut g.reader).await?.is_none());
            other.wire.respond(2, Ok(Value::Null)).await?;
        }
    }
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn the_original_delivery_deadline_includes_head_of_line_blocking() -> Test {
    let server = Discovery::new();
    let mut g = gated(Block::First);
    g.wire.event("prior", Value::Null).await?;
    g.blocked.await?;
    let reply = server.stage_offer(&g.peer, offer(V2))?;
    let start = Instant::now();
    let mut wait = Box::pin(g.wire.deliver(1, reply));
    pending(&mut wait);
    tokio::time::sleep(Duration::from_secs(9)).await;
    assert_eq!(server.replies.available_permits(), 7);
    tokio::time::sleep(Duration::from_secs(1)).await;
    released(&server).await?;
    assert!(start.elapsed() < Duration::from_secs(12));
    assert!(server.sweep().is_empty());
    assert!(wait.await.is_err());
    g.release.send(()).map_err(|_| "lost writer")?;
    g.wire.respond(2, Ok(Value::Null)).await?;
    assert!(matches!(
        read_frame(&mut g.reader).await?.ok_or("event")?.body,
        Body::Event { .. }
    ));
    assert!(matches!(
        read_frame(&mut g.reader)
            .await?
            .ok_or("ordinary response")?
            .body,
        Body::Response { id: 2, .. }
    ));
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn readiness_at_expiry_cannot_win_before_the_timer_tick() -> Test {
    let server = Discovery::new();
    let mut g = gated(Block::First);
    // Timer wheels may round the wakeup to the next millisecond.
    tokio::time::advance(Duration::from_nanos(1)).await;
    let reply = server.stage_offer(&g.peer, offer(V2))?;
    let mut wait = Box::pin(g.wire.deliver(1, reply));
    pending(&mut wait);
    g.blocked.await?;
    g.wire.respond(2, Ok(Value::Null)).await?;
    tokio::time::advance(Duration::from_secs(10)).await;
    g.release.send(()).map_err(|_| "closed before release")?;
    let frame = read_frame(&mut g.reader).await?.ok_or("no response")?;
    assert!(
        matches!(frame.body, Body::Response { id: 2, .. }),
        "expired reply escaped"
    );
    assert!(wait.await.is_err());
    released(&server).await?;
    assert!(server.sweep().is_empty());
    Ok(())
}

async fn response(reader: &mut BufReader<DuplexStream>, expected: u64) -> Test<Value> {
    match read_frame(reader).await?.ok_or("missing response")?.body {
        Body::Response { id, result } if id == expected => Ok(result),
        _ => Err("wrong response".into()),
    }
}

#[tokio::test]
async fn an_early_followup_awaits_the_writer_not_the_request_task() -> Test {
    for success in [false, true] {
        let server = Discovery::new();
        let mut g = gated(Block::Flush);
        let mut wait = Box::pin(g.wire.deliver(1, server.stage_offer(&g.peer, offer(V2))?));
        pending(&mut wait);
        g.blocked.await?;
        let ack = response(&mut g.reader, 1).await?;
        let config = binding("all", V2).await?;
        let params = Negotiation::confirm(V2, ack)?.encode(
            Binding {
                command: config.command,
                namespace: config.namespace,
                options: config.options,
            },
            list(),
        )?;

        let mut query = Box::pin(server.stage_query(&g.peer, params.clone(), |_| true));
        pending(&mut query);
        assert!(matches!(
            server.stage_query(&g.peer, params, |_| true).await,
            Err(Refusal::Invalid)
        ));
        assert_eq!(server.replies.available_permits(), 7);
        if !success {
            drop(wait);
            assert!(matches!(
                query.await,
                Err(Refusal::Invalid | Refusal::Closed)
            ));
            assert!(server.sweep().is_empty());
        } else {
            g.release.send(()).map_err(|_| "lost writer")?;
            let result = query.await?;
            // The writer, not the stalled original waiter, settled the offer.
            assert_eq!(server.replies.available_permits(), 7);
            g.wire.deliver(2, result).await?;
            let page = Pages::start(Scope::All, 1, response(&mut g.reader, 2).await?)?;
            assert!(page.next.is_none() && page.items.len() == 1);
            wait.await?;
        }
        released(&server).await?;
        server.shutdown().await?;
    }
    Ok(())
}

#[tokio::test]
async fn terminal_inspections_saturate_one_host_budget_behind_stalled_events() -> Test {
    let server = Discovery::new();
    let a = gated(Block::First);
    let b = gated(Block::First);
    let (key, spare) = prepare(&server, &a.peer, binding("all", V1).await?, list())?;
    let mut waits = Vec::new();
    for g in [&a, &b] {
        g.wire.event("prior", Value::Null).await?;
        for id in 1..=4 {
            let session_id = SessionId::new();
            let (key, params) = prepare(
                &server,
                &g.peer,
                binding("warned", V1).await?,
                Query::Inspect { session_id },
            )?;
            let reply = server.stage_query(&g.peer, params, |b| b == key).await?;
            assert!(matches!(
                Assembly::start(V1, session_id, reply.result.clone())?,
                Progress::Complete(_)
            ));
            let mut wait = Box::pin(g.wire.deliver(id, reply));
            pending(&mut wait);
            waits.push(wait);
        }
    }
    assert_eq!(server.workers.slots.available_permits(), 2);
    assert_eq!(server.inspections.available_permits(), 2);
    assert_eq!(server.replies.available_permits(), 0);
    assert!(matches!(
        server.stage_offer(&a.peer, offer(V1)),
        Err(Refusal::Full)
    ));
    assert!(matches!(
        server
            .stage_query(&a.peer, spare.clone(), |_| panic!("not admitted"))
            .await,
        Err(Refusal::Full)
    ));
    assert!(server.sweep().is_empty());
    drop(waits);
    released(&server).await?;
    assert!(matches!(
        server.stage_query(&a.peer, spare, |b| b == key).await,
        Err(Refusal::Invalid)
    ));
    server.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn failed_delivery_consumes_either_kind_of_position() -> Test {
    let server = Discovery::new();
    let g = gated(Block::First);
    let (key, pages) = open_list(&server, &g.peer, "catalog", V2).await?;
    let (second, params) = prepare(
        &server,
        &g.peer,
        binding("split", V1).await?,
        Query::Inspect {
            session_id: SessionId::new(),
        },
    )?;
    let listing = server
        .stage_next(&g.peer, pages.request(), |b| b == key)
        .await?;
    let chunk = server.stage_query(&g.peer, params, |b| b == second).await?;
    assert_eq!(server.sweep().len(), 2);
    let mut one = Box::pin(g.wire.deliver(1, listing));
    let mut two = Box::pin(g.wire.deliver(2, chunk));
    pending(&mut one);
    pending(&mut two);
    g.blocked.await?;
    assert_eq!(server.replies.available_permits(), 6);
    drop((one, two));
    released(&server).await?;
    assert!(server.sweep().is_empty());
    assert_eq!(server.listings.available_permits(), 16);
    assert_eq!(server.inspections.available_permits(), 2);
    server.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn a_final_read_is_still_limited_by_the_initial_transfer_lifetime() -> Test {
    let server = Discovery::new();
    let g = gated(Block::First);
    let (key, assembly) = inspect(&server, &g.peer, V2).await?;
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(295)).await;
    let reply = server
        .stage_read(&g.peer, assembly.request(), |b| b == key)
        .await?;
    assert_eq!(server.inspections.available_permits(), 2);
    assert_eq!(server.replies.available_permits(), 7);
    let mut wait = Box::pin(g.wire.deliver(1, reply));
    pending(&mut wait);
    g.blocked.await?;
    tokio::time::sleep(Duration::from_secs(5)).await;
    released(&server).await?;
    assert!(wait.await.is_err());
    tokio::time::resume();
    server.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn misdirected_oversized_and_queue_full_results_never_become_usable() -> Test {
    let server = Discovery::new();
    let g = gated(Block::First);
    let mut other = gated(Block::First);
    // A blocked wrong writer would also report failure, but only on timeout.
    other.release.send(()).map_err(|_| "lost writer")?;
    let offer = || server.stage_offer(&g.peer, offer(V2));
    assert!(other.wire.deliver(1, offer()?).await.is_err());
    other.wire.respond(4, Ok(Value::Null)).await?;
    assert_eq!(response(&mut other.reader, 4).await?, Value::Null);
    assert!(server.sweep().is_empty());
    let mut too_large = offer()?;
    too_large.result = Value::String("x".repeat(moly_protocol::MAX_FRAME_BYTES));
    assert!(matches!(
        g.wire.deliver(2, too_large).await,
        Err(crate::transport::Error::Frame(_))
    ));
    g.wire.event("prior", Value::Null).await?;
    g.blocked.await?;
    for _ in 0..128 {
        g.wire.event("queued", Value::Null).await?;
    }
    let mut full = Box::pin(g.wire.deliver(3, offer()?));
    assert!(matches!(
        full.as_mut().poll(&mut Context::from_waker(Waker::noop())),
        Poll::Ready(Err(crate::transport::Error::Unsent))
    ));
    assert!(server.sweep().is_empty());
    released(&server).await?;
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn shutdown_cannot_resume_a_failed_discovery_flush() -> Test {
    let server = Discovery::new();
    let (stream, remote) = duplex(1);
    let (wire, _inbox) = Peer::spawn(tokio::io::BufWriter::new(stream));
    let (peer, _) = Connection::with_close(wire.close_token());
    let reply = server.stage_offer(&peer, offer(V2))?;
    let mut wait = Box::pin(wire.deliver(1, reply));
    pending(&mut wait);
    // Once the first byte arrives, abandon before the writer can run again.
    let mut reader = BufReader::new(remote);
    assert_eq!(reader.fill_buf().await?, b"{");
    drop(wait);
    timeout(Duration::from_secs(1), peer.closed()).await?;
    released(&server).await?;
    let mut bytes = Vec::new();
    timeout(Duration::from_secs(1), reader.read_to_end(&mut bytes)).await??;
    assert_eq!(bytes.len(), 1, "shutdown flushed the discarded suffix");
    Ok(())
}

#[tokio::test]
async fn write_zero_and_io_errors_do_not_confirm_delivery() -> Test {
    for block in [Block::Zero, Block::WriteError, Block::FlushError] {
        let server = Discovery::new();
        let g = gated(block);
        let reply = server.stage_offer(&g.peer, offer(V1))?;
        assert!(g.wire.deliver(1, reply).await.is_err());
        timeout(Duration::from_secs(1), g.peer.closed()).await?;
        released(&server).await?;
        assert!(server.sweep().is_empty());
    }
    Ok(())
}

#[tokio::test]
async fn reply_saturation_consumes_positions_before_more_work() -> Test {
    let server = Discovery::new();
    let g = gated(Block::First);
    let (_, pages) = open_list(&server, &g.peer, "catalog", V1).await?;
    let (_, assembly) = inspect(&server, &g.peer, V2).await?;
    let held = server.replies.try_acquire_many(8)?;
    let deny = |_: &[u8]| panic!("unadmitted continuation");
    assert!(matches!(
        server.stage_next(&g.peer, pages.request(), deny).await,
        Err(Refusal::Full)
    ));
    assert!(matches!(
        server.stage_read(&g.peer, assembly.request(), deny).await,
        Err(Refusal::Full)
    ));
    drop(held);
    assert!(server.sweep().is_empty());
    assert_eq!(server.listings.available_permits(), 16);
    assert_eq!(server.inspections.available_permits(), 2);
    server.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn a_followup_can_reserve_the_last_slot_on_the_flush_wakeup() -> Test {
    use std::{
        sync::{Arc, Mutex},
        task::Wake,
    };

    // Repoll at the notification, before the writer returns from publishing
    // readiness. The host denies the request immediately after admission.
    struct Resume<F>(Mutex<Option<Pin<Box<F>>>>);
    impl<F: Future<Output = Result<Reply, Refusal>> + Send + 'static> Wake for Resume<F> {
        fn wake(self: Arc<Self>) {
            let Some(mut query) = self.0.lock().expect("test lock").take() else {
                return;
            };
            let result = query.as_mut().poll(&mut Context::from_waker(Waker::noop()));
            assert_eq!(result.map(Result::err), Poll::Ready(Some(Refusal::Denied)));
        }
    }

    let server = Arc::new(Discovery::new());
    let (peer, _events) = Connection::new();
    let config = binding("all", V2).await?;
    let _held = server.replies.try_acquire_many(7)?;
    let reply = server.stage_offer(&peer, offer(V2))?;
    let params = Negotiation::confirm(V2, reply.result.clone())?.encode(
        Binding {
            command: config.command,
            namespace: config.namespace,
            options: config.options,
        },
        list(),
    )?;
    let host = server.clone();
    let mut query = Box::pin(async move { host.stage_query(&peer, params, |_| false).await });
    let resume = Arc::new(Resume(Mutex::new(None)));
    let waker = Waker::from(resume.clone());
    assert!(
        query
            .as_mut()
            .poll(&mut Context::from_waker(&waker))
            .is_pending()
    );
    *resume.0.lock().expect("test lock") = Some(query);
    reply.flushed();
    assert!(resume.0.lock().expect("test lock").is_none());
    Ok(())
}

#[tokio::test]
async fn shutdown_during_the_successful_flush_poll_invalidates_the_reply() -> Test {
    let server = Discovery::new();
    let g = with_flush_stop(Block::Flush, Some(server.workers.shutdown.clone()));
    g.release.send(()).map_err(|_| "lost writer")?;
    let reply = server.stage_offer(&g.peer, offer(V1))?;
    assert!(g.wire.deliver(1, reply).await.is_err());
    timeout(Duration::from_secs(1), g.peer.closed()).await?;
    assert!(server.sweep().is_empty());
    released(&server).await?;
    Ok(())
}

#[tokio::test]
async fn an_unpolled_followup_cannot_strand_a_tentative_inspection() -> Test {
    for cause in ["discard", "expiry", "shutdown", "abandoned"] {
        let server = Discovery::new();
        let mut g = gated(Block::Flush);
        let session_id = SessionId::new();
        let (key, params) = prepare(
            &server,
            &g.peer,
            binding("split", V1).await?,
            Query::Inspect { session_id },
        )?;
        let reply = server.stage_query(&g.peer, params, |b| b == key).await?;
        let mut wait = Box::pin(g.wire.deliver(1, reply));
        pending(&mut wait);
        g.blocked.await?;
        let Progress::More(assembly) =
            Assembly::start(V1, session_id, response(&mut g.reader, 1).await?)?
        else {
            return Err("expected multiple chunks".into());
        };
        let mut early = Box::pin(server.stage_read(&g.peer, assembly.request(), |b| b == key));
        pending(&mut early);
        assert_eq!(server.inspections.available_permits(), 1);
        assert!(matches!(
            server
                .stage_read(&g.peer, assembly.request(), |_| true)
                .await,
            Err(Refusal::Invalid)
        ));

        if cause == "discard" {
            drop(wait);
            timeout(Duration::from_secs(1), g.peer.closed()).await?;
        } else {
            g.release.send(()).map_err(|_| "lost writer")?;
            wait.await?;
            match cause {
                "abandoned" => drop(early),
                "shutdown" => server.shutdown().await?,
                _ => {
                    tokio::time::pause();
                    tokio::time::advance(Duration::from_secs(301)).await;
                    tokio::time::resume();
                }
            }
        }
        // Do not repoll the early request to help cleanup.
        assert!(server.sweep().is_empty());
        assert_eq!(server.inspections.available_permits(), 2, "{cause}");
        released(&server).await?;
        if cause == "abandoned" {
            assert!(matches!(
                server
                    .stage_read(&g.peer, assembly.request(), |_| true)
                    .await,
                Err(Refusal::Invalid)
            ));
        }
        server.shutdown().await?;
    }
    Ok(())
}
