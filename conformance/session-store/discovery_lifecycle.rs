//! Private Server composition. No Client method enables discovery.
use super::super::Host;
use super::*;
use crate::{core::Server, transport::supervise};
use std::{
    io,
    sync::Arc,
    task::{Context, Waker},
};
use tokio::time::timeout;

fn enabled() -> Test<Server> {
    let mut server = Server::with_local_executor(None)?;
    Arc::get_mut(&mut server.0)
        .ok_or("shared during construction")?
        .discovery = Some(Host::start());
    Ok(server)
}

fn host(server: &Server) -> &Host {
    server.discovery().expect("enabled by fixture")
}

#[tokio::test(start_paused = true)]
async fn one_registry_per_enabled_server_not_per_clone_or_connection() -> Test {
    assert!(Server::new()?.discovery().is_none());
    assert!(Server::with_local_executor(None)?.discovery().is_none());
    let server = enabled()?;
    let other = enabled()?;
    let clone = server.clone();
    let (one, _) = Connection::new();
    let (two, _) = Connection::new();
    let state = &host(&server).state;
    assert!(Arc::ptr_eq(state, &host(&clone).state));
    let mut staged = Vec::new();
    for _ in 0..8 {
        staged.push(state.stage_offer(&one, offer(V2))?);
    }
    assert!(matches!(
        host(&clone).state.stage_offer(&two, offer(V1)),
        Err(Refusal::Full)
    ));
    host(&other).state.negotiate(&two, offer(V1))?;
    drop(staged);
    state.negotiate(&one, offer(V2))?;
    host(&clone).state.negotiate(&two, offer(V1))?;
    server.disconnect(&one).await;
    // No further calls into the registry to drive lazy reclamation.
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(state.pending.lock().expect("test lock").len(), 1);
    assert!(!state.workers.shutdown.is_cancelled());
    tokio::time::sleep(Duration::from_secs(30)).await;
    assert!(state.pending.lock().expect("test lock").is_empty());
    clone.shutdown();
    assert!(host(&server).settled().await);
    assert!(host(&clone).settled().await);
    host(&other).state.negotiate(&two, offer(V2))?;
    other.shutdown();
    assert!(host(&other).settled().await);
    Ok(())
}

#[tokio::test]
async fn dropping_the_service_stops_work_even_with_a_surviving_server_clone() -> Test {
    for polled in [false, true] {
        let server = enabled()?;
        let state = &host(&server).state;
        let (peer, _) = Connection::new();
        state.negotiate(&peer, offer(V2))?;
        let endpoint = crate::tests::Endpoint::new()?;
        let listener = crate::transport::local::Listener::bind(&endpoint.name)?;
        let mut running = Box::pin(crate::transport::serve(
            server.clone(),
            listener,
            tokio_util::sync::CancellationToken::new(),
        ));
        if polled {
            assert!(
                running
                    .as_mut()
                    .poll(&mut Context::from_waker(Waker::noop()))
                    .is_pending()
            );
        }
        drop(running);
        assert!(state.workers.shutdown.is_cancelled());
        assert!(state.workers.slots.is_closed());
        assert!(matches!(state.reserve(), Err(Refusal::Closed)));
        assert!(state.pending.lock().expect("test lock").is_empty());
        assert!(matches!(
            state.stage_offer(&peer, offer(V1)),
            Err(Refusal::Closed)
        ));
        assert!(timeout(Duration::from_secs(5), host(&server).settled()).await?);
    }
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_failed_listener_cannot_report_before_worker_settlement() -> Test {
    let server = enabled()?;
    let state = &host(&server).state;
    let (peer, _) = Connection::new();
    let held = state.workers.tracked.token();
    let mut service = Box::pin(supervise(server.clone(), async {
        Err(io::ErrorKind::ConnectionAborted.into())
    }));
    assert!(
        service
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    );
    assert!(state.workers.shutdown.is_cancelled());
    assert_eq!(
        state.workers.run(&peer, None, async |_| Ok(())).await,
        Err(Fault::Closed)
    );
    // Let the independent supervisor run while the tracker is held.
    // The first pending poll alone does not prove it waited for work.
    assert!(timeout(Duration::from_secs(1), &mut service).await.is_err());
    drop(held);
    let error = timeout(Duration::from_secs(5), service)
        .await?
        .expect_err("lost listener failure");
    assert_eq!(error.kind(), io::ErrorKind::ConnectionAborted);
    assert!(host(&server).settled().await);
    Ok(())
}

#[tokio::test]
async fn serving_owns_shutdown_but_an_individual_disconnect_does_not() -> Test {
    use crate::{
        tests::Endpoint,
        transport::{self, Peer, local},
    };
    use tokio_util::sync::CancellationToken;

    timeout(Duration::from_secs(15), async {
        for exit in ["drop", "signal", "server"] {
            let server = enabled()?;
            let endpoint = Endpoint::new()?;
            let listener = local::Listener::bind(&endpoint.name)?;
            let stop = CancellationToken::new();
            let service = tokio::spawn(transport::serve(server.clone(), listener, stop.clone()));
            let (peer, inbox) = Peer::spawn(local::connect(&endpoint.name).await?);
            peer.request("initialize", json!({"protocol_version":3}))
                .await?;
            let error = peer
                .request("saved.discovery.negotiate", offer(V2))
                .await
                .expect_err("public discovery route");
            assert!(matches!(error, transport::Error::Remote(e) if e.code == "unknown_method"));
            assert_eq!(
                peer.request("config.get", Value::Null).await?["revision"],
                0
            );
            drop(inbox);

            let (other, _inbox) = Peer::spawn(local::connect(&endpoint.name).await?);
            other
                .request("initialize", json!({"protocol_version":3}))
                .await?;
            let state = &host(&server).state;
            assert!(!state.workers.shutdown.is_cancelled());
            let charge = state.listings.clone().try_acquire_owned()?;
            match exit {
                "signal" => stop.cancel(),
                "server" => server.shutdown(),
                _ => service.abort(),
            }
            host(&server).stopped().await;
            other.closed().await;
            if exit == "drop" {
                assert!(
                    service
                        .await
                        .expect_err("expected cancelled service")
                        .is_cancelled()
                );
                drop(charge);
            } else {
                assert!(!service.is_finished());
                drop(charge);
                service.await??;
            }
            assert!(host(&server).settled().await);
            #[cfg(unix)]
            assert!(!std::path::Path::new(&endpoint.name).exists());
        }
        Test::Ok(())
    })
    .await?
}

#[tokio::test]
async fn final_owner_stops_maintenance_without_a_waiter() -> Test {
    let server = enabled()?;
    let state = host(&server).state.clone();
    let mut finished = host(&server).drained.clone();
    let (peer, _) = Connection::new();
    state.negotiate(&peer, offer(V1))?;
    let clone = server.clone();
    drop(server);
    assert!(!state.workers.shutdown.is_cancelled());
    drop(clone);
    assert!(state.workers.shutdown.is_cancelled());
    assert!(state.pending.lock().expect("test lock").is_empty());
    assert!(*timeout(Duration::from_secs(2), finished.wait_for(|v| *v)).await??);
    Ok(())
}

#[test]
fn losing_the_maintenance_runtime_does_not_leave_a_live_host() -> Test {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let server = runtime.block_on(async { enabled() })?;
    let state = &host(&server).state;
    let (peer, _) = Connection::new();
    state.negotiate(&peer, offer(V1))?;
    drop(runtime);
    assert!(state.workers.slots.is_closed());
    assert!(state.pending.lock().expect("test lock").is_empty());
    assert!(matches!(
        state.stage_offer(&peer, offer(V1)),
        Err(Refusal::Closed)
    ));
    assert!(host(&server).drained.has_changed().is_err());
    assert!(!*host(&server).drained.borrow());
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn repeated_shutdown_cannot_restart_or_split_the_drain_budget() -> Test {
    use tokio::time::Instant;
    for kind in ["reply", "inspection", "listing"] {
        let server = enabled()?;
        let h = host(&server);
        let held = h.state.workers.tracked.token();
        let pool = match kind {
            "reply" => &h.state.replies,
            "inspection" => &h.state.inspections,
            _ => &h.state.listings,
        };
        let slot = pool.clone().try_acquire_owned()?;
        let start = Instant::now();
        server.shutdown();
        tokio::time::sleep(Duration::from_secs(4)).await;
        server.shutdown();
        assert!(h.drained.has_changed().is_ok());
        assert!(!*h.drained.borrow());
        drop(held);
        // Waiting for outstanding results must use the remainder after
        // worker drain, not a fresh five seconds for each kind of charge.
        assert!(
            !timeout(Duration::from_secs(2), h.settled()).await?,
            "{kind}"
        );
        assert!(start.elapsed() >= Duration::from_secs(5));
        drop(slot);
        server.shutdown();
        assert!(!h.settled().await);
    }
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn late_supervisor_cannot_confirm_after_the_absolute_deadline() -> Test {
    let server = enabled()?;
    server.shutdown();
    // The first supervisor poll will find both a ready tracker and
    // an elapsed deadline. It must not confirm late settlement.
    tokio::time::advance(Duration::from_secs(5)).await;
    assert!(!host(&server).settled().await);
    Ok(())
}

#[tokio::test]
async fn unconfirmed_workers_are_reported_alongside_any_listener_failure() -> Test {
    use moly_store_client::discovery::Failure;
    for failed in [false, true] {
        let server = enabled()?;
        let h = host(&server);
        let (peer, _) = Connection::new();
        assert_eq!(
            h.state
                .workers
                .run(&peer, None, async |_| Err::<(), _>(
                    Failure::LaunchUnconfirmed
                ))
                .await,
            Err(Fault::Unconfirmed)
        );
        // A lost worker must not short-circuit cleanup of another
        // observation that can still release its own reply slot.
        h.state.workers.tracked.close();
        timeout(Duration::from_secs(5), h.state.workers.tracked.wait()).await?;
        tokio::time::pause();
        let slot = h.state.reserve()?;
        let mut result = Box::pin(supervise(server.clone(), async {
            if failed {
                Err(io::ErrorKind::PermissionDenied.into())
            } else {
                Ok(())
            }
        }));
        assert!(
            result
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        assert!(
            timeout(Duration::from_secs(1), &mut result).await.is_err(),
            "abandoned other replies"
        );
        drop(slot);
        let error = timeout(Duration::from_secs(1), result)
            .await?
            .expect_err("confirmed despite lost capacity");
        tokio::time::resume();
        assert_eq!(error.to_string(), "discovery settlement unconfirmed");
        let source = error
            .get_ref()
            .and_then(|e| e.source())
            .and_then(|e| e.downcast_ref::<io::Error>());
        assert_eq!(
            source.map(io::Error::kind),
            failed.then_some(io::ErrorKind::PermissionDenied)
        );
        assert!(!h.settled().await);
    }
    Ok(())
}

#[tokio::test]
async fn dropping_the_only_waiter_does_not_abort_child_or_reply_cleanup() -> Test {
    use crate::{
        tests::{child, gate},
        transport::{Peer, read_frame},
    };
    use tokio::io::{AsyncBufReadExt, BufReader, duplex};

    timeout(Duration::from_secs(20), async {
        let server = enabled()?;
        let h = host(&server);
        let state = &h.state;
        let (stream, remote) = duplex(1);
        let (wire, _inbox) = Peer::spawn(stream);
        let (peer, _) = Connection::with_close(wire.close_token());
        let mut reader = BufReader::new(remote);
        wire.event("earlier", Value::Null).await?;
        assert_eq!(reader.fill_buf().await?.len(), 1);

        // Keep one snapshot idle, another request inside a pinned Store
        // read, and an offer behind a blocked ordinary event.
        let _idle = inspect(state, &peer, V1).await?;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let mut config = binding("read_gate", V2).await?;
        config
            .command
            .args
            .push(listener.local_addr()?.port().to_string());
        let (key, params) = prepare(
            state,
            &peer,
            config,
            Query::Inspect {
                session_id: SessionId::new(),
            },
        )?;
        let mut job = Box::pin(state.stage_query(&peer, params, |b| b == key));
        let mut socket = tokio::select! {
            _ = &mut job => return Err("early inspection completion".into()),
            ready = child::ready(&listener) => ready?,
        };
        let reply = state.stage_offer(&peer, offer(V2))?;
        let mut delivery = Box::pin(wire.deliver(1, reply));
        let mut cx = Context::from_waker(Waker::noop());
        assert!(delivery.as_mut().poll(&mut cx).is_pending());
        assert_eq!(state.replies.available_permits(), 6);
        assert_eq!(state.inspections.available_permits(), 0);

        let mut service = Box::pin(supervise(server.clone(), async {
            Err(io::ErrorKind::ConnectionAborted.into())
        }));
        assert!(service.as_mut().poll(&mut cx).is_pending());
        drop(service);
        assert!(state.pending.lock().expect("test lock").is_empty());
        // Keep both requesters alive and unpolled until observing child
        // socket closure. The socket alone is not evidence of reaping.
        gate::child_stopped(&mut socket).await?;
        assert_eq!(state.inspections.available_permits(), 1);
        drop(job);
        let mut report = h.drained.clone();
        assert!(*report.wait_for(|done| *done).await?);
        assert!(state.workers.tracked.is_empty());
        assert_eq!(state.workers.slots.available_permits(), 2);
        assert_eq!(state.inspections.available_permits(), 2);
        assert_eq!(state.replies.available_permits(), 8);
        assert!(delivery.await.is_err());
        wire.event("later", Value::Null).await?;
        for expected in ["earlier", "later"] {
            let frame = read_frame(&mut reader).await?.ok_or("missing event")?;
            assert!(matches!(frame.body, moly_protocol::Body::Event {event,..} if event==expected));
        }
        Test::Ok(())
    })
    .await?
}

#[tokio::test]
async fn teardown_discards_even_a_poisoned_table_without_panicking_again() -> Test {
    let state = Discovery::new();
    let (peer, _) = Connection::new();
    state.negotiate(&peer, offer(V2))?;
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _lock = state.pending.lock().expect("test lock");
        panic!("synthetic panic during registry update");
    }));
    assert!(result.is_err());
    state.close();
    assert!(state.workers.slots.is_closed());
    assert!(
        state
            .pending
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .is_empty()
    );
    Ok(())
}
