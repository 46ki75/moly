//! Agent Server discovery workers. Trusted fixtures, not Client authorization.
use super::{Fault, Next, Operation, Workers};
use crate::{
    core::Connection,
    tests::{Test, child, gate},
};
use moly_protocol::{
    SessionId,
    saved::{
        Assembly, Progress,
        catalog::{Pages, Scan},
    },
    store::{
        Code, HistoryVersion,
        discovery::{Integrity, Item, Scope},
    },
};
use moly_store_client::{
    Error,
    discovery::{Config, Failure},
};
use serde_json::json;
use std::time::Duration;
use tokio::{net::TcpListener, sync::oneshot, time::timeout};

pub(super) async fn binding(scenario: &str, history: HistoryVersion) -> Test<Config> {
    let mut command = child::fixture("discovery_peer.py").await?;
    command
        .args
        .extend([scenario.to_owned(), history.number().to_string()]);
    Ok(Config {
        command,
        history,
        namespace: "fixture".into(),
        options: json!({"synthetic":true}),
    })
}

fn list() -> Test<Operation> {
    Ok(Operation::List(Scan::new(Scope::All, 1)?, None))
}

#[tokio::test]
async fn worker_projects_a_page_and_validated_inspection_without_a_provider() -> Test {
    let workers = Workers::new();
    let (connection, _) = Connection::new();
    for history in [HistoryVersion::V1, HistoryVersion::V2] {
        let (reply, next) = workers
            .observe(&connection, binding("all", history).await?, list()?)
            .await?;
        assert!(next.is_none());
        let page = Pages::start(Scope::All, 1, reply)?;
        assert!(matches!(
            &page.items[..],
            [Item::Problem {
                code: Code::Unavailable,
                ..
            }]
        ));
        assert!(page.next.is_none() && !page.unverified_scope);
        let id = SessionId::new();
        let inspect = || Operation::Inspect(id);
        let (reply, next) = workers
            .observe(&connection, binding("warned", history).await?, inspect())
            .await?;
        assert!(next.is_none());
        let Progress::Complete(data) = Assembly::start(history, id, reply)? else {
            return Err("incomplete".into());
        };
        assert!(matches!(
            data.view.integrity,
            Integrity::LaterWritesMayBeLost {
                verified_bytes: 909
            }
        ));
        assert!(data.snapshot.starts_with('\t') && data.snapshot.ends_with('\n'));
        for (scenario, expected) in [
            ("denied", Error::Rejected(Code::Denied)),
            ("duplicate", Error::Protocol),
            ("legacy", Error::Incompatible),
        ] {
            let failure = workers
                .observe(&connection, binding(scenario, history).await?, inspect())
                .await
                .err();
            assert_eq!(failure, Some(Fault::Store(expected)));
        }
    }
    workers.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn worker_retains_the_real_cursor_and_the_original_warned_bytes() -> Test {
    let workers = Workers::new();
    let (connection, _) = Connection::new();
    let history = HistoryVersion::V2;
    let scope = Scope::Workspace {
        workspace: "A".into(),
    };
    let cursor = SessionId("00000000-0000-0000-0000-000000000001".parse()?);
    let (first, continuation) = Scan::new(scope.clone(), 2)?.finish(vec![], true, Some(cursor))?;
    let client = Pages::start(scope, 2, first)?.next.ok_or("first")?;
    let scan = continuation.ok_or("no cursor")?.resume(client.request())?;
    let (reply, next) = workers
        .observe(
            &connection,
            binding("filtered", history).await?,
            Operation::List(scan, None),
        )
        .await?;
    let Some(Next::Catalog(retained)) = next else {
        return Err("no listing".into());
    };
    let page = client.push(reply)?;
    assert!(page.unverified_scope && page.items.is_empty());
    let scan = retained.resume(page.next.ok_or("no continuation")?.request())?;
    let (filter, after, limit) = scan.query();
    assert!(matches!(filter, Scope::Workspace { workspace } if workspace == "A"));
    assert_eq!(after.ok_or("no progress")?.0.as_u128(), 2);
    assert_eq!(limit, 2);

    let id = SessionId::new();
    let (reply, next) = workers
        .observe(
            &connection,
            binding("split", history).await?,
            Operation::Inspect(id),
        )
        .await?;
    let Progress::More(assembly) = Assembly::start(history, id, reply)? else {
        return Err("short".into());
    };
    let Some(Next::Inspection(transfer)) = next else {
        return Err("missing transfer".into());
    };
    let (reply, last) = transfer.read(assembly.request())?;
    assert!(last.is_none());
    let Progress::Complete(data) = assembly.push(reply)? else {
        return Err("truncated".into());
    };
    assert!(matches!(
        data.view.integrity,
        Integrity::LaterWritesMayBeLost {
            verified_bytes: 909
        }
    ));
    assert!(data.snapshot.starts_with(&"\t".repeat(400_000)));
    workers.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn disconnect_dropped_request_and_shutdown_interrupt_a_pinned_read() -> Test {
    timeout(Duration::from_secs(30), async {
        for action in ["disconnect", "drop", "shutdown"] {
            let workers = Workers::new();
            let (connection, _) = Connection::new();
            let listener = TcpListener::bind("127.0.0.1:0").await?;
            let mut config = binding("read_gate", HistoryVersion::V2).await?;
            config
                .command
                .args
                .push(listener.local_addr()?.port().to_string());
            let mut job = Box::pin(workers.observe(
                &connection,
                config,
                Operation::Inspect(SessionId::new()),
            ));
            let mut peer = tokio::select! {
                _ = &mut job => return Err("early read completion".into()),
                peer = child::ready(&listener) => peer?,
            };
            match action {
                "disconnect" => connection.close(),
                "drop" => drop(job),
                _ => workers.shutdown().await?,
            }
            // Deliberately do not poll a waiting request to drive cancellation.
            gate::child_stopped(&mut peer).await?;
            workers.shutdown().await?;
        }
        Test::Ok(())
    })
    .await?
}

#[tokio::test]
async fn no_queue_or_reuse_before_settlement_even_after_dropping_the_wait() -> Test {
    timeout(Duration::from_secs(15), async {
        let workers = Workers::new();
        let (connection, _) = Connection::new();
        let (started, entered) = oneshot::channel();
        let (stopped, interrupted) = oneshot::channel();
        let (release, cleanup) = oneshot::channel();
        let mut job = Box::pin(workers.run(&connection, None, async move |stop| {
            let _ = started.send(());
            stop.wait().await;
            let _ = stopped.send(());
            let _ = cleanup.await;
            Err::<(), _>(Failure::Cancelled)
        }));
        tokio::select! {
            _ = &mut job => return Err("early return".into()),
            result = entered => result?,
        }
        // A second operation on this connection is independent.
        workers.run(&connection, None, async |_| Ok(())).await?;
        drop(job);
        interrupted.await?;
        let (other, _) = Connection::new();
        let spare = workers.slots.clone().try_acquire_owned()?;
        assert_eq!(
            workers.run(&other, None, async |_| Ok(())).await,
            Err(Fault::Busy)
        );
        let mut shutdown = std::pin::pin!(workers.shutdown());
        tokio::select! {
            biased;
            _ = &mut shutdown => return Err("did not drain".into()),
            () = std::future::ready(()) => (),
        }
        drop(spare);
        assert_eq!(
            workers.run(&other, None, async |_| Ok(())).await,
            Err(Fault::Closed)
        );
        release.send(()).map_err(|_| "cleanup was abandoned")?;
        shutdown.await?;
        Test::Ok(())
    })
    .await?
}

#[tokio::test]
async fn unknown_launch_cleanup_and_lost_worker_permanently_withhold_capacity() -> Test {
    for failure in [
        Some(Failure::LaunchUnconfirmed),
        Some(Failure::Cleanup {
            operation: Some(Error::Protocol),
            cleanup: Error::Timeout,
        }),
        None,
    ] {
        let workers = Workers::new();
        let (connection, _) = Connection::new();
        let result = workers
            .run(&connection, None, async move |_| match failure {
                Some(failure) => Err::<(), _>(failure),
                None => panic!("synthetic lost worker"),
            })
            .await;
        assert_eq!(result, Err(Fault::Unconfirmed));
        workers.run(&connection, None, async |_| Ok(())).await?;
        let _spare = workers.slots.clone().try_acquire_owned()?;
        assert_eq!(
            workers.run(&connection, None, async |_| Ok(())).await,
            Err(Fault::Busy)
        );
        assert_eq!(workers.shutdown().await, Err(Fault::Unconfirmed));
    }
    Ok(())
}

#[tokio::test]
async fn missing_executables_exhaust_the_pool_without_a_fallback() -> Test {
    let workers = Workers::new();
    let dir = tempfile::tempdir()?;
    let (first, _) = Connection::new();
    let (second, _) = Connection::new();
    for (connection, expected) in [
        (&first, Fault::Unconfirmed),
        (&second, Fault::Unconfirmed),
        (&first, Fault::Busy),
    ] {
        let mut config = binding("all", HistoryVersion::V1).await?;
        config.command.executable = dir
            .path()
            .join("absent.exe")
            .to_str()
            .ok_or("non-UTF-8 path")?
            .into();
        let error = workers.observe(connection, config, list()?).await.err();
        assert_eq!(error, Some(expected));
    }
    assert_eq!(workers.shutdown().await, Err(Fault::Unconfirmed));
    Ok(())
}

#[tokio::test]
async fn closed_connections_cannot_start_or_accept_an_observation() -> Test {
    let workers = Workers::new();
    let (connection, _) = Connection::new();
    let close = connection.clone();
    assert_eq!(
        workers
            .run(&connection, None, async move |_| {
                close.close();
                Ok(())
            })
            .await,
        Err(Fault::Closed)
    );
    let (started, entered) = oneshot::channel();
    assert_eq!(
        workers
            .run(&connection, None, async move |_| {
                let _ = started.send(());
                Ok(())
            })
            .await,
        Err(Fault::Closed)
    );
    workers.shutdown().await?;
    assert!(entered.await.is_err());
    Ok(())
}

#[tokio::test]
async fn worker_interrupts_at_the_transfer_deadline_without_requester_help() -> Test {
    let workers = Workers::new();
    let (connection, _) = Connection::new();
    let expires = tokio::time::Instant::now() + Duration::from_secs(60);
    let (start, gate) = oneshot::channel();
    let (report, observed) = oneshot::channel();
    let mut request = Box::pin(workers.run(&connection, Some(expires), async move |stop| {
        gate.await.map_err(|_| Error::Unavailable)?;
        // Only the worker's runtime advances. Register the timer first.
        tokio::time::pause();
        let mut wait = std::pin::pin!(stop.wait());
        tokio::select! {
            biased;
            () = &mut wait => return Err(Error::Unavailable.into()),
            () = std::future::ready(()) => (),
        }
        tokio::time::advance(Duration::from_secs(61)).await;
        let interrupted = tokio::select! {
            biased;
            () = &mut wait => true,
            () = std::future::ready(()) => false,
        };
        let _ = report.send((stop.deadline, stop.check(), interrupted));
        Err::<(), _>(Failure::Cancelled)
    }));
    tokio::select! {
        biased;
        _ = &mut request => return Err("early return".into()),
        () = std::future::ready(()) => (),
    }
    start.send(()).map_err(|_| "worker lost")?;
    // Keep the request alive and unpolled until the worker reports.
    let (deadline, status, interrupted) = timeout(Duration::from_secs(10), observed).await??;
    assert_eq!(deadline, expires);
    assert_eq!(status, Err(Fault::Timeout));
    assert!(interrupted);
    drop(request);
    workers.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn uncollected_success_and_expired_waits_cannot_publish_late() -> Test {
    let workers = Workers::new();
    let (connection, _) = Connection::new();
    let (send, gate) = oneshot::channel();
    let mut request = std::pin::pin!(workers.run(&connection, None, async move |_| {
        gate.await.map_err(|_| Error::Unavailable)?;
        Ok(())
    }));
    let _spare = workers.slots.clone().try_acquire_owned()?;
    // Force the worker to return *after* the first poll but before the
    // next, to exercise the channel rather than a running worker.
    tokio::select! {
        biased;
        _ = &mut request => return Err("unexpected early completion".into()),
        () = std::future::ready(()) => (),
    }
    send.send(()).map_err(|_| "worker lost")?;
    workers.tracked.close();
    timeout(Duration::from_secs(5), workers.tracked.wait()).await?;
    assert_eq!(
        workers.run(&connection, None, async |_| Ok(())).await,
        Err(Fault::Busy)
    );
    tokio::time::pause();
    tokio::time::advance(super::BUDGET).await;
    assert_eq!(request.await, Err(Fault::Timeout));
    assert_eq!(workers.slots.available_permits(), 1);
    workers.shutdown().await?;
    Ok(())
}

#[test]
fn blocking_pipe_work_stays_isolated_and_charged_through_shutdown() -> Test {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()?
        .block_on(async {
            let workers = Workers::new();
            let (connection, _) = Connection::new();
            let (opened, ready) = oneshot::channel();
            let (release_one, one) = oneshot::channel();
            let (release_two, two) = oneshot::channel();
            let mut request = Box::pin(workers.run(&connection, None, async move |_| {
                // Model both directions occupied independently of the exchange
                // future. Runtime teardown, not child reaping, joins these calls.
                let mut started = vec![];
                for gate in [one, two] {
                    let (start, wait) = oneshot::channel();
                    started.push(wait);
                    tokio::task::spawn_blocking(move || {
                        let _ = start.send(());
                        let _ = gate.blocking_recv();
                    });
                }
                for wait in started {
                    wait.await.map_err(|_| Error::Unavailable)?;
                }
                let _ = opened.send(());
                Ok(())
            }));
            timeout(Duration::from_secs(15), async {
                tokio::select! {
                    _ = &mut request => return Err("early return".into()),
                    result = ready => result?,
                }
                tokio::task::spawn_blocking(|| ()).await?;
                workers.run(&connection, None, async |_| Ok(())).await?;
                Test::Ok(())
            })
            .await??;
            tokio::time::pause();
            tokio::time::advance(super::BUDGET).await;
            assert_eq!(request.await, Err(Fault::Timeout));
            assert_eq!(workers.slots.available_permits(), 1);
            assert_eq!(workers.shutdown().await, Err(Fault::Unconfirmed));
            tokio::time::resume();
            release_one.send(()).map_err(|_| "pipe not retained")?;
            release_two.send(()).map_err(|_| "pipe not retained")?;
            workers.shutdown().await?;
            assert_eq!(workers.slots.available_permits(), 2);
            Test::Ok(())
        })
}
