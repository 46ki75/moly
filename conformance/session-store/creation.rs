//! Gated Store replies establish ordering, not crash durability.
use super::super::super::live::{entry, id};
use super::super::{
    Failure, Refusal,
    peer::{EXECUTION, child, configure, handoff, handoff::abandon_after_ready},
};
use super::{
    Association,
    CreateError::{Created, NotSent, Pending, Taken, Unconfirmed},
    Creation, Phase,
};
use crate::core::Server;
use moly_protocol::store::{Code, Command, Durability, discovery::MAX_WORKSPACE_BYTES};
use moly_store_client::{Config, Error};
use serde_json::json;
use std::{path::Path, task::Waker, time::Duration};
use tokio::{net::TcpListener, time::timeout};

type Test<T = ()> = Result<T, Box<dyn std::error::Error + Send + Sync>>;
const LIMIT: Duration = Duration::from_secs(15);

async fn binding(scenario: &str, marker: &Path, port: u16) -> Test<Config> {
    let mut command = child::fixture("creation.py").await?;
    command.args.extend([
        scenario.into(),
        marker.to_str().ok_or("marker")?.into(),
        port.to_string(),
    ]);
    Ok(Config {
        command,
        namespace: "fixture".into(),
        options: json!({}),
        durability: if scenario == "local" {
            Durability::Volatile
        } else {
            Durability::ProcessCrash
        },
    })
}

fn prepare(server: &Server) -> Test<Association> {
    let pin = Association::prepare(server, |path| (path == EXECUTION).then(|| "tree-A".into()))?;
    assert!(pin.execution() == EXECUTION);
    Ok(pin)
}

async fn begin(scenario: &str, marker: &Path, port: u16) -> Test<Creation> {
    let server = Server::with_local_executor(None)?;
    configure(&server, EXECUTION)?;
    Ok(Creation::begin(
        &server,
        prepare(&server)?,
        binding(scenario, marker, port).await?,
        Some("synthetic-store".into()),
        42,
    )?)
}

#[test]
fn creation_requires_a_resolved_discoverable_workspace() -> Test {
    let server = Server::with_local_executor(None)?;
    assert!(matches!(
        Association::prepare(&server, |_| panic!("resolved an unset workspace")),
        Err(Failure::Workspace)
    ));
    configure(&server, EXECUTION)?;
    let full = "λ".repeat(MAX_WORKSPACE_BYTES / 2);
    for key in [None, Some(String::new()), Some(format!("{full}a"))] {
        assert!(matches!(
            Association::prepare(&server, |_| key),
            Err(Failure::Workspace)
        ));
    }
    let pin = Association::prepare(&server, |_| Some(full.clone()))?;
    assert!(pin.execution() == EXECUTION && pin.workspace == full);
    Ok(())
}

#[test]
fn creation_rechecks_the_exact_server_and_revision_before_launch() -> Test {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let dir = tempfile::tempdir()?;
    let marker = dir.path().join("marker");
    let server = Server::with_local_executor(None)?;
    let other = Server::with_local_executor(None)?;
    configure(&server, EXECUTION)?;
    configure(&other, EXECUTION)?;
    let foreign = prepare(&server)?;
    let original = prepare(&server)?;
    let during = Association::prepare(&server, |path| {
        // Resolution must not run under the configuration lock.
        assert!(server.0.config.try_lock().is_ok());
        configure(&server, &format!("{path}-changed")).expect("synthetic configuration");
        configure(&server, path).expect("same path again, different revision");
        Some("tree-A".into())
    })?;
    // Independently exercise the exact directory check by injecting drift
    // without an ordinary apply (which would also change the revision).
    let drift = Server::with_local_executor(None)?;
    configure(&drift, EXECUTION)?;
    let before_drift = prepare(&drift)?;
    drift
        .0
        .config
        .lock()
        .map_err(|_| "config lock")?
        .config
        .as_mut()
        .ok_or("config")?
        .workspace
        .push_str("-changed");
    let stopped = Server::with_local_executor(None)?;
    configure(&stopped, EXECUTION)?;
    let before_stop = prepare(&stopped)?;
    stopped.shutdown();
    for (target, pin) in [
        (&other, foreign),
        (&server, original),
        (&server, during),
        (&drift, before_drift),
        (&stopped, before_stop),
    ] {
        let config = runtime.block_on(binding("idle", &marker, 0))?;
        // No ambient runtime here: even scheduling the worker would fail.
        assert!(matches!(
            Creation::begin(target, pin, config, None, 0),
            Err(Failure::StaleWorkspace)
        ));
    }
    assert!(!marker.try_exists()?);
    Ok(())
}

#[tokio::test]
async fn a_new_configuration_cannot_retarget_admitted_creation() -> Test {
    let dir = tempfile::tempdir()?;
    let marker = dir.path().join("marker");
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let config = binding("reconfigure", &marker, listener.local_addr()?.port()).await?;
    let server = Server::with_local_executor(None)?;
    configure(&server, EXECUTION)?;
    let mut creation = Creation::begin(
        &server,
        prepare(&server)?,
        config,
        Some("synthetic-store".into()),
        42,
    )?;
    let gate = timeout(LIMIT, child::ready(&listener)).await??;
    assert!(std::fs::read(&marker)?.is_empty());
    configure(&server, &format!("{EXECUTION}-changed"))?;
    drop(gate);
    timeout(LIMIT, creation.wait()).await?;
    let mut writer = creation.take_result()?;
    matches_request(&creation, &marker)?;
    assert!(writer.view.recording.history.header.workspace.as_deref() == Some("tree-A"));
    writer.release().await?;
    Ok(())
}

fn matches_request(creation: &Creation, marker: &Path) -> Test {
    let Command::Create {
        session_id,
        operation_id,
        header,
    } = &creation.command
    else {
        return Err("missing original creation".into());
    };
    let received = std::fs::read_to_string(marker)?;
    assert!(received == format!("{} {}", session_id, operation_id.0));
    assert!(!header.contains("synthetic-store"));
    assert_eq!(creation.binding.namespace, "fixture");
    Ok(())
}

#[tokio::test]
async fn creation_requires_a_persistent_binding_before_dispatch() -> Test {
    let dir = tempfile::tempdir()?;
    for scenario in ["local", "volatile"] {
        let marker = dir.path().join(scenario);
        let mut creation = begin(scenario, &marker, 0).await?;
        let expected = if scenario == "local" {
            Error::InvalidConfig
        } else {
            Error::Incompatible
        };
        creation.wait().await;
        assert!(matches!(creation.take_result(), Err(NotSent(Failure::Store(e))) if e == expected));
        if scenario == "local" {
            assert!(!marker.exists());
        } else {
            assert!(std::fs::read(marker)?.is_empty());
        }
    }
    Ok(())
}

#[tokio::test]
async fn dropped_waiters_never_cancel_creation_acquisition_or_empty_read() -> Test {
    let dir = tempfile::tempdir()?;
    let marker = dir.path().join("intent");
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let mut creation = begin("gated", &marker, listener.local_addr()?.port()).await?;
    let original = serde_json::to_vec(&creation.command)?;
    for i in 0..3 {
        let gate = timeout(LIMIT, child::cancel(creation.wait(), &listener)).await??;
        assert_eq!(matches!(creation.phase, Phase::Creating(_)), i == 0);
        assert!(matches!(creation.take_result(), Err(Pending)));
        matches_request(&creation, &marker)?;
        assert!(serde_json::to_vec(&creation.command)? == original);
        tokio::select! {
            biased;
            _ = creation.wait() => panic!("settled before receipt"),
            () = std::future::ready(()) => {}
        }
        drop(gate);
    }
    timeout(LIMIT, creation.wait()).await?;
    let mut writer = creation.take_result()?;
    assert!(std::sync::Arc::ptr_eq(&creation.binding, &writer.binding));
    assert!(writer.view.entries.is_empty());
    assert_eq!(writer.view.grant.guaranteed_commits, 3);
    assert!(matches!(creation.take_result(), Err(Taken)));
    writer.release().await?;
    Ok(())
}

#[tokio::test]
async fn a_completed_wait_does_not_take_the_only_writer() -> Test {
    let dir = tempfile::tempdir()?;
    let marker = dir.path().join("marker");
    let mut creation = begin("empty_budget", &marker, 0).await?;
    abandon_after_ready(creation.wait()).await?;
    matches_request(&creation, &marker)?;
    creation.wait().await;
    let mut writer = creation.take_result()?;
    assert!(std::sync::Arc::ptr_eq(&creation.binding, &writer.binding));
    assert_eq!(writer.view.grant.guaranteed_commits, 0);
    creation.wait().await;
    assert!(matches!(creation.take_result(), Err(Taken)));
    writer.release().await?;
    Ok(())
}

#[tokio::test]
async fn a_completed_wait_does_not_erase_the_creation_outcome() -> Test {
    let dir = tempfile::tempdir()?;
    for scenario in ["local", "collision", "contended"] {
        let marker = dir.path().join(scenario);
        let mut creation = begin(scenario, &marker, 0).await?;
        let original = serde_json::to_vec(&creation.command)?;
        abandon_after_ready(creation.wait()).await?;
        creation.wait().await;
        let outcome = creation.take_result();
        assert!(matches!(creation.take_result(), Err(Taken)));
        match scenario {
            "local" => assert!(matches!(
                outcome,
                Err(NotSent(Failure::Store(Error::InvalidConfig)))
            )),
            "collision" => assert!(matches!(
                outcome,
                Err(Unconfirmed(Failure::Store(Error::Unconfirmed(
                    Code::AlreadyExists
                ))))
            )),
            _ => assert!(matches!(
                outcome,
                Err(Created(Failure::Store(Error::Rejected(Code::InUse))))
            )),
        }
        assert!(serde_json::to_vec(&creation.command)? == original);
        if scenario != "local" {
            matches_request(&creation, &marker)?;
        }
    }
    Ok(())
}

#[tokio::test]
async fn unconfirmed_creation_keeps_the_exact_intent_without_retry() -> Test {
    let dir = tempfile::tempdir()?;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    for scenario in ["lost", "wrong", "missing", "collision"] {
        let marker = dir.path().join(scenario);
        let mut creation = begin(scenario, &marker, listener.local_addr()?.port()).await?;
        let original = serde_json::to_vec(&creation.command)?;
        if scenario == "lost" {
            drop(timeout(LIMIT, child::cancel(creation.wait(), &listener)).await??);
        }
        creation.wait().await;
        let Err(error) = creation.take_result() else {
            return Err("unconfirmed writer".into());
        };
        assert!(!format!("{error:?} {error}").contains("synthetic-store"));
        let expected = if scenario == "collision" {
            Error::Unconfirmed(Code::AlreadyExists)
        } else {
            Error::Uncertain
        };
        assert!(matches!(error, Unconfirmed(Failure::Store(e)) if e == expected));
        assert!(matches!(creation.take_result(), Err(Taken)));
        matches_request(&creation, &marker)?;
        assert!(serde_json::to_vec(&creation.command)? == original);
    }
    Ok(())
}

#[tokio::test]
async fn a_durable_receipt_cannot_resume_an_intervening_tree_or_replace_a_claim() -> Test {
    let dir = tempfile::tempdir()?;
    for scenario in [
        "contended",
        "header",
        "advanced",
        "hidden",
        "selected",
        "read_failure",
    ] {
        let marker = dir.path().join(scenario);
        let mut creation = begin(scenario, &marker, 0).await?;
        creation.wait().await;
        let Err(Created(reason)) = creation.take_result() else {
            return Err("expected confirmed creation without a fresh writer".into());
        };
        match scenario {
            "contended" => assert!(matches!(
                reason,
                Failure::Store(Error::Rejected(Code::InUse))
            )),
            "header" => assert!(matches!(reason, Failure::Inconsistent)),
            "read_failure" => assert!(matches!(
                reason,
                Failure::Store(Error::Rejected(Code::Unavailable))
            )),
            _ => assert!(matches!(reason, Failure::Advanced)),
        }
        assert!(matches!(creation.take_result(), Err(Taken)));
        matches_request(&creation, &marker)?;
    }
    Ok(())
}

#[tokio::test]
async fn a_fresh_claim_with_no_budget_does_not_authorize_input() -> Test {
    let dir = tempfile::tempdir()?;
    let mut creation = begin("empty_budget", &dir.path().join("marker"), 0).await?;
    creation.wait().await;
    let mut writer = creation.take_result()?;
    assert_eq!(writer.view.grant.guaranteed_commits, 0);
    let start = entry(1, &json!({"kind":"start", "text":"synthetic"}));
    assert!(matches!(
        writer.commit(Some(id(1)), vec![start]).await,
        Err(Failure::Refused(Refusal::Capacity))
    ));
    writer.release().await?;
    Ok(())
}

#[tokio::test]
async fn loss_while_the_validated_writer_is_queued_prevents_handoff() -> Test {
    let dir = tempfile::tempdir()?;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let mut creation = begin(
        "handoff",
        &dir.path().join("marker"),
        listener.local_addr()?.port(),
    )
    .await?;
    let signal = handoff::Signal::new();
    creation.handoff = Waker::from(signal.clone());
    let gate = timeout(LIMIT, child::cancel(creation.wait(), &listener)).await??;
    let Phase::Acquiring(job) = &mut creation.phase else {
        return Err("missing load".into());
    };
    let _closed = timeout(LIMIT, handoff::close_queued(job, &listener, gate, signal)).await??;
    creation.wait().await;
    assert!(matches!(
        creation.phase,
        Phase::Complete(Some(Err(Created(Failure::Fenced))))
    ));
    assert!(matches!(
        creation.take_result(),
        Err(Created(Failure::Fenced))
    ));
    assert!(matches!(creation.take_result(), Err(Taken)));
    Ok(())
}

#[tokio::test]
async fn extraction_rechecks_loss_after_the_creation_wait_completes() -> Test {
    let dir = tempfile::tempdir()?;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let marker = dir.path().join("marker");
    let mut creation = begin("handoff", &marker, listener.local_addr()?.port()).await?;
    let gate = timeout(LIMIT, child::cancel(creation.wait(), &listener)).await??;
    // The worker has already captured the no-op waker. Observe the
    // reader armed by consumption of its result, not by the worker.
    let signal = handoff::Signal::new();
    creation.handoff = Waker::from(signal.clone());
    drop(gate);
    abandon_after_ready(creation.wait()).await?;
    assert!(matches!(&creation.phase, Phase::Complete(Some(Ok(w))) if !w.is_fenced()));

    // Hold the process alive after closing stdout. Do not wait again:
    // taking the result must independently check the retained claim.
    let _closed = timeout(LIMIT, handoff::close_armed(&listener, signal)).await??;
    assert!(matches!(
        creation.take_result(),
        Err(Created(Failure::Fenced))
    ));
    assert!(matches!(creation.take_result(), Err(Taken)));
    matches_request(&creation, &marker)
}

#[tokio::test]
async fn activation_rechecks_loss_after_fresh_creation() -> Test {
    use super::super::mailbox::Mailbox;

    let dir = tempfile::tempdir()?;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let marker = dir.path().join("marker");
    let mut creation = begin("handoff", &marker, listener.local_addr()?.port()).await?;
    drop(timeout(LIMIT, child::cancel(creation.wait(), &listener)).await??);
    timeout(LIMIT, creation.wait()).await?;
    let mut writer = creation.take_result()?;
    let _closed = timeout(LIMIT, handoff::lose_idle(&mut writer, &listener)).await??;
    let Err(refused) = Mailbox::new(*writer) else {
        return Err("activated a lost fresh writer".into());
    };
    let w = refused.writer;
    assert!(w.is_fenced() && !w.retired && w.pending.is_none());
    assert!(w.view.entries.is_empty() && w.view.grant.summary.revision.0 == 0);
    assert!(
        matches!(&creation.command, Command::Create { header, .. } if *header == w.view.grant.header)
    );
    assert!(matches!(creation.take_result(), Err(Taken)));
    matches_request(&creation, &marker)
}

#[tokio::test]
async fn worker_loss_preserves_the_last_known_creation_boundary() -> Test {
    // Inject a failed join at each boundary. Aborting a running blocking
    // worker would not reliably stop it. No Store is launched in this test.
    fn lost<T: Send + 'static>() -> tokio::task::JoinHandle<T> {
        let job = tokio::spawn(std::future::pending());
        job.abort();
        job
    }
    let dir = tempfile::tempdir()?;
    let mut creation = begin("local", &dir.path().join("marker"), 0).await?;
    creation.wait().await;
    assert!(matches!(creation.take_result(), Err(NotSent(_))));
    let original = serde_json::to_vec(&creation.command)?;
    creation.phase = Phase::Creating(lost());
    abandon_after_ready(creation.wait()).await?;
    assert!(matches!(
        creation.take_result(),
        Err(Unconfirmed(Failure::WorkerLost))
    ));
    assert!(matches!(creation.take_result(), Err(Taken)));
    creation.phase = Phase::Acquiring(lost());
    abandon_after_ready(creation.wait()).await?;
    assert!(matches!(
        creation.take_result(),
        Err(Created(Failure::WorkerLost))
    ));
    assert!(matches!(creation.take_result(), Err(Taken)));
    assert!(serde_json::to_vec(&creation.command)? == original);
    Ok(())
}

#[tokio::test]
async fn the_host_can_monitor_the_fresh_writer_after_handoff() -> Test {
    let dir = tempfile::tempdir()?;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let mut creation = begin(
        "idle",
        &dir.path().join("marker"),
        listener.local_addr()?.port(),
    )
    .await?;
    creation.wait().await;
    let mut writer = creation.take_result()?;
    drop(timeout(LIMIT, child::ready(&listener)).await??);
    assert!(matches!(
        timeout(LIMIT, writer.wait_for_loss()).await?,
        Failure::Store(Error::Unavailable)
    ));
    assert!(writer.is_fenced());
    Ok(())
}
