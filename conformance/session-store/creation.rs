//! Gated Store replies establish ordering, not crash durability.
use super::super::super::live::{entry, id};
use super::super::{
    Failure, Refusal,
    peer::{child, handoff},
};
use super::{
    CreateError::{Created, NotSent, Settled, Unconfirmed},
    Creation, Phase,
};
use moly_protocol::store::{Code, Command, Durability};
use moly_store_client::{Config, Error};
use serde_json::json;
use std::{path::Path, task::Waker, time::Duration};
use tokio::{net::TcpListener, time::timeout};

type Test<T = ()> = Result<T, Box<dyn std::error::Error + Send + Sync>>;
const LIMIT: Duration = Duration::from_secs(15);

async fn begin(scenario: &str, marker: &Path, port: u16) -> Test<Creation> {
    let mut command = child::fixture("creation.py").await?;
    command.args.extend([
        scenario.into(),
        marker.to_str().ok_or("marker")?.into(),
        port.to_string(),
    ]);
    let binding = Config {
        command,
        namespace: "fixture".into(),
        options: json!({}),
        durability: if scenario == "local" {
            Durability::Volatile
        } else {
            Durability::ProcessCrash
        },
    };
    Ok(Creation::begin(
        binding,
        Some("synthetic-store".into()),
        42,
    )?)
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
        assert!(
            matches!(creation.finish().await, Err(NotSent(Failure::Store(e))) if e == expected)
        );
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
        let gate = timeout(LIMIT, child::cancel(creation.finish(), &listener)).await??;
        assert_eq!(matches!(creation.phase, Phase::Creating(_)), i == 0);
        matches_request(&creation, &marker)?;
        assert!(serde_json::to_vec(&creation.command)? == original);
        tokio::select! {
            biased;
            _ = creation.finish() => panic!("returned writer before receipt"),
            () = std::future::ready(()) => {}
        }
        drop(gate);
    }
    let mut writer = timeout(LIMIT, creation.finish()).await??;
    assert!(std::sync::Arc::ptr_eq(&creation.binding, &writer.binding));
    assert!(writer.view.entries.is_empty());
    assert_eq!(writer.view.grant.guaranteed_commits, 3);
    assert!(matches!(creation.finish().await, Err(Settled)));
    writer.release().await?;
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
            drop(timeout(LIMIT, child::cancel(creation.finish(), &listener)).await??);
        }
        let Err(error) = creation.finish().await else {
            return Err("unconfirmed writer".into());
        };
        assert!(!format!("{error:?} {error}").contains("synthetic-store"));
        let expected = if scenario == "collision" {
            Error::Unconfirmed(Code::AlreadyExists)
        } else {
            Error::Uncertain
        };
        assert!(matches!(error, Unconfirmed(Failure::Store(e)) if e == expected));
        assert!(matches!(creation.finish().await, Err(Settled)));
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
        let Err(Created(reason)) = creation.finish().await else {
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
        assert!(matches!(creation.finish().await, Err(Settled)));
        matches_request(&creation, &marker)?;
    }
    Ok(())
}

#[tokio::test]
async fn a_fresh_claim_with_no_budget_does_not_authorize_input() -> Test {
    let dir = tempfile::tempdir()?;
    let mut creation = begin("empty_budget", &dir.path().join("marker"), 0).await?;
    let mut writer = creation.finish().await?;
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
    let gate = timeout(LIMIT, child::cancel(creation.finish(), &listener)).await??;
    let Phase::Acquiring(job) = &mut creation.phase else {
        return Err("missing load".into());
    };
    let _closed = timeout(LIMIT, handoff::close_queued(job, &listener, gate, signal)).await??;
    assert!(matches!(
        creation.finish().await,
        Err(Created(Failure::Fenced))
    ));
    assert!(matches!(creation.finish().await, Err(Settled)));
    Ok(())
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
    assert!(matches!(creation.finish().await, Err(NotSent(_))));
    let original = serde_json::to_vec(&creation.command)?;
    creation.phase = Phase::Creating(lost());
    assert!(matches!(
        creation.finish().await,
        Err(Unconfirmed(Failure::WorkerLost))
    ));
    assert!(matches!(creation.finish().await, Err(Settled)));
    creation.phase = Phase::Acquiring(lost());
    assert!(matches!(
        creation.finish().await,
        Err(Created(Failure::WorkerLost))
    ));
    assert!(matches!(creation.finish().await, Err(Settled)));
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
    let mut writer = creation.finish().await?;
    drop(timeout(LIMIT, child::ready(&listener)).await??);
    assert!(matches!(
        timeout(LIMIT, writer.wait_for_loss()).await?,
        Failure::Store(Error::Unavailable)
    ));
    assert!(writer.is_fenced());
    Ok(())
}
