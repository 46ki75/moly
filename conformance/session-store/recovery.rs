//! Distinguish an abandoned wait from loss of the owning Server.
use super::super::{
    Failure, Writer,
    peer::{
        child, config,
        handoff::{self, abandon_after_ready},
        inspect_attempt, interrupt,
    },
};
use super::{Completion, Phase, Recovery, Selection::SelectEnd};
use crate::core::recording::live::id;
use crate::tests::Test;
use moly_protocol::{
    SessionId,
    store::{Code, Command},
};
use moly_store_client::Error;
use std::{path::Path, task::Waker, time::Duration};
use tokio::{net::TcpListener, time::timeout};

const LIMIT: Duration = Duration::from_secs(15);

async fn gated(scenario: &str, marker: &Path, waker: Waker) -> Test<(Recovery, TcpListener)> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let mut binding = config(scenario, marker).await?;
    binding
        .command
        .args
        .push(listener.local_addr()?.port().to_string());
    let writer = Writer::open(binding, None, SessionId(id(100).0)).await?;
    let pin = inspect_attempt(&writer)?;
    let recovery = Recovery::begin_with(Box::new(writer), pin, interrupt(SelectEnd), 42, waker);
    Ok((recovery, listener))
}

async fn buffered(recovery: &mut Recovery) -> Result<Completion, Failure> {
    tokio::select! {
        biased;
        ready = recovery.wait() => ready.take(),
        () = std::future::ready(()) => panic!("lost recovery outcome"),
    }
}

async fn confirmed(recovery: &mut Recovery) -> Test<Box<Writer>> {
    let done = buffered(recovery).await?;
    done.outcome?;
    let writer = done.writer;
    assert!(writer.pending.is_none() && !writer.retired);
    assert_eq!(writer.view.grant.guaranteed_commits, 7);
    assert_eq!(writer.view.grant.summary.revision.0, 7);
    let entries = &writer.view.recording.history.entries;
    assert_eq!(entries.len(), 6);
    assert_eq!(writer.view.grant.summary.head, Some(entries[5].id));
    assert!(matches!(buffered(recovery).await, Err(Failure::Fenced)));
    Ok(writer)
}

#[tokio::test]
async fn dropping_a_recovery_wait_does_not_abandon_the_exchange() -> Test {
    let dir = tempfile::tempdir()?;
    let (mut recovery, listener) = gated(
        "recovery_gate",
        &dir.path().join("gate"),
        Waker::noop().clone(),
    )
    .await?;
    let gate = timeout(LIMIT, child::cancel(recovery.wait(), &listener)).await??;
    tokio::select! {
        biased;
        _ = recovery.wait() => panic!("ready before receipt"),
        () = std::future::ready(()) => {}
    }
    drop(gate);
    abandon_after_ready(recovery.wait()).await?;
    abandon_after_ready(recovery.wait()).await?;
    let mut writer = confirmed(&mut recovery).await?;
    assert!(!writer.is_fenced(), "lost the recovery exchange");
    assert!(writer.inspect_recovery()?.is_none());
    writer.release().await?;
    Ok(())
}

#[tokio::test]
async fn a_dispatched_rejection_stays_unconfirmed_after_a_dropped_wait() -> Test {
    let dir = tempfile::tempdir()?;
    let marker = dir.path().join("conflict");
    let binding = config("recovery_conflict", &marker).await?;
    let writer = Writer::open(binding, None, SessionId(id(100).0)).await?;
    let pin = inspect_attempt(&writer)?;
    let mut recovery = Recovery::begin(Box::new(writer), pin, interrupt(SelectEnd), 42);
    abandon_after_ready(recovery.wait()).await?;
    let done = buffered(&mut recovery).await?;
    assert!(matches!(
        done.outcome,
        Err(Failure::Store(Error::Unconfirmed(Code::RevisionConflict)))
    ));
    let writer = done.writer;
    assert!(writer.is_fenced());
    assert_eq!(writer.view.grant.summary.revision.0, 5);
    let ids = std::fs::read_to_string(marker)?;
    assert!(
        matches!(writer.pending, Some(Command::Commit { operation_id, .. })
        if ids.split_whitespace().next() == Some(operation_id.0.to_string().as_str()))
    );
    Ok(())
}

#[tokio::test]
async fn a_completed_local_refusal_still_fences_a_lost_writer() -> Test {
    let dir = tempfile::tempdir()?;
    let binding = config("idle", &dir.path().join("marker")).await?;
    let mut writer = Writer::open(binding, None, SessionId(id(100).0)).await?;
    let pin = writer.inspect_recovery()?.ok_or("missing review")?.pin;
    let client = writer.client.as_mut().ok_or("missing channel")?;
    assert_eq!(
        timeout(LIMIT, client.wait_for_loss()).await?,
        Error::Unavailable
    );
    assert!(!writer.is_fenced());
    // There is an open run but no dispatch to acknowledge.
    let mut recovery = Recovery::begin(Box::new(writer), pin, interrupt(SelectEnd), 42);
    abandon_after_ready(recovery.wait()).await?;
    let done = buffered(&mut recovery).await?;
    assert!(matches!(done.outcome, Err(Failure::InvalidRecovery)));
    assert!(
        done.writer.is_fenced(),
        "lost claim returned after local refusal"
    );
    assert!(done.writer.pending.is_none() && done.writer.view.entries.len() == 1);
    assert!(matches!(
        buffered(&mut recovery).await,
        Err(Failure::Fenced)
    ));
    Ok(())
}

#[tokio::test]
async fn loss_while_queued_fences_the_writer_before_collection_but_preserves_recovery() -> Test {
    let dir = tempfile::tempdir()?;
    let signal = handoff::Signal::new();
    let (mut recovery, listener) = gated(
        "recovery_eof",
        &dir.path().join("queued"),
        Waker::from(signal.clone()),
    )
    .await?;
    let gate = timeout(LIMIT, child::ready(&listener)).await??;
    let Phase::Pending(job) = &mut recovery.0 else {
        return Err("missing recovery worker".into());
    };
    let _closed = timeout(LIMIT, handoff::close_queued(job, &listener, gate, signal)).await??;
    abandon_after_ready(recovery.wait()).await?;
    assert!(matches!(&recovery.0, Phase::Complete(Some(Ok(done))) if done.writer.is_fenced()));
    assert!(confirmed(&mut recovery).await?.is_fenced());
    Ok(())
}

#[tokio::test]
async fn extraction_rechecks_loss_after_the_recovery_wait_completes() -> Test {
    let dir = tempfile::tempdir()?;
    let (mut recovery, listener) = gated(
        "recovery_eof",
        &dir.path().join("ready"),
        Waker::noop().clone(),
    )
    .await?;
    drop(timeout(LIMIT, child::ready(&listener)).await??);
    let ready = timeout(LIMIT, recovery.wait()).await?;
    let Some(Ok(done)) = ready.0 else {
        return Err("missing writer".into());
    };
    let _closed = timeout(LIMIT, handoff::lose_idle(&mut done.writer, &listener)).await??;
    let done = ready.take()?;
    done.outcome?;
    assert!(done.writer.is_fenced() && done.writer.pending.is_none());
    assert_eq!(done.writer.view.grant.summary.revision.0, 7);
    Ok(())
}

#[tokio::test]
async fn loss_of_the_worker_is_not_a_recovery_receipt_or_refusal() -> Test {
    // Inject a failed join without aborting a running blocking worker.
    let job = tokio::spawn(std::future::pending());
    job.abort();
    let mut recovery = Recovery(Phase::Pending(job));
    abandon_after_ready(recovery.wait()).await?;
    assert!(matches!(
        buffered(&mut recovery).await,
        Err(Failure::WorkerLost)
    ));
    assert!(matches!(
        buffered(&mut recovery).await,
        Err(Failure::Fenced)
    ));
    Ok(())
}
