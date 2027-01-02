//! Exercise ownership loss across real child processes, not durable storage.
use super::super::live::{entry, id};
use super::Refusal::RecoveryCapacity;
use super::recovery::{
    Decision, Pin, Recovery,
    Selection::{self, Preserve, SelectEnd},
};
use super::{Failure, Reconciled, Writer};
use moly_protocol::{
    SessionId,
    store::{Code, Command, Durability},
};
use moly_store_client::{Config, Error};
use serde_json::json;
use std::{path::Path, time::Duration};
use tokio::{net::TcpListener, time::timeout};

use crate::core::Server;
pub(super) use crate::tests::child;
use crate::tests::{Test, gate};
#[path = "handoff.rs"]
pub(super) mod handoff;

pub(super) const EXECUTION: &str = if cfg!(windows) {
    r"C:\fixture\A\src"
} else {
    "/fixture/A/src"
};

// Install synthetic execution configuration without validating or launching a Provider.
pub(super) fn configure(server: &Server, workspace: &str) -> Test {
    let mut config = crate::core::queued_tools::config()?
        .config
        .ok_or("config")?;
    config.workspace = workspace.into();
    let mut current = server.0.config.lock().map_err(|_| "config lock")?;
    current.revision += 1;
    current.config = Some(config);
    Ok(())
}

pub(super) async fn config(scenario: &str, marker: &Path) -> Test<Config> {
    let mut command = child::fixture("owned_peer.py").await?;
    command.args.extend([
        scenario.into(),
        marker.to_str().ok_or("marker path")?.into(),
    ]);
    Ok(Config {
        command,
        namespace: "fixture".into(),
        options: json!({}),
        durability: Durability::ProcessCrash,
    })
}

async fn open(scenario: &str, marker: &Path) -> Test<Writer> {
    Ok(Writer::open(config(scenario, marker).await?, None, SessionId(id(100).0)).await?)
}

fn closure() -> String {
    let end = entry(
        2,
        &json!({"kind":"end", "run_id":id(1), "disposition":"interrupted"}),
    );
    format!(" {end}")
}

async fn lost(scenario: &str, marker: &Path) -> Test<Writer> {
    let mut writer = open(scenario, marker).await?;
    let result = writer.commit(Some(id(2)), vec![closure()]).await;
    let expected = if scenario == "refused" {
        Error::Unconfirmed(Code::RevisionConflict)
    } else {
        Error::Uncertain
    };
    assert!(matches!(result, Err(Failure::Store(error)) if error == expected));
    assert!(writer.is_fenced());
    assert!(matches!(
        writer.commit(None, vec![]).await,
        Err(Failure::Fenced)
    ));
    assert!(matches!(writer.release().await, Err(Failure::Fenced)));
    check_pending(&writer, marker)?;
    Ok(writer)
}

fn check_pending(writer: &Writer, marker: &Path) -> Test {
    assert!(writer.is_fenced());
    let operation = std::fs::read_to_string(marker)?;
    assert!(
        matches!(&writer.pending, Some(Command::Commit { operation_id, entries, .. })
        if operation_id.0.to_string() == operation && entries == &[closure()])
    );
    assert_eq!(writer.view.entries.len(), 1);
    assert_eq!(writer.view.grant.summary.revision.0, 1);
    assert_eq!(writer.view.grant.guaranteed_commits, 8);
    Ok(())
}

#[tokio::test]
async fn only_a_persistent_binding_and_one_coherent_view_can_open() -> Test {
    let dir = tempfile::tempdir()?;
    let session = SessionId(id(100).0);
    let mut volatile = config("idle", &dir.path().join("idle")).await?;
    volatile.durability = Durability::Volatile;
    assert!(matches!(
        Writer::open(volatile, None, session).await,
        Err(Failure::Store(Error::InvalidConfig))
    ));
    for scenario in ["page_head", "page_count", "page_sequence"] {
        let binding = config(scenario, &dir.path().join(scenario)).await?;
        assert!(
            matches!(
                Writer::open(binding, None, session).await,
                Err(Failure::Inconsistent)
            ),
            "{scenario}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn dropping_writes_and_confirmation_preserves_fencing_and_the_exact_operation() -> Test {
    let dir = tempfile::tempdir()?;
    for scenario in ["cancel_before", "cancel_after", "cancel_retry"] {
        let marker = dir.path().join(scenario);
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let mut binding = config(scenario, &marker).await?;
        binding
            .command
            .args
            .push(listener.local_addr()?.port().to_string());
        let mut writer = Writer::open(binding, None, SessionId(id(100).0)).await?;
        let mut child =
            child::cancel(writer.commit(Some(id(2)), vec![closure()]), &listener).await?;
        gate::child_stopped(&mut child).await?;
        check_pending(&writer, &marker)?;
        if scenario == "cancel_retry" {
            let mut retry = child::cancel(writer.reconcile(None), &listener).await?;
            gate::child_stopped(&mut retry).await?;
            check_pending(&writer, &marker)?;
        }
        let result = writer.reconcile(None).await?;
        if scenario == "cancel_before" {
            assert_eq!(result, Reconciled::NotPublished);
            assert_eq!(writer.view.grant.guaranteed_commits, 10);
        } else {
            assert_eq!(result, Reconciled::Published);
            assert_eq!(writer.view.grant.guaranteed_commits, 7);
        }
        assert!(!writer.is_fenced() && writer.pending.is_none());
        writer.release().await?;
        assert!(matches!(writer.reconcile(None).await, Err(Failure::Fenced)));
    }
    Ok(())
}

#[tokio::test]
async fn unchanged_revision_never_reissues_a_lost_or_refused_write() -> Test {
    let dir = tempfile::tempdir()?;
    for scenario in ["before", "refused"] {
        let mut writer = lost(scenario, &dir.path().join(scenario)).await?;
        assert_eq!(writer.reconcile(None).await?, Reconciled::NotPublished);
        assert!(!writer.is_fenced() && writer.pending.is_none());
        assert_eq!(writer.view.grant.summary.revision.0, 1);
        assert_eq!(writer.view.grant.guaranteed_commits, 10);
        writer.release().await?; // The peer expects release immediately after read.
    }
    Ok(())
}

#[tokio::test]
async fn exact_retry_confirms_publication_without_overwriting_newer_selection() -> Test {
    let dir = tempfile::tempdir()?;
    for (scenario, revision, head, grant) in
        [("published", 2, Some(id(2)), 7), ("later", 8, None, 1)]
    {
        let mut writer = lost(scenario, &dir.path().join(scenario)).await?;
        let old = writer.view.grant.claim;
        assert_eq!(writer.reconcile(None).await?, Reconciled::Published);
        assert!(!writer.is_fenced() && writer.pending.is_none());
        let fresh = &writer.view.grant;
        assert!(fresh.claim != old);
        assert_eq!(fresh.summary.revision.0, revision);
        assert_eq!(fresh.summary.head, head);
        assert_eq!(fresh.guaranteed_commits, grant);
        assert_eq!(writer.view.entries.len(), 2);
        assert!(writer.view.entries[1] == closure());
        if scenario == "later" {
            writer.commit(Some(id(2)), vec![]).await?;
            assert_eq!(writer.view.grant.summary.revision.0, 9);
            assert_eq!(writer.view.grant.guaranteed_commits, 0);
            assert!(matches!(
                writer.commit(None, vec![]).await,
                Err(Failure::Refused(super::Refusal::Capacity))
            ));
            assert!(!writer.is_fenced() && writer.pending.is_none());
            assert!(writer.view.grant.summary.head == Some(id(2)));
        }
        writer.release().await?; // The peer rejects extra writes.
    }
    Ok(())
}

pub(super) fn inspect_attempt(writer: &Writer) -> Test<Pin> {
    let review = writer
        .inspect_recovery()?
        .ok_or("missing recovery evidence")?;
    assert!(review.open_run == Some(id(1)));
    let attempt = review.attempt.ok_or("missing dispatch")?;
    assert!(attempt.dispatch_id == id(4) && attempt.call.id == "c0");
    Ok(review.pin)
}

pub(super) fn interrupt(selection: Selection) -> Decision {
    Decision::CloseInterrupted {
        run_id: id(1),
        acknowledge_after_inspection: Some(id(4)),
        selection,
    }
}

#[tokio::test]
async fn lost_recovery_receipts_fence_decisions_until_explicit_reconciliation() -> Test {
    let dir = tempfile::tempdir()?;
    for scenario in ["recovery_published", "recovery_before"] {
        let marker = dir.path().join(scenario);
        let writer = open(scenario, &marker).await?;
        let old = writer.view.grant.claim;
        let prior = inspect_attempt(&writer)?;
        let blocked = inspect_attempt(&writer)?;
        let pin = inspect_attempt(&writer)?;
        let mut recovery = Recovery::begin(Box::new(writer), pin, interrupt(SelectEnd), 42);
        handoff::abandon_after_ready(recovery.wait()).await?;
        let done = recovery.wait().await.take()?;
        assert!(matches!(
            done.outcome,
            Err(Failure::Store(Error::Uncertain))
        ));
        let mut writer = done.writer;
        assert!(marker.exists() && writer.is_fenced());
        assert!(matches!(writer.inspect_recovery(), Err(Failure::Fenced)));
        assert!(matches!(
            writer.recover(blocked, interrupt(Preserve), 43).await,
            Err(Failure::Fenced)
        ));
        assert!(writer.pending.is_some());
        assert_eq!(writer.view.grant.summary.revision.0, 5);
        let outcome = writer.reconcile(None).await?;
        assert!(!writer.is_fenced() && writer.pending.is_none());
        assert!(writer.view.grant.claim != old);
        if scenario == "recovery_published" {
            // The peer checks the original operation, base and both record strings.
            assert_eq!(outcome, Reconciled::Published);
            assert_eq!(writer.view.grant.summary.revision.0, 7);
            assert_eq!(writer.view.grant.guaranteed_commits, 7);
            assert!(writer.inspect_recovery()?.is_none());
        } else {
            assert_eq!(outcome, Reconciled::NotPublished);
            assert_eq!(writer.view.grant.summary.revision.0, 5);
            assert_eq!(writer.view.grant.guaranteed_commits, 8);
            assert!(matches!(
                writer.recover(prior, interrupt(SelectEnd), 42).await,
                Err(Failure::StaleInspection)
            ));
            inspect_attempt(&writer)?;
        }
        writer.release().await?;
    }
    Ok(())
}

#[tokio::test]
async fn fork_retains_the_acknowledgment_even_after_spending_the_last_commit() -> Test {
    let dir = tempfile::tempdir()?;
    let mut writer = open("recovery_last", &dir.path().join("fork")).await?;
    let pin = inspect_attempt(&writer)?;
    writer.recover(pin, interrupt(SelectEnd), 42).await?;
    assert_eq!(writer.view.grant.guaranteed_commits, 0);
    let evidence = writer.fork_evidence()?;
    assert_eq!(evidence.origin.entry_id, writer.view.grant.summary.head);
    assert_eq!(evidence.entries.len(), 6);
    assert!(evidence.entries == writer.view.entries);
    writer.release().await?;
    Ok(())
}

#[tokio::test]
async fn recovery_checks_remaining_commits_and_sequences_without_hiding_evidence() -> Test {
    let dir = tempfile::tempdir()?;
    for (scenario, revision, grant) in [
        ("recovery_last", 5, 1),
        ("recovery_empty", 5, 0),
        ("recovery_max", u64::MAX, 8),
    ] {
        let mut writer = open(scenario, &dir.path().join(scenario)).await?;
        assert_eq!(writer.view.grant.summary.revision.0, revision);
        assert_eq!(writer.view.grant.guaranteed_commits, grant);
        let pin = inspect_attempt(&writer)?;
        let ack = Decision::AcknowledgeAfterInspection { dispatch_id: id(4) };
        assert!(matches!(
            writer.recover(pin, ack, 42).await,
            Err(Failure::Refused(RecoveryCapacity))
        ));
        let pin = inspect_attempt(&writer)?;
        let result = writer.recover(pin, interrupt(SelectEnd), 42).await;
        if scenario == "recovery_last" {
            result?;
            assert_eq!(writer.view.grant.guaranteed_commits, 0);
            assert!(writer.inspect_recovery()?.is_none());
        } else {
            assert!(matches!(result, Err(Failure::Refused(RecoveryCapacity))));
            inspect_attempt(&writer)?;
        }
        assert!(!writer.is_fenced() && writer.pending.is_none());
        writer.release().await?;
    }
    Ok(())
}

#[tokio::test]
async fn identical_evidence_and_claim_do_not_make_inspections_transferable() -> Test {
    let dir = tempfile::tempdir()?;
    let mut first = open("recovery_stale", &dir.path().join("first")).await?;
    let second = open("recovery_stale", &dir.path().join("second")).await?;
    assert!(first.view.grant.claim == second.view.grant.claim);
    assert!(first.view.entries == second.view.entries);
    let pin = inspect_attempt(&first)?;
    let mut recovery = Recovery::begin(Box::new(second), pin, interrupt(SelectEnd), 42);
    handoff::abandon_after_ready(recovery.wait()).await?;
    let done = recovery.wait().await.take()?;
    assert!(matches!(done.outcome, Err(Failure::StaleInspection)));
    let mut second = done.writer;
    assert!(second.pending.is_none());
    inspect_attempt(&second)?;
    let foreign = inspect_attempt(&first)?;
    first.release().await?;
    second.release().await?;
    // After release, reject all recovery before checking individual pins.
    assert!(matches!(
        second.recover(foreign, interrupt(SelectEnd), 42).await,
        Err(Failure::Fenced)
    ));
    Ok(())
}

#[tokio::test]
async fn contradictory_views_or_missing_confirmation_keep_the_original_write_fenced() -> Test {
    let dir = tempfile::tempdir()?;
    for scenario in [
        "regression",
        "spent_twice",
        "reused_claim",
        "changed_prefix",
        "changed_header",
        "changed_head",
        "changed_pending",
        "changed_selection",
        "retry_refused",
    ] {
        let marker = dir.path().join(scenario);
        let mut writer = lost(scenario, &marker).await?;
        let result = writer.reconcile(None).await;
        if scenario == "retry_refused" {
            assert!(matches!(
                result,
                Err(Failure::Store(Error::Unconfirmed(Code::RevisionConflict)))
            ));
        } else {
            assert!(matches!(result, Err(Failure::Inconsistent)), "{scenario}");
        }
        check_pending(&writer, &marker)?;
    }
    Ok(())
}

async fn contradictory_pin(scenario: &str) -> Test {
    let dir = tempfile::tempdir()?;
    let marker = dir.path().join(scenario);
    let mut writer = if scenario == "pin_pair" {
        let mut writer = open(scenario, &marker).await?;
        let steps = super::super::live::run(1);
        let pair = vec![entry(3, &steps[2]), entry(4, &steps[3])];
        assert!(matches!(
            writer.commit(Some(id(4)), pair).await,
            Err(Failure::Store(Error::Uncertain))
        ));
        assert!(marker.exists());
        writer
    } else {
        lost(scenario, &marker).await?
    };
    // No page may be needed to detect a contradiction already in the grant.
    let result = writer.reconcile(None).await;
    assert!(
        matches!(result, Err(Failure::Inconsistent)),
        "{scenario}: {result:?}"
    );
    assert!(!marker.with_extension("retry").exists());
    assert!(writer.is_fenced() && writer.pending.is_some());
    assert!(matches!(writer.reconcile(None).await, Err(Failure::Fenced)));
    Ok(())
}

#[tokio::test]
async fn a_lost_read_cannot_hide_a_contradictory_pending_head() -> Test {
    contradictory_pin("pin_head").await
}

#[tokio::test]
async fn a_lost_read_cannot_hide_a_missing_pending_entry() -> Test {
    contradictory_pin("pin_count").await
}

#[tokio::test]
async fn a_lost_read_cannot_hide_double_charging_a_paired_commit() -> Test {
    contradictory_pin("pin_pair").await
}

#[tokio::test]
async fn a_claim_from_any_previous_attempt_is_stale() -> Test {
    let dir = tempfile::tempdir()?;
    let marker = dir.path().join("old_claim");
    let mut writer = lost("old_claim", &marker).await?;
    for suffix in ["retry", "again"] {
        assert!(matches!(
            writer.reconcile(None).await,
            Err(Failure::Store(Error::Unavailable))
        ));
        assert!(marker.with_extension(suffix).exists());
        check_pending(&writer, &marker)?;
    }
    let result = writer.reconcile(None).await;
    assert!(matches!(result, Err(Failure::Inconsistent)), "{result:?}");
    check_pending(&writer, &marker)?;
    Ok(())
}

#[tokio::test]
async fn lost_pages_or_retry_receipts_preserve_every_observed_acquisition() -> Test {
    let dir = tempfile::tempdir()?;
    for scenario in ["read_loss", "backfill", "rollback", "resume"] {
        let marker = dir.path().join(scenario);
        let mut writer = lost(scenario, &marker).await?;
        let expected = if scenario == "rollback" {
            Error::Uncertain
        } else {
            Error::Unavailable
        };
        assert!(
            matches!(writer.reconcile(None).await, Err(Failure::Store(error)) if error == expected)
        );
        assert!(marker.with_extension("retry").exists());
        check_pending(&writer, &marker)?;
        if scenario == "resume" {
            assert_eq!(writer.reconcile(None).await?, Reconciled::Published);
            assert_eq!(writer.view.grant.summary.revision.0, 3);
            assert_eq!(writer.view.grant.guaranteed_commits, 6);
            writer.release().await?;
        } else {
            assert!(matches!(
                writer.reconcile(None).await,
                Err(Failure::Inconsistent)
            ));
            check_pending(&writer, &marker)?;
            assert!(matches!(writer.reconcile(None).await, Err(Failure::Fenced)));
        }
    }
    Ok(())
}

async fn partial_reload(scenario: &str) -> Test {
    let dir = tempfile::tempdir()?;
    let marker = dir.path().join(scenario);
    let mut writer = lost(scenario, &marker).await?;
    assert!(matches!(
        writer.reconcile(None).await,
        Err(Failure::Store(Error::Unavailable))
    ));
    assert!(marker.with_extension("retry").exists());
    check_pending(&writer, &marker)?;
    let result = writer.reconcile(None).await;
    if scenario == "partial_ok" {
        assert_eq!(result?, Reconciled::Published);
        assert_eq!(writer.view.grant.guaranteed_commits, 10);
        assert_eq!(writer.view.entries.len(), 4);
        writer.release().await?;
    } else {
        assert!(
            matches!(result, Err(Failure::Inconsistent)),
            "{scenario}: {result:?}"
        );
        check_pending(&writer, &marker)?;
        assert!(matches!(writer.reconcile(None).await, Err(Failure::Fenced)));
    }
    Ok(())
}

#[tokio::test]
async fn a_partial_read_pins_original_bytes_beyond_the_pending_entry() -> Test {
    partial_reload("partial_ok").await?;
    partial_reload("partial_bytes").await
}

#[tokio::test]
async fn a_stronger_grant_survives_a_partial_read() -> Test {
    partial_reload("partial_grant").await
}

#[tokio::test]
async fn a_later_entry_must_clear_the_pending_head_only_revision() -> Test {
    let dir = tempfile::tempdir()?;
    for scenario in ["head_later", "head_backfill"] {
        let marker = dir.path().join(scenario);
        let mut writer = open(scenario, &marker).await?;
        assert!(matches!(
            writer.commit(None, vec![]).await,
            Err(Failure::Store(Error::Uncertain))
        ));
        assert!(marker.exists());
        let result = writer.reconcile(None).await;
        if scenario == "head_later" {
            assert_eq!(result?, Reconciled::Published);
            assert!(writer.pending.is_none() && !writer.is_fenced());
            assert_eq!(writer.view.grant.summary.revision.0, 4);
            assert!(writer.view.grant.summary.head == Some(id(3)));
            assert_eq!(writer.view.entries.len(), 3);
            assert_eq!(writer.view.grant.guaranteed_commits, 6);
            writer.release().await?;
        } else {
            assert!(
                matches!(result, Err(Failure::Inconsistent)),
                "{scenario}: {result:?}"
            );
            assert!(writer.pending.is_some() && writer.is_fenced());
            assert!(matches!(writer.reconcile(None).await, Err(Failure::Fenced)));
        }
    }
    Ok(())
}

#[tokio::test]
async fn exclusive_acquisition_proves_nonpublication_even_if_read_fails_before_another_write()
-> Test {
    let dir = tempfile::tempdir()?;
    let marker = dir.path().join("other_owner");
    let mut writer = open("other_owner", &marker).await?;
    assert_eq!(writer.fork_evidence()?.origin.entry_id, Some(id(2)));
    assert!(matches!(
        writer.commit(None, vec![]).await,
        Err(Failure::Store(Error::Uncertain))
    ));
    assert!(matches!(
        writer.reconcile(None).await,
        Err(Failure::Store(Error::Unavailable))
    ));
    assert!(
        writer.is_fenced() && writer.pending.is_some() && marker.with_extension("retry").exists()
    );
    // Even a settled old branch cannot supply a fork during reconciliation.
    assert!(matches!(writer.fork_evidence(), Err(Failure::Fenced)));
    // Another owner independently selected root. The peer expects only release.
    assert_eq!(writer.reconcile(None).await?, Reconciled::NotPublished);
    assert!(writer.pending.is_none() && !writer.is_fenced());
    assert_eq!(writer.view.grant.summary.revision.0, 3);
    assert!(writer.view.grant.summary.head.is_none());
    assert_eq!(writer.view.grant.guaranteed_commits, 7);
    let root = writer.fork_evidence()?;
    assert!(root.origin.entry_id.is_none() && root.entries.is_empty());
    assert_eq!(root.origin.session_id, SessionId(id(100).0));
    writer.release().await?;
    assert!(matches!(writer.fork_evidence(), Err(Failure::Fenced)));
    Ok(())
}

#[test]
fn a_shorter_final_selection_cannot_hide_an_earlier_overflow() -> Test {
    use super::super::{live::grant, selection};
    use super::{Recording, Reload, View};
    use moly_protocol::store::Revision;
    let base = View::new(
        grant(1, 8),
        vec![entry(1, &json!({"kind":"start","text":"fixture"}))],
    )?;
    let observed = Reload::advance(&base, None, grant(2, 7))?;
    let mut latest = grant(2, 6);
    latest.summary.revision = Revision(3);
    latest.summary.head = None;
    let mut loaded = Reload::advance(&base, Some(observed), latest)?;
    loaded.entries.push(closure());
    let mut recording =
        Recording::load(&loaded.grant, &loaded.entries).map_err(Failure::Refused)?;
    let needed = selection(Some(id(2)), 2).map_err(Failure::Refused)?.len() + 1;
    assert!(selection(None, 3).map_err(Failure::Refused)?.len() + 1 < needed);
    for (original, compact) in [(needed, needed), (needed - 1, needed), (needed, needed - 1)] {
        recording.space.original = original;
        recording.space.compact = compact;
        assert_eq!(
            loaded.check_cuts(&recording).is_ok(),
            original == needed && compact == needed
        );
    }
    Ok(())
}

#[tokio::test]
async fn a_later_entry_cannot_validate_an_earlier_head_after_a_lost_page() -> Test {
    let dir = tempfile::tempdir()?;
    let marker = dir.path().join("future_head");
    let mut writer = open("future_head", &marker).await?;
    assert!(matches!(
        timeout(Duration::from_secs(10), writer.wait_for_loss()).await?,
        Failure::Store(Error::Unavailable)
    ));
    assert!(matches!(
        writer.reconcile(None).await,
        Err(Failure::Store(Error::Unavailable))
    ));
    assert!(marker.with_extension("retry").exists());
    let result = writer.reconcile(None).await;
    assert!(matches!(result, Err(Failure::Inconsistent)), "{result:?}");
    assert!(writer.is_fenced() && writer.pending.is_none());
    assert_eq!(writer.view.grant.summary.revision.0, 1);
    Ok(())
}

#[tokio::test]
async fn idle_stdout_loss_requires_a_fresh_claim_but_no_retry() -> Test {
    let dir = tempfile::tempdir()?;
    let mut writer = open("idle", &dir.path().join("idle")).await?;
    let old = writer.view.grant.claim;
    let failure = timeout(Duration::from_secs(10), writer.wait_for_loss()).await?;
    assert!(matches!(failure, Failure::Store(Error::Unavailable)));
    assert!(writer.is_fenced() && writer.pending.is_none());
    assert_eq!(writer.reconcile(None).await?, Reconciled::Reloaded);
    assert!(!writer.is_fenced() && writer.view.grant.claim != old);
    assert_eq!(writer.view.grant.guaranteed_commits, 10);
    writer.release().await?;
    Ok(())
}
