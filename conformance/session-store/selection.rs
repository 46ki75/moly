//! Explicit execution-head changes across gated and uncertain MSSP receipts.
use super::*;
use crate::core::recording::{Refusal, live::id, owned::peer};

async fn seeded(scenario: &str, dir: &tempfile::TempDir) -> Test<(Mailbox, TcpListener)> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let mut binding = peer::config(scenario, &dir.path().join(scenario)).await?;
    binding
        .command
        .args
        .push(listener.local_addr()?.port().to_string());
    let writer = Writer::open(binding, None, SessionId(id(100).0)).await?;
    Ok((Mailbox::new(writer)?, listener))
}

#[tokio::test]
async fn selection_keeps_the_only_writer_until_receipt_even_after_disconnect() -> Test {
    let dir = tempfile::tempdir()?;
    let (mut m, listener) = seeded("head_gate", &dir).await?;
    let (origin, _out) = Connection::new();
    let (other, _rx) = Connection::new();
    let a = m.activation();
    let delayed = Submission {
        activation: &a,
        connection: &other,
        id: NonZeroU64::MIN,
    };
    m.select_head(&a, &origin, 2, None)?;
    let gate = timeout(LIMIT, child::cancel(m.next(), &listener)).await??;
    origin.close();
    m.disconnect(&origin);
    assert_eq!(m.select_head(&a, &other, 2, None), Err(Reject::Busy));
    assert_eq!(m.start(delayed, "x".into(), 0), Err(Reject::Busy));
    assert_eq!(m.close_idle(&a, &other, 2), Err(Reject::Busy));
    assert_eq!(m.reconcile(None), Err(Reject::Fenced));
    still_waiting(&mut m).await;
    drop(gate);
    queued(&m).await?;
    assert!(matches!(m.take_writer(), Err(Reject::Busy)));
    assert_eq!(m.select_head(&a, &other, 2, None), Err(Reject::Busy));
    assert!(matches!(next(&mut m).await?, Progress::Selected));
    queued_start::stopped(&mut m).await;
    timeout(LIMIT, a.retired()).await?;
    assert_eq!(m.close_idle(&a, &other, 3), Err(Reject::Fenced));
    assert_eq!(
        m.select_head(&a, &other, 3, Some(id(2))),
        Err(Reject::Fenced)
    );
    let mut writer = m.take_writer()?;
    let view = &writer.view.grant.summary;
    assert!(view.head.is_none() && view.revision.0 == 3 && view.count == 2);
    assert_eq!(writer.view.grant.guaranteed_commits, 0);
    writer.release().await?;
    Ok(())
}

#[tokio::test]
async fn selection_receipt_survives_loss_but_the_claim_does_not() -> Test {
    let dir = tempfile::tempdir()?;
    let (mut m, listener) = seeded("head_eof", &dir).await?;
    let (c, _rx) = Connection::new();
    let loss = observe(&mut m);
    m.select_head(&m.activation(), &c, 2, None)?;
    let _closed = close_before_next(&mut m, &listener, loss).await?;
    assert!(matches!(next(&mut m).await?, Progress::Selected));
    queued_start::stopped(&mut m).await;
    // Extraction probes again; verify the loss was already detected here.
    assert!(matches!(&m.lane, Lane::Stopped(Some(w)) if w.is_fenced()));
    let writer = m.take_writer()?;
    assert!(writer.is_fenced() && writer.pending.is_none());
    assert!(writer.view.grant.summary.head.is_none());
    assert_eq!(writer.view.grant.summary.revision.0, 3);
    Ok(())
}

#[tokio::test]
async fn selection_cannot_spend_an_exhausted_grant() -> Test {
    let dir = tempfile::tempdir()?;
    let (mut m, _listener) = seeded("head_full", &dir).await?;
    let (c, _rx) = Connection::new();
    let a = m.activation();
    let key = Submission {
        activation: &a,
        connection: &c,
        id: NonZeroU64::MIN,
    };
    m.select_head(&a, &c, 2, None)?;
    assert_eq!(m.start(key, "x".into(), 0), Err(Reject::Busy));
    assert!(matches!(
        next_failure(&mut m).await?,
        Failure::Refused(Refusal::Capacity)
    ));
    assert_eq!(m.start(key, "x".into(), 0), Err(Reject::Reused));
    let mut writer = m.take_writer()?;
    assert!(!writer.is_fenced() && writer.pending.is_none());
    assert!(writer.view.grant.summary.head == Some(id(2)));
    assert_eq!(writer.view.grant.summary.revision.0, 2);
    writer.release().await?;
    Ok(())
}

async fn next_failure(m: &mut Mailbox) -> Test<Failure> {
    timeout(LIMIT, m.next())
        .await?
        .err()
        .ok_or_else(|| "expected refusal".into())
}

#[tokio::test]
async fn selection_loss_requires_settlement_not_a_guess_from_the_new_head() -> Test {
    let dir = tempfile::tempdir()?;
    for scenario in ["head_later", "other_owner"] {
        let (mut m, _listener) = seeded(scenario, &dir).await?;
        let (c, _rx) = Connection::new();
        let a = m.activation();
        m.select_head(&a, &c, 2, None)?;
        assert!(matches!(
            next_failure(&mut m).await?,
            Failure::Store(Error::Uncertain)
        ));
        assert_eq!(m.select_head(&a, &c, 2, None), Err(Reject::Fenced));
        timeout(LIMIT, a.retired()).await?;
        assert_eq!(m.close_idle(&a, &c, 2), Err(Reject::Fenced));
        if scenario == "other_owner" {
            // The first reacquisition proves nonpublication but loses its read.
            m.reconcile(None)?;
            assert!(matches!(
                next_failure(&mut m).await?,
                Failure::Store(Error::Unavailable)
            ));
        }
        m.reconcile(None)?;
        assert!(matches!(m.take_writer(), Err(Reject::Busy)));
        assert_eq!(m.close_idle(&a, &c, 2), Err(Reject::Fenced));
        assert_eq!(m.select_head(&a, &c, 2, None), Err(Reject::Fenced));
        let Progress::Settled {
            outcome,
            delivery: None,
        } = next(&mut m).await?
        else {
            return Err("unexpected selection settlement".into());
        };
        queued_start::stopped(&mut m).await;
        let mut writer = m.take_writer()?;
        assert!(!writer.is_fenced() && writer.pending.is_none());
        let view = &writer.view.grant.summary;
        if scenario == "other_owner" {
            assert_eq!(outcome, Reconciled::NotPublished);
            assert!(view.revision.0 == 3 && view.head.is_none());
        } else {
            // Our selection was published, then superseded by a new start.
            assert_eq!(outcome, Reconciled::Published);
            assert!(view.revision.0 == 4 && view.head == Some(id(3)));
            assert!(writer.inspect_recovery()?.is_some());
        }
        writer.release().await?;
    }
    Ok(())
}
