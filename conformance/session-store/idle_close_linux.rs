//! The release receipt describes the old claim, not current availability.
use super::super::{Code, Error, fork::records, id};
use super::*;
use crate::core::queued_tools::config;
use moly_protocol::{MessageMode, store::Availability};

#[tokio::test]
async fn idle_close_is_explicit_and_cannot_affect_a_successor_at_the_same_revision() -> Test {
    let entries = records(26);
    let f = Fixture::seed_at(&entries, Some(id(15))).await?;
    let writer = f.open().await?;
    let original = writer.view.grant.claim;
    let mut m = Mailbox::new(writer)?;
    let a = m.activation();
    let (origin, _out) = Connection::new();
    allow(&mut m, &origin)?;
    origin.close();
    m.disconnect(&origin);
    assert_eq!(m.close_idle(&a, &origin, 26), Err(Reject::Stale));
    let (c, _rx) = Connection::new();
    for stale in [0, 25, 27, u64::MAX] {
        assert_eq!(m.close_idle(&a, &c, stale), Err(Reject::Stale));
    }
    assert!(matches!(
        f.open().await,
        Err(Failure::Store(Error::Rejected(Code::InUse)))
    ));
    let before = f.reader().inspect(f.session_id).await?;
    assert!(before.availability == Availability::InUse);
    m.close_idle(&a, &c, 26)?;
    queued(&m).await?;
    // The Store has already released the claim, but the old mailbox
    // hasn't consumed the reply. Acquire before consuming it.
    let fresh = f.open().await?;
    assert!(fresh.view.grant.claim != original);
    assert!(fresh.view.entries == entries);
    assert!(fresh.view.grant.summary.head == Some(id(15)));
    assert_eq!(fresh.view.grant.summary.revision.0, 26);
    assert_eq!(fresh.view.grant.guaranteed_commits, 99_999);
    let mut successor = Mailbox::new(fresh)?;
    assert_eq!(successor.close_idle(&a, &c, 26), Err(Reject::Stale));
    assert_eq!(
        m.close_idle(&successor.activation(), &c, 26),
        Err(Reject::Fenced)
    );
    assert!(matches!(m.next().await.take()?, Progress::Released));
    assert!(matches!(
        f.open().await,
        Err(Failure::Store(Error::Rejected(Code::InUse)))
    ));
    assert!(f.reader().inspect(f.session_id).await?.availability == Availability::InUse);
    successor.close_idle(&successor.activation(), &c, 26)?;
    assert!(matches!(successor.next().await.take()?, Progress::Released));
    let after = f.reader().inspect(f.session_id).await?;
    assert!(after.availability == Availability::Available);
    assert!(after.view == before.view && after.snapshot == before.snapshot);
    Ok(())
}

#[tokio::test]
async fn idle_close_never_discards_a_turn_reservation_or_held_input() -> Test {
    let f = Fixture::seed(&[]).await?;
    let mut m = Mailbox::new(f.open().await?)?;
    let (c, _rx) = Connection::new();
    let a = m.activation();
    m.start(target(&a, &c, 1), "first".into(), 1)?;
    queued(&m).await?;
    assert_eq!(m.close_idle(&a, &c, 0), Err(Reject::Busy));
    let Progress::Accepted {
        run,
        work: Some(work),
        ..
    } = m.next().await.take()?
    else {
        return Err("expected direct start".into());
    };
    assert_eq!(m.close_idle(&a, &c, 1), Err(Reject::Busy));
    assert!(!work.is_cancelled());
    let follow = |text| queued_start::input(&f, MessageMode::FollowUp, text, None);
    let next = m.enqueue(&a, &c, follow("next"), config()?)?;
    queued_start::complete(&mut m, run, 2).await?;
    assert_eq!(m.close_idle(&a, &c, 3), Err(Reject::Busy));
    assert_eq!(m.reserved(), Some(next));
    let Progress::Delivered {
        message_id,
        run,
        work: Some(_),
        ..
    } = m.next().await.take()?
    else {
        return Err("expected queued start".into());
    };
    assert_eq!(message_id, next);
    assert_eq!(m.close_idle(&a, &c, 4), Err(Reject::Busy));
    let held = m.enqueue(&a, &c, follow("held"), config()?)?;
    m.cancel_run(run, 3)?;
    assert_eq!(m.close_idle(&a, &c, 4), Err(Reject::Busy));
    assert!(matches!(
        m.next().await.take()?,
        Progress::Ended {
            disposition: Disposition::Cancelled,
            ..
        }
    ));
    assert_eq!(m.close_idle(&a, &c, 5), Err(Reject::Busy));
    assert!(m.pending().any(|item| item.message_id == held && item.held));
    m.discard(held)?;
    assert_eq!(m.close_idle(&a, &c, 0), Err(Reject::Stale));
    m.close_idle(&a, &c, 5)?;
    assert!(matches!(m.next().await.take()?, Progress::Released));
    let mut writer = f.open().await?;
    assert_eq!(writer.view.entries.len(), 5);
    assert_eq!(writer.view.grant.summary.revision.0, 5);
    writer.release().await?;
    Ok(())
}
