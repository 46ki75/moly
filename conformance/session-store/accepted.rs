//! Trusted host attachment decisions, not Client authentication.
use super::super::Access::{Attached, Detached};
use super::*;

#[tokio::test]
async fn a_peer_can_stop_a_direct_run_only_after_mailbox_acceptance() -> Test {
    let (mut m, listener) = gated("cancel").await?;
    let a = m.activation();
    let (origin, _out) = Connection::new();
    let (peer, _other) = Connection::new();
    allow(&mut m, &origin)?;
    allow(&mut m, &peer)?;
    let key = Submission {
        activation: &a,
        connection: &origin,
        id: NonZeroU64::MIN,
    };
    m.start(key, "fixture".into(), 10)?;
    let gate = timeout(LIMIT, child::cancel(m.next(), &listener)).await??;
    // Deliberately use the private ID. Even knowing it is insufficient.
    let reserved = m.turn.as_ref().ok_or("missing reservation")?.run;
    assert_eq!(
        m.cancel_accepted(&a, &peer, reserved, 11),
        Err(Reject::Stale)
    );
    let collision = Submission {
        connection: &peer,
        ..key
    };
    assert_eq!(m.cancel(collision, 12)?, Cancellation::Preempted);
    still_waiting(&mut m).await;
    drop(gate);
    queued(&m).await?;
    assert_eq!(
        m.cancel_accepted(&a, &origin, reserved, 13),
        Err(Reject::Stale)
    );
    let Progress::Accepted {
        run,
        work: Some(work),
        ..
    } = next(&mut m).await?
    else {
        return Err("expected accepted input with work".into());
    };
    assert_eq!(run, reserved);
    origin.close();
    m.disconnect(&origin);
    assert_eq!(m.cancel(key, 14), Err(Reject::Stale));
    assert_eq!(m.cancel(collision, 15)?, Cancellation::Preempted);
    assert!(!work.is_cancelled());
    assert_eq!(
        m.cancel_accepted(&a, &peer, run, 20)?,
        Cancellation::Stopping
    );
    assert!(work.is_cancelled());
    peer.close();
    m.disconnect(&peer);
    cancelled(&mut m, &listener, run).await?;
    m.take_writer()?.release().await?;
    Ok(())
}

#[tokio::test]
async fn a_queued_start_is_not_an_accepted_run_even_with_a_receipt_waiting() -> Test {
    let (mut m, listener) = gated("queue").await?;
    let (peer, _out) = Connection::new();
    let a = m.activation();
    allow(&mut m, &peer)?;
    let (id, other) = queued_start::first(&mut m).await?;
    m.discard(other)?;
    drop(timeout(LIMIT, child::ready(&listener)).await??);
    let Progress::Ended {
        run: first,
        disposition: Disposition::Completed,
        ..
    } = next(&mut m).await?
    else {
        return Err("expected first end".into());
    };
    let (reserved, run) = m.queue.reserved().ok_or("missing reservation")?;
    assert_eq!(reserved, id);
    let gate = timeout(LIMIT, child::cancel(m.next(), &listener)).await??;
    assert_eq!(m.cancel_accepted(&a, &peer, run, 31), Err(Reject::Stale));
    drop(gate);
    queued(&m).await?;
    assert_eq!(m.cancel_accepted(&a, &peer, run, 32), Err(Reject::Stale));
    assert_eq!(m.reserved(), Some(id));
    let Progress::Delivered {
        run: delivered,
        message_id,
        work: Some(work),
        ..
    } = next(&mut m).await?
    else {
        return Err("expected queued delivery".into());
    };
    assert_eq!((delivered, message_id), (run, id));
    assert_eq!(
        m.cancel_accepted(&a, &peer, first, 35),
        Err(Reject::TooLate)
    );
    assert!(!work.is_cancelled());
    assert_eq!(
        m.cancel_accepted(&a, &peer, run, 40)?,
        Cancellation::Stopping
    );
    assert!(work.is_cancelled());
    cancelled(&mut m, &listener, run).await?;
    m.take_writer()?.release().await?;
    Ok(())
}

#[tokio::test]
async fn cancellation_checks_current_access_even_with_a_checked_answer_waiting() -> Test {
    let (mut m, listener) = gated("cancel").await?;
    let a = m.activation();
    let (origin, _out) = Connection::new();
    let (peer, _other) = Connection::new();
    let (closed, _last) = Connection::new();
    let key = Submission {
        activation: &a,
        connection: &origin,
        id: NonZeroU64::MIN,
    };
    allow(&mut m, &origin)?;
    m.start(key, "fixture".into(), 10)?;
    drop(timeout(LIMIT, child::ready(&listener)).await??);
    let Progress::Accepted {
        run,
        work: Some(work),
        ..
    } = next(&mut m).await?
    else {
        return Err("expected accepted input with work".into());
    };
    answer(&mut m, run)?;
    queued(&m).await?;

    // The target is already known. Resolve the caller's current access
    // at mailbox arbitration, not when a request first entered transport.
    assert_eq!(m.cancel_accepted(&a, &peer, run, 11), Err(Reject::Stale));
    allow(&mut m, &peer)?;
    m.set_access(&a, &peer, Detached)?;
    assert_eq!(m.cancel_accepted(&a, &peer, run, 12), Err(Reject::Stale));
    m.set_access(&a, &origin, Attached { can_cancel: false })?;
    assert_eq!(m.cancel_accepted(&a, &origin, run, 13), Err(Reject::Stale));
    assert_eq!(m.cancel(key, 14), Err(Reject::Stale));
    allow(&mut m, &closed)?;
    closed.clone().close();
    assert_eq!(m.cancel_accepted(&a, &closed, run, 15), Err(Reject::Stale));
    assert_eq!(allow(&mut m, &closed), Err(Reject::Stale));
    m.disconnect(&closed);
    assert!(!m.controllers.contains(&closed.id()));
    assert!(!work.is_cancelled());

    allow(&mut m, &peer)?;
    assert_eq!(
        m.cancel_accepted(&a, &peer.clone(), run, 20)?,
        Cancellation::Stopping
    );
    assert!(work.is_cancelled());
    assert!(matches!(next(&mut m).await?, Progress::Closing));
    assert_eq!(m.cancel_accepted(&a, &peer, run, 21), Err(Reject::TooLate));
    cancelled(&mut m, &listener, run).await?;
    m.take_writer()?.release().await?;
    assert_eq!(m.cancel_accepted(&a, &peer, run, 22), Err(Reject::Fenced));
    Ok(())
}
