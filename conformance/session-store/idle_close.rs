//! An idle close retires the address before the Store can confirm release.
use super::super::Activation;
use super::*;

async fn retired(a: &Activation) -> bool {
    tokio::select! {
        biased;
        () = a.retired() => true,
        () = std::future::ready(()) => false,
    }
}

fn fenced(m: &mut Mailbox, a: &Activation, peer: &Connection) {
    let target = Submission {
        activation: a,
        connection: peer,
        id: NonZeroU64::MIN,
    };
    assert_eq!(m.close_idle(a, peer, 0), Err(Reject::Fenced));
    assert_eq!(m.select_head(a, peer, 0, None), Err(Reject::Fenced));
    assert_eq!(m.start(target, "late".into(), 0), Err(Reject::Fenced));
    assert_eq!(m.cancel(target, 1), Err(Reject::Fenced));
    assert_eq!(allow(m, peer), Err(Reject::Fenced));
    assert_eq!(m.reconcile(None), Err(Reject::Fenced));
}

#[tokio::test]
async fn idle_close_fences_before_receipt_and_outlives_the_requester() -> Test {
    let (mut m, listener) = gated("release_ok").await?;
    let (origin, _rx) = Connection::new();
    let (peer, _other) = Connection::new();
    allow(&mut m, &peer)?;
    let a = m.activation();
    let another = m.activation();
    let mut observer = std::pin::pin!(a.retired());
    let signal = Signal::new();
    let waker = Waker::from(signal.clone());
    assert!(
        observer
            .as_mut()
            .poll(&mut std::task::Context::from_waker(&waker))
            .is_pending()
    );
    // Even at zero remaining commits, closing does not require new history.
    m.close_idle(&a, &origin, 0)?;
    timeout(LIMIT, signal.0.notified()).await?;
    timeout(LIMIT, observer).await?;
    assert!(retired(&another).await);
    let gate = timeout(LIMIT, child::cancel(m.next(), &listener)).await??;
    origin.close();
    m.disconnect(&origin);
    fenced(&mut m, &another, &peer);
    still_waiting(&mut m).await;
    drop(gate);
    queued(&m).await?;
    fenced(&mut m, &a, &peer);
    assert!(matches!(m.take_writer(), Err(Reject::Busy)));
    abandon_after_ready(m.next()).await?;
    assert!(matches!(buffered(&mut m).await?, Progress::Released));
    queued_start::stopped(&mut m).await;
    fenced(&mut m, &a, &peer);
    let mut w = m.take_writer()?;
    assert!(w.is_fenced() && w.retired && w.pending.is_none());
    assert_eq!(w.view.grant.guaranteed_commits, 0);
    assert!(matches!(w.release().await, Err(Failure::Fenced)));
    assert!(matches!(w.reconcile(None).await, Err(Failure::Fenced)));
    Ok(())
}

#[tokio::test]
async fn idle_close_refuses_to_infer_release_or_revive_a_retired_writer() -> Test {
    for scenario in [
        "release_lost",
        "release_stale",
        "release_false",
        "release_foreign",
    ] {
        let (mut m, listener) = gated(scenario).await?;
        let (c, _rx) = Connection::new();
        let a = m.activation();
        m.close_idle(&a, &c, 0)?;
        drop(timeout(LIMIT, child::cancel(m.next(), &listener)).await??);
        let Err(Failure::Store(error)) = timeout(LIMIT, m.next()).await?.take() else {
            return Err("expected unconfirmed release".into());
        };
        let expected = if scenario == "release_stale" {
            Error::Unconfirmed(Code::StaleOwner)
        } else {
            Error::Uncertain
        };
        assert_eq!(error, expected);
        assert!(retired(&a).await);
        queued_start::stopped(&mut m).await;
        fenced(&mut m, &a, &c);
        let mut w = m.take_writer()?;
        assert!(w.is_fenced() && w.retired && w.pending.is_none());
        assert!(matches!(w.reconcile(None).await, Err(Failure::Fenced)));
        assert!(Mailbox::new(*w).is_err());
    }
    Ok(())
}

#[tokio::test]
async fn idle_close_distinguishes_nondispatch_from_a_lost_receipt() -> Test {
    let (mut m, _) = closed_channel().await?;
    let (c, _rx) = Connection::new();
    let a = m.activation();
    m.close_idle(&a, &c, 0)?;
    assert!(matches!(
        timeout(LIMIT, m.next()).await?.take(),
        Err(Failure::Store(Error::Closed))
    ));
    queued_start::stopped(&mut m).await;
    fenced(&mut m, &a, &c);
    let w = m.take_writer()?;
    assert!(w.is_fenced() && w.retired && w.pending.is_none());
    Ok(())
}

#[tokio::test]
async fn idle_close_preserves_confirmation_when_cleanup_fails() -> Test {
    let (mut m, listener) = gated("release_ok").await?;
    let (c, _rx) = Connection::new();
    let a = m.activation();
    m.close_idle_with(&a, &c, 0, async |client| {
        // Reap the real fixture, then simulate loss of cleanup confirmation.
        client.close().await?;
        Err(Error::Timeout)
    })?;
    drop(timeout(LIMIT, child::cancel(m.next(), &listener)).await??);
    abandon_after_ready(m.next()).await?;
    assert!(matches!(
        buffered(&mut m).await,
        Err(Failure::ReleaseCleanup(Error::Timeout))
    ));
    queued_start::stopped(&mut m).await;
    fenced(&mut m, &a, &c);
    let mut w = m.take_writer()?;
    assert!(w.is_fenced() && w.retired && w.pending.is_none());
    assert!(matches!(w.reconcile(None).await, Err(Failure::Fenced)));
    Ok(())
}

#[tokio::test]
async fn idle_close_lost_worker_cannot_confirm_release() -> Test {
    let (mut m, listener) = gated("release_ok").await?;
    let (c, _rx) = Connection::new();
    let a = m.activation();
    m.close_idle(&a, &c, 0)?;
    let gate = timeout(LIMIT, child::cancel(m.next(), &listener)).await??;
    let Lane::Pending(Step::Release, worker) = std::mem::replace(&mut m.lane, Lane::Stopped(None))
    else {
        return Err("expected pending release".into());
    };
    m.lane = Lane::Pending(
        Step::Release,
        tokio::spawn(async move {
            let _ = worker.await;
            panic!("synthetic loss of release worker output")
        }),
    );
    drop(gate);
    assert!(matches!(
        timeout(LIMIT, m.next()).await?.take(),
        Err(Failure::WorkerLost)
    ));
    fenced(&mut m, &a, &c);
    assert!(matches!(m.take_writer(), Err(Reject::Fenced)));
    queued_start::stopped(&mut m).await;
    Ok(())
}

#[tokio::test]
async fn idle_close_notification_only_means_the_address_expired() -> Test {
    let (mut m, _listener) = gated("release_ok").await?;
    let a = m.activation();
    let (origin, _rx) = Connection::new();
    let (other, _out) = Connection::new();
    allow(&mut m, &origin)?;
    allow(&mut m, &other)?;
    origin.close();
    m.disconnect(&origin);
    assert_eq!(m.close_idle(&a, &origin, 0), Err(Reject::Stale));
    assert_eq!(m.close_idle(&a, &other, 1), Err(Reject::Stale));
    assert!(!retired(&a).await);
    let writer = m.take_writer()?;
    assert!(retired(&a).await && !writer.is_fenced());
    let fresh = Mailbox::new(*writer)?;
    let b = fresh.activation();
    assert!(!retired(&b).await);
    // Host loss is not a release acknowledgment.
    drop(fresh);
    assert!(retired(&b).await);
    Ok(())
}
