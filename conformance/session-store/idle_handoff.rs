//! A confirmed operation and continued Store ownership are separate facts.
use super::*;
use crate::core::recording::owned::probe;

fn fenced_writer(m: &mut Mailbox, count: usize) -> Test {
    let w = m.take_writer()?;
    assert!(!w.retired && w.pending.is_none());
    assert!(w.view.entries.len() == count && w.view.grant.summary.revision.0 == count as u64);
    assert!(w.is_fenced(), "handed off a lost claim");
    assert!(matches!(w.inspect_recovery(), Err(Failure::Fenced)));
    assert!(matches!(w.fork_evidence(), Err(Failure::Fenced)));
    assert!(Mailbox::new(*w).is_err());
    Ok(())
}

#[tokio::test]
async fn extraction_rechecks_a_ready_writer_before_another_activation() -> Test {
    let (mut m, _) = closed_channel().await?;
    fenced_writer(&mut m, 0)?;

    let (mut m, listener) = gated("queue_end_eof").await?;
    let (a, b) = first(&mut m).await?;
    m.discard(a)?;
    m.discard(b)?;
    drop(timeout(LIMIT, child::cancel(m.next(), &listener)).await??);
    assert!(matches!(next(&mut m).await?, Progress::Ended { .. }));
    let Lane::Ready(w) = &mut m.lane else {
        return Err("lost healthy writer".into());
    };
    let _closed = lose_idle(w, &listener).await?;
    fenced_writer(&mut m, 3)
}

#[tokio::test]
async fn completed_end_fences_loss_even_if_the_queue_empties() -> Test {
    for discard_during_write in [true, false] {
        let (mut m, listener) = gated("queue_end_eof").await?;
        let (a, b) = prepare(&mut m).await?;
        if !discard_during_write {
            m.discard(a)?;
            m.discard(b)?;
        }
        let loss = observe(&mut m);
        assert!(matches!(next(&mut m).await?, Progress::Closing));
        let _closed = close_before_next(&mut m, &listener, loss).await?;
        if discard_during_write {
            m.discard(a)?;
            m.discard(b)?;
        }
        assert!(matches!(
            next(&mut m).await?,
            Progress::Ended {
                disposition: Disposition::Completed,
                answer: Some(_),
                ..
            }
        ));
        stopped(&mut m).await;
        fenced_writer(&mut m, 3)?;
    }
    Ok(())
}

#[tokio::test]
async fn unsuccessful_end_holds_input_and_fences_a_lost_writer() -> Test {
    for (scenario, expected) in [
        ("cancel_eof", Disposition::Cancelled),
        ("failed_eof", Disposition::Failed),
    ] {
        let (mut m, listener) = gated(scenario).await?;
        let (c, _out) = Connection::new();
        m.start(
            Submission {
                activation: &m.activation(),
                connection: &c,
                id: NonZeroU64::MIN,
            },
            "fixture".into(),
            10,
        )?;
        let Progress::Accepted {
            run,
            work: Some(work),
            ..
        } = next(&mut m).await?
        else {
            return Err("missing start".into());
        };
        let id = add(&mut m, &c, "queued")?;
        let loss = observe(&mut m);
        if expected == Disposition::Cancelled {
            assert_eq!(m.cancel_run(run, 20)?, Cancellation::Stopping);
        } else {
            let invalid = Attribution {
                provider: String::new(),
                binding: "fixture".into(),
                model: "synthetic".into(),
            };
            m.answer(run, "bad".into(), None, invalid, 20)?;
            assert!(matches!(next(&mut m).await?, Progress::InvalidAnswer));
        }
        assert!(work.is_cancelled());
        let _closed = close_before_next(&mut m, &listener, loss).await?;
        assert!(matches!(
            next(&mut m).await?,
            Progress::Ended { run: ended, disposition, answer: None } if ended == run && disposition == expected
        ));
        stopped(&mut m).await;
        assert!(m.pending().any(|p| p.message_id == id && p.held));
        m.discard(id)?;
        fenced_writer(&mut m, 2)?;
    }
    Ok(())
}

async fn resolving(
    dir: &tempfile::TempDir,
    published: bool,
) -> Test<(Mailbox, TcpListener, MessageId, RunId)> {
    let scenario = if published {
        "retry_queued_eof"
    } else {
        "base_queued_eof"
    };
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let marker = dir.path().join(scenario);
    let mut m = open_with_marker(
        scenario,
        listener.local_addr()?.port().to_string(),
        Some(&marker),
    )
    .await?;
    let (id, other) = first(&mut m).await?;
    assert!(matches!(next(&mut m).await?, Progress::Ended { .. }));
    m.discard(other)?;
    let run = m.turn.as_ref().ok_or("missing queued turn")?.run;
    assert!(matches!(
        timeout(LIMIT, m.next()).await?,
        Err(Failure::Store(Error::Uncertain))
    ));
    assert!(marker.is_file(), "missing lost-write marker");
    unresolved(&mut m, id);
    Ok((m, listener, id, run))
}

#[tokio::test]
async fn reconciliation_preserves_the_outcome_but_not_a_lost_claim() -> Test {
    let dir = tempfile::tempdir()?;
    for published in [true, false] {
        let (mut m, listener, id, run) = resolving(&dir, published).await?;
        let loss = observe(&mut m);
        m.reconcile(None)?;
        let _closed = close_before_next(&mut m, &listener, loss).await?;
        unresolved(&mut m, id);
        let Progress::Settled {
            outcome,
            delivery: Some((message, state)),
        } = next(&mut m).await?
        else {
            return Err("missing settlement".into());
        };
        assert_eq!(message, id);
        assert!(m.reserved().is_none());
        stopped(&mut m).await;
        assert!(matches!(&m.lane, Lane::Stopped(Some(w)) if w.is_fenced()));
        if published {
            assert_eq!(outcome, Reconciled::Published);
            assert!(matches!(state, MessageState::Delivered { run_id } if run_id == run));
            assert!(m.pending().next().is_none());
            fenced_writer(&mut m, 4)?;
        } else {
            assert_eq!(outcome, Reconciled::NotPublished);
            assert!(matches!(state, MessageState::Held));
            assert!(m.pending().any(|p| p.message_id == id && p.held));
            m.discard(id)?;
            fenced_writer(&mut m, 3)?;
        }
    }
    Ok(())
}

#[tokio::test]
async fn extraction_rechecks_loss_while_input_is_held_after_settlement() -> Test {
    let dir = tempfile::tempdir()?;
    let (mut m, listener, id, _) = resolving(&dir, false).await?;
    m.reconcile(None)?;
    drop(timeout(LIMIT, child::cancel(m.next(), &listener)).await??);
    assert!(matches!(next(&mut m).await?, Progress::Settled {
        outcome: Reconciled::NotPublished,
        delivery: Some((msg, MessageState::Held)),
    } if msg == id));
    assert!(matches!(m.take_writer(), Err(Reject::Busy)));
    let Lane::Stopped(Some(w)) = &mut m.lane else {
        return Err("missing stopped writer".into());
    };
    let _closed = lose_idle(w, &listener).await?;
    m.discard(id)?;
    fenced_writer(&mut m, 3)
}

// Make loss observable after the receipt. Do not advance the mailbox
// or poll the writer again before extraction. Keep the child alive.
async fn lose_idle(
    w: &mut Writer,
    listener: &TcpListener,
) -> Test<tokio::io::BufReader<tokio::net::TcpStream>> {
    let loss = Signal::new();
    probe(w, &Waker::from(loss.clone()));
    assert!(!w.is_fenced());
    drop(timeout(LIMIT, child::ready(listener)).await??);
    let closed = timeout(LIMIT, child::ready(listener)).await??;
    timeout(LIMIT, loss.0.notified()).await?;
    Ok(closed)
}
