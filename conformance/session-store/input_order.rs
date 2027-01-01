//! Mailbox acceptance, not worker completion or report delivery.
use super::*;
use crate::core::Server;
use std::cmp::Ordering::{Equal, Greater, Less};

async fn ready(server: &Server) -> Test<(Mailbox, TcpListener, RunId)> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let w = writer("cancel", listener.local_addr()?.port().to_string(), None).await?;
    let mut m = Mailbox::on_server(server, w)?;
    let (client, _rx) = Connection::new();
    let key = Submission {
        activation: &m.activation(),
        connection: &client,
        id: NonZeroU64::MIN,
    };
    allow(&mut m, &client)?;
    m.start(key, "fixture".into(), 10)?;
    let gate = timeout(LIMIT, child::cancel(m.next(), &listener)).await??;
    assert_eq!(m.cancel(key, 20)?, Cancellation::Stopping);
    drop(gate);
    queued(&m).await?;
    assert!(m.accepted_inputs().is_empty());
    let run = m.turn.as_ref().ok_or("reservation")?.run;
    Ok((m, listener, run))
}

async fn finish(m: &mut Mailbox, listener: TcpListener, run: RunId) -> Test {
    cancelled(m, &listener, run).await?;
    let mut writer = m.take_writer()?;
    assert!(matches!(m.accepted_inputs(), [input]
        if input.entry_id == writer.view.recording.history.entries[0].id));
    writer.release().await?;
    Ok(())
}

#[tokio::test]
async fn a_buffered_report_cannot_erase_or_reorder_acceptance() -> Test {
    let server = Server::with_local_executor(None)?;
    let other = Server::with_local_executor(None)?;
    let (mut a, la, ra) = ready(&server).await?;
    let (mut b, lb, rb) = ready(&server.clone()).await?;
    let (mut c, lc, rc) = ready(&other).await?;

    // A's worker finished first. Consume B first, then abandon the
    // enclosing join. Neither cancellation nor waiter loss
    // changes which input the mailbox accepted.
    abandon_after_ready(b.next()).await?;
    assert!(matches!(
        next(&mut c).await?,
        Progress::Accepted { work: None, .. }
    ));
    assert!(matches!(
        next(&mut a).await?,
        Progress::Accepted { work: None, .. }
    ));
    assert!(matches!(b.accepted_inputs(), [_]));
    finish(&mut a, la, ra).await?;
    assert!(matches!(buffered(&mut b).await?, Progress::Accepted {
        run, entry_id, work: None,
    } if run == rb && entry_id == b.accepted_inputs()[0].entry_id));
    finish(&mut b, lb, rb).await?;
    finish(&mut c, lc, rc).await?;
    let ([last], [first], [foreign]) = (
        a.accepted_inputs(),
        b.accepted_inputs(),
        c.accepted_inputs(),
    ) else {
        return Err("missing or duplicate acceptance".into());
    };
    assert_eq!(first.compare(last), Some(Less));
    assert_eq!(last.compare(first), Some(Greater));
    assert_eq!(first.compare(first), Some(Equal));
    assert_eq!(first.compare(foreign), None);
    assert_eq!(foreign.compare(last), None);
    Ok(())
}

#[tokio::test]
async fn a_direct_start_can_be_accepted_between_a_queued_write_and_delivery() -> Test {
    let server = Server::with_local_executor(None)?;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let w = writer("queue", listener.local_addr()?.port().to_string(), None).await?;
    let mut m = Mailbox::on_server(&server, w)?;
    let (id, other) = queued_start::first(&mut m).await?;
    m.discard(other)?;
    drop(timeout(LIMIT, child::cancel(m.next(), &listener)).await??);
    assert!(matches!(next(&mut m).await?, Progress::Ended { .. }));
    drop(timeout(LIMIT, child::cancel(m.next(), &listener)).await??);
    queued(&m).await?;
    assert_eq!(m.reserved(), Some(id));
    assert_eq!(m.accepted_inputs().len(), 1);

    let (mut direct, gate, run) = ready(&server).await?;
    assert!(matches!(
        next(&mut direct).await?,
        Progress::Accepted { .. }
    ));
    finish(&mut direct, gate, run).await?;

    let Progress::Delivered {
        message_id,
        entry_id,
        run,
        work: Some(_),
        ..
    } = next(&mut m).await?
    else {
        return Err("expected queued start".into());
    };
    assert_eq!(message_id, id);
    assert_eq!(m.cancel_run(run, 40)?, Cancellation::Stopping);
    cancelled(&mut m, &listener, run).await?;
    m.take_writer()?.release().await?;

    let [first, queued] = m.accepted_inputs() else {
        return Err("expected exactly two accepted inputs".into());
    };
    let middle = &direct.accepted_inputs()[0];
    assert_eq!(queued.entry_id, entry_id);
    assert_eq!(first.compare(middle), Some(Less));
    assert_eq!(middle.compare(queued), Some(Less));
    Ok(())
}

#[tokio::test]
async fn exhausted_order_preserves_acceptance_without_wrapping_or_tying() -> Test {
    let server = Server::with_local_executor(None)?;
    server
        .0
        .input_order
        .store(u64::MAX - 1, std::sync::atomic::Ordering::Relaxed);
    let (mut a, la, ra) = ready(&server).await?;
    let (mut b, lb, rb) = ready(&server).await?;
    let (mut c, lc, rc) = ready(&server).await?;
    for m in [&mut a, &mut b, &mut c] {
        assert!(matches!(
            next(m).await?,
            Progress::Accepted { work: None, .. }
        ));
    }
    finish(&mut a, la, ra).await?;
    finish(&mut b, lb, rb).await?;
    finish(&mut c, lc, rc).await?;
    let ([last], [unknown], [later]) = (
        a.accepted_inputs(),
        b.accepted_inputs(),
        c.accepted_inputs(),
    ) else {
        return Err("lost accepted input".into());
    };
    assert_eq!(last.compare(last), Some(Equal));
    assert_eq!(last.compare(unknown), None);
    assert_eq!(later.compare(last), None);
    assert_eq!(unknown.compare(later), None);
    Ok(())
}
