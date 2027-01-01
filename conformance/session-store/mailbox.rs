//! Saved-turn receipt ordering against a scripted Store, not crash durability.
use super::super::{
    Failure, Reconciled, Writer,
    peer::{
        child,
        handoff::{Signal, abandon_after_ready, close_queued},
    },
};
use super::{Cancellation, Lane, Mailbox, Progress, Reject, Step, Submission};
use crate::core::Connection;
use moly_protocol::{
    RunId, SessionId,
    history::{Attribution, v2::Disposition},
    store::{Code, Command, Durability},
};
use moly_store_client::{Config, Error};
use serde_json::json;
use std::{num::NonZeroU64, sync::Arc, task::Waker, time::Duration};
use tokio::{net::TcpListener, time::timeout};

type Test<T = ()> = Result<T, Box<dyn std::error::Error + Send + Sync>>;
const LIMIT: Duration = Duration::from_secs(15);

#[path = "accepted.rs"]
mod accepted;
#[path = "idle_close.rs"]
mod idle_close;
#[path = "input_order.rs"]
mod input_order;
#[path = "queued_start.rs"]
mod queued_start;
#[path = "selection.rs"]
mod selection;
#[path = "tool_gates.rs"]
mod tool_gates;

// Single-mailbox fixtures get an isolated order domain. To compare
// acceptances, construct mailboxes on the same Server explicitly.
impl Mailbox {
    pub(in crate::core::recording::owned) fn new(
        writer: Writer,
    ) -> Result<Self, super::Unavailable> {
        let server = crate::core::Server::with_local_executor(None).expect("fixture server");
        Self::on_server(&server, writer)
    }
}

pub(in crate::core::recording::owned) fn allow(
    m: &mut Mailbox,
    c: &Connection,
) -> Result<(), Reject> {
    m.set_access(
        &m.activation(),
        c,
        super::Access::Attached { can_cancel: true },
    )
}

async fn open(scenario: &str, argument: String) -> Test<Mailbox> {
    open_with_marker(scenario, argument, None).await
}

async fn open_with_marker(
    scenario: &str,
    argument: String,
    marker: Option<&std::path::Path>,
) -> Test<Mailbox> {
    Ok(Mailbox::new(writer(scenario, argument, marker).await?)?)
}

async fn writer(
    scenario: &str,
    argument: String,
    marker: Option<&std::path::Path>,
) -> Test<Writer> {
    let session = SessionId::new();
    let mut command = child::fixture("mailbox.py").await?;
    command
        .args
        .extend([session.to_string(), scenario.into(), argument]);
    if let Some(path) = marker {
        command.args.push(path.to_str().ok_or("marker")?.into());
    }
    let binding = Config {
        command,
        namespace: "fixture".into(),
        options: json!({}),
        durability: Durability::ProcessCrash,
    };
    Ok(Writer::open(binding, None, session).await?)
}

async fn gated(scenario: &str) -> Test<(Mailbox, TcpListener)> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let mailbox = open(scenario, listener.local_addr()?.port().to_string()).await?;
    Ok((mailbox, listener))
}

async fn closed_channel() -> Test<(Mailbox, SessionId)> {
    let (mut m, listener) = gated("before_queued").await?;
    let Lane::Ready(w) = &mut m.lane else {
        return Err("expected writer".into());
    };
    let session_id = w.view.grant.summary.session_id;
    // Retire the actual StoreClient before dispatch without consuming
    // the writer's channel option.
    drop(timeout(LIMIT, child::ready(&listener)).await??);
    let client = w.client.as_mut().ok_or("no StoreClient")?;
    assert_eq!(
        timeout(LIMIT, client.wait_for_loss()).await?,
        Error::Unavailable
    );
    Ok((m, session_id))
}

// Nothing else may have to wake the host after its first wait completed.
pub(in crate::core::recording::owned) async fn buffered(
    m: &mut Mailbox,
) -> Result<Progress, Failure> {
    tokio::select! {
        biased;
        report = m.next() => report.take(),
        () = std::future::ready(()) => panic!("lost buffered report"),
    }
}

// Collection and extraction probe again. Neither should be needed
// to observe loss that was already visible at receipt consumption.
async fn fenced_before_collection(m: &mut Mailbox) -> Test {
    abandon_after_ready(m.next()).await?;
    assert!(matches!(&m.lane, Lane::Stopped(Some(w)) if w.is_fenced()));
    Ok(())
}

async fn next(mailbox: &mut Mailbox) -> Test<Progress> {
    Ok(timeout(LIMIT, mailbox.next()).await?.take()?)
}

// Poll again after dropping the owner's first wait. No timer races the receipt:
// the peer has checked the whole request and cannot reply until we drop the gate.
async fn still_waiting(mailbox: &mut Mailbox) {
    assert!(matches!(mailbox.take_writer(), Err(Reject::Busy)));
    tokio::select! {
        biased;
        _ = mailbox.next() => panic!("progress before receipt"),
        () = std::future::ready(()) => {}
    }
}

async fn cancelled(m: &mut Mailbox, listener: &TcpListener, run: RunId) -> Test {
    let end = timeout(LIMIT, child::cancel(m.next(), listener)).await??;
    assert_eq!(m.cancel_run(run, 41), Err(Reject::TooLate));
    still_waiting(m).await;
    drop(end);
    assert!(matches!(next(m).await?, Progress::Ended {
        run: ended, disposition: Disposition::Cancelled, answer: None,
    } if ended == run));
    Ok(())
}

#[tokio::test]
async fn cancelling_a_reserved_start_publishes_input_but_never_authorizes_work() -> Test {
    let (mut mailbox, listener) = gated("cancel").await?;
    let (conn, _rx) = Connection::new();
    let turn = Submission {
        activation: &mailbox.activation(),
        connection: &conn,
        id: NonZeroU64::MIN,
    };
    allow(&mut mailbox, &conn)?;
    mailbox.start(turn, "fixture".into(), 10)?;
    let start = timeout(LIMIT, child::cancel(mailbox.next(), &listener)).await??;
    assert_eq!(mailbox.cancel(turn, 20)?, Cancellation::Stopping);
    conn.close();
    mailbox.disconnect(&conn);
    assert_eq!(mailbox.cancel(turn, 21), Err(Reject::Stale));
    still_waiting(&mut mailbox).await;
    drop(start);
    let Progress::Accepted {
        run,
        entry_id,
        work: None,
    } = next(&mut mailbox).await?
    else {
        return Err("expected accepted input without work".into());
    };
    cancelled(&mut mailbox, &listener, run).await?;
    let mut writer = mailbox.take_writer()?;
    assert_eq!(entry_id, writer.view.recording.history.entries[0].id);
    writer.release().await?;
    Ok(())
}

fn answer(mailbox: &mut Mailbox, run: RunId) -> Result<(), Reject> {
    let attribution = Attribution {
        provider: "mock".into(),
        binding: "fixture".into(),
        model: "synthetic".into(),
    };
    mailbox.answer(run, "result".into(), None, attribution, 30)
}

async fn freeze(mailbox: &mut Mailbox) -> Test<RunId> {
    let Progress::Accepted {
        run,
        work: Some(work),
        ..
    } = next(mailbox).await?
    else {
        return Err("expected accepted input with work".into());
    };
    assert!(!work.is_cancelled());
    answer(mailbox, run)?;
    assert_eq!(mailbox.model_failed(run, None, 31), Err(Reject::Stale));
    assert!(matches!(next(mailbox).await?, Progress::Frozen));
    assert_eq!(mailbox.model_failed(run, None, 32), Err(Reject::Stale));
    assert!(work.is_cancelled());
    Ok(run)
}

#[tokio::test]
async fn cancellation_loses_at_freeze_but_only_the_end_receipt_reveals_the_answer() -> Test {
    let (mut mailbox, listener) = gated("complete").await?;
    let (conn, _rx) = Connection::new();
    let turn = Submission {
        activation: &mailbox.activation(),
        connection: &conn,
        id: NonZeroU64::MIN,
    };
    mailbox.start(turn, "fixture".into(), 10)?;
    let (peer, _other) = Connection::new();
    allow(&mut mailbox, &conn)?;
    allow(&mut mailbox, &peer)?;
    let run = freeze(&mut mailbox).await?;
    let candidate = timeout(LIMIT, child::cancel(mailbox.next(), &listener)).await??;
    assert_eq!(mailbox.cancel(turn, 40), Err(Reject::TooLate));
    assert_eq!(
        mailbox.cancel_accepted(turn.activation, &peer, run, 41),
        Err(Reject::TooLate)
    );
    still_waiting(&mut mailbox).await;
    drop(candidate);
    assert!(matches!(next(&mut mailbox).await?, Progress::Closing));
    let end = timeout(LIMIT, child::cancel(mailbox.next(), &listener)).await??;
    assert_eq!(mailbox.cancel(turn, 50), Err(Reject::TooLate));
    assert_eq!(
        mailbox.cancel_accepted(turn.activation, &peer, run, 51),
        Err(Reject::TooLate)
    );
    let fresh = Submission {
        id: NonZeroU64::new(2).expect("id"),
        ..turn
    };
    assert_eq!(mailbox.start(fresh, "next".into(), 60), Err(Reject::Busy));
    still_waiting(&mut mailbox).await;
    drop(end);
    abandon_after_ready(mailbox.next()).await?;
    assert!(matches!(mailbox.take_writer(), Err(Reject::Busy)));
    assert_eq!(
        mailbox.close_idle(turn.activation, &peer, 3),
        Err(Reject::Busy)
    );
    assert_eq!(
        mailbox.select_head(turn.activation, &peer, 3, None),
        Err(Reject::Busy)
    );
    assert_eq!(
        mailbox.start(
            Submission {
                id: NonZeroU64::new(3).expect("id"),
                ..turn
            },
            "late".into(),
            70
        ),
        Err(Reject::Busy)
    );
    assert!(matches!(buffered(&mut mailbox).await?, Progress::Ended {
        run: ended, disposition: Disposition::Completed, answer: Some(text),
    } if ended == run && text == "result"));
    mailbox.take_writer()?.release().await?;
    Ok(())
}

#[tokio::test]
async fn idle_store_loss_revokes_work_and_rejects_a_late_completion() -> Test {
    let (mut mailbox, listener) = gated("idle_loss").await?;
    let (conn, _rx) = Connection::new();
    let turn = Submission {
        activation: &mailbox.activation(),
        connection: &conn,
        id: NonZeroU64::MIN,
    };
    mailbox.start(turn, "fixture".into(), 10)?;
    let Progress::Accepted {
        run,
        work: Some(work),
        ..
    } = next(&mut mailbox).await?
    else {
        return Err("no model signal".into());
    };
    let peer = timeout(LIMIT, child::ready(&listener)).await??;
    assert!(!work.is_cancelled());
    drop(peer);
    assert!(matches!(
        timeout(LIMIT, mailbox.next()).await?.take(),
        Err(Failure::Store(Error::Unavailable))
    ));
    assert!(work.is_cancelled());
    assert_eq!(answer(&mut mailbox, run), Err(Reject::Fenced));
    let writer = mailbox.take_writer()?;
    assert!(writer.is_fenced() && writer.pending.is_none());
    assert_eq!(writer.view.entries.len(), 1);
    Ok(())
}

// Observe completion without polling the join or advancing the mailbox.
pub(in crate::core::recording::owned) async fn queued(mailbox: &Mailbox) -> Test {
    let Lane::Pending(_, job) = &mailbox.lane else {
        return Err("no pending decision".into());
    };
    timeout(LIMIT, async {
        while !job.is_finished() {
            tokio::task::yield_now().await;
        }
    })
    .await?;
    Ok(())
}

pub(in crate::core::recording::owned) async fn accept_without_work_on_last_tick(
    mut mailbox: Mailbox,
) -> Test<Mailbox> {
    use std::{future::poll_fn, pin::pin, task::ready};
    use tokio::task::coop::{has_budget_remaining, poll_proceed};

    timeout(
        LIMIT,
        tokio::spawn(async move {
            let start = mailbox.turn.as_ref().ok_or("missing start")?.start;
            let accepted = poll_fn(|cx| {
                // Leave exactly one tick for the join. Drop the wait on
                // Pending, just as if another mailbox command won select!.
                loop {
                    let tick = ready!(poll_proceed(cx));
                    if !has_budget_remaining() {
                        break;
                    }
                    tick.made_progress();
                }
                pin!(mailbox.next()).poll(cx).map(|report| {
                    assert!(matches!(&report.0.report, Some(Ok(Progress::Accepted { work: None, .. }))));
                    report.take()
                })
            })
            .await?;
            assert!(matches!(accepted, Progress::Accepted { entry_id, work: None, .. } if entry_id == start));
            Ok(mailbox)
        }),
    )
    .await??
}

fn observe(mailbox: &mut Mailbox) -> Arc<Signal> {
    // Observe the actual worker arming its idle monitor. Never poll
    // the Store ourselves: that would mask a cold Windows pipe read.
    let loss = Signal::new();
    mailbox.handoff = Waker::from(loss.clone());
    loss
}

async fn close_before_next(
    mailbox: &mut Mailbox,
    listener: &TcpListener,
    loss: Arc<Signal>,
) -> Test<tokio::io::BufReader<tokio::net::TcpStream>> {
    let before_receipt = timeout(LIMIT, child::ready(listener)).await??;
    let Lane::Pending(_, job) = &mut mailbox.lane else {
        return Err("no worker".into());
    };
    timeout(LIMIT, close_queued(job, listener, before_receipt, loss)).await?
}

#[tokio::test]
async fn ownership_loss_while_a_receipt_is_queued_preserves_input_without_work() -> Test {
    let (mut mailbox, listener) = gated("stdout_loss").await?;
    let (conn, _rx) = Connection::new();
    let turn = Submission {
        activation: &mailbox.activation(),
        connection: &conn,
        id: NonZeroU64::MIN,
    };
    let loss = observe(&mut mailbox);
    mailbox.start(turn, "fixture".into(), 10)?;
    let _after_close = close_before_next(&mut mailbox, &listener, loss).await?;
    let mut mailbox = accept_without_work_on_last_tick(mailbox).await?;
    assert_eq!(mailbox.cancel(turn, 50), Err(Reject::Fenced));
    let writer = mailbox.take_writer()?;
    assert!(writer.is_fenced() && writer.pending.is_none());
    assert_eq!(writer.view.entries.len(), 1);
    assert!(matches!(mailbox.accepted_inputs(), [input]
        if input.entry_id == writer.view.recording.history.entries[0].id));
    Ok(())
}

#[tokio::test]
async fn a_lost_worker_cannot_leave_a_live_run_or_authorize_replacement_work() -> Test {
    let (mut mailbox, _listener) = gated("complete").await?;
    let (conn, _rx) = Connection::new();
    let turn = Submission {
        activation: &mailbox.activation(),
        connection: &conn,
        id: NonZeroU64::MIN,
    };
    mailbox.start(turn, "fixture".into(), 10)?;
    let Progress::Accepted {
        run,
        work: Some(work),
        ..
    } = next(&mut mailbox).await?
    else {
        return Err("expected work".into());
    };
    mailbox.launch(Step::Check(30), |_| async {
        panic!("synthetic worker failure")
    });
    assert!(matches!(
        timeout(LIMIT, mailbox.next()).await?.take(),
        Err(Failure::WorkerLost)
    ));
    assert!(work.is_cancelled());
    assert_eq!(answer(&mut mailbox, run), Err(Reject::Fenced));
    assert!(matches!(mailbox.take_writer(), Err(Reject::Fenced)));
    Ok(())
}

#[tokio::test]
async fn lost_replies_fence_the_exact_write_until_explicit_reconciliation() -> Test {
    let dir = tempfile::tempdir()?;
    use Reconciled::{NotPublished, Published};
    for (scenario, confirmed, outcome) in [
        ("lose_start", 0, Published),
        ("refuse_start", 0, NotPublished),
        ("lose_cancel", 1, Published),
        ("lose_answer", 1, Published),
        ("lose_end", 2, Published),
        ("miss_end", 2, NotPublished),
    ] {
        let marker = dir.path().join(scenario);
        let mut mailbox = open(scenario, marker.to_str().ok_or("marker path")?.into()).await?;
        let (conn, _rx) = Connection::new();
        let turn = Submission {
            activation: &mailbox.activation(),
            connection: &conn,
            id: NonZeroU64::MIN,
        };
        allow(&mut mailbox, &conn)?;
        mailbox.start(turn, "fixture".into(), 10)?;
        let run = if confirmed == 0 {
            assert_eq!(mailbox.cancel(turn, 20)?, Cancellation::Stopping);
            RunId::new() // No run has been published.
        } else if scenario == "lose_cancel" {
            assert_eq!(mailbox.cancel(turn, 20)?, Cancellation::Stopping);
            let Progress::Accepted {
                run, work: None, ..
            } = next(&mut mailbox).await?
            else {
                return Err("expected accepted input without work".into());
            };
            run
        } else {
            freeze(&mut mailbox).await?
        };
        if confirmed == 2 {
            assert!(matches!(next(&mut mailbox).await?, Progress::Closing));
        }
        let Err(Failure::Store(error)) = timeout(LIMIT, mailbox.next()).await?.take() else {
            return Err("expected unconfirmed change".into());
        };
        assert_eq!(
            error,
            if scenario == "refuse_start" {
                Error::Unconfirmed(Code::LimitExceeded)
            } else {
                Error::Uncertain
            }
        );
        let fresh = Submission {
            id: NonZeroU64::new(2).expect("id"),
            ..turn
        };
        assert_eq!(mailbox.start(fresh, "next".into(), 40), Err(Reject::Fenced));
        assert_eq!(mailbox.cancel(turn, 50), Err(Reject::Fenced));
        assert_eq!(
            mailbox.cancel_accepted(turn.activation, &conn, run, 51),
            Err(Reject::Fenced)
        );
        assert_eq!(answer(&mut mailbox, run), Err(Reject::Fenced));
        assert!(matches!(
            timeout(LIMIT, mailbox.next()).await?.take(),
            Err(Failure::Fenced)
        ));

        assert_eq!(mailbox.accepted_inputs().len(), usize::from(confirmed != 0));
        let writer = mailbox.take_writer()?;
        assert!(writer.is_fenced());
        assert_eq!(writer.view.entries.len(), confirmed);
        assert_eq!(writer.view.grant.summary.revision.0, confirmed as u64);
        assert!(
            matches!(&writer.pending, Some(Command::Commit { claim, .. })
            if *claim == writer.view.grant.claim)
        );
        // At the old base the new peer refuses any retry. Otherwise
        // it requires the exact operation, old base and entry bytes.
        let Err(refused) = Mailbox::new(*writer) else {
            return Err("reused a fenced writer".into());
        };
        let mut writer = refused.writer;
        assert_eq!(writer.reconcile(None).await?, outcome);
        assert!(writer.pending.is_none() && !writer.is_fenced());
        assert_eq!(
            writer.view.entries.len(),
            confirmed + usize::from(outcome == Published)
        );
        let unsettled = matches!(scenario, "lose_start" | "lose_answer" | "miss_end");
        assert_eq!(writer.inspect_recovery()?.is_some(), unsettled);
        assert!(matches!(mailbox.next().await.take(), Err(Failure::Fenced)));
        writer.release().await?;
    }
    Ok(())
}
