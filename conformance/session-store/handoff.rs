//! Observe the Server worker without consuming the pending writer.
use super::{Test, child::ready};
use std::{
    pin::Pin,
    sync::Arc,
    task::{Context, Wake, Waker},
};
use tokio::{
    io::BufReader,
    net::{TcpListener, TcpStream},
    sync::Notify,
    task::JoinHandle,
};

pub(in crate::core::recording::owned) struct Signal(pub(in crate::core::recording::owned) Notify);
impl Wake for Signal {
    fn wake(self: Arc<Self>) {
        self.0.notify_one();
    }
}

impl Signal {
    pub(in crate::core::recording::owned) fn new() -> Arc<Self> {
        Arc::new(Self(Notify::new()))
    }
}

// The join has buffered the completed wait, but its other branch is still
// pending when the caller goes away. Only the operation owner survives.
pub(in crate::core::recording::owned) async fn abandon_after_ready<T>(
    wait: impl Future<Output = T>,
) -> Test {
    let (done, ready) = tokio::sync::oneshot::channel();
    let completed = async {
        let output = wait.await;
        done.send(()).expect("completion signal");
        output
    };
    let join = async { tokio::join!(completed, std::future::pending::<()>()) };
    tokio::select! {
        _ = join => panic!("unexpected join completion"),
        result = tokio::time::timeout(std::time::Duration::from_secs(15), ready) => result??,
    }
    Ok(())
}

/// Caller bounds the whole handoff with a timeout.
pub(in crate::core::recording::owned) async fn close_queued<T>(
    job: &mut JoinHandle<T>,
    listener: &TcpListener,
    before_receipt: BufReader<TcpStream>,
    loss: Arc<Signal>,
) -> Test<BufReader<TcpStream>> {
    let done = Signal::new();
    let waker = Waker::from(done.clone());
    assert!(
        Pin::new(&mut *job)
            .poll(&mut Context::from_waker(&waker))
            .is_pending()
    );
    drop(before_receipt);
    done.0.notified().await;
    assert!(job.is_finished());

    close_armed(listener, loss).await
}

/// Arm the reader after a successful handoff, then make loss observable
/// without polling the writer again. Caller bounds the wait.
pub(in crate::core::recording::owned) async fn lose_idle(
    writer: &mut super::Writer,
    listener: &TcpListener,
) -> Test<BufReader<TcpStream>> {
    let loss = Signal::new();
    super::super::probe(writer, &Waker::from(loss.clone()));
    assert!(!writer.is_fenced());
    close_armed(listener, loss).await
}

/// Close stdout after the reader is armed. Keep the child alive so
/// process exit cannot mask a missing pipe-loss check. Caller bounds the wait.
pub(in crate::core::recording::owned) async fn close_armed(
    listener: &TcpListener,
    loss: Arc<Signal>,
) -> Test<BufReader<TcpStream>> {
    drop(ready(listener).await?);
    let after_close = ready(listener).await?;
    loss.0.notified().await;
    Ok(after_close)
}
