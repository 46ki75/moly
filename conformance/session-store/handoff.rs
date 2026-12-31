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

    // Close stdout with the confirmed receipt still queued. Keep the child
    // alive so process exit cannot mask a missing pipe-loss check.
    drop(ready(listener).await?);
    let after_close = ready(listener).await?;
    loss.0.notified().await;
    Ok(after_close)
}
