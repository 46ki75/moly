//! Isolated workers for already authorized local Store observations.
//! The state module owns connection-scoped negotiations and continuations.
use super::Connection;
use moly_protocol::{
    SessionId,
    saved::{
        Transfer,
        catalog::{Continuation, Scan},
    },
};
use moly_store_client::{
    Error,
    discovery::{Config, Failure},
};
use serde_json::Value;
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tokio::{
    runtime::Builder,
    sync::{OwnedSemaphorePermit, Semaphore, TryAcquireError, oneshot},
    time::{Instant, sleep_until, timeout},
};
use tokio_util::{sync::CancellationToken, task::TaskTracker};

#[cfg(test)]
#[path = "../../../../conformance/session-store/discovery_workers.rs"]
mod tests;

mod state;
pub(crate) use state::{Dispatch, Host, Reply};

const CHANNELS: usize = 2;
const BUDGET: Duration = Duration::from_secs(150);
const DRAIN: Duration = Duration::from_secs(5);

enum Operation {
    List(Scan, Option<Instant>),
    Inspect(SessionId),
}

enum Next {
    Catalog(Continuation),
    Inspection(Transfer),
}

#[derive(Debug, PartialEq, Eq, thiserror::Error)]
enum Fault {
    #[error("discovery capacity exhausted")]
    Busy,
    #[error("discovery stopped")]
    Closed,
    #[error("discovery deadline exceeded")]
    Timeout,
    #[error("discovery settlement unconfirmed")]
    Unconfirmed,
    #[error(transparent)]
    Store(Error),
}

struct Workers {
    slots: Arc<Semaphore>,
    tracked: TaskTracker,
    shutdown: CancellationToken,
    lost: Arc<AtomicBool>,
}

// A panic, including during runtime teardown, must not recycle the slot.
// Only confirmed settlement disarms this guard.
struct Charge {
    slot: Option<OwnedSemaphorePermit>,
    lost: Arc<AtomicBool>,
}

impl Drop for Charge {
    fn drop(&mut self) {
        if let Some(slot) = self.slot.take() {
            slot.forget();
            self.lost.store(true, Ordering::Release);
        }
    }
}

#[derive(Clone)]
struct Stop {
    shutdown: CancellationToken,
    closed: CancellationToken,
    abandoned: CancellationToken,
    deadline: Instant,
}

impl Stop {
    async fn wait(&self) {
        tokio::select! {
            _ = self.shutdown.cancelled() => (),
            _ = self.closed.cancelled() => (),
            _ = self.abandoned.cancelled() => (),
            _ = sleep_until(self.deadline) => (),
        }
    }

    fn check(&self) -> Result<(), Fault> {
        if self.shutdown.is_cancelled()
            || self.closed.is_cancelled()
            || self.abandoned.is_cancelled()
        {
            Err(Fault::Closed)
        } else if Instant::now() >= self.deadline {
            Err(Fault::Timeout)
        } else {
            Ok(())
        }
    }
}

impl Workers {
    fn new() -> Self {
        Self {
            slots: Arc::new(Semaphore::new(CHANNELS)),
            tracked: TaskTracker::new(),
            shutdown: CancellationToken::new(),
            lost: Arc::default(),
        }
    }

    // The caller must reauthorize and separately budget any retained state.
    async fn observe(
        &self,
        connection: &Connection,
        config: Config,
        operation: Operation,
    ) -> Result<(Value, Option<Next>), Fault> {
        let expires = match &operation {
            Operation::List(_, expires) => *expires,
            Operation::Inspect(_) => None,
        };
        self.run(connection, expires, async move |stop| match operation {
            Operation::List(scan, _) => {
                let (scope, after, limit) = scan.query();
                let page = config
                    .list_until(scope.clone(), after, limit, stop.wait())
                    .await?;
                let (reply, next) = scan
                    .finish(page.items, page.unverified_scope, page.next_after)
                    .map_err(|_| Error::Protocol)?;
                Ok((reply, next.map(Next::Catalog)))
            }
            Operation::Inspect(id) => {
                let history = config.history;
                let data = config.inspect_until(id, stop.wait()).await?;
                let (reply, next) = Transfer::start(history, data).map_err(|_| Error::Protocol)?;
                Ok((reply, next.map(Next::Inspection)))
            }
        })
        .await
    }

    async fn run<T: Send + 'static>(
        &self,
        connection: &Connection,
        expires: Option<Instant>,
        job: impl AsyncFnOnce(Stop) -> Result<T, Failure> + Send + 'static,
    ) -> Result<T, Fault> {
        // A catalog continuation cannot extend the original transfer,
        // even if the requesting task stops polling during the exchange.
        let budget = Instant::now() + BUDGET;
        let stop = Stop {
            shutdown: self.shutdown.clone(),
            closed: connection.closed.clone(),
            abandoned: CancellationToken::new(),
            deadline: expires.map_or(budget, |end| budget.min(end)),
        };
        stop.check()?;
        // Closing a tracker does not prevent new tokens. Register *before*
        // admission so shutdown can never miss a worker that got a slot.
        let tracked = self.tracked.token();
        let slot = self
            .slots
            .clone()
            .try_acquire_owned()
            .map_err(|err| match err {
                TryAcquireError::Closed => Fault::Closed,
                TryAcquireError::NoPermits => Fault::Busy,
            })?;
        let _cancel = stop.abandoned.clone().drop_guard();
        let signal = stop.clone();
        let lost = self.lost.clone();
        let (tx, rx) = oneshot::channel();
        // This is not a connection task. Neither aborting a request nor
        // blocking in pipe teardown can take down the Server runtime.
        std::thread::Builder::new()
            .spawn(move || {
                let _tracked = tracked;
                let mut charge = Charge {
                    slot: Some(slot),
                    lost,
                };
                let result = execute(signal, job);
                let reply = match result {
                    Ok(value) => Ok((value, charge.slot.take())),
                    Err(Failure::Operation(error)) => {
                        drop(charge.slot.take());
                        Err(Fault::Store(error))
                    }
                    Err(Failure::Cancelled) => {
                        drop(charge.slot.take());
                        Err(Fault::Closed)
                    }
                    Err(Failure::LaunchUnconfirmed | Failure::Cleanup { .. }) => {
                        Err(Fault::Unconfirmed)
                    }
                };
                drop(charge);
                // Keep an unconsumed successful observation charged as well.
                let _ = tx.send(reply);
            })
            .map_err(|_| Fault::Store(Error::Unavailable))?;
        let result = tokio::select! {
            biased;
            () = stop.wait() => Err(Fault::Closed),
            result = rx => result.map_err(|_| Fault::Unconfirmed),
        };
        // Disconnection or expiry can race the successful receiver poll.
        stop.check()?;
        let (value, _slot) = result??;
        Ok(value)
    }

    fn close(&self) {
        self.slots.close();
        self.shutdown.cancel();
        self.tracked.close();
    }

    async fn shutdown(&self) -> Result<(), Fault> {
        self.close();
        timeout(DRAIN, self.tracked.wait())
            .await
            .map_err(|_| Fault::Unconfirmed)?;
        if self.lost.load(Ordering::Acquire) {
            return Err(Fault::Unconfirmed);
        }
        Ok(())
    }
}

impl Drop for Workers {
    fn drop(&mut self) {
        self.close();
    }
}

fn execute<T>(stop: Stop, job: impl AsyncFnOnce(Stop) -> Result<T, Failure>) -> Result<T, Failure> {
    // Each channel gets its own blocking pool: a Windows stdout read can
    // outlive its future while stdin needs a second worker. Dropping this
    // runtime joins both workers before any capacity can be released.
    let runtime = Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(2)
        .build()
        .map_err(|_| Error::Unavailable)?;
    runtime.block_on(async move {
        if stop.check().is_err() {
            return Err(Failure::Cancelled);
        }
        job(stop).await
    })
}
