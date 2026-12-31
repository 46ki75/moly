//! Operator-pinned, connection-scoped discovery.
use super::{Connection, Fault, Next, Operation, Stop, Workers};
use crate::core::Server;
use moly_protocol::{
    ConnectionId, MAX_FRAME_BYTES, ProtocolError,
    saved::{
        Invalid,
        catalog::Scan,
        handshake::{Binding, Negotiation, Query},
    },
    store::{Code, HistoryVersion},
};
use moly_store_client::{
    Error,
    discovery::{Config, check_command},
};
use serde_json::Value;
use std::{
    sync::{Arc, Mutex, MutexGuard, OnceLock},
    time::Duration,
};
use tokio::{
    sync::{OwnedSemaphorePermit, Semaphore, watch},
    time::Instant,
};
use tokio_util::sync::CancellationToken;

#[cfg(test)]
#[path = "../../../../../conformance/session-store/discovery_state.rs"]
mod tests;

const OFFERS: usize = 64;
const PER_CONNECTION: usize = 16;
const LISTINGS: usize = 16;
const INSPECTIONS: usize = 2;
const REPLIES: usize = 8;
const DELIVERY: Duration = Duration::from_secs(10);
const OFFER_LIFETIME: Duration = Duration::from_secs(30);
const LIFETIME: Duration = Duration::from_secs(300);

#[derive(Debug, PartialEq, Eq, thiserror::Error)]
enum Refusal {
    #[error(transparent)]
    Offer(#[from] ProtocolError),
    #[error("invalid or expired discovery request")]
    Invalid,
    #[error("discovery binding denied")]
    Denied,
    #[error("discovery state limit reached")]
    Full,
    #[error("discovery stopped")]
    Closed,
    #[error(transparent)]
    Worker(#[from] Fault),
}

impl From<Invalid> for Refusal {
    fn from(_: Invalid) -> Self {
        Self::Invalid
    }
}

impl From<Refusal> for ProtocolError {
    fn from(refusal: Refusal) -> Self {
        use Error::Rejected;
        use Fault::Store;
        let code = match refusal {
            Refusal::Offer(error) => return error,
            Refusal::Invalid => "invalid_params",
            Refusal::Denied | Refusal::Worker(Store(Rejected(Code::Denied))) => "discovery_denied",
            Refusal::Full | Refusal::Worker(Fault::Busy) => "discovery_busy",
            Refusal::Worker(Fault::Unconfirmed) => "discovery_unconfirmed",
            Refusal::Worker(Fault::Timeout | Store(Error::Timeout)) => "discovery_timeout",
            Refusal::Worker(Store(Error::Incompatible | Rejected(Code::Unsupported))) => {
                "discovery_incompatible"
            }
            Refusal::Worker(Store(Error::Protocol)) => "discovery_protocol",
            Refusal::Worker(Store(Rejected(Code::NotFound))) => "discovery_not_found",
            Refusal::Worker(Store(Rejected(Code::RevisionConflict))) => "discovery_view_lost",
            Refusal::Worker(Store(Rejected(Code::Corrupt))) => "discovery_corrupt",
            Refusal::Worker(Store(Rejected(Code::LimitExceeded))) => "discovery_limit",
            Refusal::Closed | Refusal::Worker(Fault::Closed | Store(_)) => "discovery_unavailable",
        };
        Self::new(code, "Saved discovery request failed")
    }
}

// Compare exactly the bytes from which we reconstruct the Store command.
// Unlike Value equality, this distinguishes the signs of floating zero.
fn compact(mut binding: Binding) -> Result<Box<[u8]>, Refusal> {
    binding.options.sort_all_objects();
    let bytes = serde_json::to_vec(&binding).map_err(|_| Refusal::Invalid)?;
    if bytes.len() > MAX_FRAME_BYTES {
        return Err(Refusal::Full);
    }
    Ok(bytes.into_boxed_slice())
}

pub(crate) enum Dispatch {
    Ordinary(Result<Value, ProtocolError>),
    Discovery(Result<Reply, ProtocolError>),
}

impl Server {
    /// After initialization, preserve the guarded handoff for every discovery success.
    pub(crate) async fn dispatch(
        &self,
        peer: &Connection,
        method: &str,
        params: Value,
    ) -> Dispatch {
        if let Some(host) = self.discovery() {
            let allow = |bytes: &[u8]| bytes == host.approved.as_ref();
            let state = &host.state;
            let staged = match method {
                "saved.discovery.negotiate" => state.stage_offer(peer, params),
                "saved.discovery.query" => state.stage_query(peer, params, allow).await,
                "saved.discovery.next" => state.stage_next(peer, params, allow).await,
                "saved.discovery.read" => state.stage_read(peer, params, allow).await,
                _ => return Dispatch::Ordinary(self.request(peer, method, params).await),
            };
            return Dispatch::Discovery(staged.map_err(Into::into));
        }
        Dispatch::Ordinary(self.request(peer, method, params).await)
    }
}

// Only Shared owns this handle. Its background task must never keep
// the Server itself alive, or final-owner shutdown could not run.
pub(crate) struct Host {
    approved: Box<[u8]>,
    state: Arc<Discovery>,
    drained: watch::Receiver<bool>,
}

// Construct outside the future: runtime teardown can discard the task
// before its first poll. Close admission before losing the result sender.
struct Supervisor {
    state: Arc<Discovery>,
    done: watch::Sender<bool>,
}

impl Drop for Supervisor {
    fn drop(&mut self) {
        self.state.close();
    }
}

impl Supervisor {
    async fn run(self) {
        self.state.maintain().await;
        if self.state.shutdown().await.is_ok() {
            let _ = self.done.send(true);
        }
    }
}

impl Host {
    pub(in crate::core) fn start(input: &[u8]) -> Result<Self, ProtocolError> {
        let invalid = || ProtocolError::new("invalid_config", "Invalid saved discovery binding");
        let binding = Binding::decode(input).map_err(|_| invalid())?;
        check_command(&binding.command).map_err(|_| invalid())?;
        let approved = compact(binding).map_err(|_| invalid())?;
        let state = Arc::new(Discovery::new());
        let (done, drained) = watch::channel(false);
        let supervisor = Supervisor {
            state: state.clone(),
            done,
        };
        tokio::spawn(supervisor.run());
        Ok(Self {
            approved,
            state,
            drained,
        })
    }

    pub(in crate::core) fn close(&self) {
        self.state.close();
    }

    pub(crate) async fn stopped(&self) {
        self.state.workers.shutdown.cancelled().await;
    }

    // The task, not any one waiter, owns the single drain attempt.
    // Sender loss without confirmation includes timeout or task failure.
    pub(crate) async fn settled(&self) -> bool {
        self.drained.clone().wait_for(|done| *done).await.is_ok()
    }
}

impl Drop for Host {
    fn drop(&mut self) {
        self.close();
    }
}

struct Discovery {
    workers: Workers,
    drain_until: OnceLock<Instant>,
    pending: Mutex<Vec<Entry>>,
    listings: Arc<Semaphore>,
    inspections: Arc<Semaphore>,
    replies: Arc<Semaphore>,
}

/// A successful result and its one-use handoff to the connection writer.
pub(crate) struct Reply {
    pub(crate) result: Value,
    stop: Stop,
    ready: Option<watch::Sender<bool>>,
    slot: OwnedSemaphorePermit,
}

impl Reply {
    pub(crate) fn for_connection(&self, closed: &CancellationToken) -> bool {
        &self.stop.closed == closed
    }

    pub(crate) fn abandon_on_drop(&self) -> tokio_util::sync::DropGuard {
        self.stop.abandoned.clone().drop_guard()
    }

    pub(crate) fn live(&self) -> bool {
        self.stop.check().is_ok()
    }

    pub(crate) async fn stopped(&self) {
        // Timer wakeups can round up. If writer readiness wakes us at the
        // exact deadline, don't wait for a later timer tick to fence I/O.
        let mut wait = std::pin::pin!(self.stop.wait());
        std::future::poll_fn(|cx| {
            if self.live() {
                wait.as_mut().poll(cx)
            } else {
                std::task::Poll::Ready(())
            }
        })
        .await;
    }

    // Only a local flush can open the gate for the next request. Dropping
    // the sender on failure leaves no usable agreement or continuation.
    pub(crate) fn flushed(self) {
        // Sending can immediately wake a follow-up that needs this slot.
        drop(self.slot);
        if let Some(ready) = self.ready {
            let _ = ready.send(true);
        }
    }
}

struct Entry {
    owner: ConnectionId,
    closed: CancellationToken,
    id: String,
    expires: Instant,
    ready: watch::Receiver<bool>,
    waiting: Option<CancellationToken>,
    state: State,
}

enum State {
    Offer(Negotiation),
    Transfer(Pin, Next),
}

impl State {
    fn field(&self) -> &'static str {
        match self {
            Self::Offer(_) => "negotiation_id",
            Self::Transfer(_, Next::Catalog(_)) => "listing_id",
            Self::Transfer(_, Next::Inspection(_)) => "inspection_id",
        }
    }
}

// This reservation follows the transfer even while a page is in flight.
// The worker has a separate charge for work surviving a dropped request.
struct Pin {
    _slot: OwnedSemaphorePermit,
    binding: Box<[u8]>,
    history: HistoryVersion,
}

impl Pin {
    fn authorize(&self, allow: &impl Fn(&[u8]) -> bool) -> Result<(), Refusal> {
        allow(&self.binding).then_some(()).ok_or(Refusal::Denied)
    }
    fn config(&self) -> Result<Config, Refusal> {
        // Reconstruct only from our own typed, validated encoding.
        let Binding {
            command,
            namespace,
            options,
        } = serde_json::from_slice(&self.binding).map_err(|_| Refusal::Invalid)?;
        Ok(Config {
            command,
            namespace,
            options,
            history: self.history,
        })
    }
}

impl Discovery {
    fn new() -> Self {
        Self {
            workers: Workers::new(),
            drain_until: OnceLock::new(),
            pending: Mutex::default(),
            listings: Arc::new(Semaphore::new(LISTINGS)),
            inspections: Arc::new(Semaphore::new(INSPECTIONS)),
            replies: Arc::new(Semaphore::new(REPLIES)),
        }
    }

    fn sweep(&self) -> MutexGuard<'_, Vec<Entry>> {
        let mut pending = self.pending.lock().expect("discovery lock not poisoned");
        let now = Instant::now();
        pending.retain(|entry| {
            entry.expires > now
                && !entry.closed.is_cancelled()
                && entry.waiting.as_ref().is_none_or(|waiter| !waiter.is_cancelled())
                // Check for sender loss first: a concurrent flush can both
                // set the flag and close the channel between these reads.
                && (entry.ready.has_changed().is_ok() || *entry.ready.borrow())
        });
        pending
    }

    // One maintenance future per host, not one timer or task per position.
    // Never rely on this future having run to enforce logical expiry.
    async fn maintain(&self) {
        loop {
            tokio::select! {
                _ = self.workers.shutdown.cancelled() => return,
                _ = tokio::time::sleep(Duration::from_secs(1)) => drop(self.sweep()),
            }
        }
    }

    fn live(&self, peer: &Connection) -> Result<(), Refusal> {
        if self.workers.shutdown.is_cancelled() || peer.closed.is_cancelled() {
            return Err(Refusal::Closed);
        }
        Ok(())
    }

    fn reserve(&self) -> Result<OwnedSemaphorePermit, Refusal> {
        let slot = self.replies.clone().try_acquire_owned();
        // A request racing the final drain must not admit new work
        // after the supervisor observed every slot returned.
        if self.workers.shutdown.is_cancelled() {
            return Err(Refusal::Closed);
        }
        slot.map_err(|_| Refusal::Full)
    }

    fn reply(
        &self,
        peer: &Connection,
        result: Value,
        expires: Instant,
        slot: OwnedSemaphorePermit,
        ready: Option<watch::Sender<bool>>,
    ) -> Reply {
        Reply {
            result,
            stop: Stop {
                closed: peer.closed.clone(),
                shutdown: self.workers.shutdown.clone(),
                abandoned: CancellationToken::new(),
                deadline: expires.min(Instant::now() + DELIVERY),
            },
            ready,
            slot,
        }
    }

    fn save(
        &self,
        peer: &Connection,
        id: String,
        expires: Instant,
        state: State,
    ) -> Result<watch::Sender<bool>, Refusal> {
        let mut pending = self.sweep();
        self.live(peer)?;
        if expires <= Instant::now() {
            return Err(Refusal::Invalid);
        }
        if matches!(state, State::Offer(_)) {
            let offers = pending
                .iter()
                .filter(|e| matches!(e.state, State::Offer(_)));
            if offers.clone().count() >= OFFERS
                || offers.filter(|e| e.owner == peer.id()).count() >= PER_CONNECTION
            {
                return Err(Refusal::Full);
            }
        }
        if let Some(i) = pending
            .iter()
            .position(|e| e.owner == peer.id() && e.state.field() == state.field() && e.id == id)
        {
            pending.swap_remove(i);
            return Err(Refusal::Invalid);
        }
        let (tx, ready) = watch::channel(false);
        pending.push(Entry {
            ready,
            waiting: None,
            owner: peer.id(),
            closed: peer.closed.clone(),
            id,
            expires,
            state,
        });
        Ok(tx)
    }

    async fn take(&self, peer: &Connection, params: &Value, field: &str) -> Result<Entry, Refusal> {
        let id = params[field].as_str().ok_or(Refusal::Invalid)?;
        let waiting = CancellationToken::new();
        let _cancel = waiting.clone().drop_guard();
        let (mut ready, expires) = {
            let mut pending = self.sweep();
            self.live(peer)?;
            // Consume the position before waiting, but leave any snapshot
            // sweepable even if this request is never polled again.
            let entry = pending
                .iter_mut()
                .find(|e| {
                    e.owner == peer.id()
                        && e.state.field() == field
                        && e.id == id
                        && e.waiting.is_none()
                })
                .ok_or(Refusal::Invalid)?;
            entry.waiting = Some(waiting.clone());
            (entry.ready.clone(), entry.expires)
        };
        // A Client may already see the previous LF while flush is pending.
        // Never run its follow-up until that local handoff succeeds.
        tokio::select! {
            biased;
            _ = self.workers.shutdown.cancelled() => return Err(Refusal::Closed),
            _ = peer.closed() => return Err(Refusal::Closed),
            _ = tokio::time::sleep_until(expires) => return Err(Refusal::Invalid),
            result = ready.wait_for(|v| *v) => { result.map_err(|_| Refusal::Invalid)?; },
        }
        let mut pending = self.sweep();
        self.live(peer)?;
        let index = pending
            .iter()
            .position(|e| e.waiting.as_ref() == Some(&waiting))
            .ok_or(Refusal::Invalid)?;
        Ok(pending.swap_remove(index))
    }

    fn stage_offer(&self, peer: &Connection, params: Value) -> Result<Reply, Refusal> {
        let (ack, agreement) = Negotiation::accept(params)?;
        let slot = self.reserve()?;
        let expires = Instant::now() + OFFER_LIFETIME;
        let ready = self.save(
            peer,
            agreement.id().to_string(),
            expires,
            State::Offer(agreement),
        )?;
        Ok(self.reply(peer, ack, expires, slot, Some(ready)))
    }

    // The trusted host supplies a synchronous policy over the complete
    // compact binding. Never source this decision from a Client payload.
    async fn stage_query(
        &self,
        peer: &Connection,
        params: Value,
        allow: impl Fn(&[u8]) -> bool,
    ) -> Result<Reply, Refusal> {
        let State::Offer(agreement) = self.take(peer, &params, "negotiation_id").await?.state
        else {
            return Err(Refusal::Invalid);
        };
        let slot = self.reserve()?;
        let history = agreement.history();
        let (binding, query) = agreement.decode(params)?;
        let (pool, operation) = match query {
            Query::List { scope, limit } => (
                &self.listings,
                Operation::List(Scan::new(scope, limit)?, None),
            ),
            Query::Inspect { session_id } => (&self.inspections, Operation::Inspect(session_id)),
        };
        let pin = Pin {
            history,
            binding: compact(binding)?,
            _slot: pool
                .clone()
                .try_acquire_owned()
                .map_err(|_| Refusal::Full)?,
        };
        pin.authorize(&allow)?;
        let result = self.workers.observe(peer, pin.config()?, operation).await?;
        self.publish(peer, pin, result, Instant::now() + LIFETIME, allow, slot)
    }

    async fn stage_next(
        &self,
        peer: &Connection,
        params: Value,
        allow: impl Fn(&[u8]) -> bool,
    ) -> Result<Reply, Refusal> {
        let entry = self.take(peer, &params, "listing_id").await?;
        let slot = self.reserve()?;
        let State::Transfer(pin, Next::Catalog(listing)) = entry.state else {
            return Err(Refusal::Invalid);
        };
        pin.authorize(&allow)?;
        let scan = listing.resume(params)?;
        let result = self
            .workers
            .observe(
                peer,
                pin.config()?,
                Operation::List(scan, Some(entry.expires)),
            )
            .await?;
        self.publish(peer, pin, result, entry.expires, allow, slot)
    }

    async fn stage_read(
        &self,
        peer: &Connection,
        params: Value,
        allow: impl Fn(&[u8]) -> bool,
    ) -> Result<Reply, Refusal> {
        let entry = self.take(peer, &params, "inspection_id").await?;
        let slot = self.reserve()?;
        let State::Transfer(pin, Next::Inspection(inspection)) = entry.state else {
            return Err(Refusal::Invalid);
        };
        pin.authorize(&allow)?;
        let (reply, next) = inspection.read(params)?;
        self.publish(
            peer,
            pin,
            (reply, next.map(Next::Inspection)),
            entry.expires,
            allow,
            slot,
        )
    }

    fn publish(
        &self,
        peer: &Connection,
        pin: Pin,
        (reply, next): (Value, Option<Next>),
        expires: Instant,
        allow: impl Fn(&[u8]) -> bool,
        slot: OwnedSemaphorePermit,
    ) -> Result<Reply, Refusal> {
        pin.authorize(&allow)?;
        self.live(peer)?;
        if Instant::now() >= expires {
            return Err(Refusal::Invalid);
        }
        let ready = if let Some(next) = next {
            let state = State::Transfer(pin, next);
            let id = reply["position"][state.field()]
                .as_str()
                .ok_or(Refusal::Invalid)?;
            Some(self.save(peer, id.to_owned(), expires, state)?)
        } else {
            None
        };
        Ok(self.reply(peer, reply, expires, slot, ready))
    }

    fn close(&self) -> Instant {
        let deadline = *self
            .drain_until
            .get_or_init(|| Instant::now() + super::DRAIN);
        self.workers.close();
        // Drop may run during unwinding. Discard the entire table,
        // never try to interpret or reuse potentially poisoned state.
        self.pending
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clear();
        deadline
    }

    async fn shutdown(&self) -> Result<(), Fault> {
        let deadline = self.close();
        tokio::time::timeout_at(deadline, async {
            // Even a lost worker must not short-circuit other cleanup.
            let workers = self.workers.shutdown().await;
            // Include in-flight positions and replies, even after the
            // worker has returned. Never wait for unrelated ordinary I/O.
            for (pool, limit) in [
                (&self.replies, REPLIES),
                (&self.listings, LISTINGS),
                (&self.inspections, INSPECTIONS),
            ] {
                drop(
                    pool.acquire_many(limit as u32)
                        .await
                        .map_err(|_| Fault::Unconfirmed)?,
                );
            }
            workers
        })
        .await
        .map_err(|_| Fault::Unconfirmed)??;
        // A ready inner future can win over an already elapsed timer.
        if Instant::now() >= deadline {
            return Err(Fault::Unconfirmed);
        }
        Ok(())
    }
}
