//! Connection-scoped discovery state, not a public RPC route.
use super::{Connection, Fault, Next, Operation, Workers};
use moly_protocol::{
    ConnectionId, MAX_FRAME_BYTES, ProtocolError,
    saved::{
        Invalid,
        catalog::Scan,
        handshake::{Binding, Negotiation, Query},
    },
    store::HistoryVersion,
};
use moly_store_client::discovery::Config;
use serde_json::Value;
use std::{
    sync::{Arc, Mutex, MutexGuard},
    time::Duration,
};
use tokio::{
    sync::{OwnedSemaphorePermit, Semaphore},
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

struct Discovery {
    workers: Workers,
    pending: Mutex<Vec<Entry>>,
    listings: Arc<Semaphore>,
    inspections: Arc<Semaphore>,
}

struct Entry {
    owner: ConnectionId,
    closed: CancellationToken,
    id: String,
    expires: Instant,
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
            pending: Mutex::default(),
            listings: Arc::new(Semaphore::new(LISTINGS)),
            inspections: Arc::new(Semaphore::new(INSPECTIONS)),
        }
    }

    fn sweep(&self) -> MutexGuard<'_, Vec<Entry>> {
        let mut pending = self.pending.lock().expect("discovery lock not poisoned");
        let now = Instant::now();
        pending.retain(|entry| entry.expires > now && !entry.closed.is_cancelled());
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

    fn save(
        &self,
        peer: &Connection,
        id: String,
        expires: Instant,
        state: State,
    ) -> Result<(), Refusal> {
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
        pending.push(Entry {
            owner: peer.id(),
            closed: peer.closed.clone(),
            id,
            expires,
            state,
        });
        Ok(())
    }

    // Remove under the lock before decoding, checking policy or awaiting
    // a worker. No failure can put the consumed position back.
    fn take(&self, peer: &Connection, params: &Value, field: &str) -> Result<Entry, Refusal> {
        let id = params[field].as_str().ok_or(Refusal::Invalid)?;
        let mut pending = self.sweep();
        self.live(peer)?;
        let index = pending
            .iter()
            .position(|e| e.owner == peer.id() && e.state.field() == field && e.id == id)
            .ok_or(Refusal::Invalid)?;
        Ok(pending.swap_remove(index))
    }

    fn negotiate(&self, peer: &Connection, params: Value) -> Result<Value, Refusal> {
        let (ack, agreement) = Negotiation::accept(params)?;
        self.save(
            peer,
            agreement.id().to_string(),
            Instant::now() + OFFER_LIFETIME,
            State::Offer(agreement),
        )?;
        Ok(ack)
    }

    // The trusted host supplies a synchronous policy over the complete
    // compact binding. Never source this decision from a Client payload.
    async fn query(
        &self,
        peer: &Connection,
        params: Value,
        allow: impl Fn(&[u8]) -> bool,
    ) -> Result<Value, Refusal> {
        let State::Offer(agreement) = self.take(peer, &params, "negotiation_id")?.state else {
            return Err(Refusal::Invalid);
        };
        let history = agreement.history();
        let (binding, query) = agreement.decode(params)?;
        let (pool, operation) = match query {
            Query::List { scope, limit } => (
                &self.listings,
                Operation::List(Scan::new(scope, limit)?, None),
            ),
            Query::Inspect { session_id } => (&self.inspections, Operation::Inspect(session_id)),
        };
        let binding = serde_json::to_vec(&binding)
            .map_err(|_| Refusal::Invalid)?
            .into_boxed_slice();
        if binding.len() > MAX_FRAME_BYTES {
            return Err(Refusal::Full);
        }
        let pin = Pin {
            history,
            binding,
            _slot: pool
                .clone()
                .try_acquire_owned()
                .map_err(|_| Refusal::Full)?,
        };
        pin.authorize(&allow)?;
        let result = self.workers.observe(peer, pin.config()?, operation).await?;
        self.publish(peer, pin, result, Instant::now() + LIFETIME, allow)
    }

    async fn next(
        &self,
        peer: &Connection,
        params: Value,
        allow: impl Fn(&[u8]) -> bool,
    ) -> Result<Value, Refusal> {
        let entry = self.take(peer, &params, "listing_id")?;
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
        self.publish(peer, pin, result, entry.expires, allow)
    }

    fn read(
        &self,
        peer: &Connection,
        params: Value,
        allow: impl Fn(&[u8]) -> bool,
    ) -> Result<Value, Refusal> {
        let entry = self.take(peer, &params, "inspection_id")?;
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
        )
    }

    fn publish(
        &self,
        peer: &Connection,
        pin: Pin,
        (reply, next): (Value, Option<Next>),
        expires: Instant,
        allow: impl Fn(&[u8]) -> bool,
    ) -> Result<Value, Refusal> {
        pin.authorize(&allow)?;
        self.live(peer)?;
        if Instant::now() >= expires {
            return Err(Refusal::Invalid);
        }
        if let Some(next) = next {
            let state = State::Transfer(pin, next);
            let id = reply["position"][state.field()]
                .as_str()
                .ok_or(Refusal::Invalid)?;
            self.save(peer, id.to_owned(), expires, state)?;
        }
        Ok(reply)
    }

    async fn shutdown(&self) -> Result<(), Fault> {
        self.workers.close();
        self.sweep().clear();
        self.workers.shutdown().await
    }
}
