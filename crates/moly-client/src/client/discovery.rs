//! Explicit read-only observations through a trusted local Agent Server.
use super::{Client, Error, Peer};
use moly_protocol::{
    SessionId,
    saved::{
        Assembly, Inspection, Progress,
        catalog::{Page, Pages},
        handshake::{Binding, Negotiation, Query, offer},
    },
    store::{
        HistoryVersion,
        discovery::{Item, Scope},
    },
};
use serde_json::Value;
use std::{
    collections::{HashMap, hash_map::Entry},
    hash::Hash,
    sync::{Arc, Mutex},
};
use tokio_util::sync::CancellationToken;

const NEGOTIATE: &str = "saved.discovery.negotiate";
const QUERY: &str = "saved.discovery.query";
const NEXT: &str = "saved.discovery.next";
const READ: &str = "saved.discovery.read";
const MAX_AGREEMENTS: usize = 4096;

pub(super) fn reserved(method: &str) -> bool {
    matches!(method, NEGOTIATE | QUERY | NEXT | READ)
}

#[derive(Default)]
pub(super) struct Discovery {
    // One transfer per accepted agreement. No bindings or history retained.
    agreements: Mutex<HashMap<u128, CancellationToken>>,
    listings: Mutex<HashMap<String, CancellationToken>>,
    inspections: Mutex<HashMap<String, CancellationToken>>,
    inspection_slot: Arc<tokio::sync::Mutex<()>>,
}

// Run on correlated delivery: a waiter can stay unpolled indefinitely or
// disappear after the reply, while another operation uses the same connection.
fn remember<K: Hash + Eq>(
    ids: &Mutex<HashMap<K, CancellationToken>>,
    id: K,
    reused: Error,
) -> Result<CancellationToken, Error> {
    let mut seen = ids.lock().expect("discovery lock not poisoned");
    let full = seen.len() >= MAX_AGREEMENTS;
    match seen.entry(id) {
        Entry::Vacant(_) if full => Err(Error::DiscoveryLimit),
        Entry::Vacant(entry) => Ok(entry.insert(CancellationToken::new()).clone()),
        Entry::Occupied(entry) => {
            // A waiting caller could otherwise disclose a binding or continue
            // a different scan. Wake it outside the identity lock.
            let previous = entry.get().clone();
            drop(seen);
            previous.cancel();
            Err(reused)
        }
    }
}

const REUSED_LISTING: Error = Error::Frame("reused saved listing id");

fn identity(result: &Value, field: &str) -> Result<String, Error> {
    // Bound retention even for malformed replies. The page/assembly
    // codecs check canonical UUIDs and the rest of the position.
    result["position"][field]
        .as_str()
        .filter(|s| s.len() == 36)
        .map(str::to_owned)
        .ok_or(Error::Frame("invalid saved transfer id"))
}

/// One validated catalog page, not a snapshot across multiple pages.
pub struct SavedPage {
    /// Verified matches or, in all-accessible scope only, item-local problems.
    pub items: Vec<Item>,
    /// At least one candidate could not be safely matched on this page.
    pub unverified_scope: bool,
    /// Only `None` means the end. An empty filtered page can have more.
    pub next: Option<SavedContinuation>,
}

impl SavedPage {
    fn checked(peer: &Peer, page: Page, invalidated: CancellationToken) -> Result<Self, Error> {
        if invalidated.is_cancelled() {
            return Err(REUSED_LISTING);
        }
        Ok(Self {
            items: page.items,
            unverified_scope: page.unverified_scope,
            next: page.next.map(|pages| SavedContinuation {
                peer: peer.clone(),
                pages,
                invalidated,
            }),
        })
    }
}

/// Single-use listing continuation pinned to its original Client connection.
/// Keep a [Client] alive. Dropping this handle does not cancel remote work.
pub struct SavedContinuation {
    peer: Peer,
    pages: Pages,
    invalidated: CancellationToken,
}

impl SavedContinuation {
    /// Read one more page with the same binding, history, scope and limit.
    /// Expiry, cancellation or failure consumes the continuation. No retries.
    pub async fn fetch(self) -> Result<SavedPage, Error> {
        let request = self.peer.request_with(
            NEXT,
            self.pages.request(),
            Some(&self.invalidated),
            std::convert::identity,
        );
        let result = while_valid(&self.invalidated, REUSED_LISTING, request).await?;
        let page = self
            .pages
            .push(result)
            .map_err(|_| Error::Frame("invalid saved page"))?;
        SavedPage::checked(&self.peer, page, self.invalidated)
    }
}

async fn while_valid<T>(
    invalidated: &CancellationToken,
    reused: Error,
    request: impl Future<Output = Result<T, crate::transport::Error>>,
) -> Result<T, Error> {
    let result = tokio::select! {
        biased;
        _ = invalidated.cancelled() => return Err(reused),
        result = request => result,
    };
    // Bias alone cannot catch invalidation during the request's ready poll.
    if invalidated.is_cancelled() {
        return Err(reused);
    }
    Ok(result?)
}

impl Client {
    async fn saved_query(
        &self,
        history: HistoryVersion,
        binding: Binding,
        query: Query,
    ) -> Result<(Value, CancellationToken), Error> {
        let state = self.0.discovery.clone();
        let (agreement, invalidated) = self
            .0
            .peer
            .request_with(NEGOTIATE, offer(history), None, move |response| {
                let agreement =
                    Negotiation::confirm(history, response).map_err(|_| Error::Handshake)?;
                let invalidated = remember(
                    &state.agreements,
                    agreement.id().as_u128(),
                    Error::Handshake,
                )?;
                Ok::<_, Error>((agreement, invalidated))
            })
            .await??;
        let listing = matches!(query, Query::List { .. });
        let params = agreement
            .encode(binding, query)
            .map_err(|_| Error::Frame("invalid saved query"))?;
        let state = self.0.discovery.clone();
        let request = self
            .0
            .peer
            .request_with(QUERY, params, Some(&invalidated), move |result| {
                let token = if listing {
                    remember(
                        &state.listings,
                        identity(&result, "listing_id")?,
                        REUSED_LISTING,
                    )?
                } else {
                    remember(
                        &state.inspections,
                        identity(&result, "inspection_id")?,
                        Error::Frame("reused saved inspection id"),
                    )?
                };
                Ok((result, token))
            });
        while_valid(&invalidated, Error::Handshake, request).await?
    }

    /// Negotiate read-only discovery and list one page of saved sessions.
    /// Supply only a trusted, credential-free local binding to a trusted local
    /// Server. The limit (1–64) counts examined candidates, not matches.
    /// No automatic retries, deadlines, fallback or workspace resolution.
    pub async fn list_saved(
        &self,
        history: HistoryVersion,
        binding: Binding,
        scope: Scope,
        limit: u32,
    ) -> Result<SavedPage, Error> {
        let query = Query::List {
            scope: scope.clone(),
            limit,
        };
        let (result, invalidated) = self.saved_query(history, binding, query).await?;
        let page =
            Pages::start(scope, limit, result).map_err(|_| Error::Frame("invalid saved page"))?;
        SavedPage::checked(&self.0.peer, page, invalidated)
    }

    /// Negotiate and inspect one saved session without acquiring or resuming it.
    /// Supply only a trusted, credential-free local binding to a trusted local
    /// Server. Treat the snapshot as sensitive, untrusted data and keep its
    /// integrity warning attached. Never execute from it.
    ///
    /// One inspection at a time per connection; concurrent attempts return
    /// [Error::Busy]. Set a caller deadline. Dropping the future discards
    /// incomplete data but cannot retract sent requests or stop running validation.
    pub async fn inspect_saved(
        &self,
        history: HistoryVersion,
        binding: Binding,
        session_id: SessionId,
    ) -> Result<Inspection, Error> {
        let mut guard = self
            .0
            .discovery
            .inspection_slot
            .clone()
            .try_lock_owned()
            .map_err(|_| Error::Busy)?;
        let (mut result, _) = self
            .saved_query(history, binding, Query::Inspect { session_id })
            .await?;
        let mut partial: Option<Assembly> = None;
        loop {
            // Any chunk could trigger full-tree validation. Keep the slot
            // charged to the worker even if the waiting future is dropped.
            let (slot, progress) = tokio::task::spawn_blocking(move || {
                let progress = match partial {
                    None => Assembly::start(history, session_id, result),
                    Some(assembly) => assembly.push(result),
                };
                (guard, progress)
            })
            .await
            .map_err(|_| Error::InspectionWorker)?;
            guard = slot;
            match progress.map_err(|_| Error::Frame("invalid saved inspection"))? {
                Progress::Complete(data) => return Ok(data),
                Progress::More(assembly) => {
                    result = self
                        .0
                        .peer
                        .request_with(READ, assembly.request(), None, std::convert::identity)
                        .await?;
                    partial = Some(assembly);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn agreement_invalidated_during_the_ready_reply_poll_fails_closed() {
        let invalidated = CancellationToken::new();
        let reply = async {
            // The cancellation branch polled Pending. The reader processes a
            // duplicate acknowledgment and then a successful query response.
            invalidated.cancel();
            Ok(())
        };
        assert!(matches!(
            while_valid(&invalidated, Error::Handshake, reply).await,
            Err(Error::Handshake)
        ));
    }

    #[test]
    fn agreements_are_bounded_without_eviction() -> Result<(), Error> {
        let state = Discovery::default();
        let insert = |id| remember(&state.agreements, id, Error::Handshake);
        let first = insert(1)?;
        for id in 2..=4096 {
            insert(id)?;
        }
        assert!(matches!(insert(4097), Err(Error::DiscoveryLimit)));
        assert!(matches!(insert(1), Err(Error::Handshake)));
        assert!(first.is_cancelled());
        Ok(())
    }
}
