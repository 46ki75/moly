//! One private MSSP channel and immutable binding per session.
//! No activation, implicit retries, credentials from history or run authority.
use super::{Recording, Refusal};
use moly_protocol::{
    SessionId,
    history::{
        EntryId, ForkOrigin, MAX_SNAPSHOT_BYTES,
        v2::{EntryData, Inspection},
    },
    store::{
        Claim, Command, Durability, Grant, HistoryVersion, MAX_ITEMS, OperationId, Protocol, Reply,
        Revision,
    },
};
use moly_store_client::{Config, Error, StoreClient};
use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
    task::{Context, Waker},
};

pub(in crate::core) mod creation;
pub(in crate::core) mod mailbox;
pub(in crate::core) mod recovery;

#[cfg(target_os = "linux")]
#[path = "../../../../../conformance/session-store/owned_linux.rs"]
mod linux;
#[path = "../../../../../conformance/session-store/owned_peer.rs"]
mod peer;

#[derive(Debug, thiserror::Error)]
pub(in crate::core) enum Failure {
    #[error(transparent)]
    Store(#[from] Error),
    #[error("saved session released but Store cleanup unconfirmed")]
    ReleaseCleanup(#[source] Error),
    #[error("recording refused: {0:?}")]
    Refused(Refusal),
    #[error("saved session recording worker stopped")]
    WorkerLost,
    #[error("saved session inspection is stale")]
    StaleInspection,
    #[error("recovery decision does not match saved evidence")]
    InvalidRecovery,
    #[error("inconsistent saved session")]
    Inconsistent,
    #[error("saved workspace association unavailable")]
    Workspace,
    #[error("saved workspace preparation no longer applies")]
    StaleWorkspace,
    #[error("saved session changed after creation")]
    Advanced,
    #[error("saved session ownership unavailable")]
    Fenced,
}

use Failure::{Fenced, Inconsistent, Refused};

#[derive(Debug, PartialEq, Eq)]
pub(in crate::core) enum Reconciled {
    Reloaded,
    NotPublished,
    Published,
}

// A preflight may finish before the mailbox accepts the proposal.
// Bind the exact one-use command to this installation, not just its revision.
struct Proposal {
    view: Arc<()>,
    command: Command,
}

struct View {
    // New on every installed view, even a reload at the same revision.
    identity: Arc<()>,
    grant: Grant,
    entries: Vec<String>,
    recording: Recording,
}

impl View {
    fn new(grant: Grant, entries: Vec<String>) -> Result<Self, Failure> {
        let recording = Recording::load(&grant, &entries).map_err(|_| Inconsistent)?;
        Ok(Self {
            identity: Arc::default(),
            grant,
            entries,
            recording,
        })
    }
}

/// High-water mark while fenced. Even a lost page or failed confirmation
/// cannot erase an acquired revision, observed prefix or stronger guarantee.
struct Reload {
    grant: Grant,
    entries: Vec<String>,
    // One interval per newly observed entry, bounded by the history limit.
    sequences: Vec<std::ops::RangeInclusive<u64>>,
    // Earliest prefix required to contain each observed non-root head.
    heads: HashMap<EntryId, u32>,
    widest_selection: usize,
    base_seen: bool,
}

impl Reload {
    fn new(grant: Grant, entries: Vec<String>) -> Self {
        Self {
            grant,
            entries,
            sequences: Vec::new(),
            heads: HashMap::new(),
            widest_selection: 0,
            base_seen: false,
        }
    }

    fn advance(view: &View, previous: Option<Self>, grant: Grant) -> Result<Self, Failure> {
        let last = previous.as_ref().map_or(&view.grant, |load| &load.grant);
        let before = &last.summary;
        let after = &grant.summary;
        let delta = after
            .revision
            .0
            .checked_sub(before.revision.0)
            .ok_or(Inconsistent)?;
        let added = after.count.checked_sub(before.count).ok_or(Inconsistent)?;
        if grant.header != last.header
            || u64::from(added) > delta
            || (delta == 0 && before.head != after.head)
        {
            return Err(Inconsistent);
        }
        check_grant(last, &grant, delta)?;
        let start = before.revision.0;
        let end = after.revision.0;
        let mut load = match previous {
            Some(load) => Self { grant, ..load },
            None => Self::new(grant, view.entries.clone()),
        };
        if added > 0 {
            // One entry contains a UUID, more than the maximum shrink from
            // a UUID selection to null. Revision widths never decrease.
            load.widest_selection = 0;
            // Even if paging fails, these entries must fall between the pins.
            let interval = (start + 1)..=end;
            load.sequences
                .extend(std::iter::repeat_n(interval, added as usize));
        }
        let pin = &load.grant.summary;
        if let Some(head) = pin.head {
            load.heads.entry(head).or_insert(pin.count);
            if load.heads.len() > pin.count as usize {
                return Err(Inconsistent);
            }
        }
        let size = super::selection(pin.head, end)
            .map_err(|_| Inconsistent)?
            .len()
            + 1;
        load.widest_selection = load.widest_selection.max(size);
        // An exclusive acquisition at the old base proves nonpublication
        // even if its read fails and another owner then advances the head.
        load.base_seen |= pin.revision == view.grant.summary.revision;
        Ok(load)
    }

    // Check the acquisition itself before any fallible page request. If the
    // pending operation was published, its records occupied a single commit
    // and later entries must all be above its revision.
    fn check_pin(&self, base: &Grant, pending: Option<&Command>) -> Result<(), Failure> {
        let current = &self.grant.summary;
        if let Some(Command::Commit {
            revision,
            head,
            entries,
            ..
        }) = pending
            && !self.base_seen
        {
            let later = current
                .revision
                .0
                .checked_sub(revision.0)
                .ok_or(Inconsistent)?;
            let count = base.summary.count + entries.len() as u32;
            let added = current.count.checked_sub(count).ok_or(Inconsistent)?;
            if u64::from(added) > later || (later == 0 && current.head != *head) {
                return Err(Inconsistent);
            }
            check_grant(base, &self.grant, 1 + later)?;
        }
        Ok(())
    }

    async fn read(&mut self, client: &mut StoreClient) -> Result<Recording, Failure> {
        let pin = &self.grant.summary;
        let session_id = pin.session_id;
        let mut remaining = MAX_SNAPSHOT_BYTES
            .checked_sub(self.grant.header.len() + 1)
            .ok_or(Inconsistent)?;
        let mut offset = 0;
        loop {
            // The client checks each page's session, revision, offset and progress.
            // Count and head must also match the acquisition across every page.
            let Reply::Page {
                head,
                count,
                entries: page,
                next_offset,
                ..
            } = client
                .request(Command::Read {
                    session_id,
                    revision: pin.revision,
                    offset,
                    limit: MAX_ITEMS as u32,
                })
                .await?
            else {
                return Err(Inconsistent);
            };
            if head != pin.head || count != pin.count {
                return Err(Inconsistent);
            }
            for (index, record) in page.into_iter().enumerate() {
                remaining = remaining
                    .checked_sub(record.len() + 1)
                    .ok_or(Inconsistent)?;
                match self.entries.get(offset as usize + index) {
                    Some(old) if old != &record => return Err(Inconsistent),
                    Some(_) => (),
                    None => self.entries.push(record),
                }
            }
            let Some(next) = next_offset else { break };
            offset = next;
        }
        let recording = Recording::load(&self.grant, &self.entries).map_err(|_| Inconsistent)?;
        self.check_cuts(&recording)?;
        Ok(recording)
    }

    fn check_cuts(&self, recording: &Recording) -> Result<(), Failure> {
        let space = recording.space;
        if space.original.min(space.compact) < self.widest_selection {
            return Err(Inconsistent);
        }
        let entries = &recording.history.entries;
        let mut missing = self.heads.len();
        for (index, entry) in entries.iter().enumerate() {
            if let Some(&count) = self.heads.get(&entry.id) {
                if index >= count as usize {
                    return Err(Inconsistent);
                }
                missing -= 1;
            }
        }
        if missing != 0 {
            return Err(Inconsistent);
        }
        let new = &entries[self.entries.len() - self.sequences.len()..];
        if self
            .sequences
            .iter()
            .zip(new)
            .any(|(range, e)| !range.contains(&e.sequence))
        {
            return Err(Inconsistent);
        }
        Ok(())
    }

    fn finish(self, recording: Recording) -> View {
        View {
            identity: Arc::default(),
            grant: self.grant,
            entries: self.entries,
            recording,
        }
    }
}

// Unknown intervening commits each spent at least one revision. Detect
// impossible reductions; never infer new capacity from a gap.
fn check_grant(previous: &Grant, current: &Grant, max_spent: u64) -> Result<(), Failure> {
    let required = u64::from(previous.guaranteed_commits).saturating_sub(max_spent);
    if u64::from(current.guaranteed_commits) < required {
        return Err(Inconsistent);
    }
    Ok(())
}

// One isolated worker at a time per owned operation in conformance.
// A live host must also budget workers and pipe capacity across sessions.
fn worker<F, Fut>(job: F) -> tokio::task::JoinHandle<Fut::Output>
where
    F: FnOnce() -> Fut + Send + 'static,
    Fut: Future,
    Fut::Output: Send + 'static,
{
    let runtime = tokio::runtime::Handle::current();
    tokio::task::spawn_blocking(move || runtime.block_on(job()))
}

// Poll exactly once, both to arm the reader and to check for observed
// loss on receipt consumption. The join can spend the last cooperative
// tick: even a select! with a ready branch could yield and lose the writer.
// Pending is not proof of health. Keep monitoring while work is active.
fn probe(writer: &mut Writer, waker: &Waker) {
    let loss = std::pin::pin!(tokio::task::unconstrained(writer.wait_for_loss()));
    let _ = loss.poll(&mut Context::from_waker(waker));
}

/// Source records only. Neither a destination snapshot nor authority to copy.
pub(in crate::core) struct ForkEvidence<'a> {
    pub(in crate::core) origin: ForkOrigin,
    pub(in crate::core) entries: Vec<&'a str>,
}

/// A pending command survives a dropped write future, not host process death.
/// Keep this object outside the lifetime of any individual run or Client.
pub(in crate::core) struct Writer {
    binding: Arc<Config>,
    view: View,
    client: Option<StoreClient>,
    pending: Option<Command>,
    observed: Option<Reload>,
    claims: HashSet<Claim>,
    retired: bool,
}

impl Writer {
    pub(in crate::core) async fn open(
        binding: Config,
        credential: Option<String>,
        id: SessionId,
    ) -> Result<Self, Failure> {
        let mut client = Self::launch(&binding, credential).await?;
        let grant = client.acquire_with_capacity(id).await?;
        Self::load(Arc::new(binding), client, grant).await
    }

    async fn load(
        binding: Arc<Config>,
        mut client: StoreClient,
        grant: Grant,
    ) -> Result<Self, Failure> {
        let mut load = Reload::new(grant, Vec::new());
        let recording = load.read(&mut client).await?;
        let view = load.finish(recording);
        Ok(Self {
            binding,
            claims: HashSet::from([view.grant.claim]),
            view,
            client: Some(client),
            pending: None,
            observed: None,
            retired: false,
        })
    }

    async fn launch(binding: &Config, credential: Option<String>) -> Result<StoreClient, Failure> {
        if binding.durability != Durability::ProcessCrash {
            return Err(Error::InvalidConfig.into());
        }
        let config = Config {
            command: binding.command.clone(),
            namespace: binding.namespace.clone(),
            options: binding.options.clone(),
            durability: binding.durability,
        };
        Ok(
            StoreClient::launch_with_protocol(config, credential, Protocol::V2(HistoryVersion::V2))
                .await?,
        )
    }

    pub(in crate::core) fn is_fenced(&self) -> bool {
        self.client.is_none()
    }

    fn settled_selection(&self) -> Result<Inspection<'_>, Failure> {
        if self.is_fenced() {
            return Err(Fenced);
        }
        let view = self
            .view
            .recording
            .history
            .inspect()
            .map_err(|_| Inconsistent)?;
        if !view.at_boundary || view.open_run.is_some() || view.unacknowledged.is_some() {
            return Err(Refused(Refusal::Invalid));
        }
        Ok(view)
    }

    /// Preview the installed selection of an idle, reconciled writer.
    pub(in crate::core) fn fork_evidence(&self) -> Result<ForkEvidence<'_>, Failure> {
        let selection = self.settled_selection()?;
        let selected: HashSet<_> = selection.selected.iter().map(|e| e.id).collect();
        let history = &self.view.recording.history;
        // Recording::load validates the original lines in sequence order.
        // An acknowledgment is a sibling of the end, never its ancestor.
        let entries = history
            .entries
            .iter()
            .zip(&self.view.entries)
            .filter(|(e, _)| match e.data {
                EntryData::Acknowledge { dispatch_id } => selected.contains(&dispatch_id),
                _ => selected.contains(&e.id),
            })
            .map(|(_, line)| line.as_str())
            .collect();
        Ok(ForkEvidence {
            origin: ForkOrigin {
                session_id: history.header.session_id,
                entry_id: history.selection.head,
            },
            entries,
        })
    }

    pub(in crate::core) async fn wait_for_loss(&mut self) -> Failure {
        let Some(client) = self.client.as_mut() else {
            return Fenced;
        };
        let error = client.wait_for_loss().await;
        self.client = None;
        error.into()
    }

    /// Preview one new change; the caller owns decision ordering, consent and
    /// authority. Never dispatch related work on the strength of a preview.
    pub(in crate::core) async fn commit(
        &mut self,
        head: Option<EntryId>,
        entries: Vec<String>,
    ) -> Result<(), Failure> {
        let command = self.proposal(head, entries)?;
        self.publish(command).await
    }

    fn proposal(
        &mut self,
        head: Option<EntryId>,
        entries: Vec<String>,
    ) -> Result<Proposal, Failure> {
        if self.is_fenced() {
            return Err(Fenced);
        }
        let grant = &self.view.grant;
        let base_revision = grant.summary.revision;
        let Some(revision) = base_revision.0.checked_add(entries.len().max(1) as u64) else {
            self.view.recording.recovery_revision().map_err(Refused)?;
            return Err(Refused(Refusal::Capacity));
        };
        let revision = Revision(revision);
        let command = Command::Commit {
            session_id: grant.summary.session_id,
            claim: grant.claim,
            operation_id: OperationId(EntryId::new().0),
            base_revision,
            revision,
            head,
            entries,
        };
        self.view.recording.check(&command).map_err(Refused)?;
        Ok(Proposal {
            view: self.view.identity.clone(),
            command,
        })
    }

    async fn publish(&mut self, proposal: Proposal) -> Result<(), Failure> {
        if !Arc::ptr_eq(&self.view.identity, &proposal.view) {
            return Err(Inconsistent);
        }
        let command = proposal.command;
        let Command::Commit { head, revision, .. } = command else {
            return Err(Inconsistent);
        };
        let grant = &self.view.grant;
        // Take the channel before awaiting. Cancellation fences it even if
        // the child published and only its receipt was lost.
        let mut client = self.client.take().ok_or(Fenced)?;
        self.pending = Some(command.clone());
        if let Err(error) = client.request(command).await {
            if !matches!(error, Error::Uncertain | Error::Unconfirmed(_)) {
                // StoreClient proved no dispatch. Ownership can still be lost.
                self.pending = None;
            }
            return Err(error.into());
        }
        // The supervised client only accepts a matching ProcessCrash receipt.
        let Some(Command::Commit { entries, .. }) = &self.pending else {
            return Err(Inconsistent);
        };
        let mut summary = grant.summary.clone();
        summary.revision = revision;
        summary.head = head;
        summary.count += entries.len() as u32;
        let grant = Grant {
            summary,
            header: grant.header.clone(),
            claim: grant.claim,
            guaranteed_commits: grant
                .guaranteed_commits
                .checked_sub(1)
                .ok_or(Inconsistent)?,
        };
        let mut records = self.view.entries.clone();
        records.extend_from_slice(entries);
        self.view = View::new(grant, records)?;
        self.pending = None;
        self.client = Some(client);
        Ok(())
    }

    // An exclusive grant at the old base can settle queued input even
    // if a later page fails. It cannot install a view or unfence writes.
    fn ruled_out_publication(&self) -> bool {
        !self.retired
            && self.pending.is_some()
            && self.observed.as_ref().is_some_and(|load| load.base_seen)
    }

    /// Only reconcile after a loss. A failed or canceled attempt never
    /// installs a partial view or discards evidence of possible publication.
    pub(in crate::core) async fn reconcile(
        &mut self,
        credential: Option<String>,
    ) -> Result<Reconciled, Failure> {
        if !self.is_fenced() || self.retired {
            return Err(Fenced);
        }
        let result = self.reload(credential).await;
        if matches!(result, Err(Inconsistent)) {
            // Do not let a later apparently healthy response erase a contradiction.
            self.retired = true;
        }
        result
    }

    async fn reload(&mut self, credential: Option<String>) -> Result<Reconciled, Failure> {
        let mut client = Self::launch(&self.binding, credential).await?;
        let base = &self.view.grant;
        let grant = client
            .acquire_with_capacity(base.summary.session_id)
            .await?;
        if !self.claims.insert(grant.claim) {
            return Err(Inconsistent);
        }
        let next = Reload::advance(&self.view, self.observed.take(), grant)?;
        let load = self.observed.insert(next);
        load.check_pin(base, self.pending.as_ref())?;
        let recording = load.read(&mut client).await?;
        let outcome = match &self.pending {
            None => Reconciled::Reloaded,
            Some(_) if load.base_seen => Reconciled::NotPublished,
            Some(command) => {
                let mut retry = command.clone();
                let Command::Commit {
                    claim,
                    revision,
                    entries,
                    ..
                } = &mut retry
                else {
                    return Err(Inconsistent);
                };
                let tail = &load.entries[self.view.entries.len()..];
                if !tail.starts_with(entries)
                    || recording
                        .history
                        .entries
                        .get(self.view.entries.len() + entries.len())
                        .is_some_and(|e| e.sequence <= revision.0)
                {
                    return Err(Inconsistent);
                }
                // The fresh revision is strictly above the original base. A
                // retry may recover the receipt but can never publish now.
                *claim = load.grant.claim;
                client.request(retry).await?;
                Reconciled::Published
            }
        };
        self.view = self.observed.take().ok_or(Inconsistent)?.finish(recording);
        self.pending = None;
        self.client = Some(client);
        Ok(outcome)
    }

    pub(in crate::core) async fn release(&mut self) -> Result<(), Failure> {
        self.release_with(StoreClient::close).await
    }

    async fn release_with(
        &mut self,
        cleanup: impl AsyncFnOnce(StoreClient) -> Result<(), Error>,
    ) -> Result<(), Failure> {
        let mut client = self.client.take().ok_or(Fenced)?;
        self.retired = true;
        client
            .request(Command::Release {
                session_id: self.view.grant.summary.session_id,
                claim: self.view.grant.claim,
            })
            .await?;
        // A valid release receipt survives a later failure to reap the child.
        cleanup(client).await.map_err(Failure::ReleaseCleanup)
    }
}
