//! Offline recording budget for an already reconciled v2 view. No activation,
//! ownership check, execution, storage I/O or mutation in the preview itself.
//! The separate `owned` writer exercises the supervised transport in tests.
use Refusal::{Capacity, Invalid, RecoveryCapacity};
use moly_protocol::{
    history::{
        EntryId, HistoryError, MAX_ENTRIES, MAX_RECORD_BYTES, MAX_SNAPSHOT_BYTES, Selection,
        v2::{ConversationHistory, Disposition, EntryData, HistoryEntry, HistoryRecord},
    },
    store::{Availability, Claim, Command, Grant, HistoryVersion, Protocol},
};

#[path = "../../../../conformance/history/recording_live.rs"]
mod live;
pub(super) mod owned;
#[path = "../../../../conformance/history/recording_recovery.rs"]
mod recovery;
#[path = "../../../../conformance/history/recording_sizes.rs"]
mod sizes;

#[derive(Debug, PartialEq, Eq)]
pub(super) enum Refusal {
    Invalid,
    Capacity,
    RecoveryCapacity,
}

type Check<T = ()> = Result<T, Refusal>;

pub(super) struct Recording {
    history: ConversationHistory,
    claim: Claim,
    space: Space,
}

// Remaining room, excluding the replaceable selection. Charge its new
// encoding at every cut, never once per entry in the append-only tree.
#[derive(Clone, Copy)]
struct Space {
    revision: u64,
    // Live writes select a UUID; during recovery a hidden run may be
    // closed without replacing a shorter root selection.
    head: Option<EntryId>,
    entries: usize,
    original: usize,
    compact: usize,
    commits: u32,
}

fn selection(head: Option<EntryId>, revision: u64) -> Check<String> {
    serde_json::to_string(&HistoryRecord::Selection(Selection { head, revision }))
        .map_err(|_| Invalid)
}

impl Recording {
    /// The caller checks the acquisition and contiguous, revision-pinned
    /// pages. Keep the original lengths: parsing loses whitespace and may
    /// expand numeric tokens or omitted nullable fields.
    pub(super) fn load(grant: &Grant, entries: &[String]) -> Check<Self> {
        let summary = &grant.summary;
        if summary.count as usize != entries.len()
            || entries.len() > MAX_ENTRIES
            || grant.claim.0.is_nil()
            || summary.availability != Availability::InUse
        {
            return Err(Invalid);
        }
        let revision = summary.revision.0;
        let tail = selection(summary.head, revision)?;
        let mut raw = String::new();
        for record in std::iter::once(&grant.header).chain(entries).chain([&tail]) {
            if record.len() > MAX_RECORD_BYTES
                || record.contains(['\r', '\n'])
                || raw.len() + record.len() + 1 > MAX_SNAPSHOT_BYTES
            {
                return Err(Invalid);
            }
            raw.push_str(record);
            raw.push('\n');
        }
        let history = ConversationHistory::from_jsonl(&raw).map_err(|_| Invalid)?;
        if history.header.session_id != summary.session_id
            || !history
                .entries
                .windows(2)
                .all(|p| p[0].sequence < p[1].sequence)
        {
            return Err(Invalid);
        }
        let original = raw.len() - tail.len() - 1;
        drop(raw);
        let compact = history.to_jsonl().map_err(|_| Invalid)?.len() - tail.len() - 1;
        let space = Space {
            revision,
            head: summary.head,
            entries: MAX_ENTRIES - entries.len(),
            original: MAX_SNAPSHOT_BYTES - original,
            compact: MAX_SNAPSHOT_BYTES - compact,
            commits: grant.guaranteed_commits,
        };
        Ok(Self {
            history,
            claim: grant.claim,
            space,
        })
    }

    /// Minimum final revision for outstanding recovery, even if acknowledgment
    /// and closure share one commit. Check before allocating sequences: an
    /// exhausted revision cannot be represented by a valid Commit at all.
    /// The actual proposal must still pass the byte and transition checks.
    pub(super) fn recovery_revision(&self) -> Check<Option<u64>> {
        let view = self.history.inspect().map_err(|_| Invalid)?;
        let needed =
            usize::from(view.open_run.is_some()) + usize::from(view.unacknowledged.is_some());
        if needed == 0 {
            return Ok(None);
        }
        if self.space.entries < needed || self.space.commits == 0 {
            return Err(RecoveryCapacity);
        }
        self.space
            .revision
            .checked_add(needed as u64)
            .map(Some)
            .ok_or(RecoveryCapacity)
    }

    /// Check a fresh proposed write, not a retry or authorization. The caller
    /// must supply trusted bounds from saved_batch, pin the live run or explicit
    /// recovery decision, and advance or reconcile after any actual write.
    pub(super) fn check(&mut self, command: &Command) -> Check {
        let Command::Commit {
            session_id,
            claim,
            base_revision,
            revision,
            head,
            entries,
            ..
        } = command
        else {
            return Err(Invalid);
        };
        if *claim != self.claim
            || *session_id != self.history.header.session_id
            || base_revision.0 != self.space.revision
            || entries.len() > 2
            || entries.iter().any(|s| s.len() > MAX_RECORD_BYTES)
        {
            return Err(Invalid);
        }
        if self.space.revision == u64::MAX {
            self.recovery_revision()?;
            return Err(Capacity);
        }
        // Validate local fields, sequence bounds, actual strings and the
        // largest RPC ID before considering any effects.
        Protocol::V2(HistoryVersion::V2)
            .request(u32::MAX, command.clone())
            .map_err(|_| Invalid)?
            .encode()
            .map_err(|_| Capacity)?;
        let mut appended = Vec::new();
        let mut compact = 0;
        for text in entries {
            let record: HistoryRecord = serde_json::from_str(text).map_err(|_| Invalid)?;
            compact += serde_json::to_vec(&record).map_err(|_| Invalid)?.len() + 1;
            let HistoryRecord::Entry(entry) = record else {
                return Err(Invalid);
            };
            appended.push(entry);
        }
        let recovery = self.check_head(&appended, *head)?;

        // Validate the proposed tree with the authoritative run state machine.
        // Borrow the existing entries rather than cloning all prior messages.
        let count = self.history.entries.len();
        self.history.entries.extend(appended);
        let old = std::mem::replace(
            &mut self.history.selection,
            Selection {
                head: *head,
                revision: revision.0,
            },
        );
        let checked = self.after(count, entries, compact);
        self.history.entries.truncate(count);
        self.history.selection = old;
        match checked {
            Err(Capacity) if recovery => Err(RecoveryCapacity),
            result => result,
        }
    }

    // Only explicit recovery can resolve a hidden attempt. An acknowledgment
    // never moves the head; interrupted closure may keep the old selection.
    fn check_head(&self, entries: &[HistoryEntry], head: Option<EntryId>) -> Check<bool> {
        let Some((last, earlier)) = entries.split_last() else {
            return Ok(false);
        };
        let current = self.history.selection.head;
        let only = earlier.is_empty();
        match last.data {
            EntryData::Acknowledge { .. } if only && head == current => Ok(true),
            EntryData::Acknowledge { .. } => Err(Invalid),
            EntryData::End {
                disposition: Disposition::Interrupted,
                ..
            } => {
                if (head == current || head == Some(last.id))
                    && earlier
                        .iter()
                        .all(|e| matches!(e.data, EntryData::Acknowledge { .. }))
                {
                    Ok(true)
                } else {
                    Err(Invalid)
                }
            }
            // The full-tree check below still enforces call zero, matching
            // assistant and parentage. No other live pair can skip a cut.
            EntryData::Dispatch { .. }
                if let [admission] = earlier
                    && matches!(admission.data, EntryData::Admit { .. })
                    && admission.parent_id == current
                    && head == Some(last.id) =>
            {
                Ok(false)
            }
            _ if only && last.parent_id == current && head == Some(last.id) => Ok(false),
            _ => Err(Invalid),
        }
    }

    fn after(&self, count: usize, entries: &[String], compact: usize) -> Check {
        let view = self.history.inspect().map_err(|e| match e {
            HistoryError::LimitExceeded => Capacity,
            _ => Invalid,
        })?;
        if entries.is_empty() && (view.open_run.is_some() || view.unacknowledged.is_some()) {
            return Err(Invalid);
        }
        let original = entries.iter().map(|s| s.len() + 1).sum();
        let selection = &self.history.selection;
        let room = self.space.charge(
            selection.revision,
            selection.head,
            entries.len(),
            original,
            compact,
        )?;
        let Some(last) = self.history.entries[count..].last() else {
            return Ok(());
        };
        if view.open_run.is_none() {
            if let Some(dispatch_id) = view.unacknowledged {
                room.record(dispatch_id, EntryData::Acknowledge { dispatch_id }, 0)?;
            }
            return Ok(());
        }
        match last.data {
            EntryData::Start { .. } | EntryData::Steer { .. } => room.model(last.id),
            EntryData::Admit { .. } | EntryData::Dispatch { .. } | EntryData::ToolResult { .. } => {
                let (bounds, index, dispatched) = self.batch()?;
                room.batch(last.id, bounds, index, dispatched)
            }
            EntryData::Assistant { .. } | EntryData::Acknowledge { .. } => room.close(last.id),
            EntryData::End { .. } => Err(Invalid),
        }
    }

    /// Only the actual live mailbox can establish authority to infer. The
    /// stored selection alone never authorizes starting or resuming a run.
    pub(super) fn check_model(&self) -> Check {
        let last = self.history.entries.last().ok_or(Invalid)?;
        if self.history.selection.head != Some(last.id) {
            return Err(Invalid);
        }
        match last.data {
            EntryData::Start { .. } | EntryData::Steer { .. } => {}
            EntryData::ToolResult { .. } => {
                let (bounds, index, _) = self.batch()?;
                if index != bounds.len() {
                    return Err(Invalid);
                }
            }
            _ => return Err(Invalid),
        }
        self.space.model(last.id)
    }

    // Full validation proves one serialized batch at these tips. Never use
    // the Provider's call ID to find the current dispatch or its bounds.
    fn batch(&self) -> Check<(&[u32], usize, bool)> {
        let mut recent = self.history.entries.iter().rev();
        let last = recent.next().ok_or(Invalid)?;
        let (dispatch, dispatched) = match &last.data {
            EntryData::Admit {
                max_output_bytes, ..
            } => return Ok((max_output_bytes, 0, false)),
            EntryData::Dispatch { .. } => (last, true),
            EntryData::ToolResult { .. } => (recent.next().ok_or(Invalid)?, false),
            _ => return Err(Invalid),
        };
        let EntryData::Dispatch { call_index, .. } = dispatch.data else {
            return Err(Invalid);
        };
        let bounds = recent
            .find_map(|e| match &e.data {
                EntryData::Admit {
                    max_output_bytes, ..
                } => Some(max_output_bytes.as_slice()),
                _ => None,
            })
            .ok_or(Invalid)?;
        Ok((
            bounds,
            call_index as usize + usize::from(!dispatched),
            dispatched,
        ))
    }
}

impl Space {
    fn charge(
        self,
        revision: u64,
        head: Option<EntryId>,
        count: usize,
        original: usize,
        compact: usize,
    ) -> Check<Self> {
        let remaining = Self {
            revision,
            head,
            entries: self.entries.checked_sub(count).ok_or(Capacity)?,
            original: self.original.checked_sub(original).ok_or(Capacity)?,
            compact: self.compact.checked_sub(compact).ok_or(Capacity)?,
            commits: self.commits.checked_sub(1).ok_or(Capacity)?,
        };
        if remaining.original.min(remaining.compact) < selection(head, revision)?.len() + 1 {
            return Err(Capacity);
        }
        Ok(remaining)
    }

    // Future writes use one compact entry per commit and consecutive revisions.
    // A valid record fits MSSP's single-entry limit. IDs are fixed-width UUIDs;
    // these sizing placeholders never become entries or dispatch authority.
    fn record(self, id: EntryId, data: EntryData, extra: usize) -> Check<Self> {
        let sequence = self.revision.checked_add(1).ok_or(Capacity)?;
        let record = HistoryRecord::Entry(HistoryEntry {
            id,
            parent_id: Some(id),
            sequence,
            timestamp_ms: u64::MAX,
            data,
        });
        let size = serde_json::to_vec(&record).map_err(|_| Invalid)?.len() + extra;
        if size > MAX_RECORD_BYTES {
            return Err(Capacity);
        }
        self.charge(sequence, self.head, 1, size + 1, size + 1)
    }

    fn model(self, id: EntryId) -> Check {
        let revision = self.revision.checked_add(1).ok_or(Capacity)?;
        let bytes = MAX_RECORD_BYTES + 1;
        self.charge(revision, Some(id), 1, bytes, bytes)?.close(id)
    }

    fn close(self, id: EntryId) -> Check {
        self.record(
            id,
            EntryData::End {
                run_id: id,
                disposition: Disposition::Interrupted,
            },
            0,
        )?;
        Ok(())
    }

    fn batch(mut self, id: EntryId, bounds: &[u32], index: usize, dispatched: bool) -> Check {
        for (i, &bound) in bounds.iter().enumerate().skip(index) {
            if !(dispatched && i == index) {
                self = self.record(
                    id,
                    EntryData::Dispatch {
                        assistant_id: id,
                        call_index: i as u32,
                    },
                    0,
                )?;
            }
            // Mutually exclusive continuations from an unanswered dispatch.
            // Failed is shorter than cancelled. Neither end settles the effect.
            let ack = || EntryData::Acknowledge { dispatch_id: id };
            self.record(id, ack(), 0)?.close(id)?;
            self.record(
                id,
                EntryData::End {
                    run_id: id,
                    disposition: Disposition::Cancelled,
                },
                0,
            )?
            .record(id, ack(), 0)?;
            self = self.record(
                id,
                EntryData::ToolResult {
                    dispatch_id: id,
                    output: serde_json::json!(0),
                },
                bound as usize - 1,
            )?;
        }
        self.model(id)
    }
}
