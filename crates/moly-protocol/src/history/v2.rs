//! Experimental full-tree run evidence. This version does not reinterpret v1.
//!
//! Validate the whole snapshot before inspecting a selection. Neither the
//! selection nor an acknowledgment grants permission to execute, and an
//! untrusted snapshot cannot itself prove completeness or user consent.
//! See `docs/conversation-history-v2.md` for the data contract.
use super::{
    Attribution, EntryId, ExportScope, HistoryError, MAX_RECORD_BYTES, ProviderData, Selection,
    SessionHeader, ToolCall, codec, validation,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;

mod runs;

/// Independently negotiated run-history version, not an MSSP version.
pub const FORMAT_VERSION: u16 = 2;
/// Largest admitted compact JSON output in bytes. Reserve room for the
/// result's own envelope, which references fixed-width IDs, not Provider text.
pub const MAX_OUTPUT_BYTES: usize = MAX_RECORD_BYTES - 512;

/// Recorded terminal decision, never inferred from the last message.
#[derive(Debug, Copy, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", try_from = "String")]
pub enum Disposition {
    /// A recorded final answer and all preceding complete batches are committed.
    Completed,
    /// Unsuccessful run; only accepted users enter subsequent model context.
    Failed,
    /// Cancelled run; not proof of physical cancellation.
    Cancelled,
    /// Explicit closure after reconciliation, not automatic resumption.
    Interrupted,
}

impl TryFrom<String> for Disposition {
    type Error = HistoryError;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        match value.as_str() {
            "completed" => Ok(Self::Completed),
            "failed" => Ok(Self::Failed),
            "cancelled" => Ok(Self::Cancelled),
            "interrupted" => Ok(Self::Interrupted),
            _ => Err(HistoryError::InvalidData),
        }
    }
}

/// Historical facts ordered by the session mailbox, not live commands.
#[derive(Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum EntryData {
    /// Accepted initial user message; this entry identifies its run.
    Start {
        /// Original user text.
        text: String,
    },
    /// User input delivered between complete batches and model calls.
    Steer {
        /// Original steering text.
        text: String,
    },
    /// Model message, provisional until the run completes successfully.
    Assistant {
        /// Required, but nullable for tool requests.
        #[serde(deserialize_with = "codec::required_option")]
        text: Option<String>,
        /// Requests in the order in which they must be handled.
        #[serde(deserialize_with = "codec::objects")]
        tool_calls: Vec<ToolCall>,
        /// Opaque replay data, not authority to reuse Provider state.
        #[serde(default, deserialize_with = "codec::optional_object")]
        metadata: Option<ProviderData>,
        /// Nonsecret historical model attribution.
        #[serde(default, deserialize_with = "codec::optional_object")]
        attribution: Option<Attribution>,
    },
    /// Whole-batch admission, without implying any physical effect.
    Admit {
        /// Immediately preceding assistant entry.
        assistant_id: EntryId,
        /// One compact JSON output bound per request, in order.
        max_output_bytes: Vec<u32>,
    },
    /// Pre-execution intent. Its entry ID identifies the attempt, even when
    /// a Provider reuses a correlation in another batch.
    Dispatch {
        /// Assistant whose admitted call is about to be dispatched.
        assistant_id: EntryId,
        /// Zero-based position in that batch.
        call_index: u32,
    },
    /// A correlated, bounded response, not necessarily a successful effect.
    ToolResult {
        /// The immediately preceding attempt.
        dispatch_id: EntryId,
        /// Opaque JSON as validated by the Agent Server.
        output: Value,
    },
    /// Exactly one terminal decision per closed run.
    End {
        /// Durable start entry, not a runtime run ID.
        run_id: EntryId,
        /// How this run ended.
        disposition: Disposition,
    },
    /// Administrative leaf after inspection. Not a result or a run boundary.
    Acknowledge {
        /// Unanswered dispatch, also this entry's parent.
        dispatch_id: EntryId,
    },
}

/// One immutable node in a session's history.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HistoryEntry {
    /// Stable node identity.
    pub id: EntryId,
    /// Earlier node, or explicit virtual root.
    #[serde(deserialize_with = "codec::required_option")]
    pub parent_id: Option<EntryId>,
    /// Positive unique logical order; gaps are allowed.
    pub sequence: u64,
    /// Unix milliseconds, not a sorting key.
    pub timestamp_ms: u64,
    /// Recorded evidence, with no execution authority.
    pub data: EntryData,
}

/// Individual JSONL record. Serde alone does not validate a snapshot.
#[derive(Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum HistoryRecord {
    /// First record.
    Session(SessionHeader),
    /// Historical entry, in any physical order.
    Entry(HistoryEntry),
    /// Last record.
    Selection(Selection),
}

/// Validate one stored record independently of other pages. The caller
/// checks order, uniqueness and the complete tree separately.
pub(crate) fn stored_entry(line: &str) -> Result<(EntryId, u64), HistoryError> {
    let HistoryRecord::Entry(entry) = codec::decode_line(line, FORMAT_VERSION)? else {
        return Err(HistoryError::InvalidRecord);
    };
    entry.check_fields(MAX_OUTPUT_BYTES)?;
    codec::entry_size(&entry)?;
    Ok((entry.id, entry.sequence))
}

/// Consistent, full-tree snapshot, never a runtime checkpoint.
#[derive(Clone)]
pub struct ConversationHistory {
    /// Session identity, format version, scope and initial metadata.
    pub header: SessionHeader,
    /// Entire session, including unselected branches and acknowledgments.
    pub entries: Vec<HistoryEntry>,
    /// Explicit head and logical revision, not a durability receipt.
    pub selection: Selection,
}

/// Structural evidence only. Both session-wide blockers are independent
/// of the selected path; neither may be bypassed by moving the head.
pub struct Inspection<'a> {
    /// Selected raw ancestry from root to head, not model context.
    pub selected: Vec<&'a HistoryEntry>,
    /// Start entry of the session's unfinished run, if any.
    pub open_run: Option<EntryId>,
    /// Unanswered, unacknowledged attempt, possibly from a closed run.
    pub unacknowledged: Option<EntryId>,
    /// Whether the head is the root or a run end, even if work is blocked.
    pub at_boundary: bool,
}

impl ConversationHistory {
    /// Strictly decode and validate full-tree JSONL without I/O or execution.
    pub fn from_jsonl(input: &str) -> Result<Self, HistoryError> {
        let (header, entries, selection) = codec::decode_snapshot(input, FORMAT_VERSION)?;
        let history = Self {
            header,
            entries,
            selection,
        };
        history.validate()?;
        Ok(history)
    }

    /// Validate every branch, run transition, identity and size limit.
    pub fn validate(&self) -> Result<(), HistoryError> {
        self.checked().map(|_| ())
    }

    /// Validate and return selected ancestry and session-wide blockers.
    pub fn inspect(&self) -> Result<Inspection<'_>, HistoryError> {
        self.checked().map(|(_, inspection)| inspection)
    }

    /// Validate and encode compact JSONL in logical sequence order.
    pub fn to_jsonl(&self) -> Result<String, HistoryError> {
        let (ordered, _) = self.checked()?;
        codec::encode_sorted(&self.header, ordered, &self.selection)
    }

    fn checked(&self) -> Result<(Vec<&HistoryEntry>, Inspection<'_>), HistoryError> {
        validation::check_header(&self.header, FORMAT_VERSION, self.entries.len())?;
        if self.header.scope != ExportScope::FullTree {
            return Err(HistoryError::InvalidScope);
        }
        let mut ordered: Vec<_> = self.entries.iter().collect();
        ordered.sort_unstable_by_key(|entry| entry.sequence);
        let mut index = BTreeMap::new();
        let mut state = runs::State::default();
        let mut previous = 0;
        for &entry in &ordered {
            if entry.sequence <= previous || entry.sequence > self.selection.revision {
                return Err(HistoryError::InvalidOrder);
            }
            previous = entry.sequence;
            // Only earlier entries are visible to references; this also proves acyclicity.
            let parent = entry
                .parent_id
                .map(|id| {
                    index
                        .get(&id)
                        .copied()
                        .ok_or(HistoryError::InvalidReference)
                })
                .transpose()?;
            if entry.id.0.is_nil() || index.insert(entry.id, entry).is_some() {
                return Err(HistoryError::InvalidIdentity);
            }
            state.advance(entry, parent)?;
        }
        codec::check_sizes(&self.header, &self.entries, &self.selection)?;
        let mut selected = Vec::new();
        let mut cursor = self.selection.head;
        while let Some(id) = cursor {
            let entry = *index.get(&id).ok_or(HistoryError::InvalidSelection)?;
            selected.push(entry);
            cursor = entry.parent_id;
        }
        let at_boundary = selected
            .first()
            .is_none_or(|head| matches!(head.data, EntryData::End { .. }));
        selected.reverse();
        Ok((
            ordered,
            Inspection {
                selected,
                at_boundary,
                open_run: state.open_run(),
                unacknowledged: state.unacknowledged(),
            },
        ))
    }
}
