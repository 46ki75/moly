//! Experimental Agent Server v3 saved-history discovery payloads, not MSSP.
//!
//! These pure payload checks do not exchange messages or authorize access.
//! The host must scope each transfer to the requesting connection and binding,
//! limit retained state and expire abandoned transfers. Parse Agent frames
//! with [crate::decode_agent_json]. Never log positions or inspected data.
use crate::{
    SessionId,
    history::{ConversationHistory, ExportScope, MAX_SNAPSHOT_BYTES, Selection, SessionHeader, v2},
    json::strict,
    store::{Availability, HistoryVersion, discovery::View},
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::fmt;
use uuid::Uuid;

pub mod catalog;
pub mod handshake;

/// Agent-facing saved discovery version, independent of the Store protocol.
pub const VERSION: u16 = 1;
/// Largest text slice before JSON quoting. Valid JSONL has no raw control
/// bytes other than LF and tab; quoting costs at most two bytes per byte.
pub const MAX_CHUNK_BYTES: usize = 384 * 1024;

/// Invalid discovery page, snapshot, position or payload. Contains no sensitive data.
#[derive(Debug, PartialEq, Eq)]
pub struct Invalid;

impl fmt::Display for Invalid {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("invalid saved discovery payload")
    }
}
impl std::error::Error for Invalid {}

/// A full tree or a verified prefix. Neither grants execution authority.
/// Keep the warning attached; the portable data alone cannot carry it.
pub struct Inspection {
    /// Exact inspected boundary including any possible-loss warning.
    pub view: View,
    /// Advisory observation, not a claim or a durability acknowledgment.
    pub availability: Availability,
    /// Original header and entry lines plus an explicit selection constructed
    /// from the pinned head and revision. Sensitive, untrusted content.
    pub snapshot: String,
}

impl Inspection {
    /// Check all branches, record order and agreement with the inspected view.
    /// This cannot verify the source journal or authenticate the sender.
    pub fn validate(&self, history: HistoryVersion) -> Result<(), Invalid> {
        if !self.view.valid()
            || self.snapshot.len() > MAX_SNAPSHOT_BYTES
            || self.snapshot.contains('\r')
        {
            return Err(Invalid);
        }
        let matches = |header: &SessionHeader, selection: &Selection, count: usize| {
            header.session_id == self.view.session_id
                && header.scope == ExportScope::FullTree
                && count == self.view.count as usize
                && selection.revision == self.view.revision.0
                && selection.head == self.view.head
        };
        // Portable exports can be unordered. Inspections cannot, including
        // across the boundary between individually valid Store pages.
        let valid = match history {
            HistoryVersion::V1 => {
                ConversationHistory::from_jsonl(&self.snapshot).is_ok_and(|tree| {
                    matches(&tree.header, &tree.selection, tree.entries.len())
                        && tree
                            .entries
                            .windows(2)
                            .all(|p| p[0].sequence < p[1].sequence)
                })
            }
            HistoryVersion::V2 => {
                v2::ConversationHistory::from_jsonl(&self.snapshot).is_ok_and(|tree| {
                    matches(&tree.header, &tree.selection, tree.entries.len())
                        && tree
                            .entries
                            .windows(2)
                            .all(|p| p[0].sequence < p[1].sequence)
                })
            }
        };
        valid.then_some(()).ok_or(Invalid)
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
struct Position {
    inspection_id: Uuid,
    history_version: u16,
    view: View,
    availability: Availability,
    total_bytes: u32,
    offset: u32,
}

#[derive(Serialize, Deserialize)]
struct Chunk {
    saved_discovery: u16,
    position: Position,
    text: String,
}

/// Server side of one immutable, strictly sequential transfer.
/// Not cloneable; a failed read cannot be retried on this transfer.
pub struct Transfer {
    position: Position,
    snapshot: String,
}

impl Transfer {
    /// Check the complete inspection before returning the first result and
    /// any retained continuation. Never forward an oversized Store frame.
    pub fn start(
        history: HistoryVersion,
        data: Inspection,
    ) -> Result<(Value, Option<Self>), Invalid> {
        data.validate(history)?;
        Self {
            position: Position {
                inspection_id: Uuid::new_v4(),
                history_version: history.number(),
                view: data.view,
                availability: data.availability,
                total_bytes: data.snapshot.len() as u32,
                offset: 0,
            },
            snapshot: data.snapshot,
        }
        .emit()
    }

    /// Accept only the exact next position, not a free choice of byte range.
    /// The caller must first check connection, authorization and lifetime.
    pub fn read(self, params: Value) -> Result<(Value, Option<Self>), Invalid> {
        if params != serde_json::to_value(self.position).map_err(|_| Invalid)? {
            return Err(Invalid);
        }
        self.emit()
    }

    fn emit(mut self) -> Result<(Value, Option<Self>), Invalid> {
        let start = self.position.offset as usize;
        let end = self.snapshot.floor_char_boundary(start + MAX_CHUNK_BYTES);
        let result = serde_json::to_value(Chunk {
            saved_discovery: VERSION,
            position: self.position,
            text: self.snapshot[start..end].to_owned(),
        })
        .map_err(|_| Invalid)?;
        self.position.offset = end as u32;
        Ok((result, (end < self.snapshot.len()).then_some(self)))
    }
}

/// Either the next request is required or the entire inspection has passed
/// validation. No prefix of an unfinished transfer is exposed.
pub enum Progress {
    /// Continue on this connection only.
    More(Assembly),
    /// Checked full tree with its original integrity status.
    Complete(Inspection),
}

/// Client-side accumulation for one inspection. Discard on any failure.
pub struct Assembly {
    history: HistoryVersion,
    position: Position,
    snapshot: String,
    // A nonfinal slice can be short only if the next scalar would not fit.
    spare: usize,
}

impl Assembly {
    /// Check the first result against the exact requested format and identity.
    pub fn start(
        history: HistoryVersion,
        session_id: SessionId,
        result: Value,
    ) -> Result<Progress, Invalid> {
        let chunk: Chunk = strict(result).ok_or(Invalid)?;
        let position = chunk.position;
        if position.inspection_id.is_nil()
            || position.history_version != history.number()
            || position.view.session_id != session_id
            || !position.view.valid()
            || position.offset != 0
            || !(1..=MAX_SNAPSHOT_BYTES).contains(&(position.total_bytes as usize))
        {
            return Err(Invalid);
        }
        Self {
            history,
            position,
            snapshot: String::new(),
            spare: 0,
        }
        .accept(chunk)
    }

    /// Parameters for the next `saved.discovery.read` request only.
    pub fn request(&self) -> Value {
        serde_json::json!(self.position)
    }

    /// Require the exact expected position, including any warning, and
    /// validate the whole tree before returning a completed inspection.
    pub fn push(self, result: Value) -> Result<Progress, Invalid> {
        self.accept(strict(result).ok_or(Invalid)?)
    }

    fn accept(mut self, chunk: Chunk) -> Result<Progress, Invalid> {
        let total = self.position.total_bytes as usize;
        let remaining = total - self.snapshot.len();
        let text = chunk.text;
        if chunk.saved_discovery != VERSION
            || chunk.position != self.position
            || text.len() > remaining
            || text.len() > MAX_CHUNK_BYTES
            || text
                .chars()
                .next()
                .is_none_or(|ch| ch.len_utf8() <= self.spare)
            || text.bytes().any(|b| b < 32 && !matches!(b, b'\n' | b'\t'))
        {
            return Err(Invalid);
        }
        self.spare = MAX_CHUNK_BYTES - text.len();
        if text.len() < remaining && (remaining <= MAX_CHUNK_BYTES || self.spare > 3) {
            return Err(Invalid);
        }
        self.snapshot.push_str(&text);
        if self.snapshot.len() < total {
            self.position.offset = self.snapshot.len() as u32;
            return Ok(Progress::More(self));
        }
        let data = Inspection {
            view: self.position.view,
            availability: self.position.availability,
            snapshot: self.snapshot,
        };
        data.validate(self.history)?;
        Ok(Progress::Complete(data))
    }
}
