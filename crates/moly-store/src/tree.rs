//! Shared immutable history, retry evidence and revision-pinned views.
//! Claims and publication are deliberately outside the stored tree.
use moly_protocol::{
    SessionId,
    history::{
        ConversationHistory, EntryId, ExportScope, HistoryError, HistoryRecord, MAX_ENTRIES,
        MAX_RECORD_BYTES, MAX_SNAPSHOT_BYTES, Selection, v2,
    },
    store::{
        Availability, Code, Durability, HistoryVersion, OperationId, Reply, Revision, Summary,
    },
};
use std::{collections::HashMap, ops::Range};

pub(super) enum Snapshot {
    V1(ConversationHistory),
    V2(v2::ConversationHistory),
}

pub(super) struct Tree {
    history: HistoryVersion,
    pub id: SessionId,
    pub header: String,
    creation: OperationId,
    pub entries: Vec<String>,
    changes: HashMap<OperationId, Change>,
    pub revision: Revision,
    pub head: Option<EntryId>,
}

#[cfg_attr(
    target_os = "linux",
    derive(serde::Serialize, serde::Deserialize),
    serde(deny_unknown_fields)
)]
pub(super) struct Append {
    pub operation_id: OperationId,
    pub base_revision: Revision,
    pub revision: Revision,
    pub head: Option<EntryId>,
    pub entries: Vec<String>,
}

struct Change {
    base: Revision,
    revision: Revision,
    head: Option<EntryId>,
    // The original records are immutable, so exact retries need no second copy.
    range: Range<usize>,
}

pub(super) enum Decision {
    New,
    Retry,
}

pub(super) fn receipt(
    session_id: SessionId,
    operation_id: OperationId,
    revision: Revision,
    durability: Durability,
) -> Reply {
    Reply::Receipt {
        session_id,
        operation_id,
        revision,
        durable_through: (durability == Durability::ProcessCrash).then_some(revision),
    }
}

pub(super) fn selection(head: Option<EntryId>, revision: Revision) -> Result<String, Code> {
    serde_json::to_string(&HistoryRecord::Selection(Selection {
        head,
        revision: revision.0,
    }))
    .map_err(|_| Code::InvalidParams)
}

// Apply the same limits to frozen views, complete trees and streamed commits.
pub(super) struct EntryPage {
    offset: u32,
    limit: usize,
    room: usize,
    entries: Vec<String>,
}

impl EntryPage {
    pub fn new(offset: u32, limit: u32) -> Self {
        Self {
            offset,
            limit: limit as usize,
            room: MAX_RECORD_BYTES,
            entries: vec![],
        }
    }

    pub fn full(&self) -> bool {
        self.room == 0 || self.entries.len() == self.limit
    }

    pub fn extend(&mut self, start: u32, records: &[String]) {
        let skip = self.offset.saturating_sub(start) as usize;
        for text in records.iter().skip(skip) {
            if self.full() {
                break;
            }
            if text.len() > self.room {
                // Never skip a record to fit a smaller one from a later commit.
                self.room = 0;
                break;
            }
            self.room -= text.len();
            self.entries.push(text.clone());
        }
    }

    pub fn finish(self, count: u32) -> Result<(Vec<String>, Option<u32>), Code> {
        if self.offset > count {
            return Err(Code::InvalidParams);
        }
        let end = self.offset + self.entries.len() as u32;
        Ok((self.entries, (end < count).then_some(end)))
    }
}

pub(super) fn entry_page(
    records: &[String],
    offset: u32,
    limit: u32,
) -> Result<(Vec<String>, Option<u32>), Code> {
    let mut page = EntryPage::new(offset, limit);
    page.extend(0, records);
    page.finish(records.len() as u32)
}

impl Tree {
    pub fn new(
        history: HistoryVersion,
        id: SessionId,
        creation: OperationId,
        header: String,
    ) -> Self {
        Self {
            history,
            id,
            header,
            creation,
            entries: vec![],
            changes: HashMap::new(),
            revision: Revision(0),
            head: None,
        }
    }

    pub fn retry_create(&self, operation_id: OperationId, header: &str) -> Result<(), Code> {
        if self.creation != operation_id {
            return Err(if self.changes.contains_key(&operation_id) {
                Code::OperationConflict
            } else {
                Code::AlreadyExists
            });
        }
        if self.header != header {
            return Err(Code::OperationConflict);
        }
        Ok(())
    }

    pub fn summary(&self, availability: Availability) -> Summary {
        Summary {
            session_id: self.id,
            revision: self.revision,
            head: self.head,
            count: self.entries.len() as u32,
            availability,
        }
    }

    pub fn read(&self, revision: Revision, offset: u32, limit: u32) -> Result<Reply, Code> {
        if revision != self.revision {
            return Err(Code::RevisionConflict);
        }
        let (entries, next_offset) = entry_page(&self.entries, offset, limit)?;
        let count = self.entries.len() as u32;
        Ok(Reply::Page {
            session_id: self.id,
            revision,
            head: self.head,
            count,
            offset,
            entries,
            next_offset,
        })
    }

    // Check current authority before calling. Exact retries precede stale
    // revision checks and all capacity charges, even after reacquisition.
    pub fn decide(&self, append: &Append) -> Result<Decision, Code> {
        if append.operation_id == self.creation {
            return Err(Code::OperationConflict);
        }
        if let Some(change) = self.changes.get(&append.operation_id) {
            if change.base != append.base_revision
                || change.revision != append.revision
                || change.head != append.head
                || self.entries[change.range.clone()] != append.entries
            {
                return Err(Code::OperationConflict);
            }
            return Ok(Decision::Retry);
        }
        if append.base_revision != self.revision {
            return Err(Code::RevisionConflict);
        }
        if self.entries.len() + append.entries.len() > MAX_ENTRIES {
            return Err(Code::LimitExceeded);
        }
        Ok(Decision::New)
    }

    pub fn push(&mut self, append: Append) {
        let start = self.entries.len();
        self.entries.extend(append.entries);
        self.changes.insert(
            append.operation_id,
            Change {
                base: append.base_revision,
                revision: append.revision,
                head: append.head,
                range: start..self.entries.len(),
            },
        );
        self.head = append.head;
        self.revision = append.revision;
    }

    pub fn validate(
        &self,
        extra: &[String],
        head: Option<EntryId>,
        revision: Revision,
    ) -> Result<Snapshot, Code> {
        let choice = selection(head, revision)?;
        let mut snapshot = String::new();
        for record in std::iter::once(&self.header)
            .chain(&self.entries)
            .chain(extra)
            .chain(std::iter::once(&choice))
        {
            if snapshot.len() + record.len() + 1 > MAX_SNAPSHOT_BYTES {
                return Err(Code::LimitExceeded);
            }
            snapshot.push_str(record);
            snapshot.push('\n');
        }
        let validated = match self.history {
            HistoryVersion::V1 => ConversationHistory::from_jsonl(&snapshot).map(Snapshot::V1),
            HistoryVersion::V2 => v2::ConversationHistory::from_jsonl(&snapshot).map(Snapshot::V2),
        }
        .map_err(|e| match e {
            HistoryError::LimitExceeded => Code::LimitExceeded,
            HistoryError::UnsupportedVersion => Code::Unsupported,
            _ => Code::InvalidParams,
        })?;
        let (header, count) = match &validated {
            Snapshot::V1(h) => (&h.header, h.entries.len()),
            Snapshot::V2(h) => (&h.header, h.entries.len()),
        };
        if header.scope != ExportScope::FullTree
            || header.session_id != self.id
            || count != self.entries.len() + extra.len()
        {
            return Err(Code::InvalidParams);
        }
        Ok(validated)
    }
}
