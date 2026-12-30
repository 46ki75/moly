//! One serialized mailbox (the input stream) per volatile instance.
//! No indexes or claims are shared with other processes or retained at EOF.
use moly_protocol::{
    SessionId,
    history::{
        ConversationHistory, EntryId, HistoryError, HistoryRecord, MAX_ENTRIES, MAX_RECORD_BYTES,
        MAX_SNAPSHOT_BYTES, Selection,
    },
    store::{Availability, Claim, Code, Command, OperationId, Reply, Revision, Summary},
};
use std::{
    collections::{BTreeMap, HashMap},
    ops::{
        Bound::{Excluded, Unbounded},
        Range,
    },
};
use uuid::Uuid;

// Bound growth even from sessions with no entries or repeated head changes.
const MAX_SESSIONS: usize = 256;
const MAX_RECORD_STORAGE: usize = 128 * 1024 * 1024;

#[cfg(test)]
mod tests;

struct Capacity {
    bytes: usize,
    commits: usize,
}

impl Default for Capacity {
    fn default() -> Self {
        Self {
            bytes: MAX_RECORD_STORAGE,
            commits: 100_000,
        }
    }
}

#[derive(Default)]
pub(super) struct Memory {
    sessions: BTreeMap<Uuid, Session>,
    capacity: Capacity,
}

struct Session {
    id: SessionId,
    header: String,
    creation: OperationId,
    claim: Option<Claim>,
    entries: Vec<String>,
    changes: HashMap<OperationId, Change>,
    revision: Revision,
    head: Option<EntryId>,
}

struct Change {
    base: Revision,
    revision: Revision,
    head: Option<EntryId>,
    // The original records are immutable. Keep exact retry evidence without
    // storing a second copy of the history or retaining a retired claim.
    range: Range<usize>,
}

impl Memory {
    pub(super) fn execute(&mut self, command: &Command) -> Result<Reply, Code> {
        match command {
            Command::Create {
                session_id,
                operation_id,
                header,
            } => {
                if let Some(session) = self.sessions.get(&session_id.0) {
                    if session.creation != *operation_id {
                        return Err(if session.changes.contains_key(operation_id) {
                            Code::OperationConflict
                        } else {
                            Code::AlreadyExists
                        });
                    }
                    if session.header != *header {
                        return Err(Code::OperationConflict);
                    }
                    return Ok(session.receipt(*operation_id, Revision(0)));
                }
                if self.sessions.len() >= MAX_SESSIONS || header.len() > self.capacity.bytes {
                    return Err(Code::LimitExceeded);
                }
                self.capacity.bytes -= header.len();
                let session = Session {
                    id: *session_id,
                    header: header.clone(),
                    creation: *operation_id,
                    claim: None,
                    entries: vec![],
                    changes: HashMap::new(),
                    revision: Revision(0),
                    head: None,
                };
                let reply = session.receipt(*operation_id, Revision(0));
                self.sessions.insert(session_id.0, session);
                Ok(reply)
            }
            Command::List { after, limit } => {
                let start = after.map_or(Unbounded, |id| Excluded(id.0));
                let mut items = self
                    .sessions
                    .range((start, Unbounded))
                    .map(|(_, s)| s.summary());
                let sessions: Vec<_> = items.by_ref().take(*limit as usize).collect();
                let next_after = items
                    .next()
                    .and_then(|_| sessions.last().map(|s| s.session_id));
                Ok(Reply::Listed {
                    sessions,
                    next_after,
                })
            }
            Command::Inspect { session_id } => {
                let session = self.session(*session_id)?;
                Ok(Reply::Inspected {
                    summary: session.summary(),
                    header: session.header.clone(),
                })
            }
            Command::Acquire { session_id } => {
                let session = self.session(*session_id)?;
                if session.claim.is_some() {
                    return Err(Code::InUse);
                }
                let claim = Claim(Uuid::new_v4());
                session.claim = Some(claim);
                Ok(Reply::Acquired {
                    summary: session.summary(),
                    header: session.header.clone(),
                    claim,
                })
            }
            Command::Release { session_id, claim } => {
                let session = self.session(*session_id)?;
                session.require(*claim)?;
                session.claim = None;
                Ok(Reply::Released {
                    session_id: *session_id,
                    released: true,
                })
            }
            Command::Read {
                session_id,
                revision,
                offset,
                limit,
            } => self.session(*session_id)?.read(*revision, *offset, *limit),
            Command::Commit {
                session_id,
                claim,
                operation_id,
                base_revision,
                revision,
                head,
                entries,
            } => {
                let session = self.sessions.get_mut(&session_id.0).ok_or(Code::NotFound)?;
                session.require(*claim)?;
                session.commit(
                    *operation_id,
                    *base_revision,
                    *revision,
                    *head,
                    entries,
                    &mut self.capacity,
                )
            }
            Command::Initialize { .. } | Command::Configure { .. } => Err(Code::InvalidParams),
        }
    }

    fn session(&mut self, id: SessionId) -> Result<&mut Session, Code> {
        self.sessions.get_mut(&id.0).ok_or(Code::NotFound)
    }
}

impl Session {
    fn require(&self, claim: Claim) -> Result<(), Code> {
        if self.claim == Some(claim) {
            Ok(())
        } else {
            Err(Code::StaleOwner)
        }
    }

    fn summary(&self) -> Summary {
        Summary {
            session_id: self.id,
            revision: self.revision,
            head: self.head,
            count: self.entries.len() as u32,
            availability: if self.claim.is_some() {
                Availability::InUse
            } else {
                Availability::Available
            },
        }
    }

    fn receipt(&self, operation_id: OperationId, revision: Revision) -> Reply {
        Reply::Receipt {
            session_id: self.id,
            operation_id,
            revision,
            durable_through: None,
        }
    }

    fn read(&self, revision: Revision, offset: u32, limit: u32) -> Result<Reply, Code> {
        if revision != self.revision {
            return Err(Code::RevisionConflict);
        }
        let mut entries = vec![];
        let mut room = MAX_RECORD_BYTES;
        for text in self
            .entries
            .get(offset as usize..)
            .ok_or(Code::InvalidParams)?
            .iter()
            .take(limit as usize)
        {
            if text.len() > room {
                break;
            }
            room -= text.len();
            entries.push(text.clone());
        }
        let count = self.entries.len() as u32;
        let end = offset + entries.len() as u32;
        Ok(Reply::Page {
            session_id: self.id,
            revision,
            head: self.head,
            count,
            offset,
            entries,
            next_offset: (end < count).then_some(end),
        })
    }

    fn commit(
        &mut self,
        op: OperationId,
        base: Revision,
        revision: Revision,
        head: Option<EntryId>,
        entries: &[String],
        capacity: &mut Capacity,
    ) -> Result<Reply, Code> {
        if op == self.creation {
            return Err(Code::OperationConflict);
        }
        if let Some(change) = self.changes.get(&op) {
            if change.base != base
                || change.revision != revision
                || change.head != head
                || &self.entries[change.range.clone()] != entries
            {
                return Err(Code::OperationConflict);
            }
            return Ok(self.receipt(op, change.revision));
        }
        if base != self.revision {
            return Err(Code::RevisionConflict);
        }
        let bytes = entries.iter().map(String::len).sum::<usize>();
        if capacity.commits == 0
            || bytes > capacity.bytes
            || self.entries.len() + entries.len() > MAX_ENTRIES
        {
            return Err(Code::LimitExceeded);
        }
        // The codec has already checked local shapes and sequence bounds.
        // This reference favors whole-tree v1 validation over a second,
        // incremental validator for cross-batch call and ancestry constraints.
        self.validate(entries, head, revision)?;
        capacity.bytes -= bytes;
        capacity.commits -= 1;
        let start = self.entries.len();
        self.entries.extend_from_slice(entries);
        self.changes.insert(
            op,
            Change {
                base,
                revision,
                head,
                range: start..self.entries.len(),
            },
        );
        self.head = head;
        self.revision = revision;
        Ok(self.receipt(op, revision))
    }

    fn validate(
        &self,
        entries: &[String],
        head: Option<EntryId>,
        revision: Revision,
    ) -> Result<(), Code> {
        let selection = serde_json::to_string(&HistoryRecord::Selection(Selection {
            head,
            revision: revision.0,
        }))
        .map_err(|_| Code::InvalidParams)?;
        let mut snapshot = String::new();
        for record in std::iter::once(&self.header)
            .chain(&self.entries)
            .chain(entries)
            .chain(std::iter::once(&selection))
        {
            if snapshot.len() + record.len() + 1 > MAX_SNAPSHOT_BYTES {
                return Err(Code::LimitExceeded);
            }
            snapshot.push_str(record);
            snapshot.push('\n');
        }
        ConversationHistory::from_jsonl(&snapshot)
            .map(|_| ())
            .map_err(|e| match e {
                HistoryError::LimitExceeded => Code::LimitExceeded,
                _ => Code::InvalidParams,
            })
    }
}
