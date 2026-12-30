//! One serialized mailbox (the input stream) per volatile instance.
//! No indexes or claims are shared with other processes or retained at EOF.
use super::tree::{Append, Decision, Tree, receipt};
use moly_protocol::{
    SessionId,
    store::{
        Availability, Claim, Code, Command, Durability, Grant, HistoryVersion, Reply, Response,
        Revision,
    },
};
use std::{
    collections::BTreeMap,
    ops::Bound::{Excluded, Unbounded},
};
use uuid::Uuid;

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

pub(super) struct Memory {
    history: HistoryVersion,
    sessions: BTreeMap<Uuid, Session>,
    capacity: Capacity,
}

struct Session {
    tree: Tree,
    claim: Option<Claim>,
}
impl Session {
    fn summary(&self) -> moly_protocol::store::Summary {
        self.tree.summary(if self.claim.is_some() {
            Availability::InUse
        } else {
            Availability::Available
        })
    }
    fn require(&self, claim: Claim) -> Result<(), Code> {
        if self.claim == Some(claim) {
            Ok(())
        } else {
            Err(Code::StaleOwner)
        }
    }
}

impl Memory {
    pub fn new(history: HistoryVersion) -> Self {
        Self {
            history,
            sessions: BTreeMap::new(),
            capacity: Capacity::default(),
        }
    }

    pub fn execute(&mut self, command: &Command) -> Result<Response, Code> {
        match command {
            Command::Create {
                session_id,
                operation_id,
                header,
            } => {
                if let Some(s) = self.sessions.get(&session_id.0) {
                    s.tree.retry_create(*operation_id, header)?;
                } else {
                    if self.sessions.len() >= MAX_SESSIONS || header.len() > self.capacity.bytes {
                        return Err(Code::LimitExceeded);
                    }
                    self.capacity.bytes -= header.len();
                    let tree = Tree::new(self.history, *session_id, *operation_id, header.clone());
                    self.sessions
                        .insert(session_id.0, Session { tree, claim: None });
                }
                Ok(receipt(
                    *session_id,
                    *operation_id,
                    Revision(0),
                    Durability::Volatile,
                ))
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
                let s = self.session(*session_id)?;
                Ok(Reply::Inspected {
                    summary: s.summary(),
                    header: s.tree.header.clone(),
                })
            }
            Command::Acquire { session_id } => {
                let s = self.session(*session_id)?;
                if s.claim.is_some() {
                    return Err(Code::InUse);
                }
                let claim = Claim(Uuid::new_v4());
                s.claim = Some(claim);
                return Ok(Response::Granted(Grant {
                    summary: s.summary(),
                    header: s.tree.header.clone(),
                    claim,
                    // Other sessions can spend the shared byte and commit pools.
                    guaranteed_commits: 0,
                }));
            }
            Command::Release { session_id, claim } => {
                let s = self.session(*session_id)?;
                s.require(*claim)?;
                s.claim = None;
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
            } => self
                .session(*session_id)?
                .tree
                .read(*revision, *offset, *limit),
            Command::Commit {
                session_id,
                claim,
                operation_id,
                base_revision,
                revision,
                head,
                entries,
            } => {
                let s = self.sessions.get_mut(&session_id.0).ok_or(Code::NotFound)?;
                s.require(*claim)?;
                let append = Append {
                    operation_id: *operation_id,
                    base_revision: *base_revision,
                    revision: *revision,
                    head: *head,
                    entries: entries.clone(),
                };
                if matches!(s.tree.decide(&append)?, Decision::New) {
                    let bytes = entries.iter().map(String::len).sum::<usize>();
                    if self.capacity.commits == 0 || bytes > self.capacity.bytes {
                        return Err(Code::LimitExceeded);
                    }
                    s.tree.validate(entries, *head, *revision)?;
                    self.capacity.bytes -= bytes;
                    self.capacity.commits -= 1;
                    s.tree.push(append);
                }
                Ok(receipt(
                    *session_id,
                    *operation_id,
                    *revision,
                    Durability::Volatile,
                ))
            }
            Command::Initialize { .. } | Command::Configure { .. } => Err(Code::InvalidParams),
        }
        .map(Response::Standard)
    }
    fn session(&mut self, id: SessionId) -> Result<&mut Session, Code> {
        self.sessions.get_mut(&id.0).ok_or(Code::NotFound)
    }
}
