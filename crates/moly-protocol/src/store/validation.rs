use super::*;
use crate::{
    MAX_CREDENTIAL_BYTES,
    history::{
        self, ConversationHistory, ExportScope, HistoryRecord, MAX_ENTRIES, MAX_RECORD_BYTES,
    },
};
use std::collections::BTreeSet;

fn limit(n: u32) -> bool {
    (1..=MAX_ITEMS).contains(&(n as usize))
}

fn selection(head: Option<EntryId>, count: u32, revision: Revision) -> bool {
    count as usize <= MAX_ENTRIES
        && u64::from(count) <= revision.0
        && head.is_none_or(|id| count > 0 && !id.0.is_nil())
}

fn summary(item: &Summary) -> bool {
    !item.session_id.0.is_nil() && selection(item.head, item.count, item.revision)
}

fn header(text: &str, id: SessionId) -> bool {
    if text.len() > MAX_RECORD_BYTES || text.contains(['\n', '\r']) {
        return false;
    }
    let snapshot = format!("{text}\n{{\"type\":\"selection\",\"revision\":0,\"head\":null}}\n");
    ConversationHistory::from_jsonl(&snapshot).is_ok_and(|history| {
        history.header.session_id == id && history.header.scope == ExportScope::FullTree
    })
}

// Validate local data and ordering. Parent links and tool references can
// cross this batch, so full validation on the resulting tree is mandatory.
fn batch(entries: &[String], base: u64, revision: Revision) -> bool {
    if entries.len() > MAX_ITEMS {
        return false;
    }
    let mut last = base;
    let mut ids = BTreeSet::new();
    let mut remaining = MAX_RECORD_BYTES;
    for text in entries {
        if text.len() > remaining || text.contains(['\n', '\r']) {
            return false;
        }
        remaining -= text.len();
        let Ok(HistoryRecord::Entry(entry)) = history::decode_record(text) else {
            return false;
        };
        if entry.sequence <= last
            || entry.sequence > revision.0
            || !ids.insert(entry.id)
            || history::validate_entry_data(&entry).is_err()
            || history::entry_size(&entry).is_err()
        {
            return false;
        }
        last = entry.sequence;
    }
    true
}

impl Command {
    pub(super) fn validate(&self) -> Result<(), Code> {
        let valid = match self {
            Self::Initialize {
                protocol_version,
                history_version,
            } => {
                if *protocol_version != PROTOCOL_VERSION
                    || *history_version != history::FORMAT_VERSION
                {
                    return Err(Code::IncompatibleVersion);
                }
                true
            }
            Self::Configure {
                namespace,
                credential,
                options,
            } => {
                (1..=64).contains(&namespace.len())
                    && namespace
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
                    && credential
                        .as_ref()
                        .is_none_or(|text| (1..=MAX_CREDENTIAL_BYTES).contains(&text.len()))
                    && options.is_object()
                    && history::value_depth(options).is_ok()
            }
            Self::List { after, limit: n } => limit(*n) && after.is_none_or(|id| !id.0.is_nil()),
            Self::Create {
                session_id,
                operation_id,
                header: text,
            } => !operation_id.0.is_nil() && header(text, *session_id),
            Self::Inspect { session_id } | Self::Acquire { session_id } => !session_id.0.is_nil(),
            Self::Release { session_id, claim } => !session_id.0.is_nil() && !claim.0.is_nil(),
            Self::Read {
                session_id,
                limit: n,
                offset,
                ..
            } => !session_id.0.is_nil() && limit(*n) && *offset as usize <= MAX_ENTRIES,
            Self::Commit {
                session_id,
                claim,
                operation_id,
                base_revision,
                revision,
                head,
                entries,
            } => {
                !session_id.0.is_nil()
                    && !claim.0.is_nil()
                    && !operation_id.0.is_nil()
                    && head.is_none_or(|id| !id.0.is_nil())
                    && revision > base_revision
                    && batch(entries, base_revision.0, *revision)
            }
        };
        valid.then_some(()).ok_or(Code::InvalidParams)
    }
}

impl Request {
    pub(super) fn check(&self, reply: &Reply, durability: Option<Durability>) -> Result<(), Error> {
        let valid = match (&self.command, reply) {
            (
                Command::Initialize { .. },
                Reply::Initialized {
                    role,
                    protocol_version,
                    history_version,
                },
            ) => {
                role == "session_store"
                    && *protocol_version == PROTOCOL_VERSION
                    && *history_version == history::FORMAT_VERSION
            }
            (
                Command::Configure { namespace, .. },
                Reply::Configured {
                    namespace: actual, ..
                },
            ) => namespace == actual,
            (
                Command::List { after, limit },
                Reply::Listed {
                    sessions,
                    next_after,
                },
            ) => {
                let mut previous = *after;
                sessions.len() <= *limit as usize
                    && sessions.iter().all(|item| {
                        let ordered = previous.is_none_or(|id| id.0 < item.session_id.0);
                        previous = Some(item.session_id);
                        ordered && summary(item)
                    })
                    && next_after.is_none_or(|id| !sessions.is_empty() && Some(id) == previous)
            }
            (
                Command::Inspect { session_id },
                Reply::Inspected {
                    summary: item,
                    header: text,
                },
            ) => item.session_id == *session_id && summary(item) && header(text, *session_id),
            (
                Command::Acquire { session_id },
                Reply::Acquired {
                    summary: item,
                    header: text,
                    claim,
                },
            ) => {
                !claim.0.is_nil()
                    && item.availability == Availability::InUse
                    && item.session_id == *session_id
                    && summary(item)
                    && header(text, *session_id)
            }
            (
                Command::Release { session_id, .. },
                Reply::Released {
                    session_id: actual,
                    released,
                },
            ) => session_id == actual && *released,
            (
                Command::Read {
                    session_id,
                    revision,
                    offset,
                    limit,
                },
                Reply::Page {
                    session_id: actual,
                    revision: pin,
                    head,
                    count,
                    offset: start,
                    entries,
                    next_offset,
                },
            ) => {
                let end = *offset as usize + entries.len();
                session_id == actual
                    && revision == pin
                    && start == offset
                    && selection(*head, *count, *pin)
                    && entries.len() <= *limit as usize
                    && end <= *count as usize
                    && (!entries.is_empty() || offset == count)
                    && *next_offset == (end < *count as usize).then_some(end as u32)
                    // Leave room for one strictly later sequence per remaining entry.
                    && batch(entries, u64::from(*offset), Revision(pin.0 - (*count as usize - end) as u64))
            }
            (
                command,
                Reply::Receipt {
                    session_id,
                    operation_id,
                    revision,
                    durable_through,
                },
            ) => {
                let expected = match command {
                    Command::Create {
                        session_id,
                        operation_id,
                        ..
                    } => (*session_id, *operation_id, Revision(0)),
                    Command::Commit {
                        session_id,
                        operation_id,
                        revision,
                        ..
                    } => (*session_id, *operation_id, *revision),
                    _ => return Err(Error::InvalidFrame),
                };
                expected == (*session_id, *operation_id, *revision)
                    && match durability {
                        Some(Durability::Volatile) => durable_through.is_none(),
                        Some(Durability::ProcessCrash) => *durable_through == Some(*revision),
                        None => false,
                    }
            }
            _ => false,
        };
        valid.then_some(()).ok_or(Error::InvalidFrame)
    }
}
