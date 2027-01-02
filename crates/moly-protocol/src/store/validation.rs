use super::*;
use crate::{
    MAX_CREDENTIAL_BYTES,
    history::{
        self, ConversationHistory, ExportScope, HistoryRecord, MAX_ENTRIES, MAX_RECORD_BYTES,
    },
};
use std::collections::BTreeSet;

pub(crate) fn binding(namespace: &str, options: &Value) -> bool {
    (1..=64).contains(&namespace.len())
        && namespace
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
        && options.is_object()
        && history::value_depth(options).is_ok()
}

pub(super) fn limit(n: u32) -> bool {
    (1..=MAX_ITEMS).contains(&(n as usize))
}

pub(super) fn selection(head: Option<EntryId>, count: u32, revision: Revision) -> bool {
    count as usize <= MAX_ENTRIES
        && u64::from(count) <= revision.0
        && head.is_none_or(|id| count > 0 && !id.0.is_nil())
}

fn summary(item: &Summary) -> bool {
    !item.session_id.0.is_nil() && selection(item.head, item.count, item.revision)
}

impl HistoryVersion {
    // The same local entry checks apply to strict reads and warned inspection.
    pub(super) fn page(
        self,
        revision: Revision,
        count: u32,
        offset: u32,
        limit: u32,
        entries: &[String],
        next_offset: Option<u32>,
    ) -> bool {
        let end = offset as usize + entries.len();
        entries.len() <= limit as usize
            && end <= count as usize
            && (!entries.is_empty() || offset == count)
            && next_offset == (end < count as usize).then_some(end as u32)
            // Leave room for one strictly later sequence per remaining entry.
            && self.batch(entries, u64::from(offset), Revision(revision.0 - (count as usize - end) as u64))
    }

    pub(super) fn header(self, text: &str, id: SessionId) -> bool {
        if text.len() > MAX_RECORD_BYTES || text.contains(['\n', '\r']) {
            return false;
        }
        let snapshot = format!("{text}\n{{\"type\":\"selection\",\"revision\":0,\"head\":null}}\n");
        let parsed = match self {
            Self::V1 => ConversationHistory::from_jsonl(&snapshot).map(|history| history.header),
            Self::V2 => history::v2::ConversationHistory::from_jsonl(&snapshot)
                .map(|history| history.header),
        };
        parsed.is_ok_and(|header| header.session_id == id && header.scope == ExportScope::FullTree)
    }

    fn entry(self, text: &str) -> Option<(EntryId, u64)> {
        match self {
            Self::V1 => {
                let HistoryRecord::Entry(entry) = history::decode_record(text).ok()? else {
                    return None;
                };
                history::validate_entry_data(&entry).ok()?;
                history::entry_size(&entry).ok()?;
                Some((entry.id, entry.sequence))
            }
            Self::V2 => history::v2::stored_entry(text).ok(),
        }
    }

    // Validate local data and ordering. Parent links and tool references can
    // cross this batch, so full validation on the resulting tree is mandatory.
    fn batch(self, entries: &[String], base: u64, revision: Revision) -> bool {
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
            let Some((id, sequence)) = self.entry(text) else {
                return false;
            };
            if sequence <= last || sequence > revision.0 || !ids.insert(id) {
                return false;
            }
            last = sequence;
        }
        true
    }
}

impl Command {
    pub(super) fn validate(&self, protocol: Protocol) -> Result<(), Code> {
        let history = protocol.history();
        let valid = match self {
            Self::Initialize {
                protocol_version,
                history_version,
            } => {
                if *protocol_version != protocol.number() || *history_version != history.number() {
                    return Err(Code::IncompatibleVersion);
                }
                true
            }
            Self::Configure {
                namespace,
                credential,
                options,
            } => {
                binding(namespace, options)
                    && credential
                        .as_ref()
                        .is_none_or(|text| (1..=MAX_CREDENTIAL_BYTES).contains(&text.len()))
            }
            Self::List { after, limit: n } => limit(*n) && after.is_none_or(|id| !id.0.is_nil()),
            Self::Create {
                session_id,
                operation_id,
                header: text,
            } => !operation_id.0.is_nil() && history.header(text, *session_id),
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
                    && history.batch(entries, base_revision.0, *revision)
            }
        };
        valid.then_some(()).ok_or(Code::InvalidParams)
    }
}

impl Request {
    fn acquisition(&self, item: &Summary, text: &str, claim: Claim) -> bool {
        matches!(&self.command, Command::Acquire { session_id } if *session_id == item.session_id)
            && !claim.0.is_nil()
            && item.availability == Availability::InUse
            && summary(item)
            && self.history_version().header(text, item.session_id)
    }

    pub(super) fn check_grant(&self, grant: &Grant) -> Result<(), Error> {
        (matches!(self.protocol, Protocol::V2(_))
            && self.acquisition(&grant.summary, &grant.header, grant.claim))
        .then_some(())
        .ok_or(Error::InvalidFrame)
    }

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
                    && *protocol_version == self.protocol.number()
                    && *history_version == self.history_version().number()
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
                    && next_after.is_none_or(|id| {
                        !sessions.is_empty() && Some(id) == previous && !id.0.is_max()
                    })
            }
            (
                Command::Inspect { session_id },
                Reply::Inspected {
                    summary: item,
                    header: text,
                },
            ) => {
                item.session_id == *session_id
                    && summary(item)
                    && self.history_version().header(text, *session_id)
            }
            (
                Command::Acquire { .. },
                Reply::Acquired {
                    summary: item,
                    header: text,
                    claim,
                },
            ) => matches!(self.protocol, Protocol::V1(_)) && self.acquisition(item, text, *claim),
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
                session_id == actual
                    && revision == pin
                    && start == offset
                    && selection(*head, *count, *pin)
                    && self.history_version().page(
                        *pin,
                        *count,
                        *offset,
                        *limit,
                        entries,
                        *next_offset,
                    )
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
