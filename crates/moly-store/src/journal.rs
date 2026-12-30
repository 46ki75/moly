//! Private, versioned JSONL representation. Never an MSSP transcript.
//! Publication, synchronization, and claims belong to the filesystem adapter.
use super::tree::{Append, Decision, Tree, selection};
use moly_protocol::{
    SessionId,
    history::{EntryId, ExportScope, HistoryRecord, MAX_RECORD_BYTES, MAX_SNAPSHOT_BYTES},
    store::{Code, MAX_ITEMS, OperationId, Revision},
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeSet,
    io::{BufRead, Read},
};

#[cfg(test)]
mod tests;

const VERSION: u16 = 1;
const MAX_LINE: usize = 4 * 1024 * 1024;
const MAX_JOURNAL: usize = 192 * 1024 * 1024;
const MAX_COMMITS: usize = 100_000;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Line {
    record: Record,
    check: String,
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum Record {
    Create {
        version: u16,
        namespace: String,
        session_id: SessionId,
        operation_id: OperationId,
        header: String,
    },
    Commit(Append),
}

fn encode(record: Record, previous: [u8; 32]) -> Result<(Vec<u8>, [u8; 32]), Code> {
    let payload = serde_json::to_vec(&record).map_err(|_| Code::InvalidParams)?;
    let check = Sha256::new()
        .chain_update(previous)
        .chain_update(payload)
        .finalize();
    let line = Line {
        record,
        check: format!("{check:x}"),
    };
    let mut bytes = serde_json::to_vec(&line).map_err(|_| Code::InvalidParams)?;
    if bytes.len() > MAX_LINE {
        return Err(Code::LimitExceeded);
    }
    bytes.push(b'\n');
    Ok((bytes, check.into()))
}

pub(super) fn creation(
    namespace: &str,
    session_id: SessionId,
    operation_id: OperationId,
    header: &str,
) -> Result<Vec<u8>, Code> {
    encode(
        Record::Create {
            version: VERSION,
            namespace: namespace.into(),
            session_id,
            operation_id,
            header: header.into(),
        },
        [0; 32],
    )
    .map(|(bytes, _)| bytes)
}

pub(super) struct Journal {
    pub tree: Tree,
    last: [u8; 32],
    pub bytes: usize,
    commits: usize,
}

impl Journal {
    // None is an exact retry. The caller still owes synchronization.
    pub fn prepare(&self, append: Append) -> Result<Option<Vec<u8>>, Code> {
        if matches!(self.tree.decide(&append)?, Decision::Retry) {
            return Ok(None);
        }
        if self.commits == MAX_COMMITS {
            return Err(Code::LimitExceeded);
        }
        self.tree
            .validate(&append.entries, append.head, append.revision)?;
        let (bytes, _) = encode(Record::Commit(append), self.last)?;
        if self.bytes + bytes.len() > MAX_JOURNAL {
            return Err(Code::LimitExceeded);
        }
        Ok(Some(bytes))
    }
}

fn decode(bytes: &[u8], previous: [u8; 32]) -> Result<(Record, [u8; 32]), Code> {
    let line: Line = serde_json::from_slice(bytes).map_err(|_| Code::Corrupt)?;
    let payload = serde_json::to_vec(&line.record).map_err(|_| Code::Corrupt)?;
    let check = Sha256::new()
        .chain_update(previous)
        .chain_update(payload)
        .finalize();
    // Require the exact encoding, including field order and required nulls.
    // Serde alone may accept alternate UUID spellings or positional tuples.
    if format!("{check:x}") != line.check
        || serde_json::to_vec(&line).map_err(|_| Code::Corrupt)? != bytes
    {
        return Err(Code::Corrupt);
    }
    Ok((line.record, check.into()))
}

struct Boundary {
    count: usize,
    revision: Revision,
    head: Option<EntryId>,
}

fn bounded(records: &[String]) -> bool {
    records.len() <= MAX_ITEMS
        && records.iter().all(|text| !text.contains(['\n', '\r']))
        && records.iter().map(String::len).sum::<usize>() <= MAX_RECORD_BYTES
}

pub(super) fn load(
    reader: impl BufRead,
    namespace: &str,
    session: SessionId,
) -> Result<Journal, Code> {
    let (verified, complete) = scan(reader, namespace, session, MAX_SNAPSHOT_BYTES)?;
    // V1 cannot report a recovery boundary with a loss warning. Never
    // expose a verified prefix as a complete, writable journal.
    if !complete {
        return Err(Code::Corrupt);
    }
    Ok(verified)
}

// Internally retain the last verified byte offset, revision, and history.
// Only an unterminated final line can follow an otherwise valid prefix.
fn scan(
    mut reader: impl BufRead,
    namespace: &str,
    session: SessionId,
    snapshot_limit: usize,
) -> Result<(Journal, bool), Code> {
    let mut tree = None;
    let mut boundaries = vec![];
    let mut bytes = 0;
    let mut last = [0; 32];
    let mut line = Vec::new();
    let complete = loop {
        line.clear();
        let size = reader
            .by_ref()
            .take(MAX_LINE as u64 + 1)
            .read_until(b'\n', &mut line)
            .map_err(|_| Code::Unavailable)?;
        if size == 0 {
            break true;
        }
        if line.pop() != Some(b'\n') {
            if size > MAX_LINE {
                return Err(Code::Corrupt);
            }
            break false;
        }
        bytes += size;
        if bytes > MAX_JOURNAL || boundaries.len() > MAX_COMMITS {
            return Err(Code::LimitExceeded);
        }
        let (record, digest) = decode(&line, last)?;
        last = digest;
        match record {
            Record::Create {
                version,
                namespace: name,
                session_id,
                operation_id,
                header,
            } if tree.is_none() => {
                if version != VERSION {
                    return Err(Code::Unsupported);
                }
                if session_id != session
                    || name != namespace
                    || operation_id.0.is_nil()
                    || !bounded(std::slice::from_ref(&header))
                {
                    return Err(Code::Corrupt);
                }
                tree = Some(Tree::new(session, operation_id, header));
            }
            Record::Commit(append) => {
                let current = tree.as_mut().ok_or(Code::Corrupt)?;
                if append.operation_id.0.is_nil()
                    || !bounded(&append.entries)
                    || append.revision <= append.base_revision
                    || !matches!(current.decide(&append), Ok(Decision::New))
                {
                    return Err(Code::Corrupt);
                }
                current.push(append);
            }
            _ => return Err(Code::Corrupt),
        }
        let current = tree.as_ref().ok_or(Code::Corrupt)?;
        boundaries.push(Boundary {
            count: current.entries.len(),
            revision: current.revision,
            head: current.head,
        });
    };
    let tree = tree.ok_or(Code::Corrupt)?;
    check_boundaries(&tree, &boundaries, snapshot_limit)?;
    Ok((
        Journal {
            tree,
            last,
            bytes,
            commits: boundaries.len() - 1,
        },
        complete,
    ))
}

fn compact(record: HistoryRecord) -> Result<usize, Code> {
    serde_json::to_vec(&record)
        .map(|b| b.len() + 1)
        .map_err(|_| Code::Corrupt)
}

// Validate the full tree once. With strictly ordered immutable entries a
// later suffix cannot repair invalid ancestry or earlier tool correlations.
// Head references and both size budgets, however, must hold at every cut.
fn check_boundaries(
    tree: &Tree,
    boundaries: &[Boundary],
    snapshot_limit: usize,
) -> Result<(), Code> {
    let history = tree
        .validate(&[], tree.head, tree.revision)
        .map_err(|error| match error {
            Code::Unsupported => Code::Unsupported,
            _ => Code::Corrupt,
        })?;
    if history.header.scope != ExportScope::FullTree
        || history.header.session_id != tree.id
        || history.entries.len() != tree.entries.len()
    {
        return Err(Code::Corrupt);
    }
    let mut original = tree.header.len() + 1;
    let mut encoded = compact(HistoryRecord::Session(history.header))?;
    let mut typed = history.entries.into_iter();
    let mut known = BTreeSet::new();
    let mut last = 0;
    let mut start = 0;
    for cut in boundaries {
        for raw in &tree.entries[start..cut.count] {
            let entry = typed.next().ok_or(Code::Corrupt)?;
            if entry.sequence <= last || entry.sequence > cut.revision.0 {
                return Err(Code::Corrupt);
            }
            last = entry.sequence;
            known.insert(entry.id);
            original += raw.len() + 1;
            encoded += compact(HistoryRecord::Entry(entry))?;
        }
        if cut.head.is_some_and(|id| !known.contains(&id))
            || original.max(encoded) + selection(cut.head, cut.revision)?.len() + 1 > snapshot_limit
        {
            return Err(Code::Corrupt);
        }
        start = cut.count;
        last = cut.revision.0;
    }
    Ok(())
}
