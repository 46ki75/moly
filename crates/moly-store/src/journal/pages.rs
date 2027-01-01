//! Reuse validation of an intact journal, never its contents or append state.
use super::*;
use crate::tree::EntryPage;
use moly_protocol::store::Reply;

// End blocks only at line boundaries. At most ceil(MAX_JOURNAL / BLOCK)
// stamps; at most BLOCK - 1 bytes plus one complete line per block.
const BLOCK: usize = 32 * 1024;

struct Stamp {
    bytes: u32,
    through: u32,
    digest: [u8; 32],
}

#[derive(Default)]
struct Builder {
    bytes: usize,
    hash: Sha256,
    stamps: Vec<Stamp>,
}

impl Builder {
    fn add(&mut self, line: &[u8], count: usize) {
        self.hash.update(line); // includes the check field and LF
        self.bytes += line.len();
        if self.bytes >= BLOCK {
            self.flush(count);
        }
    }

    fn flush(&mut self, count: usize) {
        if self.bytes != 0 {
            self.stamps.push(Stamp {
                bytes: self.bytes as u32,
                through: count as u32,
                digest: self.hash.finalize_reset().into(),
            });
            self.bytes = 0;
        }
    }
}

pub(crate) struct Index {
    id: SessionId,
    revision: Revision,
    head: Option<EntryId>,
    bytes: u64,
    blocks: Box<[Stamp]>,
}

impl Index {
    pub(crate) fn build(
        reader: impl BufRead,
        namespace: &str,
        id: SessionId,
        history: HistoryVersion,
    ) -> Result<(Tree, Self), Code> {
        let mut builder = Builder::default();
        let verified = scan_with(
            reader,
            namespace,
            id,
            history,
            MAX_SNAPSHOT_BYTES,
            |line, count| builder.add(line, count),
        )?;
        if !matches!(verified.ending, Ending::Complete { .. }) {
            return Err(Code::Corrupt);
        }
        let tree = verified.tree;
        builder.flush(tree.entries.len());
        let index = Self {
            id,
            revision: tree.revision,
            head: tree.head,
            bytes: verified.bytes as u64,
            blocks: builder.stamps.into_boxed_slice(),
        };
        Ok((tree, index))
    }

    pub(crate) fn matches(&self, id: SessionId, revision: Revision, bytes: u64) -> bool {
        self.id == id && self.revision == revision && self.bytes == bytes
    }

    // A mismatch requires a fresh scan, not a corruption verdict. Even a
    // full page or invalid offset must not mask later changes or I/O errors.
    pub(crate) fn read(
        &self,
        mut reader: impl Read,
        offset: u32,
        limit: u32,
    ) -> Result<Option<Reply>, Code> {
        let mut page = EntryPage::new(offset, limit);
        let mut raw = Vec::new();
        let mut count = 0;
        for block in &self.blocks {
            raw.resize(block.bytes as usize, 0);
            reader.read_exact(&mut raw).map_err(|_| Code::Unavailable)?;
            if <[u8; 32]>::from(Sha256::digest(&raw)) != block.digest {
                return Ok(None);
            }
            if block.through > count && block.through > offset && !page.full() {
                collect(&mut page, count, &raw)?;
            }
            count = block.through;
        }
        let (entries, next_offset) = page.finish(count)?;
        Ok(Some(Reply::Page {
            session_id: self.id,
            revision: self.revision,
            head: self.head,
            count,
            offset,
            entries,
            next_offset,
        }))
    }
}

// Only called on a block that matched, including its exact line boundaries.
fn collect(page: &mut EntryPage, mut start: u32, raw: &[u8]) -> Result<(), Code> {
    for line in raw.split_inclusive(|&b| b == b'\n') {
        if let Record::Commit(change) = parse(line)?.record {
            page.extend(start, &change.entries);
            if page.full() {
                break;
            }
            start += change.entries.len() as u32;
        }
    }
    Ok(())
}
