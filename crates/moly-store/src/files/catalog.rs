//! Read-only catalog for a single existing private namespace.
use super::*;
use journal::Inspection;
use moly_protocol::{
    history::HistoryRecord,
    store::{
        MAX_ITEMS,
        discovery::{Integrity, Item, Scope, View},
    },
};

type InspectFile = fn(BufReader<File>, &str, SessionId, HistoryVersion) -> Result<Inspection, Code>;

pub(super) struct Catalog {
    dir: File,
    namespace: String,
    pub(super) history: HistoryVersion,
    pub(super) directory_limit: usize,
    pub(super) page_bytes: u64,
    pub(super) inspect_file: InspectFile,
}

pub(super) struct Checked {
    pub(super) view: View,
    pub(super) availability: Availability,
    pub(super) header: String,
    pub(super) entries: Vec<String>,
}

pub(super) struct Page {
    pub(super) rows: Vec<Item>,
    // At least one candidate could not safely be matched. No IDs for those rows.
    pub(super) unverified_scope: bool,
    // Store-private scan position, potentially outside the requested scope.
    pub(super) next_after: Option<SessionId>,
}

// Classify at the source. E.g. a missing sidecar concerns one ID, but a
// failed open or read can indicate process-wide resource exhaustion.
enum Fault {
    Item(Code),
    Page(Code),
}

impl Fault {
    fn access(code: Code) -> Self {
        match code {
            Code::Denied => Self::Item(code),
            _ => Self::Page(code),
        }
    }
}

impl Catalog {
    // As in Files::bind, the caller supplies a validated MSSP namespace component.
    pub(super) fn open(
        root: &Path,
        namespace: &str,
        history: HistoryVersion,
    ) -> Result<Self, Code> {
        let dir = open_namespace(&open_root(root)?, namespace)?.ok_or(Code::NotFound)?;
        Ok(Self {
            dir,
            namespace: namespace.to_owned(),
            history,
            directory_limit: DIRECTORY_LIMIT,
            page_bytes: PAGE_BYTES as u64,
            inspect_file: journal::inspect,
        })
    }

    // Caller holds the namespace transaction. No claim, sync, creation or append state.
    fn read(&self, id: SessionId, remaining: &mut u64) -> Result<Checked, Fault> {
        let file = open(&self.dir, &format!("{id}.jsonl"), false)
            .map_err(Fault::access)?
            .ok_or(Fault::Page(Code::NotFound))?;
        let lock = open(&self.dir, &format!("{id}.lock"), false)
            .map_err(Fault::access)?
            .ok_or(Fault::Item(Code::Unavailable))?;
        // Charge the whole file, not just verified lines. A rejected journal
        // can cost as much to scan as a valid one.
        let bytes = metadata(&file, false).map_err(Fault::access)?.len();
        *remaining = remaining.saturating_sub(bytes);
        let inspection =
            (self.inspect_file)(BufReader::new(file), &self.namespace, id, self.history).map_err(
                |code| match code {
                    Code::Corrupt | Code::Unsupported | Code::LimitExceeded => Fault::Item(code),
                    _ => Fault::Page(code),
                },
            )?;
        let (data, integrity) = match inspection {
            Inspection::Intact(data) => (data, Integrity::Intact),
            Inspection::LaterWritesMayBeLost(data) => {
                let verified_bytes = data.verified_bytes as u64;
                (data, Integrity::LaterWritesMayBeLost { verified_bytes })
            }
        };
        Ok(Checked {
            view: View {
                session_id: id,
                revision: data.revision,
                head: data.head,
                count: data.entries.len() as u32,
                integrity,
            },
            // Same nonblocking shared probe as a writer. Drop this read-only
            // descriptor (and any probe lock) before releasing the transaction.
            availability: probe(&lock),
            header: data.header,
            entries: data.entries,
        })
    }

    pub(super) fn inspect(&self, id: SessionId) -> Result<Checked, Code> {
        let _gate = transaction(&self.dir)?;
        let mut remaining = self.page_bytes;
        self.read(id, &mut remaining).map_err(|error| match error {
            Fault::Item(code) | Fault::Page(code) => code,
        })
    }

    pub(super) fn page(
        &self,
        scope: &Scope,
        after: Option<SessionId>,
        limit: u32,
    ) -> Result<Page, Code> {
        if !(1..=MAX_ITEMS).contains(&(limit as usize))
            || after.is_some_and(|id| id.0.is_nil())
            || matches!(scope, Scope::Workspace {workspace} if workspace.is_empty())
        {
            return Err(Code::InvalidParams);
        }
        let _gate = transaction(&self.dir)?;
        let ids = candidates(&self.dir, self.directory_limit, after, limit)?;
        let found = ids.len();
        let mut page = Page {
            rows: vec![],
            unverified_scope: false,
            next_after: None,
        };
        let mut remaining = self.page_bytes;
        for (index, id) in ids
            .into_iter()
            .take(limit as usize)
            .map(SessionId)
            .enumerate()
        {
            match self.read(id, &mut remaining) {
                Ok(checked) => page.push_verified(scope, checked)?,
                Err(Fault::Item(code)) => match scope {
                    Scope::All => page.rows.push(Item::Problem {
                        session_id: id,
                        code,
                    }),
                    Scope::Workspace { .. } => page.unverified_scope = true,
                },
                // A name disappearing under the transaction lock invalidates
                // enumeration. Do not report a missing namespace.
                Err(Fault::Page(Code::NotFound)) => return Err(Code::Unavailable),
                Err(Fault::Page(code)) => return Err(code),
            }
            page.next_after = (index + 1 < found).then_some(id);
            if remaining == 0 {
                break;
            }
        }
        Ok(page)
    }
}

impl Page {
    fn push_verified(&mut self, scope: &Scope, checked: Checked) -> Result<(), Code> {
        if let Scope::Workspace {
            workspace: expected,
        } = scope
        {
            // Both validated history versions share the same session header.
            // Only compare the decoded hint; never resolve it as a path.
            let Ok(HistoryRecord::Session(header)) = serde_json::from_str(&checked.header) else {
                return Err(Code::Corrupt);
            };
            if header.workspace.as_deref() != Some(expected.as_str()) {
                return Ok(());
            }
        }
        self.rows.push(Item::Verified {
            view: checked.view,
            availability: checked.availability,
        });
        Ok(())
    }
}
