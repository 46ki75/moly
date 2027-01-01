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

pub(super) struct Catalog {
    dir: File,
    namespace: String,
    pub(super) history: HistoryVersion,
    pub(super) directory_limit: usize,
    pub(super) page_bytes: u64,
    #[cfg(test)]
    pub(super) before_read: BeforeRead,
}

struct Captured {
    journal: Metadata,
    availability: Availability,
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
            #[cfg(test)]
            before_read: Box::new(|_| Ok(())),
        })
    }

    // Caller holds the namespace transaction. No claim, sync, creation or append state.
    fn capture(&self, id: SessionId) -> Result<Captured, Fault> {
        let file = open(&self.dir, &format!("{id}.jsonl"), false)
            .map_err(Fault::access)?
            .ok_or(Fault::Page(Code::NotFound))?;
        let lock = open(&self.dir, &format!("{id}.lock"), false)
            .map_err(Fault::access)?
            .ok_or(Fault::Item(Code::Unavailable))?;
        Ok(Captured {
            journal: metadata(&file, false).map_err(Fault::access)?,
            // Drop the probe with the sidecar before leaving the transaction.
            availability: probe(&lock),
        })
    }

    fn read(&self, id: SessionId, captured: Captured) -> Result<Checked, Fault> {
        // Reopen one journal at a time, not one descriptor per candidate.
        // Cooperative appends preserve the captured bytes. A disappeared
        // or displaced journal invalidates the observation.
        let file = open(&self.dir, &format!("{id}.jsonl"), false)
            .map_err(Fault::Page)?
            .ok_or(Fault::Page(Code::Unavailable))?;
        let current = metadata(&file, false).map_err(Fault::Page)?;
        let saved = captured.journal;
        if (current.dev(), current.ino()) != (saved.dev(), saved.ino()) {
            return Err(Fault::Page(Code::Unavailable));
        }
        #[cfg(test)]
        (self.before_read)(id).map_err(Fault::Page)?;
        let inspection = journal::inspect(
            prefix(&file, saved.len()),
            &self.namespace,
            id,
            self.history,
        )
        .map_err(|code| match code {
            Code::Corrupt | Code::Unsupported | Code::LimitExceeded => Fault::Item(code),
            _ => Fault::Page(code),
        })?;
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
            availability: captured.availability,
            header: data.header,
            entries: data.entries,
        })
    }

    pub(super) fn inspect(&self, id: SessionId) -> Result<Checked, Code> {
        let captured = {
            let _gate = transaction(&self.dir)?;
            self.capture(id)
        };
        captured
            .and_then(|pin| self.read(id, pin))
            .map_err(|error| match error {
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
        let gate = transaction(&self.dir)?;
        let ids = candidates(&self.dir, self.directory_limit, after, limit)?;
        let found = ids.len();
        let mut page = Page {
            rows: vec![],
            unverified_scope: false,
            next_after: None,
        };
        let mut remaining = self.page_bytes;
        let mut captured = Vec::new();
        for id in ids.into_iter().take(limit as usize).map(SessionId) {
            let row = self.capture(id);
            match &row {
                // Charge even rejected and filtered journals at their full
                // captured length, not just the verified prefix.
                Ok(pin) => remaining = remaining.saturating_sub(pin.journal.len()),
                Err(Fault::Item(_)) => (),
                // A name disappearing under the transaction lock invalidates
                // enumeration. Do not report a missing namespace.
                Err(Fault::Page(Code::NotFound)) => return Err(Code::Unavailable),
                Err(Fault::Page(code)) => return Err(*code),
            }
            captured.push((id, row));
            page.next_after = (captured.len() < found).then_some(id);
            if remaining == 0 {
                break;
            }
        }
        drop(gate);
        for (id, row) in captured {
            match row.and_then(|pin| self.read(id, pin)) {
                Ok(checked) => page.push_verified(scope, checked)?,
                Err(Fault::Item(code)) => match scope {
                    Scope::All => page.rows.push(Item::Problem {
                        session_id: id,
                        code,
                    }),
                    Scope::Workspace { .. } => page.unverified_scope = true,
                },
                Err(Fault::Page(code)) => return Err(code),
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
