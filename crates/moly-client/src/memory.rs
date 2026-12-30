//! Client-owned Executor for one in-memory document. No paths are resolved on disk.
use crate::edit::{failure, replacement, unavailable};
use crate::{GuardedTool, Preparation};
use moly_protocol::{ToolEffect, ToolRegistration, workspace};
use serde_json::{Value, json};
use std::sync::Arc;
use tokio::sync::Mutex;

/// A problem selecting the initial document for [`MemoryWorkspace`].
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum WorkspaceError {
    /// The logical path must be 1–1,024 UTF-8 bytes without NUL.
    #[error("Expected a document path of 1 to 1024 UTF-8 bytes without NUL")]
    InvalidPath,
    /// The UTF-8 content exceeds the whole-file read limit.
    #[error("Document exceeds 64 KiB")]
    TooLarge,
}

/// An isolated copy, not authority to modify the workspace.
#[derive(Clone, PartialEq, Eq)]
pub struct MemorySnapshot {
    /// Exact Client-selected identifier, never interpreted as a filesystem path.
    pub path: String,
    /// Starts at one, advances on every committed change, never wraps.
    pub version: u64,
    /// Full UTF-8 text with original line endings. Treat as sensitive.
    pub content: String,
}

/// An opt-in Client Executor over one existing UTF-8 document, not a filesystem.
/// Clones and all registrations from this instance share the same document.
#[derive(Clone)]
pub struct MemoryWorkspace(Arc<Mutex<MemorySnapshot>>);

impl MemoryWorkspace {
    /// Select one document by exact name (1–1,024 UTF-8 bytes without NUL) and supply its
    /// initial text (at most 64 KiB). No path normalization or I/O occurs.
    pub fn new(
        path: impl Into<String>,
        content: impl Into<String>,
    ) -> Result<Self, WorkspaceError> {
        let path = path.into();
        if !(1..=workspace::MAX_PATH_BYTES).contains(&path.len()) || path.contains('\0') {
            return Err(WorkspaceError::InvalidPath);
        }
        let content = content.into();
        if content.len() as u64 > workspace::MAX_FILE_BYTES {
            return Err(WorkspaceError::TooLarge);
        }
        Ok(Self(Arc::new(Mutex::new(MemorySnapshot {
            path,
            content,
            version: 1,
        }))))
    }

    /// Inspect the current state independently of the model or any run outcome.
    pub async fn snapshot(&self) -> MemorySnapshot {
        self.0.lock().await.clone()
    }

    /// Expose only documents whose contents the model is authorized to learn.
    /// Approval gates execution, not confidentiality: even a deny-all hook
    /// cannot hide pre-review match diagnostics (absent, unique or repeated).
    ///
    /// Register both tools together on a Server with no bundled tools, using
    /// [`crate::Client::register_guarded_tools`] or its approval variant.
    /// Reads return full text. Edit review sees the exact path, version,
    /// before and after text; denial never applies an edit. Cancellation or
    /// losing a reply is not rollback: inspect state before any further change.
    pub fn tools(&self) -> Vec<GuardedTool> {
        let mut read = workspace::read_file();
        let mut edit = workspace::edit_file();
        for definition in [&mut read, &mut edit] {
            definition
                .description
                .push_str(" Only the selected in-memory buffer is available. No disk access.");
        }
        let reader = self.clone();
        let writer = self.clone();
        vec![
            GuardedTool::new(
                ToolRegistration {
                    definition: read,
                    effect: ToolEffect::ReadOnly,
                    max_output_bytes: workspace::MAX_READ_OUTPUT_BYTES,
                },
                move |args| {
                    let reader = reader.clone();
                    async move {
                        let document = reader.0.lock().await;
                        Ok(match workspace::path_argument(&args) {
                            Some(path) if path == document.path => {
                                json!({"content":document.content})
                            }
                            Some(_) => unavailable(),
                            None => failure("invalid_params", "Expected one nonempty path"),
                        })
                    }
                },
            ),
            GuardedTool::try_prepared(
                ToolRegistration {
                    definition: edit,
                    effect: ToolEffect::Mutation,
                    max_output_bytes: 256,
                },
                move |request| {
                    let writer = writer.clone();
                    async move {
                        let before = writer.snapshot().await;
                        Ok(
                            match replacement(&before.path, &before.content, &request.arguments) {
                                Ok(after) => Preparation::Ready(Edit {
                                    writer,
                                    before,
                                    after,
                                }),
                                Err(output) => Preparation::Rejected(output),
                            },
                        )
                    }
                },
                Edit::preview,
                |edit, _lease| async move { Ok(edit.commit().await) },
            ),
        ]
    }
}

struct Edit {
    writer: MemoryWorkspace,
    before: MemorySnapshot,
    after: String,
}

impl Edit {
    fn preview(&self) -> Value {
        json!({"path":self.before.path,"version":self.before.version,
            "before":self.before.content,"after":self.after})
    }

    async fn commit(self) -> Value {
        // Compare and publish under the same lock. Even restoring identical
        // bytes invalidates the old approval because the version advanced.
        let mut current = self.writer.0.lock().await;
        if *current != self.before {
            return failure("stale_snapshot", "Document changed; reread before editing");
        }
        let Some(version) = current.version.checked_add(1) else {
            return failure("version_exhausted", "Document version limit reached");
        };
        current.content = self.after;
        current.version = version;
        json!({"applied":true,"version":version})
    }
}
