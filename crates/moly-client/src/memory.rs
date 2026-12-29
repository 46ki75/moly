//! Client-owned Executor for one in-memory document. No paths are resolved on disk.
use crate::{GuardedTool, Preparation};
use moly_protocol::{ToolEffect, ToolRegistration, workspace};
use serde::Deserialize;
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
                        Ok(match replacement(&before, &request.arguments) {
                            Ok(after) => Preparation::Ready(Edit {
                                writer,
                                before,
                                after,
                            }),
                            Err(output) => Preparation::Rejected(output),
                        })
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

fn failure(code: &str, message: &str) -> Value {
    json!({"error":{"code":code,"message":message}})
}

fn unavailable() -> Value {
    failure("tool_file_not_found", "Requested file was not found")
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct Change<'a> {
    old_text: &'a str,
    new_text: &'a str,
}

fn replacement(before: &MemorySnapshot, args: &Value) -> Result<String, Value> {
    let invalid = || failure("invalid_params", "Expected path and 1 to 16 exact edits");
    let fields = args
        .as_object()
        .filter(|f| f.len() == 2)
        .ok_or_else(invalid)?;
    let path = fields
        .get("path")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty() && !s.contains('\0'))
        .ok_or_else(invalid)?;
    let items = fields
        .get("edits")
        .and_then(Value::as_array)
        .filter(|v| (1..=workspace::MAX_EDITS).contains(&v.len()))
        .ok_or_else(invalid)?;
    if path != before.path {
        return Err(unavailable());
    }
    let mut spans = Vec::with_capacity(items.len());
    for item in items {
        // Serde also accepts positional sequences for structs.
        if !item.is_object() {
            return Err(invalid());
        }
        let Change { old_text, new_text } = Change::deserialize(item).map_err(|_| invalid())?;
        if old_text.is_empty() {
            return Err(invalid());
        }
        let Some(start) = before.content.find(old_text) else {
            return Err(failure(
                "missing_match",
                "Match not found; reread before editing",
            ));
        };
        // A second occurrence can overlap the first (e.g. aa in aaa).
        if before.content.rfind(old_text) != Some(start) {
            return Err(failure(
                "ambiguous_match",
                "Match is not unique; include more context",
            ));
        }
        spans.push((start..start + old_text.len(), new_text));
    }
    spans.sort_unstable_by_key(|(span, _)| span.start);
    let mut cursor = 0;
    let mut after = String::new();
    let oversized = || failure("tool_result_too_large", "Edited file would exceed 64 KiB");
    for (span, text) in spans {
        if span.start < cursor {
            return Err(failure(
                "overlapping_matches",
                "Use distinct nonoverlapping matches",
            ));
        }
        if (after.len() + span.start - cursor + text.len()) as u64 > workspace::MAX_FILE_BYTES {
            return Err(oversized());
        }
        after.push_str(&before.content[cursor..span.start]);
        after.push_str(text);
        cursor = span.end;
    }
    if (after.len() + before.content.len() - cursor) as u64 > workspace::MAX_FILE_BYTES {
        return Err(oversized());
    }
    after.push_str(&before.content[cursor..]);
    if after == before.content {
        return Err(failure(
            "no_change",
            "Replacements leave the document unchanged",
        ));
    }
    Ok(after)
}
