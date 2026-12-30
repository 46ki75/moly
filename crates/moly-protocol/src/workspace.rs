//! Optional model-facing workspace contracts, not execution authority.
//! Hosts enforce input, visibility and output rules on their own resources.

use crate::ToolDefinition;
use serde_json::json;

/// Name of the whole-document reader.
pub const READ_FILE: &str = "read_file";
/// Name of the single-directory listing.
pub const LIST_DIRECTORY: &str = "list_directory";
/// Name of the line window reader.
pub const READ_LINES: &str = "read_lines";
/// Name of the literal text search.
pub const SEARCH_TEXT: &str = "search_text";

/// Inclusive UTF-8 file size limit, before JSON escaping.
pub const MAX_FILE_BYTES: u64 = 64 * 1024;
/// Maximum compact JSON bytes of `{"content": string}` for a full file.
/// A guarded reader must also fit all error outputs within its chosen bound.
pub const MAX_READ_OUTPUT_BYTES: u64 = br#"{"content":""}"#.len() as u64 + 6 * MAX_FILE_BYTES;
/// UTF-8 byte limit for a discovery path (not the legacy whole-file reader).
pub const MAX_PATH_BYTES: usize = 1024;
/// Maximum number of components in a discovery path.
pub const MAX_PATH_COMPONENTS: usize = 32;
/// Maximum directory entries examined, excluding one lookahead for truncation.
pub const MAX_SCAN_ENTRIES: usize = 512;
/// Maximum entries returned in one listing, even when more fit in the byte budget.
pub const MAX_LIST_ENTRIES: usize = 128;
/// Maximum matching line numbers across all files in a single search.
pub const MAX_SEARCH_HITS: usize = 64;
/// Compact JSON output budget for listings, line windows and search.
pub const MAX_OBSERVATION_BYTES: usize = 16 * 1024;
/// Bytes reserved for the line window envelope, including both line numbers.
pub const WINDOW_ENVELOPE_BYTES: usize = 96;
/// Maximum number of complete lines per read window.
pub const MAX_LINES: usize = 200;
/// Maximum number of distinct input files in one search.
pub const MAX_FILES: usize = 16;
/// Maximum UTF-8 byte length of one literal search query.
pub const MAX_QUERY_BYTES: usize = 256;

/// Whether one name passes the discovery and selected-file visibility filter
/// on this host. This does not authorize a path or check filesystem metadata.
pub fn visible_component(name: &str) -> bool {
    if name.is_empty()
        || name.starts_with('.')
        || name.contains(['/', '\\', ':'])
        || name.chars().any(char::is_control)
    {
        return false;
    }
    #[cfg(windows)]
    if name.ends_with(['.', ' ']) || name.contains('~') {
        return false;
    }
    let lower = name.to_ascii_lowercase();
    !matches!(
        lower.as_str(),
        "target" | "node_modules" | "credentials" | "credentials.json" | "id_rsa" | "id_ed25519"
    ) && ![".pem", ".key", ".p12", ".pfx"]
        .iter()
        .any(|ext| lower.ends_with(ext))
}

/// Parse the single nonempty, NUL-free path of `read_file` or `list_directory`.
/// This does not authorize a path, check visibility, or access a workspace.
pub fn path_argument(arguments: &serde_json::Value) -> Option<&str> {
    let arguments = arguments.as_object()?;
    arguments
        .get("path")?
        .as_str()
        .filter(|path| arguments.len() == 1 && !path.is_empty() && !path.contains('\0'))
}

/// Describe a read-only UTF-8 workspace file lookup.
///
/// The argument object contains exactly `path: string`; files are limited to
/// 64 KiB. Resolve relative paths within the selected workspace. Return
/// `{"content": string}` or a sanitized `{"error": {"code": string, "message": string}}`.
/// Adapt the description to reflect narrower visibility or path rules.
pub fn read_file() -> ToolDefinition {
    ToolDefinition {
        name: READ_FILE.into(),
        description:
            "Read a UTF-8 file within the workspace (maximum 64 KiB). No command execution.".into(),
        input_schema: json!({
            "type": "object",
            "properties": {"path": {"type": "string"}},
            "required": ["path"],
            "additionalProperties": false,
        }),
    }
}

/// Name of the exact replacement tool.
pub const EDIT_FILE: &str = "edit_file";
/// Maximum simultaneous replacements in one `edit_file` call.
pub const MAX_EDITS: usize = 16;

/// Describe a guarded mutation of one selected existing UTF-8 document.
/// Resolve all targets in the same current text and reject the whole batch
/// on conflict. This definition grants no access and registers no Executor.
pub fn edit_file() -> ToolDefinition {
    ToolDefinition {
        name: EDIT_FILE.into(),
        description: "Edit one selected UTF-8 file (64 KiB max). Each oldText must match exactly once in the original text. Replacements are simultaneous and must not overlap. Reread on conflict.".into(),
        input_schema: json!({
            "type":"object", "additionalProperties":false, "required":["path","edits"],
            "properties":{
                "path":{"type":"string","minLength":1},
                "edits":{"type":"array","minItems":1,"maxItems":MAX_EDITS,"items":{
                    "type":"object","additionalProperties":false,"required":["oldText","newText"],
                    "properties":{"oldText":{"type":"string","minLength":1},"newText":{"type":"string"}}
                }}
            }
        }),
    }
}

/// Describe a single-level listing: sorted `entries` (path and kind) plus
/// `truncated`. An incomplete listing cannot establish absence.
pub fn list_directory() -> ToolDefinition {
    ToolDefinition {
        name: LIST_DIRECTORY.into(),
        description: "List files and directories one level down. Use . for the workspace root or a returned relative path. Hidden paths, links, selected sensitive names and build directories are excluded. A truncated listing is incomplete.".into(),
        input_schema: json!({
            "type":"object", "properties":{"path":{"type":"string"}},
            "required":["path"], "additionalProperties":false
        }),
    }
}

/// Describe a 1-based window of complete lines with original terminators.
/// Return `content`, `start_line` and the next unread line (`next_line`, or null).
pub fn read_lines() -> ToolDefinition {
    ToolDefinition {
        name: READ_LINES.into(),
        description: "Read complete lines of one UTF-8 workspace file (64 KiB max). Line numbers start at 1. Follow next_line until null; a window may be shorter than requested.".into(),
        input_schema: json!({
            "type":"object", "additionalProperties":false, "required":["path","start_line","count"],
            "properties":{
                "path":{"type":"string","minLength":1},
                "start_line":{"type":"integer","minimum":1},
                "count":{"type":"integer","minimum":1,"maximum":MAX_LINES}
            }
        }),
    }
}

/// Describe literal search over selected files. Return `matches` (path and
/// 1-based line numbers) in request order and a `truncated` flag.
pub fn search_text() -> ToolDefinition {
    ToolDefinition {
        name: SEARCH_TEXT.into(),
        description: "Find a case-sensitive literal (one line, max 256 UTF-8 bytes) in the given UTF-8 files (64 KiB each). Returns matching line numbers per file for read_lines. A truncated result is incomplete.".into(),
        input_schema: json!({
            "type":"object", "additionalProperties":false, "required":["paths","query"],
            "properties":{
                "paths":{"type":"array","minItems":1,"maxItems":MAX_FILES,"uniqueItems":true,"items":{"type":"string","minLength":1}},
                "query":{"type":"string","minLength":1,"maxLength":MAX_QUERY_BYTES}
            }
        }),
    }
}
