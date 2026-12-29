//! Optional model-facing workspace contracts, not execution authority.
//! Hosts enforce input, visibility and output rules on their own resources.

use crate::ToolDefinition;
use serde_json::json;

/// Describe a read-only UTF-8 workspace file lookup.
///
/// The argument object contains exactly `path: string`; files are limited to
/// 64 KiB. Resolve relative paths within the selected workspace. Return
/// `{"content": string}` or a sanitized `{"error": {"code": string, "message": string}}`.
/// Adapt the description to reflect narrower visibility or path rules.
pub fn read_file() -> ToolDefinition {
    ToolDefinition {
        name: "read_file".into(),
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
