//! Pure validation and simultaneous replacement shared by Client-owned editors.
use moly_protocol::workspace;
use serde::Deserialize;
use serde_json::{Value, json};

pub(crate) fn failure(code: &str, message: &str) -> Value {
    json!({"error":{"code":code,"message":message}})
}

pub(crate) fn unavailable() -> Value {
    failure("tool_file_not_found", "Requested file was not found")
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct Change<'a> {
    old_text: &'a str,
    new_text: &'a str,
}

pub(crate) fn replacement(selected: &str, content: &str, args: &Value) -> Result<String, Value> {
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
    if path != selected {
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
        let Some(start) = content.find(old_text) else {
            return Err(failure(
                "missing_match",
                "Match not found; reread before editing",
            ));
        };
        // A second occurrence can overlap the first (e.g. aa in aaa).
        if content.rfind(old_text) != Some(start) {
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
        after.push_str(&content[cursor..span.start]);
        after.push_str(text);
        cursor = span.end;
    }
    if (after.len() + content.len() - cursor) as u64 > workspace::MAX_FILE_BYTES {
        return Err(oversized());
    }
    after.push_str(&content[cursor..]);
    if after == content {
        return Err(failure(
            "no_change",
            "Replacements leave the document unchanged",
        ));
    }
    Ok(after)
}
