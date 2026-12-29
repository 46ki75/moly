//! A preview over synthetic snapshots, not an approval or filesystem protocol.

use super::*;
use serde::{Deserialize, Serialize};

const TOOL: &str = "preview_replacement";
const TARGET: &str = "notes.txt";
const ORIGINAL: &str = "ééé 🌱\n";
const CHANGED: &str = "éèé 🌱\n";
// Bound the serialized tool output, not the enclosing Provider request.
const MAX_OUTPUT: usize = 256;

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Snapshot {
    path: String,
    version: u64,
    content: String,
}

impl Snapshot {
    fn matches(&self, version: u64, content: &str) -> bool {
        self.path == TARGET && self.version == version && self.content == content
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Replacement {
    base: Snapshot,
    old: String,
    new: String,
}

fn failure(code: &str, message: &str) -> Value {
    json!({"error": {"code": code, "message": message}})
}

fn preview(version: u64, bytes: &[u8], arguments: Value) -> Value {
    // Serde also accepts positional struct sequences, unlike this JSON schema.
    if !arguments["base"].is_object() {
        return failure("invalid_params", "Expected a base snapshot object");
    }
    let Ok(Replacement { base, old, new }) = serde_json::from_value(arguments) else {
        return failure("invalid_params", "Expected a base snapshot and replacement");
    };
    let Ok(content) = str::from_utf8(bytes) else {
        return failure("tool_invalid_utf8", "Snapshot is not UTF-8");
    };
    if !base.matches(version, content) {
        return failure("stale_snapshot", "Target, version or contents differ");
    }
    if old.is_empty() {
        return failure("invalid_params", "Match text must not be empty");
    }
    let Some(first) = content.find(&old) else {
        return failure("missing_match", "Match text not found");
    };
    // Unlike match_indices, searching from both ends catches overlapping matches.
    if content.rfind(&old) != Some(first) {
        return failure("ambiguous_match", "Match text is not unique");
    }
    let output = json!({
        "status": "proposal_only", "approved": false, "applied": false,
        "base": base, "after": content.replacen(&old, &new, 1),
    });
    if output.to_string().len() > MAX_OUTPUT {
        return failure("tool_result_too_large", "Preview exceeds output limit");
    }
    output
}

fn request(old: &str, new: &str) -> Value {
    json!({
        "base": {"path": TARGET, "version": 1, "content": ORIGINAL},
        "old": old, "new": new,
    })
}

#[test]
fn preview_requires_exact_inputs_and_valid_utf8() {
    let args = request("🌱", "🌳");
    let invalid = preview(1, b"\xff", args.clone());
    assert_eq!(invalid["error"]["code"], "tool_invalid_utf8");
    let mut alias = args.clone();
    alias["base"]["path"] = json!("./notes.txt");
    let mut positional = args.clone();
    positional["base"] = json!([TARGET, 1, ORIGINAL]);
    let mut extra = args;
    extra["apply"] = json!(true);
    for (args, code) in [
        (alias, "stale_snapshot"),
        (extra, "invalid_params"),
        (positional, "invalid_params"),
        (request("", "x"), "invalid_params"),
        (request("é", "x"), "ambiguous_match"),
    ] {
        let result = preview(1, ORIGINAL.as_bytes(), args);
        assert_eq!(result["error"]["code"], code);
    }
}

#[test]
fn preview_bounds_serialized_output_including_escapes() {
    let replace = |new: &str| preview(1, ORIGINAL.as_bytes(), request("🌱", new));
    let mut new = "\\\"\n".to_owned();
    new.push_str(&"x".repeat(MAX_OUTPUT - replace(&new).to_string().len()));
    let exact = replace(&new);
    assert_eq!(exact.to_string().len(), MAX_OUTPUT);
    assert!(exact["after"] == format!("ééé {new}\n"));
    new.push('x');
    let over = replace(&new);
    assert_eq!(over["error"]["code"], "tool_result_too_large");
    assert!(over.to_string().len() <= MAX_OUTPUT);
}

#[tokio::test]
async fn hosted_proposal_is_correlated_read_only_and_bound_to_its_base() -> TestResult {
    bounded(async {
        let mut fixture = Fixture::new().await?;
        let path = fixture.directory.path().join(TARGET);
        tokio::fs::write(&path, ORIGINAL).await?;
        let bytes = tokio::fs::read(&path).await?;
        let definition = ToolDefinition {
            name: TOOL.into(),
            description: "Preview one exact replacement, without approval or execution".into(),
            input_schema: json!({
                "type":"object", "additionalProperties":false, "required":["base","old","new"],
                "properties":{
                    "base":{"type":"object", "additionalProperties":false,
                        "required":["path","version","content"], "properties":{
                            "path":{"const":TARGET}, "version":{"type":"integer"}, "content":{"type":"string"}
                        }},
                    "old":{"type":"string","minLength":1}, "new":{"type":"string"}
                }
            }),
        };
        let tool = Tool::new(definition, move |args| {
            std::future::ready(Ok(preview(1, &bytes, args)))
        });
        let (client, mut events) = fixture.client().await?;
        fixture.configure(&client).await?;
        let session = client.create_session().await?;
        client.subscribe(session, 0).await?;
        client.register_tools(session, vec![tool]).await?;
        let run = client.start_run(session, "Preview only".into()).await?;
        let mut stale = request("🌱", "🌳");
        stale["base"]["version"] = json!(0);
        let mut changed = request("🌱", "🌳");
        changed["base"]["content"] = json!(CHANGED);
        let calls = [
            ("version", TOOL, stale),
            ("contents", TOOL, changed),
            ("missing", TOOL, request("🌿", "🌳")),
            ("overlap", TOOL, request("éé", "x")),
            ("large", TOOL, request("🌱", &"\\".repeat(MAX_OUTPUT / 2))),
            ("preview", TOOL, request("🌱", "🌳")),
        ];
        fixture.next_request().await?.respond(tool_batch_response(&calls)).await?;
        let next = fixture.next_request().await?;
        let messages = next.body["messages"].as_array().ok_or("missing messages")?;
        assert_eq!(messages.len(), 2 + calls.len());
        let stale_error = failure("stale_snapshot", "Target, version or contents differ");
        assert_tool_output(&messages[2], "version", stale_error.clone())?;
        assert_tool_output(&messages[3], "contents", stale_error)?;
        assert_tool_output(&messages[4], "missing", failure("missing_match", "Match text not found"))?;
        assert_tool_output(&messages[5], "overlap", failure("ambiguous_match", "Match text is not unique"))?;
        assert_tool_output(&messages[6], "large", failure("tool_result_too_large", "Preview exceeds output limit"))?;
        let result = &messages[7];
        assert_eq!(result["role"], "tool");
        assert_eq!(result["tool_call_id"], "preview");
        let proposal: Value = serde_json::from_str(result["content"].as_str().ok_or("missing preview")?)?;
        assert!(proposal == json!({
            "status":"proposal_only", "approved":false, "applied":false,
            "base":{"path":TARGET, "version":1, "content":ORIGINAL}, "after":"ééé 🌳\n"
        }));

        // Only the synthetic snapshot advances. Even restoring the bytes leaves a new version.
        let base: Snapshot = serde_json::from_value(proposal["base"].clone())?;
        assert!(base.matches(1, ORIGINAL));
        assert!(!base.matches(2, CHANGED));
        assert!(!base.matches(3, ORIGINAL));
        next.respond(final_response("Preview received")).await?;
        let committed = until_terminal(&mut events, run).await?;
        assert_tool_leases(&committed, calls.len());
        assert!(matches!(committed.last().ok_or("missing terminal")?.kind, EventKind::RunCompleted { .. }));
        assert!(tokio::fs::read(path).await? == ORIGINAL.as_bytes());
        client.close();
        fixture.stop().await
    })
    .await
}
