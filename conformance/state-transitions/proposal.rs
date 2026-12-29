//! A preview over synthetic snapshots, not an approval or filesystem protocol.

use super::*;
use serde::Deserialize;

#[path = "approval.rs"]
mod approval;
#[path = "verification.rs"]
mod verification;

const TOOL: &str = "preview_replacement";
const TARGET: &str = "notes.txt";
const ORIGINAL: &str = "ééé 🌱\n";
const CHANGED: &str = "added\r\nééé 🌱\nend";
const MAX_EDITS: usize = 16;
// Bound the serialized tool output, not the enclosing Provider request.
const MAX_OUTPUT: usize = 256;

// Only the Executor selects a file and supplies its immutable version and bytes.
#[derive(Clone, Copy, PartialEq, Eq)]
struct Snapshot<'a> {
    path: &'a str,
    version: u64,
    bytes: &'a [u8],
}

struct Prepared<'a> {
    snapshot: Snapshot<'a>,
    output: Value,
}

impl Prepared<'_> {
    fn checked_preview(self, current: Snapshot<'_>) -> Value {
        if self.snapshot != current {
            return failure("stale_snapshot", "Target, version or contents differ");
        }
        self.output
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Batch {
    edits: Vec<Edit>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct Edit {
    old_text: String,
    new_text: String,
}

fn failure(code: &str, message: &str) -> Value {
    json!({"error": {"code": code, "message": message}})
}

fn prepare(snapshot: Snapshot<'_>, arguments: Value) -> Result<Prepared<'_>, Value> {
    let invalid = || failure("invalid_params", "Expected a nonempty batch of exact edits");
    let oversized = || failure("tool_result_too_large", "Preview exceeds output limit");
    // Serde also accepts positional struct sequences, unlike this JSON schema.
    let items = arguments["edits"].as_array().ok_or_else(invalid)?;
    if !(1..=MAX_EDITS).contains(&items.len()) || !items.iter().all(Value::is_object) {
        return Err(invalid());
    }
    let Batch { edits } = serde_json::from_value(arguments).map_err(|_| invalid())?;
    if edits.iter().any(|edit| edit.old_text.is_empty()) {
        return Err(invalid());
    }
    if snapshot.bytes.len() > MAX_OUTPUT
        || edits.iter().any(|edit| edit.new_text.len() > MAX_OUTPUT)
    {
        return Err(oversized());
    }
    let before = str::from_utf8(snapshot.bytes)
        .map_err(|_| failure("tool_invalid_utf8", "Snapshot is not UTF-8"))?;
    let mut spans = Vec::with_capacity(edits.len());
    for Edit { old_text, new_text } in edits {
        let Some(start) = before.find(&old_text) else {
            return Err(failure("missing_match", "Match text not found"));
        };
        // Searching from both ends also catches self-overlapping matches.
        if before.rfind(&old_text) != Some(start) {
            return Err(failure("ambiguous_match", "Match text is not unique"));
        }
        spans.push((start..start + old_text.len(), new_text));
    }
    spans.sort_unstable_by_key(|(span, _)| span.start);
    for pair in spans.windows(2) {
        let (left, right) = (&pair[0].0, &pair[1].0);
        if left == right {
            return Err(failure("duplicate_target", "Target is repeated"));
        }
        if left.end > right.start {
            return Err(failure("overlapping_matches", "Match spans overlap"));
        }
    }
    // Original byte offsets remain valid when replacing from right to left.
    let mut after = before.to_owned();
    for (span, new_text) in spans.into_iter().rev() {
        after.replace_range(span, &new_text);
    }
    let output = json!({
        "status": "proposal_only", "approved": false, "applied": false,
        "path": snapshot.path, "version": snapshot.version, "before": before, "after": after,
    });
    if output.to_string().len() > MAX_OUTPUT {
        return Err(oversized());
    }
    Ok(Prepared { snapshot, output })
}

fn preview(version: u64, bytes: &[u8], arguments: Value) -> Value {
    let snapshot = Snapshot {
        path: TARGET,
        version,
        bytes,
    };
    match prepare(snapshot, arguments) {
        Ok(prepared) => prepared.checked_preview(snapshot),
        Err(error) => error,
    }
}

fn batch(edits: &[(&str, &str)]) -> Value {
    let edits: Vec<_> = edits
        .iter()
        .map(|(old, new)| json!({"oldText": old, "newText": new}))
        .collect();
    json!({"edits": edits})
}

#[test]
fn unrelated_changes_before_preparation_survive_simultaneous_edits_in_either_order() {
    let mut edits = [("ééé ", "🌱"), ("🌱", "")];
    for _ in 0..2 {
        let result = preview(2, CHANGED.as_bytes(), batch(&edits));
        assert!(result["before"] == CHANGED);
        assert!(result["after"] == "added\r\n🌱\nend");
        edits.reverse();
    }
}

#[test]
fn one_conflict_rejects_the_entire_batch_without_a_preview() {
    for (edits, code) in [
        ([("🌱", "🌳"), ("🌳", "x")], "missing_match"),
        ([("🌱", "x"), ("éé", "y")], "ambiguous_match"),
        ([("🌱", "x"), ("🌱", "y")], "duplicate_target"),
        ([(" 🌱", "x"), ("ééé ", "y")], "overlapping_matches"),
        ([("🌱", "x"), ("🌱\n", "y")], "overlapping_matches"),
        ([("ééé", "x"), ("🌱\r\n", "y")], "missing_match"),
    ] {
        let result = preview(1, ORIGINAL.as_bytes(), batch(&edits));
        assert_eq!(result["error"]["code"], code);
        assert!(result.as_object().is_some_and(|fields| fields.len() == 1));
    }
}

#[test]
fn preview_requires_exact_inputs_and_valid_utf8() {
    let args = batch(&[("🌱", "🌳")]);
    let invalid = preview(1, b"\xff", args.clone());
    assert_eq!(invalid["error"]["code"], "tool_invalid_utf8");
    for (field, value) in [
        ("path", json!(TARGET)),
        ("version", json!(1)),
        (
            "base",
            json!({"path":TARGET, "version":1, "content":ORIGINAL}),
        ),
        ("approved", json!(true)),
        ("apply", json!(true)),
    ] {
        let mut extra = args.clone();
        extra[field] = value;
        let result = preview(1, ORIGINAL.as_bytes(), extra);
        assert_eq!(result["error"]["code"], "invalid_params");
    }
    for args in [
        json!([args["edits"]]),
        json!({"edits": [["🌱", "🌳"]]}),
        json!({"edits": [{"oldText":"🌱", "newText":"x", "approved":true}]}),
        json!({"edits": [{"oldText":"🌱"}]}),
        json!({"edits": [{"oldText":"🌱", "newText":1}]}),
        batch(&[]),
        batch(&[("🌱", "x"); MAX_EDITS + 1]),
        batch(&[("🌱", "x"), ("", "y")]),
    ] {
        let result = preview(1, ORIGINAL.as_bytes(), args);
        assert_eq!(result["error"]["code"], "invalid_params");
    }
}

#[test]
fn preview_bounds_serialized_output_including_escapes() {
    let replace = |new: &str| preview(1, ORIGINAL.as_bytes(), batch(&[("🌱", new)]));
    let mut new = "\\\"\n".to_owned();
    new.push_str(&"x".repeat(MAX_OUTPUT - replace(&new).to_string().len()));
    let exact = replace(&new);
    assert_eq!(exact.to_string().len(), MAX_OUTPUT);
    assert!(exact["after"] == format!("ééé {new}\n"));
    new.push('x');
    let over = replace(&new);
    assert_eq!(over["error"]["code"], "tool_result_too_large");
    assert!(over.to_string().len() <= MAX_OUTPUT);
    let huge = "x".repeat(MAX_OUTPUT + 1);
    for result in [
        replace(&huge),
        preview(1, huge.as_bytes(), batch(&[(&huge, "")])),
    ] {
        assert!(result == failure("tool_result_too_large", "Preview exceeds output limit"));
    }
}

#[test]
fn a_prepared_preview_requires_the_same_path_version_and_bytes() -> TestResult {
    let selected = Snapshot {
        path: TARGET,
        version: 1,
        bytes: ORIGINAL.as_bytes(),
    };
    let edits = batch(&[("🌱", "🌳")]);
    let changed = Snapshot {
        version: 2,
        bytes: CHANGED.as_bytes(),
        ..selected
    };
    // The same unrelated change is acceptable only if it precedes preparation.
    let fresh = preview(changed.version, changed.bytes, edits.clone());
    assert!(fresh["before"] == CHANGED && fresh["after"] == "added\r\nééé 🌳\nend");
    for current in [
        changed,
        Snapshot {
            path: "./notes.txt",
            ..selected
        },
        Snapshot {
            bytes: CHANGED.as_bytes(),
            ..selected
        },
        // Even restoring the exact bytes leaves a new version.
        Snapshot {
            version: 3,
            ..selected
        },
    ] {
        let prepared = prepare(selected, edits.clone()).map_err(|_| "expected preview")?;
        assert!(
            prepared.checked_preview(current)
                == failure("stale_snapshot", "Target, version or contents differ")
        );
    }
    Ok(())
}

fn preview_definition() -> ToolDefinition {
    ToolDefinition {
        name: TOOL.into(),
        description: format!(
            "Preview simultaneous exact replacements in {TARGET}, without approval or execution"
        ),
        input_schema: json!({
            "type":"object", "additionalProperties":false, "required":["edits"],
            "properties":{"edits":{
                "type":"array", "minItems":1, "maxItems":MAX_EDITS,
                "items":{
                    "type":"object", "additionalProperties":false, "required":["oldText","newText"],
                    "properties":{"oldText":{"type":"string","minLength":1}, "newText":{"type":"string"}}
                }
            }}
        }),
    }
}

#[tokio::test]
async fn hosted_proposal_is_correlated_read_only_and_bound_to_its_base() -> TestResult {
    bounded(async {
        let mut fixture = Fixture::new().await?;
        let selected = Snapshot {
            path: TARGET,
            version: 2,
            bytes: CHANGED.as_bytes(),
        };
        // Only the fixture seeds the selected file. The callback receives immutable bytes.
        let path = fixture.directory.path().join(selected.path);
        tokio::fs::write(&path, selected.bytes).await?;
        // Keep the sole successful preparation on the Executor side, not in model arguments.
        let (capture, mut captured) = mpsc::channel(1);
        let tool = Tool::new(preview_definition(), move |args| {
            let output = match prepare(selected, args) {
                Ok(prepared) => {
                    let output = prepared.output.clone();
                    assert!(capture.try_send(prepared).is_ok());
                    output
                }
                Err(error) => error,
            };
            std::future::ready(Ok(output))
        });
        let (client, mut events) = fixture.client().await?;
        fixture.configure(&client).await?;
        let session = client.create_session().await?;
        client.subscribe(session, 0).await?;
        client.register_tools(session, vec![tool]).await?;
        let run = client.start_run(session, "Preview only".into()).await?;
        let mut claim = batch(&[("🌱", "🌳")]);
        claim["approved"] = json!(true);
        let calls = [
            ("claim", TOOL, claim),
            ("missing", TOOL, batch(&[("🌱", "🌳"), ("🌳", "x")])),
            ("ambiguous", TOOL, batch(&[("éé", "x")])),
            ("duplicate", TOOL, batch(&[("🌱", "x"), ("🌱", "x")])),
            ("overlap", TOOL, batch(&[("ééé ", "x"), (" 🌱", "y")])),
            (
                "large",
                TOOL,
                batch(&[("🌱", &"\\".repeat(MAX_OUTPUT / 2))]),
            ),
            ("preview", TOOL, batch(&[("🌱", "🌳"), ("end", "done")])),
        ];
        fixture
            .next_request()
            .await?
            .respond(tool_batch_response(&calls))
            .await?;
        let next = fixture.next_request().await?;
        let messages = next.body["messages"].as_array().ok_or("missing messages")?;
        assert_eq!(messages.len(), 2 + calls.len());
        assert_tool_output(
            &messages[2],
            "claim",
            failure("invalid_params", "Expected a nonempty batch of exact edits"),
        )?;
        assert_tool_output(
            &messages[3],
            "missing",
            failure("missing_match", "Match text not found"),
        )?;
        assert_tool_output(
            &messages[4],
            "ambiguous",
            failure("ambiguous_match", "Match text is not unique"),
        )?;
        assert_tool_output(
            &messages[5],
            "duplicate",
            failure("duplicate_target", "Target is repeated"),
        )?;
        assert_tool_output(
            &messages[6],
            "overlap",
            failure("overlapping_matches", "Match spans overlap"),
        )?;
        assert_tool_output(
            &messages[7],
            "large",
            failure("tool_result_too_large", "Preview exceeds output limit"),
        )?;
        let result = &messages[8];
        assert_eq!(result["role"], "tool");
        assert_eq!(result["tool_call_id"], "preview");
        let proposal: Value =
            serde_json::from_str(result["content"].as_str().ok_or("missing preview")?)?;
        assert!(
            proposal
                == json!({
                    "status":"proposal_only", "approved":false, "applied":false,
                    "path":TARGET, "version":2, "before":CHANGED, "after":"added\r\nééé 🌳\ndone"
                })
        );

        let prepared = captured.try_recv()?;
        assert!(prepared.output == proposal);
        // Both matches still exist, but an unrelated change now invalidates this exact preview.
        let later = Snapshot {
            version: 3,
            bytes: "other\r\nééé 🌱\nend".as_bytes(),
            ..selected
        };
        assert!(
            prepared.checked_preview(later)
                == failure("stale_snapshot", "Target, version or contents differ")
        );
        next.respond(final_response("Preview received")).await?;
        let committed = until_terminal(&mut events, run).await?;
        assert_tool_leases(&committed, calls.len());
        assert!(matches!(
            committed.last().ok_or("missing terminal")?.kind,
            EventKind::RunCompleted { .. }
        ));
        assert!(tokio::fs::read(path).await? == selected.bytes);
        client.close();
        fixture.stop().await
    })
    .await
}
