//! Synthetic full-tree snapshots exercise the v2 codec without runtime state.
use super::*;
use moly_protocol::SessionId;
use moly_protocol::history::v2::{self, EntryData};
use moly_protocol::history::{EntryId, ForkOrigin, MAX_RECORD_BYTES, MAX_VALUE_DEPTH};
use uuid::Uuid;

fn batch() -> Vec<Value> {
    let id = |sequence: usize| Uuid::from_u128(0xabcdef00 + sequence as u128);
    let mut raw = vec![
        json!({"type":"session", "format_version":2, "session_id":MISSING_ID,
        "created_at_ms":0, "scope":"full_tree", "name":null, "workspace":"synthetic",
        "forked_from":{"session_id":id(0), "entry_id":null}}),
    ];
    for data in [
        json!({"kind":"start", "text":"x"}),
        json!({"kind":"assistant", "text":null,
            "tool_calls":[{"id":"c", "name":"echo", "arguments":{}}],
            "metadata":{"format":"synthetic", "value":null},
            "attribution":{"provider":"p", "binding":"b", "model":"m"}}),
        json!({"kind":"admit", "assistant_id":id(2), "max_output_bytes":[1024]}),
        json!({"kind":"dispatch", "assistant_id":id(2), "call_index":0}),
        json!({"kind":"tool_result", "dispatch_id":id(4), "output":null}),
        json!({"kind":"steer", "text":" "}),
    ] {
        let sequence = raw.len();
        let parent = (sequence > 1).then(|| id(sequence - 1));
        raw.push(
            json!({"type":"entry", "id":id(sequence), "parent_id":parent,
            "sequence":sequence, "timestamp_ms":0, "data":data}),
        );
    }
    raw.push(json!({"type":"selection", "head":null, "revision":6}));
    raw
}

fn reject(text: &str, label: &str) {
    assert!(
        v2::ConversationHistory::from_jsonl(text).is_err(),
        "decoded: {label}"
    );
}

fn reject_value(history: &v2::ConversationHistory, label: &str) {
    assert!(history.validate().is_err(), "validated: {label}");
    assert!(history.inspect().is_err(), "inspected: {label}");
    assert!(history.to_jsonl().is_err(), "encoded: {label}");
}

// Decode individual public DTOs so validation is independent of from_jsonl.
pub(super) fn reject_snapshot(raw: &[Value], label: &str) -> Result<(), Error> {
    reject(&jsonl(raw)?, label);
    let mut header = None;
    let mut entries = Vec::new();
    let mut selection = None;
    for record in raw {
        match serde_json::from_value(record.clone())? {
            v2::HistoryRecord::Session(value) => header = Some(value),
            v2::HistoryRecord::Entry(value) => entries.push(value),
            v2::HistoryRecord::Selection(value) => selection = Some(value),
        }
    }
    let history = v2::ConversationHistory {
        header: header.expect("session"),
        entries,
        selection: selection.expect("selection"),
    };
    reject_value(&history, label);
    Ok(())
}

#[test]
fn run_evidence_needs_a_separately_versioned_history() -> Result<(), Error> {
    let mut empty = records(EMPTY)?;
    assert_eq!(v2::FORMAT_VERSION, 2);
    assert!(matches!(
        v2::ConversationHistory::from_jsonl(EMPTY),
        Err(HistoryError::UnsupportedVersion)
    ));
    empty[0]["format_version"] = json!(v2::FORMAT_VERSION);
    let encoded = jsonl(&empty)?;
    assert_eq!(
        assert_rejected(&encoded, "v2 header"),
        HistoryError::UnsupportedVersion
    );
    let history = v2::ConversationHistory::from_jsonl(&encoded)?;
    let inspection = history.inspect()?;
    assert!(inspection.selected.is_empty() && inspection.at_boundary);
    assert!(inspection.open_run.is_none() && inspection.unacknowledged.is_none());
    Ok(())
}

#[test]
fn versions_and_scopes_are_not_inferred_from_content() -> Result<(), Error> {
    assert_eq!(v2::FORMAT_VERSION, 2);
    let mut raw = one_entry(json!({"kind":"user", "text":"x"}));
    ConversationHistory::from_jsonl(&jsonl(&raw)?)?;
    raw[0]["format_version"] = json!(2);
    reject(&jsonl(&raw)?, "v1 user relabeled as v2");
    raw[1]["data"]["kind"] = json!("start");
    v2::ConversationHistory::from_jsonl(&jsonl(&raw)?)?;
    raw[0]["format_version"] = json!(1);
    assert_rejected(&jsonl(&raw)?, "v2 start relabeled as v1");
    reject_snapshot(&raw, "v1 header")?;
    raw[0]["format_version"] = json!(2);
    raw[0]["scope"] = json!("selected_branch");
    reject_snapshot(&raw, "selected_branch even with exact ancestry")?;

    raw.remove(1);
    selection_mut(&mut raw)["head"] = Value::Null;
    for scope in ["full_tree", "selected_branch"] {
        raw[0]["scope"] = json!(scope);
        raw[0]["format_version"] = json!(1);
        ConversationHistory::from_jsonl(&jsonl(&raw)?)?;
        reject(&jsonl(&raw)?, "empty v1 tree");
        raw[0]["format_version"] = json!(2);
        assert_rejected(&jsonl(&raw)?, "empty v2 tree");
        assert_eq!(
            v2::ConversationHistory::from_jsonl(&jsonl(&raw)?).is_ok(),
            scope == "full_tree"
        );
    }
    raw[0]["scope"] = json!("partial_tree");
    reject(&jsonl(&raw)?, "unknown scope");
    Ok(())
}

#[test]
fn strict_jsonl_preserves_opaque_numbers_and_canonicalizes_order() -> Result<(), Error> {
    let mut raw = batch();
    raw[5]["data"]["output"] = json!({"opaque":[u64::MAX, i64::MIN, f64::from_bits(1),
        1.2345678901234567, "\"18446744073709551616"]});
    raw[1..=6].reverse();
    let text = jsonl(&raw)?;
    let history = v2::ConversationHistory::from_jsonl(&text.replace('\n', "\r\n"))?;
    let encoded = history.to_jsonl()?;
    assert!(encoded.ends_with('\n') && !encoded.contains('\r'));
    let exported = records(&encoded)?;
    assert!(
        exported[1..=6]
            .iter()
            .enumerate()
            .all(|(i, entry)| entry["sequence"] == i + 1)
    );
    assert!(canonical_values(exported) == canonical_values(raw));
    reject(text.trim_end(), "missing LF");
    reject(&text.replacen('\n', "\n\n", 1), "blank line");
    let (prefix, selection) = text.trim_end().rsplit_once('\n').expect("selection");
    reject(&format!("{prefix}\n"), "missing selection");
    reject(&format!("{text}{selection}\n"), "duplicate selection");
    for (original, invalid) in [
        (r#""type":"#, r#""type":"session","type":"#),
        (r#""call_index":0"#, r#""call_index":0,"call_index":0"#),
        (r#""opaque":"#, r#""op\u0061que":null,"opaque":"#),
        (r#""call_index":0"#, r#""call_index":0e0"#),
        ("[1024]", "[1024.0]"),
        (r#""sequence":1"#, r#""sequence":1.0"#),
        ("18446744073709551615", "18446744073709551616"),
        ("-9223372036854775808", "-9223372036854775809"),
        ("18446744073709551615", "1e999"),
    ] {
        reject(&text.replacen(original, invalid, 1), invalid);
    }
    Ok(())
}

#[test]
fn semantic_objects_are_closed_and_null_is_not_omission() -> Result<(), Error> {
    for (index, pointer, field) in [
        (0usize, "/forked_from", "entry_id"),
        (1, "", "parent_id"),
        (2, "/data", "text"),
        (3, "/data", "max_output_bytes"),
        (4, "/data", "call_index"),
        (5, "/data", "output"),
        (7, "", "head"),
    ] {
        let mut raw = batch();
        let object = raw[index].pointer_mut(pointer).expect("object");
        assert!(
            object
                .as_object_mut()
                .expect("object")
                .remove(field)
                .is_some()
        );
        reject(&jsonl(&raw)?, field);
    }
    for (index, pointer, value) in [
        (1usize, "/data", json!(["start", "x"])),
        (2, "/data/tool_calls/0", json!(["c", "echo", {}])),
        (2, "/data/metadata", json!(["synthetic", null])),
        (2, "/data/attribution", json!(["p", "b", "m"])),
        (7, "", json!(["selection", null, 6])),
    ] {
        let mut raw = batch();
        *raw[index].pointer_mut(pointer).expect("object") = value;
        reject(&jsonl(&raw)?, "tuple fallback");
    }
    let text = jsonl(&batch())?;
    reject(&text.replace("abcdef", "ABCDEF"), "uppercase UUIDs");
    reject(&text.replace(MISSING_ID, NIL_ID), "nil session");
    for (index, pointer) in [
        (0usize, ""),
        (1, ""),
        (1, "/data"),
        (2, "/data/tool_calls/0"),
        (3, "/data"),
        (4, "/data"),
        (5, "/data"),
        (6, "/data"),
        (7, ""),
    ] {
        let mut raw = batch();
        let object = raw[index].pointer_mut(pointer).expect("object");
        object["SYNTHETIC_EXTENSION"] = json!("SYNTHETIC_PAYLOAD");
        let error = v2::ConversationHistory::from_jsonl(&jsonl(&raw)?)
            .err()
            .expect("unknown field");
        assert!(!format!("{error} {error:?}").contains("SYNTHETIC_"));
    }
    Ok(())
}

#[test]
fn caller_constructed_values_cannot_bypass_shared_constraints() -> Result<(), Error> {
    let original = v2::ConversationHistory::from_jsonl(&jsonl(&batch())?)?;
    let mut history = original.clone();
    history.header.session_id = SessionId(Uuid::nil());
    reject_value(&history, "nil session");
    history = original.clone();
    history.header.forked_from = Some(ForkOrigin {
        session_id: history.header.session_id,
        entry_id: None,
    });
    reject_value(&history, "self fork");
    history = original.clone();
    history.entries[5].id = EntryId(Uuid::nil());
    reject_value(&history, "nil unselected leaf");
    history = original.clone();
    let EntryData::Assistant { tool_calls, .. } = &mut history.entries[1].data else {
        panic!("assistant")
    };
    tool_calls[0].arguments = json!([]);
    reject_value(&history, "nonobject arguments");
    history = original;
    history.header.name = Some("x".repeat(MAX_RECORD_BYTES));
    reject_value(&history, "oversized session record");
    for pointer in [
        "/tool_calls/0/id",
        "/tool_calls/0/name",
        "/metadata/format",
        "/attribution/binding",
    ] {
        let mut raw = batch();
        *raw[2]["data"].pointer_mut(pointer).expect("string") = json!("\u{3000}");
        reject_snapshot(&raw, pointer)?;
    }
    Ok(())
}

#[test]
fn user_limits_count_original_utf8_bytes_not_json_escapes() -> Result<(), Error> {
    for index in [1usize, 6] {
        let mut raw = batch();
        let exact = "é\n".repeat(21_845) + " ";
        assert_eq!(exact.len(), 65_536);
        raw[index]["data"]["text"] = json!(exact);
        let history = v2::ConversationHistory::from_jsonl(&jsonl(&raw)?)?;
        assert!(records(&history.to_jsonl()?)?[index]["data"]["text"] == exact);
        for invalid in [String::new(), exact + "x"] {
            raw[index]["data"]["text"] = json!(invalid);
            reject_snapshot(&raw, "user byte limit")?;
        }
    }
    Ok(())
}

#[test]
fn depth_counts_payload_edges_only_on_import_and_export() -> Result<(), Error> {
    assert_eq!(MAX_VALUE_DEPTH, 64);
    let mut value = Value::Null;
    for _ in 0..MAX_VALUE_DEPTH - 1 {
        value = Value::Array(vec![value]);
    }
    for (index, pointer) in [
        (2usize, "/tool_calls/0/arguments"),
        (2, "/metadata/value"),
        (5, "/output"),
    ] {
        let mut raw = batch();
        *raw[index]["data"].pointer_mut(pointer).expect("payload") = json!({"k":value});
        let encoded = v2::ConversationHistory::from_jsonl(&jsonl(&raw)?)?.to_jsonl()?;
        v2::ConversationHistory::from_jsonl(&encoded)?;
        *raw[index]["data"].pointer_mut(pointer).expect("payload") = json!({"k":[value]});
        reject_snapshot(&raw, pointer)?;
    }
    Ok(())
}

#[test]
fn output_bound_counts_compact_json_bytes_not_transport_or_text() -> Result<(), Error> {
    for output in [
        json!(0),
        Value::Null,
        json!("é\n"),
        json!({"error":["\"", true]}),
    ] {
        let mut raw = batch();
        let bytes = serde_json::to_vec(&output)?.len();
        raw[3]["data"]["max_output_bytes"] = json!([bytes]);
        raw[5]["data"]["output"] = output;
        let text = jsonl(&raw)?
            .replace('é', "\\u00e9")
            .replace("\"output\":", "\"output\":  ");
        let history = v2::ConversationHistory::from_jsonl(&text)?;
        assert!(canonical_values(records(&history.to_jsonl()?)?) == canonical_values(raw.clone()));
        raw[3]["data"]["max_output_bytes"] = json!([bytes - 1]);
        reject_snapshot(&raw, "one byte short")?;
    }
    Ok(())
}

#[test]
fn negative_zero_charges_four_bytes_and_is_not_an_unsigned_index() -> Result<(), Error> {
    let mut raw = batch();
    raw[3]["data"]["max_output_bytes"] = json!([4]);
    let wire = jsonl(&raw)?.replace("\"output\":null", "\"output\":-0");
    let encoded = v2::ConversationHistory::from_jsonl(&wire)?.to_jsonl()?;
    assert!(encoded.contains("\"output\":-0.0"));
    reject(
        &wire.replace("[4]", "[3]"),
        "negative zero exceeds three bytes",
    );
    reject(
        &wire.replace("\"call_index\":0", "\"call_index\":-0"),
        "negative zero index",
    );
    Ok(())
}

#[test]
fn number_normalization_must_fit_both_admission_and_history() -> Result<(), Error> {
    let mut raw = batch();
    raw[5]["data"]["output"] = json!(["TOKEN"]);
    let text = jsonl(&raw)?;
    let number = "1e15";
    let canonical = "1000000000000000.0";
    let wire = text.replace("\"TOKEN\"", number);
    let encoded = v2::ConversationHistory::from_jsonl(&wire)?.to_jsonl()?;
    assert!(encoded.contains(canonical));
    let budget = canonical.len() + 2;
    for limit in [budget, budget - 1] {
        let constrained = wire.replace("[1024]", &format!("[{limit}]"));
        assert_eq!(
            v2::ConversationHistory::from_jsonl(&constrained).is_ok(),
            limit == budget
        );
    }
    // A valid original record can expand beyond the record ceiling in
    // replay data even without an admission bound on that field.
    raw[2]["data"]["metadata"]["value"] = json!(["EXPAND"]);
    let many = (0..60_000).map(|_| number).collect::<Vec<_>>().join(",");
    let expanded = jsonl(&raw)?.replace("\"EXPAND\"", &many);
    assert!(expanded.len() < MAX_RECORD_BYTES);
    assert!(matches!(
        v2::ConversationHistory::from_jsonl(&expanded),
        Err(HistoryError::LimitExceeded)
    ));
    Ok(())
}

#[test]
fn maximum_output_fits_the_widest_result_wrapper() -> Result<(), Error> {
    assert_eq!(v2::MAX_OUTPUT_BYTES, 1_048_064);
    assert_eq!(MAX_RECORD_BYTES - v2::MAX_OUTPUT_BYTES, 512);
    let mut raw = batch();
    raw.remove(6);
    // All three UUIDs have fixed width. Both unsigned fields use all 20 digits.
    raw[5]["sequence"] = json!(u64::MAX);
    raw[5]["timestamp_ms"] = json!(u64::MAX);
    selection_mut(&mut raw)["revision"] = json!(u64::MAX);
    raw[3]["data"]["max_output_bytes"] = json!([v2::MAX_OUTPUT_BYTES]);
    raw[5]["data"]["output"] = json!("x".repeat(v2::MAX_OUTPUT_BYTES - 2));
    let history = v2::ConversationHistory::from_jsonl(&jsonl(&raw)?)?;
    let encoded = history.to_jsonl()?;
    let result = encoded.lines().nth(5).expect("result");
    assert!(records(&encoded)?[5] == raw[5]);
    let wrapper = result.len() - v2::MAX_OUTPUT_BYTES;
    assert!(wrapper <= 512, "worst-case result wrapper: {wrapper} bytes");
    let padding = " ".repeat(MAX_RECORD_BYTES - result.len());
    let padded = encoded.replace(result, &format!("{result}{padding}"));
    v2::ConversationHistory::from_jsonl(&padded)?;
    reject(&padded.replace('\n', "\r\n"), "CR exceeds record limit");
    raw[5]["data"]["output"] = json!("x".repeat(v2::MAX_OUTPUT_BYTES - 1));
    assert!(serde_json::to_vec(&raw[5])?.len() <= MAX_RECORD_BYTES);
    reject_snapshot(&raw, "one byte over despite fitting record")?;
    Ok(())
}

#[test]
fn admission_and_call_caps_apply_even_without_results() -> Result<(), Error> {
    let mut raw = batch();
    raw.drain(4..=6);
    for bound in [0, v2::MAX_OUTPUT_BYTES + 1] {
        raw[3]["data"]["max_output_bytes"] = json!([bound]);
        reject_snapshot(&raw, "out-of-range admission")?;
    }
    raw.remove(3);
    let calls: Vec<_> = (0..32)
        .map(|index| json!({"id":index.to_string(), "name":"echo", "arguments":{}}))
        .collect();
    raw[2]["data"]["tool_calls"] = Value::Array(calls);
    v2::ConversationHistory::from_jsonl(&jsonl(&raw)?)?.to_jsonl()?;
    raw[2]["data"]["tool_calls"]
        .as_array_mut()
        .expect("calls")
        .push(json!({"id":"32", "name":"echo", "arguments":{}}));
    reject_snapshot(&raw, "33 calls")?;
    Ok(())
}
