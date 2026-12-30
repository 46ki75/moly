//! Run and effect evidence is session-wide, even when inspecting another branch.
use super::run_codec::reject_snapshot as reject;
use super::*;
use moly_protocol::history::{EntryId, v2};

const RUNS: &str = include_str!("runs.jsonl");

fn prefix(last: u64) -> Result<Vec<Value>, Error> {
    let mut raw = records(RUNS)?;
    raw.retain(|record| record["sequence"].as_u64().is_none_or(|seq| seq <= last));
    selection_mut(&mut raw)["head"] = Value::Null;
    Ok(raw)
}

fn id(raw: &[Value], sequence: u64) -> EntryId {
    serde_json::from_value(entry_id(raw, sequence)).expect("fixture entry ID")
}

fn append(raw: &mut Vec<Value>, parent: Option<u64>, data: Value) -> u64 {
    let parent_id = parent.map(|seq| entry_id(raw, seq));
    let selection = selection_mut(raw);
    let sequence = selection["revision"].as_u64().expect("fixture revision") + 1;
    selection["revision"] = json!(sequence);
    raw.insert(
        raw.len() - 1,
        json!({
            "type":"entry", "id":format!("00000000-0000-4000-8000-{sequence:012}"),
            "parent_id":parent_id, "sequence":sequence, "timestamp_ms":0, "data":data
        }),
    );
    sequence
}

#[test]
fn full_tree_round_trip_keeps_ends_acknowledgments_and_global_blockers() -> Result<(), Error> {
    let history = v2::ConversationHistory::from_jsonl(RUNS)?;
    let encoded = history.to_jsonl()?;
    assert!(canonical_values(records(&encoded)?) == canonical_values(records(RUNS)?));
    let restored = v2::ConversationHistory::from_jsonl(&encoded)?;
    assert!(restored.to_jsonl()? == encoded);

    let before = history.inspect()?;
    let after = restored.inspect()?;
    assert!(
        before
            .selected
            .iter()
            .map(|e| e.id)
            .eq(after.selected.iter().map(|e| e.id))
    );
    assert_eq!(after.at_boundary, before.at_boundary);
    assert_eq!(after.open_run, before.open_run);
    assert_eq!(after.unacknowledged, before.unacknowledged);
    Ok(())
}

#[test]
fn selected_ancestry_preserves_raw_evidence_but_never_hides_another_run() -> Result<(), Error> {
    let mut raw = records(RUNS)?;
    let mut history = v2::ConversationHistory::from_jsonl(RUNS)?;
    assert_eq!(history.selection.head, Some(id(&raw, 26)));
    for entry in &history.entries {
        let original = &entry_mut(&mut raw, entry.sequence)["data"];
        match &entry.data {
            v2::EntryData::Start { text } | v2::EntryData::Steer { text } => {
                assert!(original["text"] == text.as_str());
            }
            v2::EntryData::Assistant {
                tool_calls,
                metadata,
                attribution,
                ..
            } => {
                assert!(original["tool_calls"] == json!(tool_calls));
                assert!(original["metadata"] == json!(metadata));
                assert!(original["attribution"] == json!(attribution));
            }
            v2::EntryData::ToolResult { output, .. } => assert!(original["output"] == *output),
            _ => {}
        }
    }
    for (head, boundary, expected) in [
        (None, true, Vec::<u64>::new()),
        (Some(9), false, (1..=9).collect()),
        (Some(15), true, (1..=15).collect()),
        (Some(16), false, (1..=14).chain([16]).collect()),
        (Some(25), false, (1..=10).chain(21..=25).collect()),
        (
            Some(26),
            true,
            (1..=10).chain([21, 22, 23, 24, 26]).collect(),
        ),
        (Some(34), false, (31..=34).collect()),
    ] {
        history.selection.head = head.map(|seq| id(&raw, seq));
        let evidence = history.inspect()?;
        let selected: Vec<_> = evidence
            .selected
            .iter()
            .map(|entry| entry.sequence)
            .collect();
        assert_eq!(selected, expected, "head {head:?}");
        assert_eq!(evidence.at_boundary, boundary);
        assert_eq!(evidence.open_run, Some(id(&raw, 31)));
        assert_eq!(evidence.unacknowledged, Some(id(&raw, 34)));
    }
    Ok(())
}

#[test]
fn every_logical_prefix_is_inspectable_without_inventing_an_end_or_result() -> Result<(), Error> {
    for last in (0..=16).chain(21..=26).chain(31..=34) {
        let raw = prefix(last)?;
        let history = v2::ConversationHistory::from_jsonl(&jsonl(&raw)?)?;
        let evidence = history.inspect()?;
        let open = match last {
            1..=9 => Some(1),
            11..=14 => Some(11),
            21..=25 => Some(21),
            31..=34 => Some(31),
            _ => None,
        };
        let unknown = match last {
            4 | 6 | 24 | 34 => Some(last),
            14 | 15 => Some(14),
            _ => None,
        };
        assert!(evidence.at_boundary && evidence.selected.is_empty());
        assert_eq!(
            evidence.open_run,
            open.map(|seq| id(&raw, seq)),
            "prefix {last}"
        );
        assert_eq!(
            evidence.unacknowledged,
            unknown.map(|seq| id(&raw, seq)),
            "prefix {last}"
        );
    }
    Ok(())
}

#[test]
fn closure_depends_on_the_last_step_and_never_resolves_an_attempt() -> Result<(), Error> {
    for tip in 1..=9 {
        let pending = matches!(tip, 4 | 6);
        for disposition in ["completed", "failed", "cancelled", "interrupted"] {
            let mut raw = prefix(tip)?;
            let end = json!({"kind":"end", "run_id":entry_id(&raw, 1), "disposition":disposition});
            let seq = append(&mut raw, Some(tip), end);
            selection_mut(&mut raw)["head"] = entry_id(&raw, seq);
            if (disposition == "completed" && tip != 9) || (disposition == "interrupted" && pending)
            {
                reject(&raw, &format!("{disposition} after {tip}"))?;
                continue;
            }
            let history = v2::ConversationHistory::from_jsonl(&jsonl(&raw)?)?;
            let evidence = history.inspect()?;
            assert!(evidence.at_boundary && evidence.open_run.is_none());
            assert_eq!(evidence.unacknowledged, pending.then(|| id(&raw, tip)));
        }
    }
    Ok(())
}

#[test]
fn starting_on_any_branch_requires_both_closure_and_reconciliation() -> Result<(), Error> {
    let start = json!({"kind":"start", "text":"Synthetic next run"});
    for disposition in ["failed", "cancelled"] {
        for parent in [None, Some(10), Some(15)] {
            for last in [15, 16] {
                let mut raw = prefix(last)?;
                entry_mut(&mut raw, 15)["data"]["disposition"] = json!(disposition);
                append(&mut raw, parent, start.clone());
                if last == 15 {
                    reject(&raw, "start before post-close acknowledgment")?;
                } else {
                    v2::ConversationHistory::from_jsonl(&jsonl(&raw)?)?.validate()?;
                }
            }
        }
    }
    let mut raw = prefix(26)?;
    append(&mut raw, Some(26), start.clone());
    v2::ConversationHistory::from_jsonl(&jsonl(&raw)?)?.validate()?;
    for (last, parent, label) in [
        (9, None, "answer without end"),
        (11, Some(10), "interleaved sibling"),
        (14, None, "rewind during dispatch"),
        (25, Some(15), "acknowledgment without interrupted end"),
        (26, Some(9), "answer is not a boundary"),
        (26, Some(16), "post-close acknowledgment is a leaf"),
        (26, Some(25), "pre-close acknowledgment is a leaf"),
    ] {
        let mut raw = prefix(last)?;
        append(&mut raw, parent, start.clone());
        reject(&raw, label)?;
    }
    Ok(())
}

#[test]
fn acknowledgment_is_not_a_result_a_step_or_permission_to_resume() -> Result<(), Error> {
    let mut fixture = records(RUNS)?;
    for (last, parent, dispatch, label) in [
        (3, 3, 3, "admission is not an attempt"),
        (5, 4, 4, "known null result"),
        (7, 6, 6, "known error result"),
        (15, 15, 14, "parent is the end"),
        (15, 14, 4, "target is a different dispatch"),
        (16, 14, 14, "duplicate after failure"),
        (24, 14, 14, "acknowledge a sibling instead"),
        (25, 24, 24, "duplicate before closure"),
    ] {
        let mut raw = prefix(last)?;
        append(
            &mut raw,
            Some(parent),
            json!({"kind":"acknowledge", "dispatch_id":entry_id(&fixture, dispatch)}),
        );
        reject(&raw, label)?;
    }
    for (last, dispatch) in [(15, 14), (25, 24), (26, 24)] {
        let mut raw = prefix(last)?;
        append(
            &mut raw,
            Some(dispatch),
            json!({"kind":"tool_result", "dispatch_id":entry_id(&fixture, dispatch), "output":null}),
        );
        reject(&raw, "late result after end or acknowledgment")?;
    }
    let mut raw = prefix(4)?;
    append(
        &mut raw,
        Some(4),
        json!({"kind":"acknowledge", "dispatch_id":entry_id(&fixture, 4)}),
    );
    let next_call = entry_mut(&mut fixture, 6)["data"].clone();
    append(&mut raw, Some(4), next_call);
    reject(&raw, "acknowledgment cannot advance to the next call")?;
    for disposition in ["failed", "cancelled", "completed"] {
        let mut raw = prefix(26)?;
        entry_mut(&mut raw, 26)["data"]["disposition"] = json!(disposition);
        reject(&raw, "only interrupted can follow in-run acknowledgment")?;
    }
    Ok(())
}

#[test]
fn batch_steps_cannot_be_skipped_repeated_or_overlapped() -> Result<(), Error> {
    let mut fixture = records(RUNS)?;
    for (tip, next, label) in [
        (1, 8, "steer at start"),
        (2, 4, "dispatch without admission"),
        (2, 9, "answer before admission"),
        (3, 3, "duplicate admission"),
        (3, 9, "answer without dispatch"),
        (4, 6, "two in flight"),
        (4, 8, "steer during dispatch"),
        (5, 5, "duplicate result"),
        (5, 8, "steer mid-batch"),
        (5, 9, "skip sibling"),
        (7, 6, "dispatch after batch"),
        (8, 8, "double steer"),
        (9, 8, "steer after final answer"),
        (9, 9, "second final answer"),
        (10, 10, "run closed twice"),
        (10, 9, "assistant outside run"),
    ] {
        let mut raw = prefix(tip)?;
        let data = entry_mut(&mut fixture, next)["data"].clone();
        append(&mut raw, Some(tip), data);
        reject(&raw, label)?;
    }
    Ok(())
}

#[test]
fn repeated_call_ids_are_local_to_each_batch_without_a_runtime_step_limit() -> Result<(), Error> {
    let mut raw = prefix(7)?;
    let mut fixture = records(RUNS)?;
    let assistant = entry_mut(&mut fixture, 12)["data"].clone();
    let mut tip = 7;
    for _ in 0..17 {
        let batch = append(&mut raw, Some(tip), assistant.clone());
        let id = entry_id(&raw, batch);
        let admit = append(
            &mut raw,
            Some(batch),
            json!({"kind":"admit", "assistant_id":id, "max_output_bytes":[4]}),
        );
        let dispatch = append(
            &mut raw,
            Some(admit),
            json!({"kind":"dispatch", "assistant_id":id, "call_index":0}),
        );
        let attempt = entry_id(&raw, dispatch);
        tip = append(
            &mut raw,
            Some(dispatch),
            json!({"kind":"tool_result", "dispatch_id":attempt, "output":null}),
        );
    }
    let answer = append(
        &mut raw,
        Some(tip),
        entry_mut(&mut fixture, 9)["data"].clone(),
    );
    append(
        &mut raw,
        Some(answer),
        entry_mut(&mut fixture, 10)["data"].clone(),
    );
    v2::ConversationHistory::from_jsonl(&jsonl(&raw)?)?.validate()?;
    Ok(())
}

#[test]
fn validate_the_entire_tree_including_unselected_correlations_and_order() -> Result<(), Error> {
    let fixture = records(RUNS)?;
    for (seq, pointer, value) in [
        (2, "/data/tool_calls/1/id", json!("call-a")),
        (3, "/data/max_output_bytes", json!([128])),
        (3, "/data/max_output_bytes", json!([128, 4])),
        (3, "/data/max_output_bytes", json!([3, 128])),
        (3, "/data/max_output_bytes", json!([4, 128, 128])),
        (4, "/data/call_index", json!(1)),
        (6, "/data/call_index", json!(0)),
        (7, "/data/dispatch_id", entry_id(&fixture, 4)),
        (9, "/data/text", Value::Null),
        (13, "/data/assistant_id", entry_id(&fixture, 2)),
        (14, "/data/assistant_id", entry_id(&fixture, 2)),
        (15, "/data/run_id", entry_id(&fixture, 1)),
        (15, "/parent_id", entry_id(&fixture, 13)),
        (22, "/parent_id", entry_id(&fixture, 11)),
        (23, "/data/assistant_id", entry_id(&fixture, 12)),
        (24, "/data/assistant_id", entry_id(&fixture, 12)),
        (26, "/parent_id", entry_id(&fixture, 25)),
        (34, "/id", entry_id(&fixture, 11)),
        (31, "/sequence", json!(26)),
        (31, "/sequence", json!(20)),
        (34, "/parent_id", json!(MISSING_ID)),
    ] {
        let mut raw = fixture.clone();
        *entry_mut(&mut raw, seq)
            .pointer_mut(pointer)
            .expect("fixture field") = value;
        reject(&raw, &format!("entry {seq} {pointer}"))?;
    }
    let mut raw = fixture.clone();
    selection_mut(&mut raw)["revision"] = json!(33);
    reject(&raw, "revision misses unselected intent")?;
    let mut raw = fixture;
    selection_mut(&mut raw)["head"] = json!(MISSING_ID);
    reject(&raw, "missing selection")
}
