//! Independent byte-boundary checks for prospective recording.
use super::live::{commit, entry, grant, id, load, run};
use super::{Recording, Refusal};
use moly_protocol::history::{EntryId, MAX_RECORD_BYTES, MAX_SNAPSHOT_BYTES, v2::MAX_OUTPUT_BYTES};
use moly_protocol::store::{Command, HistoryVersion, Protocol, Revision};
use serde_json::{Value, json};

#[test]
fn original_and_compact_footprints_include_unselected_entries_not_the_old_selection() {
    let mut grant = grant(2, 1);
    grant.summary.head = None;
    let mut steps = run(1);
    steps[1]["metadata"] = json!({"format":"raw","value":["placeholder"]});
    let mut entries = [
        entry(1, &steps[0]),
        entry(2, &steps[1]).replace("\"placeholder\"", "1e15,-0"),
    ];
    let mut expanded = steps[1].clone();
    expanded["metadata"]["value"] = json!([1e15, -0.0]);
    expanded["attribution"] = Value::Null;
    let mut header: Value = serde_json::from_str(&grant.header).expect("header");
    for name in ["forked_from", "workspace", "name"] {
        header[name] = Value::Null;
    }
    let compact = header.to_string().len() + entries[0].len() + entry(2, &expanded).len() + 3;
    for pad in ["", " ".repeat(200).as_str()] {
        entries[1].push_str(pad);
        let raw = grant.header.len() + entries[0].len() + entries[1].len() + 3;
        assert_eq!(raw < compact, pad.is_empty());
        let live = Recording::load(&grant, &entries).expect("valid raw input");
        assert_eq!(live.space.original, MAX_SNAPSHOT_BYTES - raw);
        assert_eq!(live.space.compact, MAX_SNAPSHOT_BYTES - compact);
    }
}

#[test]
fn charge_the_actual_answer_and_largest_end_even_when_completion_would_fit() {
    let mut answer = json!({"kind":"assistant","tool_calls":[],"text":"ok"});
    let grant = grant(1, 2);
    let mut live = load(&grant, &run(1)[..1]);
    let change = commit(&grant, &answer, 99);
    let original = entry(2, &answer).len() + 1;
    answer["attribution"] = Value::Null;
    answer["metadata"] = Value::Null;
    let compact = entry(2, &answer).len() + 1;
    assert!(compact > original);
    let end = future(
        100,
        json!({"kind":"end","run_id":id(1),"disposition":"interrupted"}),
    );
    let needed = end.len() + 1 + selection_bytes(Some(id(100)), 100);
    exact(
        &mut live,
        &change,
        2,
        original + needed,
        compact + needed,
        Refusal::Capacity,
    );
}

#[test]
fn new_input_and_steering_leave_space_for_a_maximum_record_and_closure() {
    let mut steps = run(2);
    for i in [0, 7] {
        steps[i]["text"] = json!("\0".repeat(65_536));
        let change = commit(&grant(i, 3), &steps[i], 8);
        let mut live = load(&grant(i, 3), &steps[..i]);
        let end = future(
            10,
            json!({"kind":"end","run_id":id(1),"disposition":"interrupted"}),
        );
        let total = entry(i + 1, &steps[i]).len()
            + 1
            + MAX_RECORD_BYTES
            + 1
            + end.len()
            + 1
            + selection_bytes(Some(id(10)), 10);
        exact(&mut live, &change, 3, total, total, Refusal::Capacity);
    }
}

#[test]
fn ordered_batch_prices_full_result_records_and_never_both_result_and_ack() {
    for bounds in [vec![MAX_OUTPUT_BYTES], vec![1, 8], vec![448; 32]] {
        let mut steps = run(bounds.len());
        steps[2]["max_output_bytes"] = json!(bounds);
        let grant = grant(2, (2 * bounds.len() + 3) as u32);
        let change = commit(&grant, &steps[2], 3);
        let mut live = load(&grant, &steps[..2]);
        let mut bytes = entry(3, &steps[2]).len() + 1;
        for (index, &size) in bounds.iter().enumerate() {
            let seq = 4 + index * 2;
            let dispatch = future(seq, steps[seq - 1].clone());
            // Include escaped JSON, and the single-byte numeric case.
            let mut result = steps[seq].clone();
            result["output"] = match size {
                1 => json!(0),
                8 => json!("\0"),
                _ => json!("x".repeat(size - 2)),
            };
            assert_eq!(result["output"].to_string().len(), size);
            bytes += dispatch.len() + 1 + future(seq + 1, result).len() + 1;
        }
        let last = 2 * bounds.len() + 5;
        let end = future(
            last,
            json!({"kind":"end","run_id":id(1),"disposition":"interrupted"}),
        );
        bytes +=
            MAX_RECORD_BYTES + 1 + end.len() + 1 + selection_bytes(Some(id(last)), last as u64);
        exact(
            &mut live,
            &change,
            last - 2,
            bytes,
            bytes,
            Refusal::Capacity,
        );
    }
}

#[test]
fn selection_only_changes_still_cost_a_commit_and_the_new_selection() {
    let steps = run(1);
    let mut view = grant(steps.len(), 1);
    view.summary.head = None;
    let mut live = load(&view, &steps);
    let mut change = commit(&view, &steps[0], u64::MAX);
    let Command::Commit { head, entries, .. } = &mut change else {
        unreachable!()
    };
    *head = Some(id(steps.len()));
    entries.clear();
    live.space.entries = 0;
    live.space.original = selection_bytes(*head, u64::MAX);
    assert_eq!(live.check(&change), Ok(()));
    live.space.original -= 1;
    assert_eq!(live.check(&change), Err(Refusal::Capacity));
    view.guaranteed_commits = 0;
    assert_eq!(load(&view, &steps).check(&change), Err(Refusal::Capacity));
}

#[test]
fn any_one_compact_future_entry_can_be_quoted_in_a_commit_frame() {
    let mut next = commit(&grant(1, 1), &run(1)[1], u64::MAX);
    let Command::Commit {
        entries,
        base_revision,
        ..
    } = &mut next
    else {
        unreachable!()
    };
    *base_revision = Revision(u64::MAX - 1);
    // Compact history has no raw control characters. Quotes and backslashes
    // at most double its bytes; measure the envelope with maximum counters.
    let mut data =
        json!({"kind":"assistant","text":"","tool_calls":[],"attribution":null,"metadata":null});
    let make =
        |data| future(2, data).replace("\"sequence\":2", &format!("\"sequence\":{}", u64::MAX));
    let size = MAX_RECORD_BYTES - make(data.clone()).len();
    data["text"] = json!(format!("{}{}", "\\".repeat(size / 2), "x".repeat(size % 2)));
    entries[0] = make(data);
    assert_eq!(entries[0].len(), MAX_RECORD_BYTES);
    let quoted = serde_json::to_vec(&entries[0])
        .expect("quoted record")
        .len();
    let request = Protocol::V2(HistoryVersion::V2)
        .request(u32::MAX, next)
        .expect("maximum assistant");
    let frame = request.encode().expect("maximum frame");
    let envelope = frame.len() - quoted;
    assert!(envelope + 2 * MAX_RECORD_BYTES + 2 <= moly_protocol::store::MAX_FRAME_BYTES);
}

fn selection_bytes(head: Option<EntryId>, revision: u64) -> usize {
    json!({"type":"selection","head":head,"revision":revision})
        .to_string()
        .len()
        + 1
}

fn future(sequence: usize, data: Value) -> String {
    entry(sequence, &data).replace(
        "\"timestamp_ms\":0",
        &format!("\"timestamp_ms\":{}", u64::MAX),
    )
}

// Keep tests in ordinary CI small. Account for older unselected branches
// by setting just one residual counter at a time, not by changing any limits.
fn exact(
    live: &mut Recording,
    change: &Command,
    entries: usize,
    raw: usize,
    compact: usize,
    refusal: Refusal,
) {
    let mut exact = live.space;
    exact.entries = entries;
    exact.original = raw;
    exact.compact = compact;
    live.space = exact;
    assert_eq!(live.check(change), Ok(()));
    for i in 0..3 {
        live.space = exact;
        match i {
            0 => live.space.entries -= 1,
            1 => live.space.original -= 1,
            _ => live.space.compact -= 1,
        }
        assert_eq!(live.check(change).as_ref(), Err(&refusal), "counter {i}");
    }
}

#[test]
fn recovery_can_preserve_a_shorter_root_selection() {
    let steps = run(1);
    let mut grant = grant(4, 2);
    grant.summary.head = None;
    let mut open = load(&grant, &steps[..4]);
    let mut ack = commit(
        &grant,
        &json!({"kind":"acknowledge","dispatch_id":id(4)}),
        5,
    );
    let Command::Commit { head, entries, .. } = &mut ack else {
        unreachable!()
    };
    *head = None;
    let end = future(
        6,
        json!({"kind":"end","disposition":"interrupted","run_id":id(1)}),
    );
    let total = entries[0].len() + 1 + end.len() + 1 + selection_bytes(None, 6);
    exact(&mut open, &ack, 2, total, total, Refusal::RecoveryCapacity);
}
