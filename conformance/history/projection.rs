//! Candidate model context from synthetic v2 evidence, without activation.
use super::reconstruction::{Blocked, project};
use moly_protocol::history::v2::{ConversationHistory, Disposition, EntryData, HistoryEntry};
use moly_protocol::history::{HistoryError, ProviderData};
use serde_json::json;

pub(super) fn entry(history: &ConversationHistory, sequence: u64) -> &HistoryEntry {
    history
        .entries
        .iter()
        .find(|e| e.sequence == sequence)
        .expect("fixture entry")
}

pub(super) fn entry_mut(history: &mut ConversationHistory, sequence: u64) -> &mut HistoryEntry {
    history
        .entries
        .iter_mut()
        .find(|e| e.sequence == sequence)
        .expect("fixture entry")
}

pub(super) fn fixture(last: u64, head: Option<u64>) -> ConversationHistory {
    let mut history =
        ConversationHistory::from_jsonl(include_str!("runs.jsonl")).expect("v2 fixture");
    history.entries.retain(|e| e.sequence <= last);
    history.selection.head = head.map(|seq| entry(&history, seq).id);
    history
}

// Pin promotion and correlation independently of the projection's traversal.
// Compare payloads without including their contents in failure diagnostics.
pub(super) fn assert_projection(history: &ConversationHistory, sequences: &[u64], calls: &[&str]) {
    let candidate = project(history).expect("settled boundary");
    assert_eq!(candidate.session_id, history.header.session_id);
    assert_eq!(candidate.revision, history.selection.revision);
    assert_eq!(candidate.head, history.selection.head);
    assert_eq!(candidate.messages.len(), sequences.len());
    let mut users = candidate.users.iter();
    let mut sources = candidate.assistants.iter();
    let mut calls = calls.iter();
    for (position, &sequence) in sequences.iter().enumerate() {
        let raw = entry(history, sequence);
        let expected = match &raw.data {
            EntryData::Start { text } | EntryData::Steer { text } => {
                let source = users.next().expect("user source");
                assert_eq!(source.position, position);
                assert!(std::ptr::eq(source.entry, raw), "wrong user source");
                json!({"kind":"user", "text":text})
            }
            EntryData::Assistant {
                text,
                tool_calls,
                metadata,
                attribution,
            } => {
                let source = sources
                    .next()
                    .expect("assistant source even without attribution");
                assert_eq!(source.position, position);
                assert_eq!(source.entry_id, raw.id);
                assert!(json!(source.attribution) == json!(attribution));
                json!({"kind":"assistant", "text":text, "tool_calls":tool_calls, "metadata":metadata})
            }
            EntryData::ToolResult { output, .. } => {
                let call_id = calls.next().expect("expected correlation");
                json!({"kind":"tool_result", "call_id":call_id, "output":output})
            }
            _ => panic!("administrative entry {sequence}"),
        };
        assert!(
            json!(candidate.messages[position]) == expected,
            "entry {sequence}"
        );
    }
    assert!(users.next().is_none() && sources.next().is_none() && calls.next().is_none());
}

#[test]
fn only_selected_runs_contribute_and_only_completed_runs_promote_model_output() {
    let mut history = fixture(26, None);
    assert_projection(&history, &[], &[]);
    let calls = &["call-a", "call-b"];
    history.selection.head = Some(entry(&history, 10).id);
    assert_projection(&history, &[1, 2, 5, 7, 8, 9], calls);
    history.selection.head = Some(entry(&history, 15).id);
    assert_projection(&history, &[1, 2, 5, 7, 8, 9, 11], calls);
    history.selection.head = Some(entry(&history, 26).id);
    assert_projection(&history, &[1, 2, 5, 7, 8, 9, 21], calls);
}

#[test]
fn identical_user_messages_can_come_from_different_entries_and_branches() {
    let mut history = fixture(26, Some(15));
    for e in &mut history.entries {
        if let EntryData::Start { text } | EntryData::Steer { text } = &mut e.data {
            *text = "same".into();
            e.timestamp_ms = 0;
        }
    }
    history.entries.reverse();
    let mut sibling = history.clone();
    sibling.selection.head = Some(entry(&sibling, 26).id);
    let calls = &["call-a", "call-b"];
    assert_projection(&history, &[1, 2, 5, 7, 8, 9, 11], calls);
    assert_projection(&sibling, &[1, 2, 5, 7, 8, 9, 21], calls);
    let a = project(&history).expect("failed branch");
    let b = project(&sibling).expect("interrupted branch");
    assert!(a.messages == b.messages);
    assert_ne!(a.users[2].entry.id, b.users[2].entry.id);
}

#[test]
fn call_ids_can_repeat_in_another_completed_run_and_again_in_its_next_batch() {
    // Join the two sibling batches into a completed run following entry 10.
    let mut history = fixture(31, Some(31));
    history.entries.retain(|e| !matches!(e.sequence, 16 | 21));
    for (dispatch, result) in [(14, 15), (24, 25)] {
        entry_mut(&mut history, result).data = EntryData::ToolResult {
            dispatch_id: entry(&history, dispatch).id,
            output: json!(result),
        };
    }
    entry_mut(&mut history, 22).parent_id = Some(entry(&history, 15).id);
    entry_mut(&mut history, 26).parent_id = Some(entry(&history, 25).id);
    entry_mut(&mut history, 26).data = EntryData::Assistant {
        text: Some(String::new()),
        tool_calls: vec![],
        metadata: Some(ProviderData {
            format: "synthetic-unknown".into(),
            value: json!([null, 1]),
        }),
        attribution: None,
    };
    entry_mut(&mut history, 31).parent_id = Some(entry(&history, 26).id);
    entry_mut(&mut history, 31).data = EntryData::End {
        run_id: entry(&history, 11).id,
        disposition: Disposition::Completed,
    };
    assert_projection(
        &history,
        &[1, 2, 5, 7, 8, 9, 11, 12, 15, 22, 25, 26],
        &["call-a", "call-b", "call-a", "call-a"],
    );
}

#[test]
fn unsuccessful_closure_keeps_only_accepted_users_even_after_a_final_answer_candidate() {
    let raw = fixture(10, Some(10));
    for disposition in [
        Disposition::Interrupted,
        Disposition::Failed,
        Disposition::Cancelled,
    ] {
        for tip in [1, 2, 3, 5, 7, 8, 9] {
            let mut history = raw.clone();
            history
                .entries
                .retain(|e| e.sequence <= tip || e.sequence == 10);
            let end = entry_mut(&mut history, 10);
            end.parent_id = Some(entry(&raw, tip).id);
            end.data = EntryData::End {
                run_id: entry(&raw, 1).id,
                disposition,
            };
            assert_projection(&history, if tip >= 8 { &[1, 8] } else { &[1] }, &[]);
        }
    }
}

#[test]
fn a_later_success_cannot_promote_an_earlier_runs_provisional_evidence() {
    let mut history = fixture(11, None);
    let EntryData::End { disposition, .. } = &mut history
        .entries
        .iter_mut()
        .find(|e| e.sequence == 10)
        .expect("first end")
        .data
    else {
        panic!("fixture end");
    };
    *disposition = Disposition::Interrupted;
    let mut answer = entry(&history, 9).clone();
    let next = entry(&history, 11).id;
    let raw = fixture(15, None);
    answer.parent_id = Some(next);
    answer.id = entry(&raw, 12).id;
    answer.sequence = 12;
    let mut end = entry(&raw, 15).clone();
    end.parent_id = Some(answer.id);
    end.data = EntryData::End {
        run_id: next,
        disposition: Disposition::Completed,
    };
    history.selection.head = Some(end.id);
    history.entries.extend([answer, end]);
    assert_projection(&history, &[1, 8, 11, 12], &[]);
}

#[test]
fn projection_is_lossless_even_when_messages_alone_exceed_one_frame() {
    let mut history = fixture(10, Some(10));
    for entry in &mut history.entries {
        if let EntryData::Assistant { text, .. } = &mut entry.data {
            *text = Some("x".repeat(moly_protocol::MAX_FRAME_BYTES / 2));
        }
    }
    let messages = project(&history).expect("valid history").messages;
    assert!(
        serde_json::to_vec(&messages).expect("messages").len() > moly_protocol::MAX_FRAME_BYTES
    );
    assert_projection(&history, &[1, 2, 5, 7, 8, 9], &["call-a", "call-b"]);
}

#[test]
fn global_blockers_take_precedence_even_at_root_on_a_sibling_or_mid_run() {
    for (last, head, open, unknown) in [
        (15, None, None, Some(14)),
        (25, Some(15), Some(21), None),
        (34, Some(26), Some(31), Some(34)),
        (34, Some(9), Some(31), Some(34)),
    ] {
        let history = fixture(last, head);
        let id = |seq| entry(&history, seq).id;
        assert_eq!(
            project(&history).err(),
            Some(Blocked::Unsettled {
                open_run: open.map(id),
                unacknowledged: unknown.map(id),
            })
        );
    }
}

#[test]
fn neither_a_message_nor_an_acknowledgment_is_a_boundary() {
    let mut history = fixture(26, None);
    for seq in (1..=9).chain([16, 25]) {
        history.selection.head = Some(entry(&history, seq).id);
        assert_eq!(
            project(&history).err(),
            Some(Blocked::NotBoundary),
            "entry {seq}"
        );
    }
}

#[test]
fn invalid_unselected_evidence_precedes_global_and_selection_checks() {
    let mut history = fixture(34, Some(9));
    entry_mut(&mut history, 24).data = EntryData::Dispatch {
        assistant_id: entry(&history, 12).id,
        call_index: 0,
    };
    assert_eq!(
        project(&history).err(),
        Some(Blocked::Invalid(HistoryError::InvalidReference))
    );

    let mut history = fixture(26, None);
    entry_mut(&mut history, 7).data = EntryData::ToolResult {
        dispatch_id: entry(&history, 4).id,
        output: json!(null),
    };
    assert_eq!(
        project(&history).err(),
        Some(Blocked::Invalid(HistoryError::InvalidReference))
    );

    let mut history = fixture(26, None);
    entry_mut(&mut history, 5).data = EntryData::ToolResult {
        dispatch_id: entry(&history, 4).id,
        output: json!(false), // One byte over the admitted bound for null.
    };
    assert_eq!(
        project(&history).err(),
        Some(Blocked::Invalid(HistoryError::LimitExceeded))
    );
}
