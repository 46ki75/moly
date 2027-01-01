//! Source evidence and independent synthetic copies, not a fork operation.
use super::{Failure, Fixture, Refusal, SessionId, id, project};
use crate::tests::Test;
use moly_protocol::history::v2::ConversationHistory;
use serde_json::json;

pub(super) fn records(last: u64) -> Vec<String> {
    let raw = include_str!("../history/runs.jsonl");
    let history = ConversationHistory::from_jsonl(raw).expect("fixture");
    let mut entries: Vec<_> = history
        .entries
        .iter()
        .zip(raw.lines().skip(1))
        .filter(|(entry, _)| entry.sequence <= last)
        .collect();
    entries.sort_unstable_by_key(|(entry, _)| entry.sequence);
    entries
        .into_iter()
        .map(|(_, line)| format!("\t{line} "))
        .collect()
}

#[tokio::test]
async fn fork_requires_a_settled_source_and_a_between_run_selection() -> Test {
    for (last, head) in [
        (11, None),     // virtual root selected, run still open
        (15, Some(10)), // failed sibling, still awaiting acknowledgment
        (25, Some(15)), // acknowledged sibling, still open
        (34, Some(26)), // dispatch on another branch
        (26, Some(9)),  // final answer but not the end
        (26, Some(16)), // administrative leaf
    ] {
        let source = Fixture::seed_at(&records(last), head.map(id)).await?;
        let mut writer = source.open().await?;
        assert!(matches!(
            writer.fork_evidence(),
            Err(Failure::Refused(Refusal::Invalid))
        ));
        writer.release().await?;
    }
    Ok(())
}

#[tokio::test]
async fn fork_keeps_each_acknowledgment_in_a_chain_of_runs() -> Test {
    let mut entries = records(26);
    // Reparent the interrupted run at the prior end, not at its acknowledgment.
    let mut start: serde_json::Value = serde_json::from_str(&entries[16])?;
    start["parent_id"] = json!(id(15));
    entries[16] = start.to_string();
    let source = Fixture::seed_at(&entries, Some(id(26))).await?;
    let mut writer = source.open().await?;
    assert!(writer.fork_evidence()?.entries == entries);
    writer.release().await?;
    Ok(())
}

#[tokio::test]
async fn independent_copy_preserves_exact_selected_runs_and_only_their_acknowledgments() -> Test {
    // The failed run's acknowledgment follows its end. The interrupted
    // run's acknowledgment precedes its end. Neither is on the ancestry.
    let records = records(26);
    for (head, extra) in [
        (None, 0..0),
        (Some(10), 0..0),
        (Some(15), 10..16),
        (Some(26), 16..22),
    ] {
        let selected = head.map(id);
        let source = Fixture::seed_at(&records, selected).await?;
        let mut writer = source.open().await?;
        let original = project(&writer.view.recording.history).expect("settled source");
        let inputs: Vec<_> = original
            .users
            .iter()
            .map(|s| (s.position, s.entry.id))
            .collect();
        let messages = original.messages;
        let evidence = writer.fork_evidence()?;
        assert_eq!(evidence.origin.session_id, source.session_id);
        assert_eq!(evidence.origin.entry_id, selected);
        let mut expected = Vec::new();
        if head.is_some() {
            expected.extend_from_slice(&records[..10]);
            expected.extend_from_slice(&records[extra]);
        }
        assert!(evidence.entries == expected);

        // Seed a separate private Store from the evidence alone. This fixture
        // fits one commit and does not model atomic publication or deletion.
        let fork_id = SessionId::new();
        let header = json!({
            "type":"session", "format_version":2, "session_id":fork_id,
            "created_at_ms":1, "scope":"full_tree", "forked_from":evidence.origin
        })
        .to_string();
        let copied: Vec<_> = evidence.entries.into_iter().map(str::to_owned).collect();
        let copy = Fixture::seed_tree(fork_id, header, &copied, selected).await?;
        assert!(writer.view.entries == records);
        writer.release().await?;

        let mut reopened = copy.open().await?;
        let history = &reopened.view.recording.history;
        assert_ne!(history.header.session_id, source.session_id);
        let origin = history
            .header
            .forked_from
            .as_ref()
            .ok_or("missing origin")?;
        assert_eq!(origin.session_id, source.session_id);
        assert_eq!(origin.entry_id, selected);
        assert_eq!(history.selection.head, selected);
        assert!(reopened.view.entries == expected);
        let candidate = project(history).expect("settled copy");
        assert!(candidate.messages == messages);
        // The copy retains entry IDs, but they now refer to a different session.
        assert_eq!(candidate.session_id, fork_id);
        assert!(
            candidate
                .users
                .iter()
                .map(|s| (s.position, s.entry.id))
                .eq(inputs)
        );
        // Forking a fork refers to this copy, not the original grandparent.
        let next = reopened.fork_evidence()?;
        assert_eq!(next.origin.session_id, fork_id);
        assert_eq!(next.origin.entry_id, selected);
        assert!(next.entries == expected);
        reopened.release().await?;
    }
    Ok(())
}
