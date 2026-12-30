//! Single-step previews from synthetic live prefixes, without activation.
use super::{Recording, Refusal};
use moly_protocol::SessionId;
use moly_protocol::history::EntryId;
use moly_protocol::store::{Availability, Claim, Command, Grant, OperationId, Revision, Summary};
use serde_json::{Value, json};

pub(super) fn id(n: usize) -> EntryId {
    EntryId(
        format!("00000000-0000-4000-8000-{n:012}")
            .parse()
            .expect("synthetic UUID"),
    )
}

pub(super) fn run(calls: usize) -> Vec<Value> {
    let tools: Vec<_> = (0..calls)
        .map(|i| json!({"id":format!("c{i}"), "name":"echo", "arguments":{}}))
        .collect();
    let mut steps = vec![
        json!({"kind":"start", "text":"x"}),
        json!({"kind":"assistant", "text":null, "tool_calls":tools}),
        json!({"kind":"admit", "assistant_id":id(2), "max_output_bytes":vec![4; calls]}),
    ];
    for i in 0..calls {
        steps.push(json!({"kind":"dispatch", "assistant_id":id(2), "call_index":i}));
        steps.push(json!({"kind":"tool_result", "dispatch_id":id(steps.len()), "output":null}));
    }
    steps.extend([
        json!({"kind":"steer", "text":"y"}),
        json!({"kind":"assistant", "text":"", "tool_calls":[]}),
        json!({"kind":"end", "run_id":id(1), "disposition":"completed"}),
    ]);
    steps
}

fn head(count: usize) -> Option<EntryId> {
    (count != 0).then(|| id(count))
}

pub(super) fn entry(sequence: usize, data: &Value) -> String {
    json!({"type":"entry", "id":id(sequence), "parent_id":head(sequence - 1),
        "sequence":sequence, "timestamp_ms":0, "data":data})
    .to_string()
}

pub(super) fn grant(count: usize, guaranteed_commits: u32) -> Grant {
    let session_id = SessionId(id(100).0);
    Grant {
        summary: Summary {
            session_id,
            revision: Revision(count as u64),
            head: head(count),
            count: count as u32,
            availability: Availability::InUse,
        },
        header: json!({"type":"session", "format_version":2, "session_id":session_id,
            "created_at_ms":0, "scope":"full_tree"})
        .to_string(),
        claim: Claim(id(101).0),
        guaranteed_commits,
    }
}

pub(super) fn load(grant: &Grant, prefix: &[Value]) -> Recording {
    let entries: Vec<_> = prefix
        .iter()
        .enumerate()
        .map(|(i, data)| entry(i + 1, data))
        .collect();
    Recording::load(grant, &entries).expect("valid live prefix")
}

pub(super) fn commit(grant: &Grant, next: &Value, revision: u64) -> Command {
    let sequence = grant.summary.count as usize + 1;
    Command::Commit {
        session_id: grant.summary.session_id,
        claim: grant.claim,
        operation_id: OperationId(id(1000 + sequence).0),
        base_revision: grant.summary.revision,
        revision: Revision(revision),
        head: Some(id(sequence)),
        entries: vec![entry(sequence, next)],
    }
}

fn boundary(prefix: &[Value], next: &Value, needed: u32) {
    let exact = grant(prefix.len(), needed);
    let mut live = load(&exact, prefix);
    // A sparse commit costs one, but future sequences must clear its new revision.
    let last = u64::MAX - u64::from(needed - 1);
    if last < u64::MAX {
        assert_eq!(
            live.check(&commit(&exact, next, last + 1)),
            Err(Refusal::Capacity)
        );
    }
    let change = commit(&exact, next, last);
    let tip = prefix.len();
    assert_eq!(live.check(&change), Ok(()), "after {tip}, need {needed}");
    assert_eq!(live.check(&change), Ok(()), "preview spent capacity");

    let short = grant(prefix.len(), needed - 1);
    let change = commit(&short, next, prefix.len() as u64 + 1);
    assert_eq!(load(&short, prefix).check(&change), Err(Refusal::Capacity));
}

#[test]
fn every_step_rechecks_only_the_remaining_batch_and_continuation() {
    for calls in [1, 2, 32] {
        let steps = run(calls);
        let last_result = 3 + 2 * calls;
        boundary(&[], &steps[0], 3);
        // A proposal can still be declined without admitting any calls.
        boundary(&steps[..1], &steps[1], 2);
        for i in 2..last_result {
            // Admission through the last result, then one assistant and one end.
            boundary(&steps[..i], &steps[i], (last_result - i) as u32 + 2);
        }
        boundary(&steps[..last_result], &steps[last_result], 3);
        boundary(&steps[..last_result + 1], &steps[last_result + 1], 2);
        boundary(&steps[..last_result + 2], &steps[last_result + 2], 1);
    }
}

#[test]
fn result_must_fit_its_own_admitted_bound() {
    let mut steps = run(2);
    steps[2]["max_output_bytes"] = json!([5, 4]);
    let grant = grant(6, 3);
    let mut live = load(&grant, &steps[..6]);
    steps[6]["output"] = json!(false);
    assert!(live.check(&commit(&grant, &steps[6], 7)).is_err());
    steps[6]["output"] = json!(true);
    assert_eq!(live.check(&commit(&grant, &steps[6], 7)), Ok(()));
}

#[test]
fn steering_cannot_spend_the_last_answer_or_terminal_slot() {
    let steps = run(2);
    let prefix = &steps[..7];
    for remaining in [1, 2] {
        let grant = grant(prefix.len(), remaining);
        let mut live = load(&grant, prefix);
        assert_eq!(
            live.check(&commit(&grant, &steps[7], 8)),
            Err(Refusal::Capacity)
        );
        if remaining == 2 {
            assert_eq!(live.check(&commit(&grant, &steps[8], 8)), Ok(()));
        }
        for disposition in ["failed", "cancelled"] {
            let end = json!({"kind":"end", "run_id":id(1), "disposition":disposition});
            assert_eq!(live.check(&commit(&grant, &end, 8)), Ok(()));
        }
    }
}

#[test]
fn model_requires_the_selected_ready_tip_and_two_more_commits_and_revisions() {
    let steps = run(2);
    for count in 0..=steps.len() {
        let prefix = &steps[..count];
        if !matches!(count, 1 | 7 | 8) {
            let live = load(&grant(count, 100), prefix);
            assert_eq!(live.check_model(), Err(Refusal::Invalid));
            continue;
        }
        for (commits, space, expected) in [
            (2, 2, Ok(())),
            (1, 2, Err(Refusal::Capacity)),
            (2, 1, Err(Refusal::Capacity)),
        ] {
            let mut grant = grant(count, commits);
            grant.summary.revision = Revision(u64::MAX - space);
            assert_eq!(load(&grant, prefix).check_model(), expected);
        }
    }
    let mut stale = grant(7, 100);
    stale.summary.head = Some(id(1));
    let mut live = load(&stale, &steps[..7]);
    assert_eq!(live.check_model(), Err(Refusal::Invalid));
    assert_eq!(
        live.check(&commit(&stale, &steps[8], 8)),
        Err(Refusal::Invalid)
    );
}

#[test]
fn reject_mismatched_session_claim_base_and_unchecked_records_without_spending() {
    let grant = grant(1, 2);
    let steps = run(1);
    let mut live = load(&grant, &steps[..1]);
    let proposal = commit(&grant, &steps[1], 2);
    for fault in 0..6 {
        let mut wrong = proposal.clone();
        let Command::Commit {
            session_id,
            claim,
            base_revision,
            entries,
            ..
        } = &mut wrong
        else {
            unreachable!()
        };
        match fault {
            0 => *session_id = SessionId(id(102).0),
            1 => *claim = Claim(id(103).0),
            2 => *base_revision = Revision(0),
            3 => entries[0].push('\n'),
            4 => entries[0] = entries[0].replace("\"text\":null", "\"text\":null,\"text\":null"),
            _ => entries[0] = " ".repeat(moly_protocol::history::MAX_RECORD_BYTES) + &entries[0],
        }
        assert_eq!(live.check(&wrong), Err(Refusal::Invalid));
        assert_eq!(live.check(&proposal), Ok(()));
    }
}

#[test]
fn ample_capacity_does_not_authorize_invalid_transitions() {
    let steps = run(2);
    // Reparent each attempted step to the selected tip, with a fresh entry ID.
    for (tip, next) in [
        (1, 8),   // early steer
        (2, 4),   // no admission
        (3, 6),   // skipped call
        (4, 6),   // overlapping dispatch
        (5, 8),   // mid-batch steer
        (5, 9),   // missing result
        (6, 5),   // wrong dispatch
        (7, 10),  // no final answer
        (8, 8),   // double steer
        (9, 9),   // second answer
        (10, 10), // double close
    ] {
        let grant = grant(tip, 100);
        let mut live = load(&grant, &steps[..tip]);
        let change = commit(&grant, &steps[next - 1], tip as u64 + 1);
        assert_eq!(
            live.check(&change),
            Err(Refusal::Invalid),
            "{tip} -> {next}"
        );
    }
}
