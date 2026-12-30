//! Offline recovery previews for synthetic, revision-pinned trees.
use super::{Recording, Refusal};
use moly_protocol::SessionId;
use moly_protocol::history::v2::{
    ConversationHistory, Disposition, EntryData, HistoryEntry, HistoryRecord,
};
use moly_protocol::store::{Availability, Claim, Command, Grant, OperationId, Revision, Summary};
use std::collections::BTreeMap;

struct Runs {
    grant: Grant,
    entries: Vec<String>,
    records: BTreeMap<u64, HistoryEntry>,
}

fn runs(last: u64, head: Option<u64>, commits: u32) -> Runs {
    let raw = include_str!("runs.jsonl");
    let history = ConversationHistory::from_jsonl(raw).expect("synthetic history");
    let mut lines = raw.lines();
    let header = lines.next().expect("fixture header").to_owned();
    // MSSP reads, unlike the portable fixture, are in logical order.
    let mut prefix = BTreeMap::new();
    let mut records = BTreeMap::new();
    for (entry, line) in history.entries.into_iter().zip(lines) {
        if entry.sequence <= last {
            prefix.insert(entry.sequence, line.to_owned());
        }
        records.insert(entry.sequence, entry);
    }
    let grant = Grant {
        summary: Summary {
            session_id: history.header.session_id,
            revision: Revision(last),
            head: head.map(|seq| records[&seq].id),
            count: prefix.len() as u32,
            availability: Availability::InUse,
        },
        header,
        claim: Claim(SessionId::new().0),
        guaranteed_commits: commits,
    };
    Runs {
        grant,
        entries: prefix.into_values().collect(),
        records,
    }
}

impl Runs {
    fn check(&self, revision: u64, head: Option<u64>, append: &[u64]) -> Result<(), Refusal> {
        let mut recording = Recording::load(&self.grant, &self.entries).expect("valid prefix");
        recording.check(&Command::Commit {
            session_id: self.grant.summary.session_id,
            claim: self.grant.claim,
            operation_id: OperationId(SessionId::new().0),
            base_revision: self.grant.summary.revision,
            revision: Revision(revision),
            head: head.map(|seq| self.records[&seq].id),
            entries: append
                .iter()
                .map(|seq| {
                    serde_json::to_string(&HistoryRecord::Entry(self.records[seq].clone()))
                        .expect("fixture record")
                })
                .collect(),
        })
    }
}

#[test]
fn admission_and_first_dispatch_can_share_a_commit_but_not_an_entry() {
    let proposal = runs(2, Some(2), 6);
    assert_eq!(proposal.check(4, Some(4), &[3, 4]), Ok(()));
    assert_eq!(proposal.check(3, Some(3), &[3]), Err(Refusal::Capacity));
    assert_eq!(
        runs(2, Some(2), 5).check(4, Some(4), &[3, 4]),
        Err(Refusal::Capacity)
    );
    assert_eq!(proposal.check(u64::MAX - 5, Some(4), &[3, 4]), Ok(()));
    assert_eq!(
        proposal.check(u64::MAX - 4, Some(4), &[3, 4]),
        Err(Refusal::Capacity)
    );
    for head in [None, Some(1)] {
        assert_eq!(
            runs(2, head, 6).check(4, Some(4), &[3, 4]),
            Err(Refusal::Invalid)
        );
        assert_eq!(proposal.check(4, head, &[3, 4]), Err(Refusal::Invalid));
    }
    assert_eq!(proposal.check(6, Some(6), &[3, 6]), Err(Refusal::Invalid));
    assert_eq!(
        runs(3, Some(3), 6).check(5, Some(5), &[4, 5]),
        Err(Refusal::Invalid)
    );
}

#[test]
fn neither_rewinding_nor_starting_elsewhere_settles_hidden_evidence() {
    // Failed but unacknowledged, dispatched, acknowledged but still open.
    for last in [15, 24, 25] {
        let root = runs(last, None, 8);
        assert_eq!(root.check(31, Some(31), &[31]), Err(Refusal::Invalid));
        assert_eq!(root.check(31, Some(10), &[]), Err(Refusal::Invalid));
        let sibling = runs(last, Some(10), 8);
        assert_eq!(sibling.check(31, None, &[]), Err(Refusal::Invalid));
    }
    let settled = runs(26, None, 3);
    assert_eq!(settled.check(31, Some(31), &[31]), Ok(()));
    assert_eq!(settled.check(31, Some(10), &[]), Ok(()));
}

#[test]
fn acknowledgment_is_not_a_head_change_or_permission_to_resume() {
    let open = runs(24, Some(24), 8);
    assert_eq!(open.check(26, Some(26), &[26]), Err(Refusal::Invalid));
    assert_eq!(open.check(25, Some(25), &[25]), Err(Refusal::Invalid));
    assert_eq!(open.check(25, Some(24), &[25]), Ok(()));

    let acknowledged = runs(25, Some(24), 8);
    assert_eq!(acknowledged.check(26, Some(26), &[26]), Ok(()));

    // Even selecting the exact dispatch cannot reopen it for a late result.
    for last in [25, 26] {
        let mut old = runs(last, Some(24), 8);
        let dispatch_id = old.records[&24].id;
        let reply = old.records.get_mut(&31).expect("new entry");
        reply.parent_id = Some(dispatch_id);
        reply.data = EntryData::ToolResult {
            dispatch_id,
            output: serde_json::Value::Null,
        };
        assert_eq!(old.check(31, Some(31), &[31]), Err(Refusal::Invalid));
    }
}

#[test]
fn a_full_revision_blocks_recovery_before_a_new_command_is_representable() {
    let mut closed = runs(15, None, 1);
    closed.grant.summary.revision = Revision(u64::MAX);
    let view = Recording::load(&closed.grant, &closed.entries).expect("still inspectable");
    assert_eq!(
        view.history.inspect().expect("valid").unacknowledged,
        Some(closed.records[&14].id)
    );
    // No advancing revision exists, even with a commit to spare.
    assert_eq!(view.recovery_revision(), Err(Refusal::RecoveryCapacity));
    assert_eq!(
        closed.check(u64::MAX, None, &[16]),
        Err(Refusal::RecoveryCapacity)
    );

    for (last, remaining, expected) in [
        (15, 1, Ok(Some(u64::MAX))),             // acknowledgment only
        (24, 1, Err(Refusal::RecoveryCapacity)), // acknowledgment plus closure
        (24, 2, Ok(Some(u64::MAX))),
        (25, 1, Ok(Some(u64::MAX))), // closure only
        (26, 0, Ok(None)),           // settled
    ] {
        let mut fixture = runs(last, None, 1);
        fixture.grant.summary.revision = Revision(u64::MAX - remaining);
        let view = Recording::load(&fixture.grant, &fixture.entries).expect("inspectable");
        assert_eq!(view.recovery_revision(), expected);
    }
}

#[test]
fn separate_recovery_reserves_only_the_remaining_interrupted_end() {
    // An admitted but undispatched batch needs neither results nor acknowledgment.
    let mut admitted = runs(23, Some(23), 1);
    admitted.records.get_mut(&26).expect("end").parent_id = admitted.grant.summary.head;
    assert_eq!(admitted.check(u64::MAX, Some(26), &[26]), Ok(()));

    for head in [None, Some(15)] {
        let open = runs(24, head, 2);
        assert_eq!(open.check(u64::MAX - 1, head, &[25]), Ok(()));
        assert_eq!(
            open.check(u64::MAX, head, &[25]),
            Err(Refusal::RecoveryCapacity)
        );
        assert_eq!(
            runs(24, head, 1).check(25, head, &[25]),
            Err(Refusal::RecoveryCapacity)
        );

        let acknowledged = runs(25, head, 1);
        assert_eq!(acknowledged.check(u64::MAX, head, &[26]), Ok(()));
        assert_eq!(acknowledged.check(u64::MAX, Some(26), &[26]), Ok(()));
        assert_eq!(
            runs(25, head, 0).check(26, head, &[26]),
            Err(Refusal::RecoveryCapacity)
        );
    }
}

#[test]
fn combined_recovery_spends_one_commit_without_reserving_another_run() {
    let hidden = runs(24, Some(15), 1);
    assert_eq!(hidden.check(u64::MAX, Some(15), &[25, 26]), Ok(()));
    assert_eq!(hidden.check(u64::MAX, Some(26), &[25, 26]), Ok(()));
    assert_eq!(hidden.check(26, Some(10), &[25, 26]), Err(Refusal::Invalid));
    assert_eq!(
        runs(24, None, 0).check(26, None, &[25, 26]),
        Err(Refusal::RecoveryCapacity)
    );
}

#[test]
fn failure_or_cancellation_must_leave_room_for_post_close_acknowledgment() {
    for disposition in [Disposition::Failed, Disposition::Cancelled] {
        let mut active = runs(14, Some(14), 2);
        active.records.get_mut(&15).expect("end").data = EntryData::End {
            run_id: active.records[&11].id,
            disposition,
        };
        assert_eq!(active.check(u64::MAX - 1, Some(15), &[15]), Ok(()));
        assert_eq!(
            active.check(u64::MAX, Some(15), &[15]),
            Err(Refusal::Capacity)
        );
        active.grant.guaranteed_commits = 1;
        assert_eq!(active.check(15, Some(15), &[15]), Err(Refusal::Capacity));
    }

    let closed = runs(15, None, 1);
    assert_eq!(closed.check(u64::MAX, None, &[16]), Ok(()));
    assert_eq!(
        runs(15, None, 0).check(16, None, &[16]),
        Err(Refusal::RecoveryCapacity)
    );
}

#[test]
fn load_requires_the_pinned_snapshot_even_for_an_unselected_branch() {
    let mut fixture = runs(24, Some(15), 0);
    let grant = &mut fixture.grant;
    let entries = &mut fixture.entries;
    assert!(Recording::load(grant, entries).is_ok());
    let invalid = |grant: &Grant, entries: &[String]| {
        assert_eq!(
            Recording::load(grant, entries).err(),
            Some(Refusal::Invalid)
        );
    };
    let claim = grant.claim;
    grant.claim = Claim(Default::default());
    invalid(grant, entries);
    grant.claim = claim;
    let pinned = grant.summary.clone();
    grant.summary.availability = Availability::Available;
    invalid(grant, entries);
    grant.summary = pinned.clone();
    grant.summary.session_id = SessionId::new();
    invalid(grant, entries);
    grant.summary = pinned.clone();
    grant.summary.head = Some(fixture.records[&25].id);
    invalid(grant, entries);
    grant.summary = pinned.clone();
    grant.summary.revision = Revision(23);
    invalid(grant, entries);
    grant.summary = pinned;
    invalid(grant, &entries[..entries.len() - 1]);
    entries.swap(0, 1);
    invalid(grant, entries);
    entries.swap(0, 1);

    // Locally valid dispatch, but for a batch on the wrong branch.
    let mut dispatch = fixture.records[&24].clone();
    dispatch.data = EntryData::Dispatch {
        assistant_id: fixture.records[&12].id,
        call_index: 0,
    };
    *entries.last_mut().expect("dispatch") =
        serde_json::to_string(&HistoryRecord::Entry(dispatch)).expect("fixture record");
    invalid(grant, entries);
}
