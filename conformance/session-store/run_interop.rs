//! Full-tree run evidence across MSSP calls and ownership changes.
use super::{BRANCHED, Peer, checked, operation, with_peer};
use moly_protocol::{
    SessionId,
    history::{EntryId, v2},
    store::{Code, HistoryVersion, Protocol},
};
use serde_json::{Value, json};
use std::collections::BTreeMap;

const RUNS: &str = include_str!("../history/runs.jsonl");

struct Runs {
    id: SessionId,
    claim: Value,
    entries: BTreeMap<u32, (EntryId, &'static str)>,
}

impl Runs {
    fn acquire(peer: &mut Peer) -> Self {
        peer.protocol = Protocol::V1(HistoryVersion::V2);
        peer.call(
            "initialize",
            &json!({"protocol_version":1,"history_version":2}),
        );
        peer.configure();
        let golden = checked(v2::ConversationHistory::from_jsonl(RUNS), "run history");
        let id = golden.header.session_id;
        let mut lines = RUNS.lines();
        let header = lines.next().expect("run header");
        let create = json!({"session_id":id,"operation_id":operation(0),"header":header});
        peer.write("store.create", &create, "0");
        let owner = peer.call("store.acquire", &json!({"session_id":id}));
        assert!(owner["header"] == header);
        // Order the shuffled fixture by sequence without re-encoding the records.
        let entries = golden
            .entries
            .iter()
            .zip(lines)
            .map(|(entry, line)| {
                (
                    checked(u32::try_from(entry.sequence), "fixture sequence"),
                    (entry.id, line),
                )
            })
            .collect();
        Self {
            id,
            claim: owner["claim"].clone(),
            entries,
        }
    }

    fn changed(&self, seq: u32, field: &str, value: Value) -> String {
        let mut entry: Value = checked(serde_json::from_str(self.entries[&seq].1), "run entry");
        entry["data"][field] = value;
        entry.to_string()
    }

    fn commit(&self, base: u32, revision: u32, select: Option<u32>) -> Value {
        let head = select.map(|seq| self.entries[&seq].0);
        let entries: Vec<_> = self
            .entries
            .range(base + 1..=revision)
            .map(|(_, (_, line))| *line)
            .collect();
        json!({"session_id":self.id,"claim":self.claim,"operation_id":operation(revision),
            "base_revision":base.to_string(),"revision":revision.to_string(),"head":head,"entries":entries})
    }
}

#[test]
fn failed_offers_leave_v2_available_but_success_pins_it() {
    with_peer(|peer| {
        for (protocol, history, code) in [
            (1, 3, Code::IncompatibleVersion),
            (1, 65536, Code::InvalidParams),
            (3, 1, Code::IncompatibleVersion),
        ] {
            peer.raw_rejection(
                "initialize",
                &json!({"protocol_version":protocol,"history_version":history}),
                code,
            );
        }
        let runs = Runs::acquire(peer);
        peer.raw_rejection(
            "initialize",
            &json!({"protocol_version":1,"history_version":1}),
            Code::AlreadyInitialized,
        );
        let header = BRANCHED.lines().next().expect("v1 header");
        let wrong = json!({"session_id":runs.id,"operation_id":operation(0),"header":header});
        peer.raw_rejection("store.create", &wrong, Code::InvalidParams);
        let mut commit = runs.commit(0, 1, Some(1));
        commit["entries"] = json!([runs.changed(1, "kind", json!("user"))]);
        peer.raw_rejection("store.commit", &commit, Code::InvalidParams);
        peer.write("store.commit", &runs.commit(0, 1, Some(1)), "1");
    });
}

#[test]
fn history_v2_limits_the_number_of_calls_before_admission() {
    with_peer(|peer| {
        let runs = Runs::acquire(peer);
        let mut batch = runs.commit(0, 2, Some(2));
        batch["entries"][1] = json!(runs.changed(2, "tool_calls", json!(super::tool_calls(33))));
        peer.raw_rejection("store.commit", &batch, Code::InvalidParams);
        batch["entries"][1] = json!(runs.changed(2, "tool_calls", json!(super::tool_calls(32))));
        peer.write("store.commit", &batch, "2");
    });
}

#[test]
fn admission_order_and_per_call_budgets_survive_commit_boundaries() {
    with_peer(|peer| {
        let runs = Runs::acquire(peer);
        let session = json!({"session_id":runs.id});
        peer.write("store.commit", &runs.commit(0, 3, Some(3)), "3");
        let dispatch = runs.commit(3, 4, Some(4));
        let mut skipped = dispatch.clone();
        skipped["entries"] = json!([runs.changed(4, "call_index", json!(1))]);
        peer.reject("store.commit", &skipped, "invalid_params");
        peer.write("store.commit", &dispatch, "4");

        // Admission at 3 permits 4 and 128 compact bytes, respectively.
        let before = peer.call("store.inspect", &session);
        let batch = runs.commit(4, 7, Some(7));
        // A result for a different entry is not subject to dispatch 4's
        // four-byte budget. The correlation is invalid, not over capacity.
        let mut wrong = runs.commit(4, 5, None);
        let mut entry: Value = checked(
            serde_json::from_str(&runs.changed(5, "output", json!(false))),
            "result",
        );
        entry["parent_id"] = json!(runs.entries[&2].0);
        entry["data"]["dispatch_id"] = entry["parent_id"].clone();
        wrong["entries"] = json!([entry.to_string()]);
        peer.reject("store.commit", &wrong, "invalid_params");
        for (seq, output) in [(5, json!(false)), (7, json!("x".repeat(127)))] {
            let mut bad = batch.clone();
            bad["entries"][(seq - 5) as usize] = json!(runs.changed(seq, "output", output));
            peer.reject("store.commit", &bad, "limit_exceeded");
            assert!(
                peer.call("store.inspect", &session) == before,
                "partial batch"
            );
        }
        peer.write("store.commit", &batch, "7");
        peer.write("store.commit", &batch, "7");
        peer.reject("store.commit", &skipped, "operation_conflict");
        skipped["operation_id"] = json!(operation(8));
        peer.reject("store.commit", &skipped, "revision_conflict");
    });
}

#[test]
fn compact_output_limits_do_not_normalize_stored_numeric_lexemes() {
    with_peer(|peer| {
        let runs = Runs::acquire(peer);
        peer.write("store.commit", &runs.commit(0, 4, None), "4");
        let mut result = runs.commit(4, 5, None);
        // Same four-byte admission: 1e15 expands to 18 bytes; -0 to four.
        let entry = runs.changed(5, "output", json!("NUMBER"));
        result["entries"] = json!([entry.replace("\"NUMBER\"", "1e15")]);
        peer.reject("store.commit", &result, "limit_exceeded");
        let exact = entry.replace("\"NUMBER\"", "-0");
        result["entries"] = json!([exact]);
        peer.write("store.commit", &result, "5");
        let read = json!({"session_id":runs.id,"revision":"5","offset":4,"limit":1});
        assert!(peer.call("store.read", &read)["entries"] == result["entries"]);
        result["entries"] = json!([entry.replace("\"NUMBER\"", "-0.0")]);
        peer.reject("store.commit", &result, "operation_conflict");
    });
}

#[test]
fn selection_and_reacquisition_preserve_all_run_evidence() {
    with_peer(|peer| {
        let runs = Runs::acquire(peer);
        let session = json!({"session_id":runs.id});
        let mut base = 0;
        for (revision, head) in [
            (4, Some(4)),
            (6, Some(6)),
            (10, Some(10)),
            (15, Some(10)),
            (16, Some(10)),
            (24, Some(24)),
            (25, None),
            (26, Some(26)),
            (34, Some(34)),
            (35, None),
            (40, Some(26)),
        ] {
            let commit = runs.commit(base, revision, head);
            peer.write("store.commit", &commit, &revision.to_string());
            let info = peer.call("store.inspect", &session);
            assert!(
                info["summary"]["head"] == commit["head"]
                    && info["summary"]["revision"] == commit["revision"]
            );
            base = revision;
            let next = match revision {
                15 => 21, // Sibling Start before post-failure acknowledgment.
                24 => 26, // Interrupted end without acknowledgment.
                25 => 31, // Root Start after acknowledgment but before closure.
                _ => continue,
            };
            let mut bypass = runs.commit(base, next, Some(next));
            bypass["entries"] = json!([runs.entries[&next].1]);
            peer.reject("store.commit", &bypass, "invalid_params");
            assert!(peer.call("store.inspect", &session) == info);
        }

        let release = json!({"session_id":runs.id,"claim":runs.claim});
        peer.call("store.release", &release);
        let fresh = peer.call("store.acquire", &session);
        assert!(
            fresh["claim"] != runs.claim && fresh["header"] == RUNS.lines().next().expect("header")
        );
        peer.reject("store.release", &release, "stale_owner");
        let mut retry = runs.commit(4, 6, Some(6));
        peer.reject("store.commit", &retry, "stale_owner");
        retry["claim"] = fresh["claim"].clone();
        peer.write("store.commit", &retry, "6");
        retry["entries"][0] = json!(format!("{} ", runs.entries[&5].1));
        peer.reject("store.commit", &retry, "operation_conflict");

        let count = runs.entries.len();
        let head = runs.entries[&26].0;
        let old = json!({"session_id":runs.id,"revision":"35","offset":0,"limit":1});
        peer.reject("store.read", &old, "revision_conflict");
        for (offset, (_, record)) in runs.entries.values().enumerate() {
            let read = json!({"session_id":runs.id,"revision":"40","offset":offset,"limit":1});
            let next = (offset + 1 < count).then_some(offset + 1);
            let page = json!({"session_id":runs.id,"revision":"40","head":head,"count":count,
                "offset":offset,"entries":[record],"next_offset":next});
            assert!(peer.call("store.read", &read) == page, "run page");
        }
    });
}
