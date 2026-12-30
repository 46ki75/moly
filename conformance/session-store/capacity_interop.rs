//! MSSP v2 grants count distinct commits, not revisions, entries or claims.
use super::{OTHER, Peer, operation, with_peer};
use moly_protocol::store::{Code, HistoryVersion, Protocol};
use serde_json::{Value, json};

const SESSION: &str = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa";

fn create(peer: &mut Peer, id: &str) {
    let header = json!({"type":"session","format_version":peer.protocol.history().number(),
        "session_id":id,"created_at_ms":0,"scope":"full_tree"});
    let params = json!({"session_id":id,"operation_id":operation(0),"header":header.to_string()});
    peer.write("store.create", &params, "0");
    peer.write("store.create", &params, "0");
}

fn acquire(peer: &mut Peer, id: &str, committed: u32) -> Value {
    let expected = (peer.expected_grant)(committed);
    let mut owner = peer.call("store.acquire", &json!({"session_id":id}));
    assert!(owner["guaranteed_commits"] == expected, "session grant");
    owner["claim"].take()
}

fn exercise(peer: &mut Peer, history: HistoryVersion) {
    peer.raw_rejection(
        "initialize",
        &json!({"protocol_version":2,"history_version":3}),
        Code::IncompatibleVersion,
    );
    peer.protocol = Protocol::V2(history);
    peer.call(
        "initialize",
        &json!({"protocol_version":2,"history_version":history.number()}),
    );
    peer.raw_rejection(
        "initialize",
        &json!({"protocol_version":1,"history_version":history.number()}),
        Code::AlreadyInitialized,
    );
    peer.configure();
    create(peer, SESSION);
    let claim = acquire(peer, SESSION, 0);
    let session = json!({"session_id":SESSION});
    peer.reject("store.acquire", &session, "in_use");

    let kind = match history {
        HistoryVersion::V1 => "user",
        HistoryVersion::V2 => "start",
    };
    let first = json!({"type":"entry","id":operation(10),"parent_id":null,"sequence":5,
        "timestamp_ms":0,"data":{"kind":kind,"text":"fixture"}});
    let answer = json!({"type":"entry","id":operation(11),"parent_id":first["id"],"sequence":19,
        "timestamp_ms":0,"data":{"kind":"assistant","text":"fixture","tool_calls":[]}});
    let mut batch = json!({"session_id":SESSION,"claim":claim,"operation_id":operation(1),
        "base_revision":"0","revision":"1000000","head":answer["id"],
        "entries":[first.to_string(),answer.to_string()]});
    let mut bad = batch.clone();
    bad["head"] = json!(operation(99));
    peer.reject("store.commit", &bad, "invalid_params");
    peer.write("store.commit", &batch, "1000000");
    peer.write("store.commit", &batch, "1000000");
    peer.reject("store.commit", &bad, "operation_conflict");
    let mut stale = batch.clone();
    stale["operation_id"] = json!(operation(2));
    peer.reject("store.commit", &stale, "revision_conflict");
    let release = json!({"session_id":SESSION,"claim":claim});
    peer.call("store.release", &release);

    // Reuse the operation ID in a second session while the first is unowned.
    create(peer, OTHER);
    let other = acquire(peer, OTHER, 0);
    let competing = json!({"session_id":OTHER,"claim":other,"operation_id":operation(1),
        "base_revision":"0","revision":"7","head":null,"entries":[]});
    peer.write("store.commit", &competing, "7");

    let fresh = acquire(peer, SESSION, 1);
    assert!(fresh != claim);
    peer.reject("store.release", &release, "stale_owner");
    peer.reject("store.commit", &batch, "stale_owner");
    batch["claim"] = other.clone();
    peer.reject("store.commit", &batch, "stale_owner");
    batch["claim"] = fresh.clone();
    peer.write("store.commit", &batch, "1000000");

    // A claim used only for retries and refusals neither spends nor stacks grants.
    peer.call(
        "store.release",
        &json!({"session_id":SESSION,"claim":fresh}),
    );
    let next = acquire(peer, SESSION, 1);
    batch["claim"] = next.clone();
    let max = u64::MAX.to_string();
    let select = json!({"session_id":SESSION,"claim":next,"operation_id":operation(2),
        "base_revision":"1000000","revision":max,"head":null,"entries":[]});
    peer.write("store.commit", &select, &max);
    peer.write("store.commit", &select, &max);
    peer.write("store.commit", &batch, "1000000");
    peer.call("store.release", &json!({"session_id":SESSION,"claim":next}));
    acquire(peer, SESSION, 2);
    let info = peer.call("store.inspect", &session);
    assert!(info["summary"]["revision"] == max && info["summary"]["count"] == 2);
    assert!(info["summary"]["head"].is_null());
    peer.call("store.release", &json!({"session_id":OTHER,"claim":other}));
    acquire(peer, OTHER, 1);
}

#[test]
fn grants_survive_competing_sessions_retries_and_owner_changes() {
    for history in [HistoryVersion::V1, HistoryVersion::V2] {
        with_peer(move |peer| exercise(peer, history));
    }
}
