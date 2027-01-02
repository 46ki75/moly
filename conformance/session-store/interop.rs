//! Shared black-box MSSP tests against a fresh process per case.
use moly_protocol::{history::ConversationHistory, store};
use serde_json::{Value, json};
use std::{
    io::{BufRead, BufReader, Read, Write},
    process::{Child, ChildStdin, ChildStdout, Command, Stdio},
    thread,
    time::{Duration, Instant},
};

#[path = "capacity_interop.rs"]
mod capacity_interop;
#[path = "entry_interop.rs"]
mod entry_interop;
#[path = "run_interop.rs"]
mod run_interop;

const BRANCHED: &str = include_str!("../history/branched.jsonl");
const OTHER: &str = "00000000-0000-4000-8000-000000000001";

// Never include a record, frame, claim or underlying error in test diagnostics.
fn checked<T, E>(result: Result<T, E>, label: &'static str) -> T {
    result.unwrap_or_else(|_| panic!("{label}"))
}

pub(super) struct Fixture<Root = ()> {
    pub command: Command,
    pub root: Root,
    pub namespace: &'static str,
    pub options: Value,
    pub durability: store::Durability,
    pub expected_grant: fn(u32) -> u32,
}

struct Peer {
    namespace: &'static str,
    options: Value,
    durability: store::Durability,
    expected_grant: fn(u32) -> u32,
    input: ChildStdin,
    output: BufReader<ChildStdout>,
    id: u32,
    phase: store::Phase,
    protocol: store::Protocol,
}

impl Peer {
    fn raw_rejection(&mut self, method: &str, params: &Value, code: store::Code) {
        self.id += 1;
        let frame =
            json!({"type":"request","version":1,"method":method,"id":self.id,"params":params})
                .to_string();
        let decoded = match self.phase {
            store::Phase::New => store::Request::decode_offer(frame.as_bytes(), self.id - 1),
            phase => self.protocol.decode(frame.as_bytes(), phase, self.id - 1),
        };
        let expected = store::Error::Rejected { id: self.id, code };
        assert_eq!(decoded.err(), Some(expected));
        checked(writeln!(self.input, "{frame}"), "raw request");
        self.expect_error(self.id, code);
    }

    fn read_payload(&mut self) -> Vec<u8> {
        let mut bytes = Vec::new();
        let mut bounded = self.output.by_ref().take(store::MAX_FRAME_BYTES as u64 + 1);
        checked(bounded.read_until(b'\n', &mut bytes), "read");
        assert!(bytes.pop() == Some(b'\n'), "missing or oversized reply");
        bytes
    }

    fn expect_error(&mut self, id: u32, code: store::Code) {
        let payload = self.read_payload();
        assert!(
            checked(store::decode_error(id, &payload), "invalid error frame") == code,
            "wrong refusal"
        );
    }

    fn exchange(&mut self, method: &str, params: &Value) -> Result<Value, Value> {
        self.id += 1;
        let frame =
            json!({"version":1,"type":"request","id":self.id,"method":method,"params":params})
                .to_string();
        let request = match self.protocol {
            // Some legacy cases deliberately send valid calls before the required phase.
            store::Protocol::V1(store::HistoryVersion::V1) => {
                store::Request::decode(frame.as_bytes())
            }
            protocol => protocol.decode(frame.as_bytes(), self.phase, self.id - 1),
        };
        let request = checked(request, "request");
        let mut bytes = checked(request.encode(), "encode");
        bytes.push(b'\n');
        checked(self.input.write_all(&bytes), "write");
        let bytes = self.read_payload();
        let durability = match method {
            "initialize" | "store.configure" => None,
            _ => Some(self.durability),
        };
        let decoded = request.decode_response(&bytes, durability);
        let mut reply: Value = checked(serde_json::from_slice(&bytes), "reply JSON");
        match decoded {
            Ok(result) => {
                match result {
                    store::Response::Standard(store::Reply::Initialized { .. }) => {
                        self.phase = store::Phase::Initialized;
                    }
                    store::Response::Standard(store::Reply::Configured { .. }) => {
                        self.phase = store::Phase::Configured;
                    }
                    store::Response::Standard(store::Reply::Acquired { .. }) => {
                        assert!(matches!(self.protocol, store::Protocol::V1(_)));
                        assert!(reply["result"].get("guaranteed_commits").is_none());
                    }
                    store::Response::Granted(grant) => {
                        assert!(matches!(self.protocol, store::Protocol::V2(_)));
                        assert!(method == "store.acquire");
                        assert!(reply["result"]["guaranteed_commits"] == grant.guaranteed_commits);
                    }
                    _ => {}
                }
                Ok(reply["result"].take())
            }
            Err(store::Error::Rejected { id, .. }) if id == self.id => Err(reply["error"].take()),
            _ => panic!("invalid reply"),
        }
    }

    fn call(&mut self, method: &'static str, params: &Value) -> Value {
        checked(self.exchange(method, params), method)
    }

    fn reject(&mut self, method: &'static str, params: &Value, code: &'static str) {
        let expected = json!({"code":code,"message":"Session Store request failed"});
        assert!(
            self.exchange(method, params) == Err(expected),
            "{method}: expected {code}"
        );
    }

    fn configure(&mut self) -> Value {
        let params = json!({"namespace":self.namespace,"options":self.options,"credential":null});
        let expected = json!({"namespace":self.namespace,"durability":self.durability});
        assert!(
            self.call("store.configure", &params) == expected,
            "configure"
        );
        params
    }

    fn write(&mut self, method: &'static str, params: &Value, revision: &str) {
        let durable = (self.durability == store::Durability::ProcessCrash).then_some(revision);
        let receipt = json!({"session_id":params["session_id"],"operation_id":params["operation_id"],
                             "revision":revision,"durable_through":durable});
        assert!(self.call(method, params) == receipt, "write receipt");
    }
}

fn operation(n: u32) -> String {
    format!("11111111-1111-4111-8111-{n:012}")
}

fn tool_calls(count: usize) -> Vec<Value> {
    (0..count)
        .map(|i| json!({"id":i.to_string(),"name":"echo","arguments":{}}))
        .collect()
}

fn exercise(peer: &mut Peer) {
    let initialize = json!({"protocol_version":1,"history_version":1});
    let page = json!({"after":null,"limit":1});
    peer.reject("store.list", &page, "not_initialized");
    peer.call("initialize", &initialize);
    peer.reject("initialize", &initialize, "already_initialized");
    peer.reject("store.list", &page, "not_configured");
    let config = peer.configure();
    peer.reject("store.configure", &config, "already_configured");
    let golden = checked(ConversationHistory::from_jsonl(BRANCHED), "golden history");
    let id = golden.header.session_id;
    let mut lines = BRANCHED.lines();
    let header = lines.next().expect("fixture header");
    let mut entries: Vec<_> = golden.entries.iter().zip(lines).collect();
    entries.sort_by_key(|(entry, _)| entry.sequence);
    let records: Vec<_> = entries.iter().map(|(_, line)| *line).collect();
    let session = json!({"session_id":id});
    peer.reject("store.inspect", &session, "not_found");
    peer.reject("store.acquire", &session, "not_found");
    let create = json!({"session_id":id,"operation_id":operation(0),"header":header});
    peer.write("store.create", &create, "0");
    peer.write("store.create", &create, "0");
    let mut changed = create.clone();
    changed["header"] = json!(format!("{header} "));
    peer.reject("store.create", &changed, "operation_conflict");
    changed["operation_id"] = json!(operation(1));
    peer.reject("store.create", &changed, "already_exists");

    let owner = peer.call("store.acquire", &session);
    let claim = &owner["claim"];
    assert!(
        owner["header"] == header
            && owner["summary"]
                == json!({
                    "session_id":id,"revision":"0","count":0,"head":null,"availability":"in_use"
                }),
        "initial acquisition"
    );
    peer.reject("store.acquire", &session, "in_use");

    // Match journal.py, including the two head-only commits. Sort by sequence
    // without reserializing any of the original history records.
    let mut first = Value::Null;
    let mut start = 0;
    let mut base = 0;
    for revision in [4, 9, 14, 20, 25, 26, 31] {
        let end = entries.partition_point(|(entry, _)| entry.sequence <= u64::from(revision));
        let head = match revision {
            26 => None,
            31 => golden.selection.head,
            _ => Some(entries[end - 1].0.id),
        };
        let commit = json!({"session_id":id,"claim":claim,"operation_id":operation(revision),
            "base_revision":base.to_string(),"revision":revision.to_string(),
            "head":head,"entries":records[start..end]});
        if revision == 4 {
            let mut dangling = commit.clone();
            dangling["head"] = json!(entries[end].0.id);
            peer.reject("store.commit", &dangling, "invalid_params");
            let info = peer.call("store.inspect", &session);
            assert!(
                info["summary"] == owner["summary"],
                "no partial publication"
            );
        }
        peer.write("store.commit", &commit, &revision.to_string());
        if revision == 4 {
            peer.write("store.commit", &commit, "4");
            let mut stale = commit.clone();
            stale["operation_id"] = json!(operation(2));
            peer.reject("store.commit", &stale, "revision_conflict");
            stale["operation_id"] = create["operation_id"].clone();
            peer.reject("store.commit", &stale, "operation_conflict");
            let mut changed = commit.clone();
            changed["head"] = Value::Null;
            peer.reject("store.commit", &changed, "operation_conflict");
            first = commit;
        }
        let summary = json!({"session_id":id,"revision":revision.to_string(),"count":end,
                             "head":head,"availability":"in_use"});
        let inspected = peer.call("store.inspect", &session);
        assert!(
            inspected == json!({"summary":summary,"header":header}),
            "committed state"
        );
        start = end;
        base = revision;
    }

    let release = json!({"session_id":id,"claim":claim});
    assert!(
        peer.call("store.release", &release) == json!({"session_id":id,"released":true}),
        "release"
    );
    let fresh = peer.call("store.acquire", &session);
    let expected = json!({"session_id":id,"head":golden.selection.head,"revision":"31",
                          "count":records.len(),"availability":"in_use"});
    assert!(
        fresh["claim"] != *claim && fresh["header"] == header && fresh["summary"] == expected,
        "fresh acquisition"
    );
    peer.reject("store.release", &release, "stale_owner");
    peer.reject("store.commit", &first, "stale_owner");
    first["claim"] = fresh["claim"].clone();
    peer.write("store.commit", &first, "4");
    first["entries"][0] = json!(format!("{} ", records[0]));
    peer.reject("store.commit", &first, "operation_conflict");
    peer.write("store.create", &create, "0");
    check_pages(peer, &fresh, &records, &golden);

    let max = u64::MAX.to_string();
    let mut root = json!({"session_id":id,"claim":claim,"operation_id":operation(32),
        "base_revision":"31","revision":max,"entries":[],"head":null});
    peer.reject("store.commit", &root, "stale_owner");
    root["claim"] = fresh["claim"].clone();
    peer.write("store.commit", &root, &max);
    peer.write("store.commit", &root, &max);
    let end = json!({"session_id":id,"revision":max,"offset":records.len(),"limit":1});
    let empty = json!({"session_id":id,"revision":max,"head":null,"count":records.len(),
                       "offset":records.len(),"entries":[],"next_offset":null});
    assert!(peer.call("store.read", &end) == empty, "maximum revision");
}

fn check_pages(peer: &mut Peer, fresh: &Value, records: &[&str], golden: &ConversationHistory) {
    let id = golden.header.session_id;
    // Insert in reverse lexical order and reuse the operation ID in a different session.
    let other = json!({"type":"session","format_version":1,"session_id":OTHER,
                       "created_at_ms":u64::MAX,"scope":"full_tree"});
    let second = json!({"session_id":OTHER,"header":other.to_string(),"operation_id":operation(0)});
    peer.write("store.create", &second, "0");
    let page = peer.call("store.list", &json!({"after":null,"limit":1}));
    assert!(
        page == json!({"sessions":[{"session_id":OTHER,"revision":"0","head":null,
        "count":0,"availability":"available"}],"next_after":OTHER}),
        "first session page"
    );
    let last = peer.call("store.list", &json!({"after":page["next_after"],"limit":1}));
    assert!(
        last == json!({"sessions":[fresh["summary"]],"next_after":null}),
        "last session page"
    );

    let pin = json!({"session_id":id,"revision":"26","offset":1,"limit":1});
    peer.reject("store.read", &pin, "revision_conflict");
    let mut snapshot = format!("{}\n", fresh["header"].as_str().expect("header"));
    for (offset, record) in records.iter().enumerate() {
        let read = json!({"session_id":id,"revision":"31","offset":offset,"limit":1});
        let page = peer.call("store.read", &read);
        let next = (offset + 1 < records.len()).then_some(offset + 1);
        assert!(
            page == json!({"session_id":id,"revision":"31","head":golden.selection.head,
            "count":records.len(),"offset":offset,"entries":[record],"next_offset":next}),
            "history page"
        );
        snapshot.push_str(page["entries"][0].as_str().expect("entry"));
        snapshot.push('\n');
    }
    let selection = json!({"type":"selection","head":fresh["summary"]["head"],"revision":31});
    snapshot.push_str(&format!("{selection}\n"));
    let restored = checked(
        ConversationHistory::from_jsonl(&snapshot),
        "restored history",
    );
    assert!(
        checked(restored.to_jsonl(), "snapshot") == checked(golden.to_jsonl(), "golden"),
        "branched round trip"
    );
}

struct Reap(Child);
impl Drop for Reap {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[test]
fn volatile_store_round_trips_branched_history_and_fences_writers() {
    with_peer(exercise);
}

#[test]
fn malformed_frames_do_not_reach_operations_or_leave_the_channel_open() {
    let good = r#"{"version":1,"type":"request","id":1,"method":"initialize","params":{"protocol_version":1,"history_version":1}}"#;
    let configure = r#"{"version":1,"type":"request","id":2,"method":"store.configure","params":{"namespace":"fixture","options":{},"credential":null}}"#;
    let bad_options = configure.replace("{}", r#"{"n":18446744073709551616}"#);
    assert!(matches!(
        store::Request::decode(bad_options.as_bytes()),
        Err(store::Error::InvalidFrame)
    ));
    for frame in [
        format!("{bad_options}\n"),
        format!("{}\n", configure.replace("{}", r#"{"a":1,"\u0061":2}"#)),
        format!("{}\n", configure.replace("\"id\":2", "\"id\":0")),
        format!("{good}\n"), // replayed correlation
        format!(
            "{configure}{}\n",
            " ".repeat(store::MAX_FRAME_BYTES + 1 - configure.len())
        ),
        configure.to_string(), // EOF without LF
    ] {
        assert!(
            matches!(
                store::Request::decode_in(
                    frame.trim_end_matches('\n').as_bytes(),
                    store::Phase::Initialized,
                    1
                ),
                Err(store::Error::InvalidFrame | store::Error::TooLarge)
            ) || !frame.ends_with('\n')
        );
        with_peer(move |peer| {
            peer.call(
                "initialize",
                &json!({"protocol_version":1,"history_version":1}),
            );
            checked(peer.input.write_all(frame.as_bytes()), "raw frame");
            // Complete fatal frames must close the channel without waiting
            // for the host to hang up. Only partial EOF needs stdin closed.
            if frame.ends_with('\n') {
                assert!(checked(peer.output.fill_buf(), "expected EOF").is_empty());
            }
        });
    }
}

fn probe_outer(frame: String, valid: bool) {
    let parsed = store::Request::decode(frame.as_bytes());
    if valid {
        assert!(matches!(
            parsed,
            Err(store::Error::Rejected {
                id: 1,
                code: store::Code::UnknownMethod
            })
        ));
    } else {
        assert!(matches!(parsed, Err(store::Error::InvalidFrame)));
    }
    with_peer(move |peer| {
        checked(writeln!(peer.input, "{frame}"), "raw frame");
        if valid {
            peer.expect_error(1, store::Code::UnknownMethod);
        } else {
            assert!(
                checked(peer.output.fill_buf(), "EOF").is_empty(),
                "invalid outer frame got a reply"
            );
        }
    });
}

#[test]
fn outer_nesting_counts_objects_and_arrays_including_envelope() {
    for arrays in [125, 126, 130] {
        let data = format!("{}0{}", "[".repeat(arrays), "]".repeat(arrays));
        probe_outer(
            format!(
                r#"{{"version":1,"type":"request","id":1,"method":"store.future","params":{{"x":{data}}}}}"#
            ),
            arrays == 125,
        );
    }
}

#[test]
fn outer_keys_and_values_require_complete_unicode_scalars() {
    let template =
        r#"{"version":1,"type":"request","id":1,"method":"store.future","params":{"key":"value"}}"#;
    probe_outer(template.replace("value", r"\ud800\udc00"), true);
    for key in ["store.future", "key", "value"] {
        probe_outer(template.replace(key, r"\ud800"), false);
        probe_outer(template.replace(key, r"\udc00"), false);
    }
}

#[test]
fn known_methods_check_channel_phase_before_invalid_parameters() {
    use store::Code;
    with_peer(|peer| {
        peer.raw_rejection("initialize", &json!({}), Code::InvalidParams);
        peer.raw_rejection("store.list", &json!({}), Code::NotInitialized);
        peer.raw_rejection("store.configure", &json!({}), Code::NotInitialized);
        peer.raw_rejection("unknown", &json!({}), Code::UnknownMethod);
        peer.call(
            "initialize",
            &json!({"protocol_version":1,"history_version":1}),
        );
        peer.raw_rejection("initialize", &json!({}), Code::AlreadyInitialized);
        peer.raw_rejection("store.list", &json!({}), Code::NotConfigured);
        peer.raw_rejection("store.configure", &json!({}), Code::InvalidParams);
        peer.configure();
        peer.raw_rejection("store.configure", &json!({}), Code::AlreadyConfigured);
        peer.raw_rejection("store.list", &json!({}), Code::InvalidParams);
    });
}

#[test]
fn version_negotiation_distinguishes_unsupported_and_malformed() {
    with_peer(|peer| {
        for (version, code) in [
            (65535, store::Code::IncompatibleVersion),
            (65536, store::Code::InvalidParams),
        ] {
            peer.raw_rejection(
                "initialize",
                &json!({"protocol_version":version,"history_version":1}),
                code,
            );
        }
        peer.call(
            "initialize",
            &json!({"protocol_version":1,"history_version":1}),
        );
    });
}

fn owned(peer: &mut Peer) -> Value {
    peer.call(
        "initialize",
        &json!({"protocol_version":peer.protocol.number(),"history_version":1}),
    );
    peer.configure();
    let header = BRANCHED.lines().next().expect("header");
    let id = checked(ConversationHistory::from_jsonl(BRANCHED), "fixture")
        .header
        .session_id;
    peer.write(
        "store.create",
        &json!({"session_id":id,"operation_id":operation(0),"header":header}),
        "0",
    );
    let owner = peer.call("store.acquire", &json!({"session_id":id}));
    json!({"session_id":id,"claim":owner["claim"],"operation_id":operation(1),"base_revision":"0",
        "revision":"1","head":null,"entries":[]})
}

#[test]
fn rejects_dangling_parent_and_duplicate_result_on_one_branch_atomically() {
    with_peer(|peer| {
        let mut commit = owned(peer);
        let mut entries: Vec<Value> = BRANCHED
            .lines()
            .skip(1)
            .map(|line| checked(serde_json::from_str(line), "record"))
            .filter(|v: &Value| v["sequence"].as_u64().is_some_and(|seq| seq <= 10))
            .collect();
        entries.sort_by_key(|v| v["sequence"].as_u64());
        let session = json!({"session_id":commit["session_id"]});
        let before = peer.call("store.inspect", &session);
        commit["revision"] = json!("10");
        commit["head"] = entries[5]["id"].clone();
        let records =
            |entries: &[Value]| json!(entries.iter().map(Value::to_string).collect::<Vec<_>>());
        let mut bad = entries.clone();
        // First a missing parent on a non-tool entry; then put 10 below 9
        // rather than 7, duplicating call-a's result on that branch.
        bad[2]["parent_id"] = json!(operation(999));
        commit["entries"] = records(&bad);
        peer.reject("store.commit", &commit, "invalid_params");
        assert!(peer.call("store.inspect", &session) == before);
        bad = entries.clone();
        bad[5]["parent_id"] = entries[4]["id"].clone();
        commit["entries"] = records(&bad);
        peer.reject("store.commit", &commit, "invalid_params");
        assert!(peer.call("store.inspect", &session) == before);
        commit["entries"] = records(&entries);
        peer.write("store.commit", &commit, "10");
        let before = peer.call("store.inspect", &session);
        assert!(before["summary"]["count"] == 6);
        let page = json!({"session_id":commit["session_id"],"revision":"10","offset":0,"limit":64});
        let saved = peer.call("store.read", &page);
        assert!(saved["entries"] == records(&entries));

        // Keep 10 selected while appending below 9 on the other branch.
        // Its earlier result for call-a still rules out another on this path.
        let mut result = entries[4].clone();
        assert!(result["sequence"] == 9 && result["data"]["call_id"] == "call-a");
        result["parent_id"] = result["id"].clone();
        result["id"] = json!(operation(11));
        result["sequence"] = json!(11);
        commit["base_revision"] = json!("10");
        commit["revision"] = json!("11");
        commit["operation_id"] = json!(operation(2));
        commit["entries"] = json!([result.to_string()]);
        peer.reject("store.commit", &commit, "invalid_params");
        assert!(peer.call("store.inspect", &session) == before);
        assert!(peer.call("store.read", &page) == saved);
        result["data"]["call_id"] = json!("call-b");
        commit["entries"] = json!([result.to_string()]);
        peer.write("store.commit", &commit, "11");
        let after = peer.call("store.inspect", &session);
        assert!(after["summary"]["head"] == commit["head"] && after["summary"]["count"] == 7);
    });
}

#[test]
fn volatile_configuration_refuses_options_or_credentials_without_binding() {
    with_peer(|peer| {
        peer.call(
            "initialize",
            &json!({"protocol_version":1,"history_version":1}),
        );
        let mut unexpected = peer.options.clone();
        unexpected["unknown"] = json!(true);
        let mut invalid = vec![
            (unexpected, Value::Null),
            (peer.options.clone(), json!("fixture")),
        ];
        if peer.options != json!({}) {
            invalid.push((json!({}), Value::Null));
        }
        for (options, credential) in invalid {
            let config =
                json!({"namespace":peer.namespace,"options":options,"credential":credential});
            peer.reject("store.configure", &config, "invalid_params");
            peer.reject(
                "store.list",
                &json!({"after":null,"limit":1}),
                "not_configured",
            );
        }
        peer.namespace = "other";
        peer.configure();
    });
}

#[test]
fn claims_are_session_scoped_and_changed_retries_cannot_rewrite_history() {
    with_peer(|peer| {
        let mut commit = owned(peer);
        let first = json!({"session_id":commit["session_id"]});
        let second = json!({"session_id":OTHER});
        let header = json!({"type":"session","format_version":1,"session_id":OTHER,
            "created_at_ms":0,"scope":"full_tree"})
        .to_string();
        let mut create = json!({"session_id":OTHER,"operation_id":operation(0),"header":header});
        peer.write("store.create", &create, "0");
        let acquired = peer.call("store.acquire", &second);
        let mut alternate = commit.clone();
        alternate["session_id"] = json!(OTHER);
        peer.reject("store.commit", &alternate, "stale_owner");
        let wrong_release = json!({"session_id":OTHER,"claim":commit["claim"]});
        peer.reject("store.release", &wrong_release, "stale_owner");
        assert!(peer.call("store.inspect", &second)["summary"] == acquired["summary"]);
        alternate["claim"] = acquired["claim"].clone();
        alternate["revision"] = json!("3");
        peer.write("store.commit", &alternate, "3");
        let mut changed = alternate.clone();
        changed["base_revision"] = json!("1");
        peer.reject("store.commit", &changed, "operation_conflict");
        changed = alternate.clone();
        changed["revision"] = json!("4");
        peer.reject("store.commit", &changed, "operation_conflict");
        create["operation_id"] = alternate["operation_id"].clone();
        peer.reject("store.create", &create, "operation_conflict");
        peer.write("store.commit", &alternate, "3");
        // Same operation IDs in the other tree are unrelated.
        let entry = json!({"type":"entry","id":OTHER,"parent_id":null,"sequence":1,
            "timestamp_ms":0,"data":{"kind":"user","text":"fixture"}});
        commit["entries"] = json!([entry.to_string()]);
        peer.write("store.commit", &commit, "1");
        assert!(peer.call("store.inspect", &first)["summary"]["count"] == 1);
        let summary = peer.call("store.inspect", &second);
        assert!(summary["summary"]["count"] == 0 && summary["summary"]["revision"] == "3");
        let beyond = json!({"session_id":OTHER,"revision":"3","offset":1,"limit":1});
        peer.reject("store.read", &beyond, "invalid_params");
    });
}

#[test]
fn argument_shape_errors_precede_session_lookups_and_retries() {
    with_peer(|peer| {
        let mut commit = owned(peer);
        peer.write("store.commit", &commit, "1");
        commit["entries"] = json!({});
        peer.raw_rejection("store.commit", &commit, store::Code::InvalidParams);
        commit["claim"] = json!(OTHER);
        peer.raw_rejection("store.commit", &commit, store::Code::InvalidParams);
        commit["session_id"] = json!(OTHER);
        peer.raw_rejection("store.commit", &commit, store::Code::InvalidParams);
    });
}

#[test]
fn peer_preserves_maximum_v1_record_with_opaque_floats() {
    with_peer(|peer| {
        let mut commit = owned(peer);
        let mut entry = json!({"type":"entry","id":OTHER,"parent_id":null,"sequence":1,"timestamp_ms":0,
            "data":{"kind":"assistant","text":"","tool_calls":[],"attribution":null,
            "metadata":{"format":"fixture","value":[1e-7,1e-5,1.234e-5,1.23e-6,-5e-9,1e16]}}});
        entry["data"]["text"] =
            json!("a".repeat(moly_protocol::history::MAX_RECORD_BYTES - entry.to_string().len()));
        commit["entries"] = json!([entry.to_string()]);
        peer.write("store.commit", &commit, "1");
        let mut second = commit.clone();
        second["operation_id"] = json!(operation(2));
        second["base_revision"] = json!("1");
        second["revision"] = json!("2");
        let next = json!({"type":"entry","id":operation(3),"parent_id":OTHER,"sequence":2,
            "timestamp_ms":1,"data":{"kind":"user","text":"next"}});
        second["entries"] = json!([next.to_string()]);
        peer.write("store.commit", &second, "2");
        // The count limit permits both; the decoded byte budget does not.
        for (offset, expected, cursor) in [(0, &commit, json!(1)), (1, &second, Value::Null)] {
            let page = peer.call(
                "store.read",
                &json!({"session_id":commit["session_id"],"revision":"2","offset":offset,"limit":2}),
            );
            assert!(page["entries"] == expected["entries"] && page["next_offset"] == cursor);
        }
    });
}

pub(super) fn full_assistant(id: &str, extra: usize) -> String {
    // The compact v1 serializer writes both missing fields as explicit nulls.
    let mut value = json!({"type":"entry","id":id,"parent_id":null,"sequence":1,"timestamp_ms":0,
        "data":{"kind":"assistant","text":"","tool_calls":[]}});
    let growth = r#","metadata":null,"attribution":null"#.len();
    value["data"]["text"] = json!("a".repeat(
        moly_protocol::history::MAX_RECORD_BYTES - value.to_string().len() - growth + extra
    ));
    value.to_string()
}

#[test]
fn peer_refuses_oversized_v1_encoding_before_publication() {
    with_peer(|peer| {
        let mut commit = owned(peer);
        for bad in [
            json!(["entry",OTHER,null,1,0,{"kind":"user","text":"x"}]),
            json!({"type":"entry","id":OTHER,"parent_id":null,"sequence":1,"timestamp_ms":0,"data":["user","x"]}),
        ] {
            commit["entries"] = json!([bad.to_string()]);
            peer.raw_rejection("store.commit", &commit, store::Code::InvalidParams);
        }
        commit["entries"] = json!([full_assistant(OTHER, 1)]);
        peer.raw_rejection("store.commit", &commit, store::Code::InvalidParams);
        let session = json!({"session_id":commit["session_id"]});
        assert!(peer.call("store.inspect", &session)["summary"]["revision"] == "0");
    });
}

fn with_peer(exercise: impl FnOnce(&mut Peer) + Send + 'static) {
    // Keep the root on this thread until Reap has waited for the child, even on timeout.
    let Fixture {
        mut command,
        root: _root,
        namespace,
        options,
        durability,
        expected_grant,
    } = super::peer();
    let child = command
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn();
    let mut child = Reap(checked(child, "launch Store peer"));
    let input = child.0.stdin.take().expect("piped stdin");
    let output = BufReader::new(child.0.stdout.take().expect("piped stdout"));
    // Keep the deadline independent of both pipe directions, including EOF.
    let worker = thread::spawn(move || {
        let mut peer = Peer {
            namespace,
            options,
            durability,
            expected_grant,
            input,
            output,
            id: 0,
            phase: store::Phase::New,
            protocol: store::Protocol::V1(store::HistoryVersion::V1),
        };
        exercise(&mut peer);
        drop(peer.input);
        assert!(
            checked(peer.output.fill_buf(), "EOF").is_empty(),
            "extra reply"
        );
    });
    let deadline = Instant::now() + Duration::from_secs(15);
    let status = loop {
        if worker.is_finished()
            && let Some(status) = checked(child.0.try_wait(), "poll peer")
        {
            break status;
        }
        assert!(Instant::now() < deadline, "peer timeout");
        thread::sleep(Duration::from_millis(10));
    };
    checked(worker.join(), "interop worker");
    assert!(status.success(), "peer exit");
}
