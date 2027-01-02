//! History v1 data rules apply to every branch, independently of MSSP version.
use super::{OTHER, operation, owned, with_peer};
use moly_protocol::store::{Code, HistoryVersion, Protocol};
use serde_json::{Value, json};

fn nested(edges: usize) -> Value {
    (0..edges).fold(Value::Null, |value, _| json!({"opaque":value}))
}

fn cases(valid: Value, invalid: &[Value]) {
    for protocol in [
        Protocol::V1(HistoryVersion::V1),
        Protocol::V2(HistoryVersion::V1),
    ] {
        let valid = valid.clone();
        let invalid = invalid.to_vec();
        with_peer(move |peer| {
            peer.protocol = protocol;
            let mut commit = owned(peer);
            let session = json!({"session_id":commit["session_id"]});
            let before = peer.call("store.inspect", &session);
            // A valid ancestor ensures malformed results cannot fail just because
            // their call is missing. Leave the child off the selected path.
            let first = json!({"type":"entry","id":OTHER,"parent_id":null,"sequence":1,
                "timestamp_ms":0,"data":{"kind":"assistant","text":null,
                "tool_calls":[{"id":"c","name":"echo","arguments":{}}]}})
            .to_string();
            let records = |data: Value| {
                let second = json!({"type":"entry","id":operation(9),"parent_id":OTHER,
                    "sequence":2,"timestamp_ms":0,"data":data});
                json!([first, format!(" {second} ")])
            };
            commit["revision"] = json!("2");
            commit["head"] = json!(OTHER);
            for data in invalid {
                commit["entries"] = records(data);
                peer.raw_rejection("store.commit", &commit, Code::InvalidParams);
                let mut stale = commit.clone();
                stale["claim"] = json!(OTHER);
                peer.raw_rejection("store.commit", &stale, Code::InvalidParams);
            }
            assert!(peer.call("store.inspect", &session) == before);
            // Reuse all identities, including the operation, after rejection.
            commit["entries"] = records(valid);
            peer.write("store.commit", &commit, "2");
            peer.write("store.commit", &commit, "2");
            let read =
                json!({"session_id":commit["session_id"],"revision":"2","offset":0,"limit":2});
            let page = peer.call("store.read", &read);
            assert!(page["head"] == OTHER && page["entries"] == commit["entries"]);
        });
    }
}

#[test]
fn text_and_display_metadata_require_explicit_typed_fields() {
    cases(
        json!({"kind":"session_metadata","name":null}),
        &[
            json!({"kind":"session_metadata"}),
            json!({"kind":"session_metadata","name":false}),
            json!({"kind":"session_metadata","name":"","extra":null}),
        ],
    );
    cases(
        json!({"kind":"system_prompt","text":""}),
        &[
            json!({"kind":"system_prompt","text":{}}),
            json!({"kind":"system_prompt"}),
            json!({"kind":[]}),
        ],
    );
    cases(
        json!({"kind":"user","text":""}),
        &[
            json!({"kind":"user"}),
            json!({"kind":"user","text":null}),
            json!({"kind":"user","text":"","extra":null}),
        ],
    );
}

#[test]
fn assistant_fields_are_strict_without_the_v2_call_limit() {
    let call = json!({"id":"c","name":"n","arguments":{}});
    cases(
        json!({"kind":"assistant","text":null,"tool_calls":super::tool_calls(33)}),
        &[
            json!({"kind":"assistant","text":null,"tool_calls":[]}),
            json!({"kind":"assistant","tool_calls":[call]}),
            json!({"kind":"assistant","text":"","tool_calls":[call,call]}),
            json!({"kind":"assistant","text":"","tool_calls":[],"extra":null}),
            json!({"kind":"assistant","text":"","tool_calls":[],"metadata":{"format":"v1","value":nested(65)}}),
            json!({"kind":"assistant","text":"","tool_calls":[],"metadata":{"format":"v1"}}),
            json!({"kind":"assistant","text":"","tool_calls":[],"attribution":{"provider":"p","binding":"b","model":" "}}),
            json!({"kind":"assistant","text":"","tool_calls":[{"id":"c","name":"n","arguments":[]}]}),
            json!({"kind":"assistant","text":"","tool_calls":[{"id":" ","name":"n","arguments":{}}]}),
            json!({"kind":"assistant","text":"","tool_calls":[{"id":"c","name":"","arguments":{}}]}),
            json!({"kind":"assistant","text":"","tool_calls":[{"id":"c","name":"n","arguments":nested(65)}]}),
        ],
    );
}

#[test]
fn tool_definitions_check_name_uniqueness_and_opaque_schemas() {
    let tool = json!({"name":"\u{1c}","description":"","input_schema":nested(64)});
    cases(
        json!({"kind":"tools","tools":[tool]}),
        &[
            json!({"kind":"tools","tools":[tool,tool]}),
            json!({"kind":"tools","tools":{}}),
            json!({"kind":"tools","tools":[["n","",{}]]}),
            json!({"kind":"tools","tools":[{"name":"n","description":"","input_schema":{},"extra":0}]}),
            json!({"kind":"tools","tools":[{"name":"n","description":null,"input_schema":{}}]}),
            json!({"kind":"tools","tools":[{"name":"\u{3000}","description":"","input_schema":{}}]}),
            json!({"kind":"tools","tools":[{"name":"n","description":"","input_schema":[]}]}),
            json!({"kind":"tools","tools":[{"name":"n","description":"","input_schema":nested(65)}]}),
        ],
    );
}

#[test]
fn provider_state_requires_a_scope_and_explicit_reset_or_payload() {
    let scope = json!({"provider":"p","binding":"b"});
    cases(
        json!({"kind":"provider_state","scope":scope,"state":null}),
        &[
            json!({"kind":"provider_state","scope":scope}),
            json!({"kind":"provider_state","scope":["p","b"],"state":null}),
            json!({"kind":"provider_state","scope":{"provider":"p","binding":" "},"state":null}),
            json!({"kind":"provider_state","scope":{"provider":"p","binding":"b","model":"m"},"state":null}),
            json!({"kind":"provider_state","scope":scope,"state":{"format":"","value":null}}),
            json!({"kind":"provider_state","scope":scope,"state":{"format":"v1"}}),
            json!({"kind":"provider_state","scope":scope,"state":{"format":"v1","value":nested(65)}}),
        ],
    );
}

#[test]
fn tool_results_validate_the_record_before_checking_ancestry() {
    let result = json!({"kind":"tool_result","assistant_id":OTHER,"call_id":"c"});
    let mut valid = result.clone();
    valid["output"] = nested(64);
    let mut deep = valid.clone();
    deep["output"] = nested(65);
    let mut blank = valid.clone();
    blank["call_id"] = json!(" ");
    let mut bad_id = valid.clone();
    bad_id["assistant_id"] = json!("not-an-id");
    cases(valid, &[result, deep, blank, bad_id]);
}
