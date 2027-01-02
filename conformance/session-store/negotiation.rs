//! Protocol and history negotiation and record-local checks through the public MSSP codec.
use moly_protocol::history::{MAX_RECORD_BYTES, v2};
use moly_protocol::store::{
    Code, Command, Error, HistoryVersion,
    HistoryVersion::{V1, V2},
    Phase, Protocol, Request, Response,
};
use serde_json::{Value, json};

#[path = "discovery.rs"]
mod discovery;
#[path = "grants.rs"]
mod grants;

type Test = Result<(), Box<dyn std::error::Error>>;
const RUNS: &str = include_str!("../history/runs.jsonl");
const BRANCHED: &str = include_str!("../history/branched.jsonl");
const ID: &str = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa";
const OP: &str = "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb";
const CLAIM: &str = "cccccccc-cccc-4ccc-8ccc-cccccccccccc";

fn request(method: &str, params: Value) -> Vec<u8> {
    json!({"type":"request","version":1,"id":1,"method":method,"params":params})
        .to_string()
        .into_bytes()
}

fn rejected(result: Result<Request, Error>, code: Code) {
    assert_eq!(result.err(), Some(Error::Rejected { id: 1, code }));
}

// Check both public constructors and wire decoders against the same records.
fn check_command(history: HistoryVersion, method: &str, params: Value, valid: bool) -> Test {
    let command: Command = serde_json::from_value(json!({"method":method,"params":params}))?;
    let bytes = request(method, params);
    let mut calls = vec![
        Request::new_for(history, 1, command.clone()),
        Request::decode_for(history, &bytes, Phase::Configured, 0),
        Protocol::V2(history).request(1, command.clone()),
        Protocol::V2(history).decode(&bytes, Phase::Configured, 0),
    ];
    if history == V1 {
        calls.extend([
            Request::new(1, command),
            Request::decode(&bytes),
            Request::decode_in(&bytes, Phase::Configured, 0),
        ]);
    }
    for call in calls {
        if valid {
            let call = call?;
            assert_eq!(call.history_version(), history);
            assert!(call.encode()? == bytes);
        } else {
            rejected(call, Code::InvalidParams);
        }
    }
    Ok(())
}

fn response(result: &Value) -> Vec<u8> {
    json!({"type":"response","version":1,"id":1,"result":result})
        .to_string()
        .into_bytes()
}

fn check_reply(call: &Request, result: Value, valid: bool) -> Test {
    let frame = response(&result);
    let reply = serde_json::from_value(result.clone())?;
    let encoded = call.encode_reply(&reply, None);
    let decoded = call.decode_reply(&frame, None);
    let standard = call.encode_response(&Response::Standard(reply), None);
    let received = call.decode_response(&frame, None);
    if valid {
        assert!(encoded? == frame);
        assert!(serde_json::to_value(decoded?)? == result);
        assert!(standard? == frame);
        let Response::Standard(reply) = received? else {
            panic!("expected a standard reply");
        };
        assert!(serde_json::to_value(reply)? == result);
    } else {
        assert_eq!(encoded.err(), Some(Error::InvalidFrame));
        assert_eq!(decoded.err(), Some(Error::InvalidFrame));
        assert_eq!(standard.err(), Some(Error::InvalidFrame));
        assert_eq!(received.err(), Some(Error::InvalidFrame));
    }
    Ok(())
}

#[test]
fn initialize_pins_exactly_one_history_without_changing_mssp() -> Test {
    for (history, number, other) in [(V1, 1, V2), (V2, 2, V1)] {
        assert_eq!(history.number(), number);
        let command = Command::Initialize {
            protocol_version: 1,
            history_version: number,
        };
        let bytes = request(
            "initialize",
            json!({"protocol_version":1,"history_version":number}),
        );
        let mut calls = vec![
            Request::new_for(history, 1, command.clone())?,
            Request::decode_for(history, &bytes, Phase::New, 0)?,
            Request::decode_initial(&bytes, 0)?,
        ];
        rejected(
            Request::new_for(other, 1, command.clone()),
            Code::IncompatibleVersion,
        );
        rejected(
            Request::decode_for(other, &bytes, Phase::New, 0),
            Code::IncompatibleVersion,
        );
        for legacy in [
            Request::new(1, command),
            Request::decode(&bytes),
            Request::decode_in(&bytes, Phase::New, 0),
        ] {
            if history == V1 {
                calls.push(legacy?);
            } else {
                rejected(legacy, Code::IncompatibleVersion);
            }
        }
        for call in calls {
            assert_eq!(call.history_version(), history);
            assert!(call.encode()? == bytes);
            for echo in [1, 2] {
                check_reply(
                    &call,
                    json!({"role":"session_store","protocol_version":1,"history_version":echo}),
                    echo == number,
                )?;
            }
        }
    }
    Ok(())
}

#[test]
fn malformed_versions_are_invalid_parameters_not_incompatible_offers() {
    let check = |params, code| {
        let bytes = request("initialize", params);
        rejected(Request::decode_initial(&bytes, 0), code);
        rejected(Request::decode_for(V2, &bytes, Phase::New, 0), code);
    };
    for params in [
        json!({"protocol_version":1,"history_version":65535}),
        json!({"protocol_version":2,"history_version":2}),
    ] {
        check(params, Code::IncompatibleVersion);
    }
    for params in [
        json!({"protocol_version":1,"history_version":65536}),
        json!({"protocol_version":65536,"history_version":3}),
        json!({"protocol_version":1,"history_version":2.0}),
        json!({"protocol_version":1,"history_version":"2"}),
        json!({"protocol_version":1,"history_version":3,"extra":null}),
        json!({"protocol_version":1}),
    ] {
        check(params, Code::InvalidParams);
    }
}

#[test]
fn envelope_and_phase_checks_precede_parameters() {
    for (method, code) in [
        ("unknown", Code::UnknownMethod),
        ("store.configure", Code::NotInitialized),
        ("store.commit", Code::NotInitialized),
    ] {
        let bytes = request(method, json!({}));
        rejected(Request::decode_initial(&bytes, 0), code);
        rejected(Request::decode_for(V2, &bytes, Phase::New, 0), code);
    }
    for (method, phase, code) in [
        ("initialize", Phase::Initialized, Code::AlreadyInitialized),
        ("initialize", Phase::Configured, Code::AlreadyInitialized),
        (
            "store.configure",
            Phase::Configured,
            Code::AlreadyConfigured,
        ),
        ("store.commit", Phase::Initialized, Code::NotConfigured),
    ] {
        let bytes = request(method, json!({}));
        rejected(Request::decode_for(V2, &bytes, phase, 0), code);
        assert_eq!(
            Request::decode_for(V2, &bytes, phase, 1).err(),
            Some(Error::InvalidFrame)
        );
    }
    let init = request(
        "initialize",
        json!({"protocol_version":1,"history_version":2}),
    );
    assert_eq!(
        Request::decode_initial(&init, 1).err(),
        Some(Error::InvalidFrame)
    );
}

#[test]
fn list_cursor_requires_room_for_a_later_session_id() -> Test {
    let previous = "ffffffff-ffff-ffff-ffff-fffffffffffe";
    let last = "ffffffff-ffff-ffff-ffff-ffffffffffff";
    let row = |id: &str| json!({"session_id":id,"revision":"0","count":0,"head":null,"availability":"unknown"});
    for history in [V1, V2] {
        for protocol in [Protocol::V1(history), Protocol::V2(history)] {
            for (after, sessions, next, valid) in [
                (None, json!([row(previous)]), Some(previous), true),
                (Some(previous), json!([row(last)]), None, true),
                (Some(last), json!([]), None, true),
                (None, json!([row(previous), row(last)]), None, true),
                (Some(previous), json!([row(last)]), Some(last), false),
                (None, json!([row(previous), row(last)]), Some(last), false),
            ] {
                let bytes = request("store.list", json!({"after":after,"limit":2}));
                let call = protocol.decode(&bytes, Phase::Configured, 0)?;
                check_reply(&call, json!({"sessions":sessions,"next_after":next}), valid)?;
            }
        }
    }
    Ok(())
}

fn check_header(history: HistoryVersion, header: &str, valid: bool) -> Test {
    check_command(
        history,
        "store.create",
        json!({"session_id":ID,"operation_id":OP,"header":header}),
        valid,
    )?;
    for method in ["store.inspect", "store.acquire"] {
        let bytes = request(method, json!({"session_id":ID}));
        let call = Request::decode_for(history, &bytes, Phase::Configured, 0)?;
        let mut result = json!({"header":header,"summary":{"session_id":ID,"revision":"0",
            "head":null,"count":0,"availability":"in_use"}});
        if method == "store.acquire" {
            result["claim"] = json!(CLAIM);
        }
        check_reply(&call, result, valid)?;
    }
    Ok(())
}

#[test]
fn create_inspect_and_acquire_require_the_pinned_full_tree_header() -> Test {
    for (fixture, version) in [(BRANCHED, V1), (RUNS, V2)] {
        let header = fixture.lines().next().expect("session header");
        for history in [V1, V2] {
            check_header(history, &format!(" {header}\t"), history == version)?;
        }
        for (field, value) in [
            ("scope", json!("selected_branch")),
            ("session_id", json!(OP)),
        ] {
            let mut changed: Value = serde_json::from_str(header)?;
            changed[field] = value;
            check_header(version, &changed.to_string(), false)?;
        }
        check_header(version, &format!("{header}\r"), false)?;
    }
    Ok(())
}

fn entry(fixture: &str, sequence: u64) -> Value {
    fixture
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).expect("fixture record"))
        .find(|record| record["sequence"] == sequence)
        .expect("fixture sequence")
}

fn check_batch(history: HistoryVersion, entries: &[String], valid: bool) -> Test {
    check_command(
        history,
        "store.commit",
        json!({"session_id":ID,"operation_id":OP,"claim":CLAIM,
        "base_revision":"0","revision":"99","head":null,"entries":entries}),
        valid,
    )?;
    let read = request(
        "store.read",
        json!({"session_id":ID,"revision":"99","offset":0,"limit":64}),
    );
    let call = if history == V1 {
        Request::decode(&read)?
    } else {
        Request::decode_for(history, &read, Phase::Configured, 0)?
    };
    check_reply(
        &call,
        json!({"session_id":ID,"revision":"99","head":null,"count":entries.len(),
        "offset":0,"entries":entries,"next_offset":null}),
        valid,
    )
}

#[test]
fn commits_and_pages_never_infer_history_from_entry_kinds() -> Test {
    for history in [V1, V2] {
        for sequence in [4, 10] {
            // user and v1 tool_result
            check_batch(
                history,
                &[entry(BRANCHED, sequence).to_string()],
                history == V1,
            )?;
        }
        for sequence in [1, 3, 4, 5, 8, 10, 16] {
            check_batch(history, &[entry(RUNS, sequence).to_string()], history == V2)?;
        }
        check_batch(history, &[entry(RUNS, 2).to_string()], true)?;
        check_batch(
            history,
            &[entry(RUNS, 1).to_string(), entry(BRANCHED, 4).to_string()],
            false,
        )?;
    }
    Ok(())
}

#[test]
fn local_validation_preserves_lexemes_and_defers_admission_correlation() -> Test {
    // The first admission allows four bytes. Checking it against this result
    // belongs to full-tree validation, even when the batch includes both.
    let result = entry(RUNS, 5).to_string().replace(
        "\"output\":null",
        r#""output": [1e+03,-0,18446744073709551615]"#,
    );
    assert!(result.contains("1e+03"));
    check_batch(
        V2,
        &[
            entry(RUNS, 3).to_string(),
            entry(RUNS, 4).to_string(),
            format!(" {result}\t"),
        ],
        true,
    )?;
    for invalid in [
        format!("{result}\n"),
        result.replace("18446744073709551615", "18446744073709551616"),
        result.replace("1e+03", r#"{"k":1,"\u006b":2}"#),
    ] {
        check_batch(V2, &[invalid], false)?;
    }
    Ok(())
}

#[test]
fn commits_and_pages_reject_invalid_local_run_evidence() -> Test {
    for (sequence, field, value) in [
        (1, "text", json!("")),
        (8, "text", json!("é".repeat(32769))),
        (9, "text", Value::Null),
        (3, "assistant_id", json!(OP)),
        (3, "max_output_bytes", json!([])),
        (3, "max_output_bytes", json!([0])),
        (3, "max_output_bytes", json!([v2::MAX_OUTPUT_BYTES + 1])),
        (3, "max_output_bytes", json!(vec![1; 33])),
        (4, "call_index", json!(32)),
        (4, "assistant_id", entry(RUNS, 4)["parent_id"].clone()),
        (4, "assistant_id", entry(RUNS, 4)["id"].clone()),
        (5, "dispatch_id", json!(OP)),
        (16, "dispatch_id", json!(OP)),
        (10, "disposition", json!("unknown")),
        (10, "run_id", entry(RUNS, 10)["id"].clone()),
    ] {
        let mut record = entry(RUNS, sequence);
        record["data"][field] = value;
        check_batch(V2, &[record.to_string()], false)?;
    }
    let mut assistant = entry(RUNS, 2);
    for parent in [Value::Null, assistant["id"].clone()] {
        assistant["parent_id"] = parent;
        check_batch(V2, &[assistant.to_string()], false)?;
    }
    let mut assistant = entry(RUNS, 2);
    let calls: Vec<_> = (0..33)
        .map(|i| json!({"id":i.to_string(),"name":"echo","arguments":{}}))
        .collect();
    assistant["data"]["tool_calls"] = json!(calls);
    let record = assistant.to_string();
    check_batch(V1, std::slice::from_ref(&record), true)?;
    check_batch(V2, &[record], false)?;
    Ok(())
}

#[test]
fn only_unsuccessful_closure_can_directly_follow_its_start() -> Test {
    let mut end = entry(RUNS, 10);
    end["parent_id"] = end["data"]["run_id"].clone();
    for disposition in ["failed", "cancelled", "interrupted", "completed"] {
        end["data"]["disposition"] = json!(disposition);
        check_batch(V2, &[end.to_string()], disposition != "completed")?;
    }
    Ok(())
}

#[test]
fn v2_batches_require_unique_ids_and_increasing_bounded_sequences() -> Test {
    let first = entry(RUNS, 1).to_string();
    // A gap keeps the duplicate ID case independent of the self-parent check.
    let third = entry(RUNS, 3);
    check_batch(V2, &[first.clone(), third.to_string()], true)?;
    check_batch(V2, &[third.to_string(), first.clone()], false)?;
    for (field, value) in [
        ("sequence", json!(1)),
        ("sequence", json!(100)),
        ("id", entry(RUNS, 1)["id"].clone()),
    ] {
        let mut changed = third.clone();
        changed[field] = value;
        check_batch(V2, &[first.clone(), changed.to_string()], false)?;
    }
    let mut start = entry(RUNS, 1);
    let mut entries = Vec::new();
    for n in 1..=65 {
        start["sequence"] = json!(n);
        start["id"] = json!(format!("00000000-0000-4000-8000-{n:012}"));
        entries.push(start.to_string());
    }
    check_batch(V2, &entries[..64], true)?;
    check_batch(V2, &entries, false)?;
    Ok(())
}

#[test]
fn v2_limits_compact_records_but_counts_original_bytes_across_the_batch() -> Test {
    let mut assistant = entry(RUNS, 9);
    assistant["data"]["text"] = json!("");
    // The original assistant omits two optional nulls written by the compact codec.
    let original = assistant.to_string().len();
    let compact: v2::HistoryRecord = serde_json::from_value(assistant.clone())?;
    let room = MAX_RECORD_BYTES - serde_json::to_vec(&compact)?.len();
    let mut result = entry(RUNS, 5);
    for extra in [0, 1] {
        assistant["data"]["text"] = json!("x".repeat(room + extra));
        // The output cap applies even when the entire result record still fits.
        result["data"]["output"] = json!("x".repeat(v2::MAX_OUTPUT_BYTES - 2 + extra));
        for record in [&assistant, &result] {
            let text = record.to_string();
            assert!(text.len() <= MAX_RECORD_BYTES);
            check_batch(V2, &[text], extra == 0)?;
        }
    }
    let end = entry(RUNS, 10).to_string();
    assistant["data"]["text"] = json!("x".repeat(MAX_RECORD_BYTES - original - end.len()));
    let mut pair = [assistant.to_string(), end];
    check_batch(V2, &pair, true)?;
    pair[0].push(' ');
    check_batch(V2, &pair, false)?;
    Ok(())
}
