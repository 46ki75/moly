use moly_protocol::history::MAX_RECORD_BYTES;
use moly_protocol::store::{
    Code, Command, Durability, Error, MAX_FRAME_BYTES, MAX_ITEMS, Reply, Request, Revision,
    encode_error,
};
use serde_json::{Value, json};

type Test = Result<(), Box<dyn std::error::Error>>;
const ID: &str = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa";
const OP: &str = "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb";
const CLAIM: &str = "cccccccc-cccc-4ccc-8ccc-cccccccccccc";

fn request(method: &str, params: Value) -> Value {
    json!({"type":"request","version":1,"method":method,"params":params,"id":1})
}

fn commit() -> Value {
    request(
        "store.commit",
        json!({"session_id":ID,"operation_id":OP,"claim":CLAIM,
        "base_revision":"9007199254740992","revision":"9007199254740993","head":null,"entries":[]}),
    )
}

#[test]
fn counters_are_exact_and_never_numbers() -> Test {
    let input = commit();
    let decoded = Request::decode(input.to_string().as_bytes())?;
    assert!(matches!(
        decoded.command(),
        Command::Commit {
            revision: Revision(9007199254740993),
            ..
        }
    ));
    assert!(serde_json::from_slice::<Value>(&decoded.encode()?)? == input);
    for bad in [
        json!(true),
        json!(1),
        json!(1.0),
        json!("-1"),
        json!("+1"),
        json!("01"),
        json!(""),
        json!(" 1"),
        json!("18446744073709551616"),
    ] {
        let mut value = commit();
        value["params"]["revision"] = bad;
        assert!(Request::decode(value.to_string().as_bytes()).is_err());
    }
    let mut max = commit();
    max["params"]["revision"] = json!(u64::MAX.to_string());
    let call = Request::decode(max.to_string().as_bytes())?;
    assert!(matches!(
        call.command(),
        Command::Commit {
            revision: Revision(u64::MAX),
            ..
        }
    ));
    Ok(())
}

fn response(result: &Value) -> Vec<u8> {
    json!({"type":"response","version":1,"id":1,"result":result})
        .to_string()
        .into_bytes()
}

#[test]
fn strict_envelopes_and_role_negotiation_precede_disclosure() -> Test {
    let init = request(
        "initialize",
        json!({"protocol_version":1,"history_version":1}),
    );
    let call = Request::decode(init.to_string().as_bytes())?;
    let good = json!({"role":"session_store","protocol_version":1,"history_version":1});
    call.decode_reply(&response(&good), None)?;
    for (key, bad) in [
        ("role", json!("server")),
        ("role", json!("model_provider")),
        ("protocol_version", json!(2)),
        ("history_version", json!(2)),
        ("extra", json!(true)),
    ] {
        let mut result = good.clone();
        result[key] = bad;
        assert!(call.decode_reply(&response(&result), None).is_err());
    }
    for (key, bad) in [
        ("id", json!(0)),
        ("id", json!(1.0)),
        ("id", json!(4294967296_u64)),
        ("version", json!(2)),
        ("params", json!([1, 1])),
        ("extra", json!(null)),
    ] {
        let mut value = init.clone();
        value[key] = bad;
        assert!(matches!(
            Request::decode(value.to_string().as_bytes()),
            Err(Error::InvalidFrame)
        ));
    }
    let future = request("store.future", json!({}));
    assert!(matches!(
        Request::decode(future.to_string().as_bytes()),
        Err(Error::Rejected {
            id: 1,
            code: Code::UnknownMethod
        })
    ));
    let mut newer = init;
    newer["params"]["history_version"] = json!(2);
    assert!(matches!(
        Request::decode(newer.to_string().as_bytes()),
        Err(Error::Rejected {
            id: 1,
            code: Code::IncompatibleVersion
        })
    ));
    let mut changed = commit();
    changed["params"]
        .as_object_mut()
        .expect("params")
        .remove("head");
    assert!(Request::decode(changed.to_string().as_bytes()).is_err());
    for key in ["claim", "operation_id", "session_id"] {
        for invalid in [
            ID.to_uppercase(),
            "00000000-0000-0000-0000-000000000000".to_string(),
        ] {
            changed = commit();
            changed["params"][key] = json!(invalid);
            assert!(Request::decode(changed.to_string().as_bytes()).is_err());
        }
    }
    Ok(())
}

#[test]
fn bounded_configuration_rejects_ambiguous_options_and_credentials() -> Test {
    let mut config = request(
        "store.configure",
        json!({"namespace":"scope_A-1","credential":"é".repeat(32768),"options":{}}),
    );
    let valid = Request::decode(config.to_string().as_bytes())?;
    let accepted = json!({"namespace":"scope_A-1","durability":"process_crash"});
    assert!(matches!(
        valid.decode_reply(&response(&accepted), None)?,
        Reply::Configured {
            durability: Durability::ProcessCrash,
            ..
        }
    ));
    let wrong = json!({"namespace":"scope_a-1","durability":"process_crash"});
    assert!(valid.decode_reply(&response(&wrong), None).is_err());
    for (key, bad) in [
        ("namespace", json!("../")),
        ("namespace", json!("x".repeat(65))),
        ("credential", json!("é".repeat(32769))),
        ("credential", json!("")),
        ("options", json!([])),
    ] {
        let mut invalid = config.clone();
        invalid["params"][key] = bad;
        assert!(Request::decode(invalid.to_string().as_bytes()).is_err());
    }
    config["params"]["credential"] = Value::Null;
    for options in [
        r#"{"a":[{"b":1,"\u0062":2}]}"#,
        r#"{"n":18446744073709551616}"#,
    ] {
        let bad = config.to_string().replace("{}", options);
        assert!(matches!(
            Request::decode(bad.as_bytes()),
            Err(Error::InvalidFrame)
        ));
    }
    config["params"]["options"] = json!({"x":""});
    let room = MAX_FRAME_BYTES - config.to_string().len();
    config["params"]["options"]["x"] = json!("a".repeat(room));
    let mut frame = config.to_string().into_bytes();
    assert_eq!(frame.len(), MAX_FRAME_BYTES);
    assert_eq!(Request::decode(&frame)?.encode()?.len(), MAX_FRAME_BYTES);
    frame.push(b' ');
    assert!(matches!(Request::decode(&frame), Err(Error::TooLarge)));
    frame.truncate(MAX_FRAME_BYTES);
    frame[0] = b'\n';
    assert!(Request::decode(&frame).is_err());
    Ok(())
}

#[test]
fn receipt_requires_exact_operation_revision_and_durability() -> Test {
    let call = Request::decode(commit().to_string().as_bytes())?;
    let persistent = Some(Durability::ProcessCrash);
    let result = json!({"session_id":ID,"operation_id":OP,"revision":"9007199254740993",
        "durable_through":"9007199254740993"});
    let frame = response(&result);
    let decoded = call.decode_reply(&frame, persistent)?;
    assert!(call.encode_reply(&decoded, persistent)? == frame);
    for policy in [None, Some(Durability::Volatile)] {
        assert!(call.decode_reply(&frame, policy).is_err());
    }
    for (key, bad) in [
        ("operation_id", json!(ID)),
        ("session_id", json!(OP)),
        ("revision", json!("9007199254740992")),
        ("durable_through", json!("9007199254740992")),
        ("durable_through", json!("9007199254740994")),
        ("durable_through", Value::Null),
    ] {
        let mut changed = result.clone();
        changed[key] = bad;
        assert!(call.decode_reply(&response(&changed), persistent).is_err());
    }
    let mut changed = result;
    changed
        .as_object_mut()
        .expect("result")
        .remove("durable_through");
    assert!(
        call.decode_reply(&response(&changed), Some(Durability::Volatile))
            .is_err()
    );
    let raw = String::from_utf8(frame)?;
    for bad in [
        raw.replace("\"id\":1", "\"id\":2"),
        raw.replace("\"id\":1", r#""id":2,"\u0069d":1"#),
        raw.replace("\"result\":", r#""error":null,"result":"#),
    ] {
        assert!(call.decode_reply(bad.as_bytes(), persistent).is_err());
    }
    Ok(())
}

#[test]
fn error_codes_match_schema_and_never_forward_peer_text() -> Test {
    let schema: Value = serde_json::from_str(include_str!("../schemas/session-store-v1.json"))?;
    assert_eq!(schema["$id"], "urn:moly:session-store:1");
    let defs = &schema["$defs"];
    assert_eq!(defs["Limit"]["maximum"], MAX_ITEMS);
    assert_eq!(defs["Record"]["maxLength"], MAX_RECORD_BYTES);
    let codes = defs["Error"]["properties"]["code"]["enum"]
        .as_array()
        .expect("error codes");
    assert_eq!(codes.len(), 19);
    let call = Request::decode(commit().to_string().as_bytes())?;
    for name in codes {
        let code: Code = serde_json::from_value(name.clone())?;
        let frame = encode_error(call.id(), code)?;
        let wire: Value = serde_json::from_slice(&frame)?;
        assert!(wire["error"]["message"] == defs["Error"]["properties"]["message"]["const"]);
        assert_eq!(moly_protocol::store::decode_error(call.id(), &frame)?, code);
        let outcome = call.decode_reply(&frame, None);
        if matches!(
            code,
            Code::AlreadyInitialized
                | Code::IncompatibleVersion
                | Code::AlreadyConfigured
                | Code::AlreadyExists
                | Code::InUse
        ) {
            assert!(
                matches!(outcome, Err(Error::InvalidFrame)),
                "unexpected commit refusal: {code:?}"
            );
        } else {
            assert!(matches!(outcome,Err(Error::Rejected{id:1,code:actual}) if actual==code));
        }
    }
    let raw = String::from_utf8(encode_error(1, Code::Uncertain)?)?;
    for bad in [
        raw.replace("Session Store request failed", "peer_detail"),
        raw.replace("uncertain", "peer_detail"),
    ] {
        assert!(matches!(
            call.decode_reply(bad.as_bytes(), None),
            Err(Error::InvalidFrame)
        ));
    }
    Ok(())
}

fn entry(sequence: u64, id: &str) -> String {
    json!({"type":"entry","id":id,"parent_id":null,"sequence":sequence,"timestamp_ms":u64::MAX,
        "data":{"kind":"user","text":"é"}})
    .to_string()
}

pub(super) fn full_assistant(id: &str, extra: usize) -> String {
    // The compact v1 serializer writes both missing fields as explicit nulls.
    let mut value = json!({"type":"entry","id":id,"parent_id":null,"sequence":1,"timestamp_ms":0,
        "data":{"kind":"assistant","text":"","tool_calls":[]}});
    let growth = r#","metadata":null,"attribution":null"#.len();
    value["data"]["text"] =
        json!("a".repeat(MAX_RECORD_BYTES - value.to_string().len() - growth + extra));
    value.to_string()
}

#[test]
fn commits_and_pages_must_fit_after_v1_serialization() -> Test {
    let mut append = commit();
    append["params"]["base_revision"] = json!("0");
    let read = request(
        "store.read",
        json!({"session_id":ID,"revision":"1","offset":0,"limit":1}),
    );
    let call = Request::decode(read.to_string().as_bytes())?;
    let header = include_str!("../history/branched.jsonl")
        .lines()
        .next()
        .expect("header");
    for extra in [0, 1, 35] {
        let record = full_assistant(OP, extra);
        assert!(record.len() <= MAX_RECORD_BYTES);
        let snapshot = format!(
            "{header}\n{record}\n{{\"type\":\"selection\",\"head\":null,\"revision\":1}}\n"
        );
        let valid = moly_protocol::history::ConversationHistory::from_jsonl(&snapshot).is_ok();
        assert_eq!(valid, extra == 0);
        append["params"]["entries"] = json!([record]);
        assert_eq!(
            Request::decode(append.to_string().as_bytes()).is_ok(),
            valid
        );
        let page = json!({"session_id":ID,"revision":"1","head":null,"count":1,
            "offset":0,"entries":[record],"next_offset":null});
        assert_eq!(call.decode_reply(&response(&page), None).is_ok(), valid);
    }
    Ok(())
}

#[test]
fn commit_bounds_decoded_bytes_and_preserves_record_lexemes() -> Test {
    let mut call = commit();
    call["params"]["base_revision"] = json!("0");
    // Per-record compact sizes include both omitted nulls, but the
    // aggregate wire budget counts only the two original strings.
    let mut pair = vec![];
    for (id, seq) in [(ID, 1), (OP, 2)] {
        let mut record = json!({"type":"entry","id":id,"parent_id":null,"sequence":seq,"timestamp_ms":0,
            "data":{"kind":"assistant","text":"","tool_calls":[]}});
        record["data"]["text"] = json!("a".repeat(MAX_RECORD_BYTES / 2 - record.to_string().len()));
        assert_eq!(record.to_string().len(), MAX_RECORD_BYTES / 2);
        pair.push(record.to_string());
    }
    call["params"]["entries"] = json!(pair);
    Request::decode(call.to_string().as_bytes())?;
    let read = request(
        "store.read",
        json!({"session_id":ID,"revision":"2","offset":0,"limit":2}),
    );
    let page = json!({"session_id":ID,"revision":"2","head":null,"count":2,"offset":0,"next_offset":null,"entries":pair});
    Request::decode(read.to_string().as_bytes())?.decode_reply(&response(&page), None)?;
    let mut first = entry(1, ID);
    let second = entry(2, OP);
    first.push_str(&" ".repeat(MAX_RECORD_BYTES - first.len() - second.len()));
    call["params"]["entries"] = json!([first, second]);
    let wire = call.to_string();
    assert!(wire.len() > MAX_RECORD_BYTES);
    assert!(Request::decode(wire.as_bytes())?.encode()? == wire.as_bytes());
    first.push(' ');
    for invalid in [
        json!([first, second]),
        json!([second, entry(1, ID)]),
        json!([entry(2, ID), second]),
        json!([entry(1, ID), entry(2, ID)]),
        json!([format!("{second}\n")]),
        json!([second.replace("\"data\":", r#""\u0064ata":{},"data":"#)]),
        json!([second.replace(&u64::MAX.to_string(), "18446744073709551616")]),
    ] {
        call["params"]["entries"] = invalid;
        assert!(Request::decode(call.to_string().as_bytes()).is_err());
    }
    let mut records = vec![];
    for n in 1..=65 {
        records.push(entry(n, &format!("00000000-0000-4000-8000-{n:012}")));
        if n >= 64 {
            call["params"]["entries"] = json!(records);
            assert_eq!(
                Request::decode(call.to_string().as_bytes()).is_ok(),
                n == 64
            );
        }
    }
    Ok(())
}

#[test]
fn discovery_and_history_pages_must_make_correlated_progress() -> Test {
    let list = request("store.list", json!({"after":ID,"limit":2}));
    let call = Request::decode(list.to_string().as_bytes())?;
    let summary = |id: &str| json!({"session_id":id,"revision":"0","count":0,"head":null,"availability":"unknown"});
    let listed =
        |items: Value, cursor: &str| response(&json!({"sessions":items,"next_after":cursor}));
    call.decode_reply(&listed(json!([summary(OP), summary(CLAIM)]), CLAIM), None)?;
    for bad in [
        listed(json!([]), OP),
        listed(json!([summary(ID)]), ID),
        listed(json!([summary(CLAIM), summary(OP)]), OP),
        listed(json!([summary(OP)]), CLAIM),
        listed(json!([summary(OP), summary(OP)]), OP),
    ] {
        assert!(call.decode_reply(&bad, None).is_err());
    }
    let read = request(
        "store.read",
        json!({"session_id":ID,"revision":"4","offset":1,"limit":1}),
    );
    let call = Request::decode(read.to_string().as_bytes())?;
    let page = json!({"session_id":ID,"revision":"4","head":null,"count":3,"offset":1,
        "entries":[entry(2,ID)],"next_offset":2});
    call.decode_reply(&response(&page), None)?;
    for (key, bad) in [
        ("revision", json!("5")),
        ("count", json!(5)),
        ("offset", json!(0)),
        ("next_offset", json!(1)),
        ("next_offset", Value::Null),
        ("entries", json!([])),
        // Sequence 4 leaves no possible position for the final entry.
        ("entries", json!([entry(4, ID)])),
        ("entries", json!([entry(5, ID)])),
        ("entries", json!([entry(2, ID), entry(3, OP)])),
    ] {
        let mut changed = page.clone();
        changed[key] = bad;
        assert!(call.decode_reply(&response(&changed), None).is_err());
    }
    Ok(())
}
