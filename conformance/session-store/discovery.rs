//! Dedicated read-only Store channels, not an extension of a writer channel.
use super::{BRANCHED, CLAIM, ID, OP, RUNS, Test, entry, request, response};
use moly_protocol::store::{
    Code, Error, HistoryVersion,
    HistoryVersion::{V1, V2},
    Phase, Protocol,
    discovery::{Command, Reply, Request},
    encode_error,
};
use serde_json::{Value, json};

const NEGOTIATE: &str = "store.discovery.negotiate";
const BIND: &str = "store.discovery.bind";
const LIST: &str = "store.discovery.list";
const INSPECT: &str = "store.discovery.inspect";
const READ: &str = "store.discovery.read";
const NIL: &str = "00000000-0000-0000-0000-000000000000";
const LAST: &str = "ffffffff-ffff-ffff-ffff-ffffffffffff";

fn call(h: HistoryVersion, method: &str, params: Value) -> Result<Request, Error> {
    let phase = if method == BIND {
        Phase::Initialized
    } else {
        Phase::Configured
    };
    let bytes = request(method, params);
    let call = Request::decode_for(h, &bytes, phase, 0)?;
    assert!(call.encode()? == bytes);
    assert!(Request::new_for(h, call.id(), call.command().clone())?.encode()? == bytes);
    Ok(call)
}

fn view(id: &str, warned: bool) -> Value {
    let integrity = if warned {
        json!({"kind":"later_writes_may_be_lost","verified_bytes":u64::MAX.to_string()})
    } else {
        json!({"kind":"intact"})
    };
    json!({"session_id":id,"revision":"3","head":OP,"count":2,"integrity":integrity})
}

fn verified(id: &str, warned: bool) -> Value {
    json!({"kind":"verified","view":view(id,warned),"availability":"unknown"})
}

fn workspace() -> Value {
    json!({"kind":"workspace","workspace":"A"})
}
fn all() -> Value {
    json!({"kind":"all"})
}

fn list(scope: Value, after: Option<&str>, limit: u32) -> Result<Request, Error> {
    call(V2, LIST, json!({"scope":scope,"after":after,"limit":limit}))
}

fn page(items: Value, gap: bool, after: Option<&str>) -> Value {
    json!({"items":items,"unverified_scope":gap,"next_after":after})
}

fn refused(result: Result<Request, Error>, code: Code) {
    assert_eq!(result.err(), Some(Error::Rejected { id: 1, code }));
}

fn check(call: &Request, value: Value, valid: bool) -> Test {
    let bytes = response(&value);
    let decoded = call.decode_reply(&bytes);
    if valid {
        assert!(call.encode_reply(&decoded?)? == bytes);
    } else {
        assert_eq!(decoded.err(), Some(Error::InvalidFrame));
    }
    if let Ok(reply) = serde_json::from_value::<Reply>(value.clone())
        && serde_json::to_value(&reply)? == value
    {
        assert_eq!(call.encode_reply(&reply).is_ok(), valid);
    }
    Ok(())
}

fn offer(version: u16) -> Vec<u8> {
    request(
        NEGOTIATE,
        json!({"discovery_version":1,"history_version":version}),
    )
}

#[test]
fn an_exact_read_only_handshake_is_required_before_binding() -> Test {
    for h in [V1, V2] {
        let bytes = offer(h.number());
        let legacy =
            json!({"role":"session_store","protocol_version":1,"history_version":h.number()});
        let expected = json!({"role":"session_store","discovery_version":1,"history_version":h.number(),"read_only":true});
        for call in [
            Request::decode_offer(&bytes, 0)?,
            Request::decode_for(h, &bytes, Phase::New, 0)?,
            Request::new_for(
                h,
                1,
                Command::Negotiate {
                    discovery_version: 1,
                    history_version: h.number(),
                },
            )?,
        ] {
            assert_eq!(call.id(), 1);
            assert_eq!(call.history_version(), h);
            assert!(call.encode()? == bytes);
            check(&call, expected.clone(), true)?;
            check(&call, legacy.clone(), false)?;
            for (key, wrong) in [
                ("role", json!("agent_server")),
                ("discovery_version", json!(2)),
                ("history_version", json!(3 - h.number())),
                ("read_only", json!(false)),
                ("extra", Value::Null),
            ] {
                let mut changed = expected.clone();
                changed[key] = wrong;
                check(&call, changed, false)?;
            }
        }
        refused(
            Request::decode_for(h, &offer(3 - h.number()), Phase::New, 0),
            Code::IncompatibleVersion,
        );
        for p in [Protocol::V1(h), Protocol::V2(h)] {
            assert_eq!(
                p.decode(&bytes, Phase::New, 0).err(),
                Some(Error::Rejected {
                    id: 1,
                    code: Code::UnknownMethod
                })
            );
        }
    }
    refused(
        Request::decode_offer(&offer(3), 0),
        Code::IncompatibleVersion,
    );
    for version in [
        json!(0),
        json!(2),
        json!(65535),
        json!(65536),
        json!(1.0),
        json!("1"),
    ] {
        let bytes = request(
            NEGOTIATE,
            json!({"discovery_version":version,"history_version":2}),
        );
        refused(
            Request::decode_offer(&bytes, 0),
            if version.as_u64().is_some_and(|n| n <= 65535) {
                Code::IncompatibleVersion
            } else {
                Code::InvalidParams
            },
        );
    }
    Ok(())
}

#[test]
fn discovery_schema_shares_record_rules_but_not_mutations() -> Test {
    let writer: Value = serde_json::from_str(include_str!("../schemas/session-store-v2.json"))?;
    let reader: Value =
        serde_json::from_str(include_str!("../schemas/session-store-discovery-v1.json"))?;
    let defs = &reader["$defs"];
    for name in [
        "Identity",
        "NullableIdentity",
        "Revision",
        "Count",
        "Limit",
        "Namespace",
        "Record",
        "Header",
        "Entries",
        "Session",
    ] {
        assert!(defs[name].is_object());
        assert_eq!(defs[name], writer["$defs"][name]);
    }
    let request = &defs["Envelope"]["oneOf"][0];
    let methods: Vec<_> = request["oneOf"]
        .as_array()
        .expect("methods")
        .iter()
        .map(|shape| &shape["properties"]["method"]["const"])
        .collect();
    assert_eq!(methods, [NEGOTIATE, BIND, LIST, INSPECT, READ]);
    for name in ["Negotiate", "Negotiated"] {
        let properties = &defs[name]["properties"];
        assert_eq!(properties["discovery_version"], json!({"const":1}));
        assert_eq!(properties["history_version"], json!({"enum":[1,2]}));
    }
    for name in ["Negotiated", "Bound"] {
        assert_eq!(defs[name]["properties"]["read_only"], json!({"const":true}));
    }
    Ok(())
}

#[test]
fn binding_checks_options_depth_and_encoded_frame_size_separately() -> Test {
    use moly_protocol::store::MAX_FRAME_BYTES;
    let mut options = Value::Null;
    for _ in 0..64 {
        options = json!({"x":options});
    }
    call(V1, BIND, json!({"namespace":"A","options":options}))?;
    refused(
        call(V1, BIND, json!({"namespace":"A","options":{"x":options}})),
        Code::InvalidParams,
    );
    let mut exact = offer(1);
    exact.resize(MAX_FRAME_BYTES, b' ');
    Request::decode_offer(&exact, 0)?;
    exact.push(b' ');
    assert_eq!(
        Request::decode_offer(&exact, 0).err(),
        Some(Error::TooLarge)
    );
    let bind = Request::new_for(
        V1,
        1,
        Command::Bind {
            namespace: "A".into(),
            options: json!({"x":"\t".repeat(MAX_FRAME_BYTES/2)}),
        },
    )?;
    assert_eq!(bind.encode().err(), Some(Error::TooLarge));
    Ok(())
}

#[test]
fn inspection_preserves_maximum_records_that_do_not_fit_agent_frames() -> Test {
    use moly_protocol::history::MAX_RECORD_BYTES;
    for (fixture, h) in [(BRANCHED, V1), (RUNS, V2)] {
        let pad =
            |record: &str, bytes: usize| format!("{record}{}", "\t".repeat(bytes - record.len()));
        let inspect = call(h, INSPECT, json!({"session_id":ID}))?;
        let header = fixture.lines().next().expect("fixture header");
        let v = view(ID, false);
        let body = |header: &str| json!({"view":v,"availability":"available","header":header});
        let full = pad(header, MAX_RECORD_BYTES);
        // Quoting the tabs alone makes this larger than an Agent Server frame.
        assert!(response(&body(&full)).len() > MAX_RECORD_BYTES);
        check(&inspect, body(&full), true)?;
        check(&inspect, body(&(full + " ")), false)?;
        let read = call(h, READ, json!({"view":v,"offset":0,"limit":2}))?;
        let first = entry(fixture, 1).to_string();
        let second = entry(fixture, 2).to_string();
        let page = |bytes| json!({"view":v,"offset":0,"entries":[pad(&first,bytes),second],"next_offset":null});
        check(&read, page(MAX_RECORD_BYTES - second.len()), true)?;
        check(&read, page(MAX_RECORD_BYTES - second.len() + 1), false)?;
    }
    Ok(())
}

#[test]
fn a_discovery_channel_never_accepts_writer_methods_or_credentials() -> Test {
    for phase in [Phase::New, Phase::Initialized, Phase::Configured] {
        for method in [
            "initialize",
            "store.configure",
            "store.acquire",
            "store.create",
            "store.release",
            "store.list",
            "store.inspect",
            "store.read",
            "store.commit",
            "store.discovery.create",
        ] {
            refused(
                Request::decode_for(V2, &request(method, json!({})), phase, 0),
                Code::UnknownMethod,
            );
        }
        for method in [NEGOTIATE, BIND, LIST, INSPECT, READ] {
            let bytes = request(method, json!({}));
            let code = match (method, phase) {
                (NEGOTIATE, Phase::New) | (BIND, Phase::Initialized) => Code::InvalidParams,
                (NEGOTIATE, _) => Code::AlreadyInitialized,
                (_, Phase::New) => Code::NotInitialized,
                (BIND, _) => Code::AlreadyConfigured,
                (_, Phase::Initialized) => Code::NotConfigured,
                (_, Phase::Configured) => Code::InvalidParams,
            };
            refused(Request::decode_for(V1, &bytes, phase, 0), code);
            assert_eq!(
                Request::decode_for(V1, &bytes, phase, 1).err(),
                Some(Error::InvalidFrame)
            );
        }
    }
    let params = json!({"namespace":"A","options":{}});
    refused(
        Request::decode_offer(&request(BIND, params.clone()), 0),
        Code::NotInitialized,
    );
    for bad in [
        json!({"namespace":"A","options":{},"credential":null}),
        json!({"namespace":"A","options":[]}),
        json!({"namespace":"../other","options":{}}),
    ] {
        refused(call(V2, BIND, bad), Code::InvalidParams);
    }
    let bind = call(V2, BIND, params)?;
    check(&bind, json!({"namespace":"A","read_only":true}), true)?;
    for wrong in [
        json!({"namespace":"A","read_only":false}),
        json!({"namespace":"B","read_only":true}),
        json!({"namespace":"A","durability":"process_crash"}),
    ] {
        check(&bind, wrong, false)?;
    }
    Ok(())
}

#[test]
fn discovery_envelopes_keep_strict_framing_and_redacted_correlated_errors() -> Test {
    let wire = String::from_utf8(offer(2))?;
    for bad in [
        format!("{wire}\n"),
        format!("\r{wire}"),
        wire.replace("\"id\":1", "\"id\":0"),
        wire.replace(
            "\"history_version\":2",
            r#""hist\u006fry_version":2,"history_version":2"#,
        ),
    ] {
        assert_eq!(
            Request::decode_offer(bad.as_bytes(), 0).err(),
            Some(Error::InvalidFrame)
        );
    }
    let bind = call(V1, BIND, json!({"namespace":"fixture","options":{}}))?;
    let scan = list(all(), None, 1)?;
    let inspect = call(V2, INSPECT, json!({"session_id":ID}))?;
    let read = call(V2, READ, json!({"view":view(ID,true),"offset":0,"limit":1}))?;
    let negotiate = Request::decode_offer(&offer(2), 0)?;
    for (i, q) in [&negotiate, &bind, &scan, &inspect, &read]
        .into_iter()
        .enumerate()
    {
        for (code, applies) in [
            (Code::Denied, true),
            (Code::Corrupt, true),
            (Code::AlreadyInitialized, i == 0),
            (Code::IncompatibleVersion, i == 0),
            (Code::NotInitialized, i != 0),
            (Code::AlreadyConfigured, i == 1),
            (Code::NotConfigured, i >= 2),
            (Code::NotFound, matches!(i, 1 | 3 | 4)),
            (Code::RevisionConflict, i == 4),
            (Code::Uncertain, false),
            (Code::AlreadyExists, false),
            (Code::InUse, false),
            (Code::StaleOwner, false),
            (Code::OperationConflict, false),
        ] {
            assert_eq!(
                q.decode_reply(&encode_error(1, code)?).err(),
                Some(if applies {
                    Error::Rejected { id: 1, code }
                } else {
                    Error::InvalidFrame
                })
            );
        }
        assert_eq!(
            q.decode_reply(&encode_error(2, Code::Denied)?).err(),
            Some(Error::InvalidFrame)
        );
    }
    let err = String::from_utf8(encode_error(1, Code::Denied)?)?
        .replace("Session Store request failed", "peer diagnostic");
    assert_eq!(
        bind.decode_reply(err.as_bytes()).err(),
        Some(Error::InvalidFrame)
    );
    Ok(())
}

#[test]
fn list_requires_an_explicit_bounded_scope_and_private_position() -> Test {
    let n = moly_protocol::store::discovery::MAX_WORKSPACE_BYTES;
    let scope = |s: &str| json!({"kind":"workspace","workspace":s});
    let edge = "λ".repeat(n / 2);
    list(scope(&edge), Some(ID), 64)?;
    for bad in [
        scope(&(edge + "x")),
        scope(""),
        json!({"kind":"all","workspace":"A"}),
        json!({"kind":"workspace"}),
        json!("all"),
        Value::Null,
    ] {
        refused(list(bad, None, 1), Code::InvalidParams);
    }
    refused(list(all(), Some(NIL), 1), Code::InvalidParams);
    for limit in [0, 65] {
        refused(list(all(), None, limit), Code::InvalidParams);
    }
    refused(
        call(V2, LIST, json!({"scope":all(),"limit":1})),
        Code::InvalidParams,
    );
    refused(
        call(V2, LIST, json!({"after":null,"limit":1})),
        Code::InvalidParams,
    );
    Ok(())
}

#[test]
fn filtered_progress_can_be_invisible_but_must_consume_scan_budget() -> Test {
    let one = list(workspace(), Some(ID), 1)?;
    let two = list(workspace(), Some(ID), 2)?;
    let row = verified(OP, true);
    let mut invalid = row.clone();
    invalid["view"]["integrity"]["verified_bytes"] = json!("0");
    check(&two, page(json!([invalid]), false, None), false)?;
    invalid = row.clone();
    invalid["view"]["count"] = json!(4);
    check(
        &list(all(), None, 2)?,
        page(json!([invalid]), false, None),
        false,
    )?;
    for gap in [false, true] {
        for end in [None, Some(OP), Some(CLAIM)] {
            check(&one, page(json!([]), gap, end), true)?;
            check(
                &one,
                page(json!([row]), gap, end),
                !gap && end != Some(CLAIM),
            )?;
            check(&two, page(json!([row]), gap, end), true)?;
        }
    }
    let adjacent = "00000000-0000-0000-0000-000000000001";
    check(
        &list(workspace(), None, 2)?,
        page(json!([verified(adjacent, false)]), true, Some(adjacent)),
        false,
    )?;
    for bad in [
        page(json!([]), false, Some(ID)),
        page(json!([]), true, Some(NIL)),
        page(json!([]), false, Some(LAST)),
        page(json!([verified(CLAIM, false)]), false, Some(OP)),
        page(json!([row, row]), false, None),
        page(json!([verified(ID, false)]), false, None),
        page(json!([verified(CLAIM, false), row]), false, None),
    ] {
        check(&two, bad, false)?;
    }
    Ok(())
}

#[test]
fn only_explicit_all_can_report_unverified_ids_and_item_failures() -> Test {
    let scan = list(all(), None, 3)?;
    let scoped = list(workspace(), None, 3)?;
    for code in [
        "corrupt",
        "denied",
        "unsupported",
        "unavailable",
        "limit_exceeded",
        "not_found",
        "uncertain",
        "in_use",
    ] {
        let items = json!([verified(ID,false),{"kind":"problem","session_id":OP,"code":code},verified(CLAIM,true)]);
        let mixed = page(items, false, Some(CLAIM));
        check(
            &scan,
            mixed.clone(),
            !matches!(code, "not_found" | "uncertain" | "in_use"),
        )?;
        check(&scoped, mixed, false)?;
    }
    for bad in [
        page(json!([]), true, None),
        page(json!([]), false, Some(OP)),
        page(json!([verified(ID, false)]), false, Some(OP)),
        page(
            json!([{"kind":"problem","session_id":NIL,"code":"denied"}]),
            false,
            None,
        ),
        json!({"sessions":[],"next_after":null}),
    ] {
        check(&scan, bad, false)?;
    }
    Ok(())
}

#[test]
fn warned_inspection_requires_an_exact_header_and_well_formed_boundary() -> Test {
    refused(
        call(V1, INSPECT, json!({"session_id":NIL})),
        Code::InvalidParams,
    );
    for (fixture, h) in [(BRANCHED, V1), (RUNS, V2)] {
        let header = format!(" {}\t", fixture.lines().next().expect("fixture header"));
        let inspect = call(h, INSPECT, json!({"session_id":ID}))?;
        let inspected = |view: Value| json!({"view":view,"availability":"unknown","header":header});
        let other = call(
            if h == V1 { V2 } else { V1 },
            INSPECT,
            json!({"session_id":ID}),
        )?;
        for warned in [false, true] {
            let v = view(ID, warned);
            check(&inspect, inspected(v.clone()), true)?;
            check(&other, inspected(v.clone()), false)?;
            check(&inspect, inspected(view(OP, warned)), false)?;
            let mut wrong = inspected(v.clone());
            wrong["header"] = json!(header.replace(ID, OP));
            check(&inspect, wrong, false)?;
            for (key, bad) in [
                ("head", json!(NIL)),
                ("revision", json!("1")),
                ("count", json!(0)),
                ("count", json!(100001)),
                ("integrity", Value::Null),
                ("session_id", json!(NIL)),
            ] {
                let mut bad_view = v.clone();
                bad_view[key] = bad;
                check(&inspect, inspected(bad_view.clone()), false)?;
                refused(
                    call(h, READ, json!({"view":bad_view,"offset":0,"limit":1})),
                    Code::InvalidParams,
                );
            }
        }
        for bad in [
            json!("0"),
            json!("01"),
            json!(2),
            json!("18446744073709551616"),
            Value::Null,
        ] {
            let mut v = view(ID, true);
            v["integrity"]["verified_bytes"] = bad;
            check(&inspect, inspected(v), false)?;
        }
    }
    Ok(())
}

#[test]
fn even_the_last_read_must_echo_the_exact_warning_and_inspection() -> Test {
    for (fixture, h) in [(BRANCHED, V1), (RUNS, V2)] {
        let v = view(ID, true);
        let record = format!("{} ", entry(fixture, 1));
        let read = |offset, limit| call(h, READ, json!({"view":v,"offset":offset,"limit":limit}));
        let start = read(0, 1)?;
        check(
            &start,
            json!({"view":v,"offset":0,"entries":[],"next_offset":0}),
            false,
        )?;
        let mut data = json!({"view":v,"offset":0,"entries":[record],"next_offset":1});
        check(&start, data.clone(), true)?;
        let wrong = if h == V1 { RUNS } else { BRANCHED };
        data["entries"] = json!([entry(wrong, 1).to_string()]);
        check(&start, data.clone(), false)?;
        let mut late = entry(fixture, 2);
        late["sequence"] = json!(3);
        data["entries"] = json!([late.to_string()]);
        check(&start, data.clone(), false)?;
        data["offset"] = json!(1);
        data["next_offset"] = Value::Null;
        check(&read(1, 1)?, data.clone(), true)?;
        data["entries"] = json!([record, late.to_string()]);
        data["offset"] = json!(0);
        check(&start, data.clone(), false)?;
        check(&read(0, 2)?, data, true)?;
        let done = read(2, 1)?;
        let end = json!({"view":v,"offset":2,"entries":[],"next_offset":null});
        check(&done, end.clone(), true)?;
        check(&start, end.clone(), false)?;
        for (field, bad) in [
            ("integrity", json!({"kind":"intact"})),
            (
                "integrity",
                json!({"kind":"later_writes_may_be_lost","verified_bytes":"9"}),
            ),
            ("session_id", json!(OP)),
            ("head", Value::Null),
            ("count", json!(3)),
            ("revision", json!("4")),
        ] {
            let mut changed = end.clone();
            changed["view"][field] = bad;
            check(&done, changed, false)?;
        }
        for (field, bad) in [
            ("next_offset", json!(2)),
            ("offset", json!(1)),
            ("entries", json!([record])),
        ] {
            let mut changed = end.clone();
            changed[field] = bad;
            check(&done, changed, false)?;
        }
        refused(read(3, 1), Code::InvalidParams);
        refused(read(0, 0), Code::InvalidParams);
        refused(read(0, 65), Code::InvalidParams);
    }
    Ok(())
}
