//! MSSP v2 changes the handshake and only the successful acquire result.
use super::{BRANCHED, CLAIM, ID, OP, RUNS, Test, check_reply, rejected, request, response};
use moly_protocol::store::{
    Code, Command, Error, Grant, HistoryVersion,
    HistoryVersion::{V1, V2},
    Phase, Protocol, Request, Response, encode_error,
};
use serde_json::{Value, json};

#[test]
fn schema_changes_only_the_protocol_and_acquire_result() -> Test {
    let mut expected: Value =
        serde_json::from_str(include_str!("../schemas/session-store-v1.json"))?;
    let mut actual: Value = serde_json::from_str(include_str!("../schemas/session-store-v2.json"))?;
    assert_eq!(
        actual["$schema"],
        "https://json-schema.org/draft/2020-12/schema"
    );
    expected["$id"] = json!("urn:moly:session-store:2");
    expected["title"] = json!("Moly Session Store Protocol (MSSP) v2");
    let defs = &mut expected["$defs"];
    for name in ["Initialize", "Initialized"] {
        defs[name]["properties"]["protocol_version"]["const"] = json!(2);
    }
    let acquired = &mut defs["Acquired"];
    acquired["required"]
        .as_array_mut()
        .expect("required fields")
        .push(json!("guaranteed_commits"));
    acquired["properties"]["guaranteed_commits"] =
        json!({"type":"integer","minimum":0,"maximum":u32::MAX});
    actual["$defs"]["Acquired"]["properties"]["guaranteed_commits"]
        .as_object_mut()
        .expect("grant field")
        .remove("description");
    assert_eq!(actual, expected);
    Ok(())
}

const PAIRS: [(Protocol, u16, HistoryVersion); 4] = [
    (Protocol::V1(V1), 1, V1),
    (Protocol::V1(V2), 1, V2),
    (Protocol::V2(V1), 2, V1),
    (Protocol::V2(V2), 2, V2),
];

#[test]
fn offers_and_echoes_pin_both_versions_independently() -> Test {
    for (offered, protocol_version, history) in PAIRS {
        let history_version = history.number();
        assert_eq!(offered.number(), protocol_version);
        assert_eq!(offered.history(), history);
        let command = Command::Initialize {
            protocol_version,
            history_version,
        };
        let bytes = request(
            "initialize",
            json!({"protocol_version":protocol_version,"history_version":history_version}),
        );
        let call = Request::decode_offer(&bytes, 0)?;
        assert_eq!(call.protocol(), offered);
        assert_eq!(call.history_version(), history);
        assert!(call.encode()? == bytes);
        for (pinned, number, format) in PAIRS {
            for candidate in [
                pinned.request(1, command.clone()),
                pinned.decode(&bytes, Phase::New, 0),
            ] {
                if pinned == offered {
                    let candidate = candidate?;
                    assert_eq!(candidate.protocol(), offered);
                    assert!(candidate.encode()? == bytes);
                } else {
                    rejected(candidate, Code::IncompatibleVersion);
                }
            }
            check_reply(
                &call,
                json!({"role":"session_store","protocol_version":number,"history_version":format.number()}),
                pinned == offered,
            )?;
        }
        for role in ["server", "model_provider"] {
            check_reply(
                &call,
                json!({"role":role,"protocol_version":protocol_version,"history_version":history_version}),
                false,
            )?;
        }
        invalid_response(
            &call,
            &response(&json!({"role":"model_provider","protocol_version":2})),
        );
        invalid_response(
            &call,
            &response(
                &json!({"role":"session_store","protocol_version":protocol_version,
            "history_version":history_version,"guaranteed_commits":0}),
            ),
        );
        if protocol_version == 2 {
            for legacy in [
                Request::new(1, command.clone()),
                Request::new_for(history, 1, command),
                Request::decode(&bytes),
                Request::decode_in(&bytes, Phase::New, 0),
                Request::decode_for(history, &bytes, Phase::New, 0),
                Request::decode_initial(&bytes, 0),
            ] {
                rejected(legacy, Code::IncompatibleVersion);
            }
        } else {
            assert_eq!(Request::decode_initial(&bytes, 0)?.protocol(), offered);
        }
    }
    Ok(())
}

#[test]
fn failed_offers_require_an_explicit_higher_id_retry() -> Test {
    for params in [
        json!({"protocol_version":0,"history_version":1}),
        json!({"protocol_version":65535,"history_version":2}),
        json!({"protocol_version":2,"history_version":3}),
    ] {
        rejected(
            Request::decode_offer(&request("initialize", params), 0),
            Code::IncompatibleVersion,
        );
    }
    for params in [
        json!({"protocol_version":2}), // MPP v2, not a Store offer
        json!({"history_version":2}),
        json!({"protocol_version":null,"history_version":2}),
        json!({"protocol_version":2.0,"history_version":1}),
        json!({"protocol_version":65536,"history_version":2}),
        json!({"protocol_version":2,"history_version":65536}),
        json!({"protocol_version":2,"history_version":1,"guaranteed_commits":0}),
    ] {
        rejected(
            Request::decode_offer(&request("initialize", params), 0),
            Code::InvalidParams,
        );
    }
    rejected(
        Request::decode_offer(&request("store.acquire", json!({})), 0),
        Code::NotInitialized,
    );
    let mut offer = json!({"type":"request","version":1,"id":1,"method":"initialize",
        "params":{"protocol_version":2,"history_version":1}});
    assert_eq!(
        Request::decode_offer(&serde_json::to_vec(&offer)?, 1).err(),
        Some(Error::InvalidFrame)
    );
    offer["id"] = json!(2);
    let bytes = serde_json::to_vec(&offer)?;
    let pinned = Request::decode_offer(&bytes, 1)?.protocol();
    assert_eq!(pinned, Protocol::V2(V1));
    assert_eq!(
        pinned.decode(&bytes, Phase::Initialized, 1).err(),
        Some(Error::Rejected {
            id: 2,
            code: Code::AlreadyInitialized
        })
    );
    offer["version"] = json!(2);
    assert_eq!(
        Request::decode_offer(&serde_json::to_vec(&offer)?, 1).err(),
        Some(Error::InvalidFrame)
    );
    Ok(())
}

fn acquired(history: HistoryVersion) -> Value {
    let fixture = match history {
        V1 => BRANCHED,
        V2 => RUNS,
    };
    let header = fixture.lines().next().expect("session header");
    json!({"summary":{"session_id":ID,"revision":"0","head":null,"count":0,"availability":"in_use"},
        "header":format!(" {header}\t"),"claim":CLAIM})
}

fn check_grant(call: &Request, result: &Value, valid: bool) -> Test {
    let grant: Grant = serde_json::from_value(result.clone())?;
    let frame = response(result);
    let encoded = call.encode_response(&Response::Granted(grant), None);
    let decoded = call.decode_response(&frame, None);
    assert_eq!(
        call.decode_reply(&frame, None).err(),
        Some(Error::InvalidFrame)
    );
    if valid {
        assert!(encoded? == frame);
        let Response::Granted(grant) = decoded? else {
            panic!("expected a capacity grant");
        };
        assert_eq!(result["guaranteed_commits"], grant.guaranteed_commits);
        assert!(serde_json::to_value(grant)? == *result);
    } else {
        assert_eq!(encoded.err(), Some(Error::InvalidFrame));
        assert_eq!(decoded.err(), Some(Error::InvalidFrame));
    }
    Ok(())
}

#[test]
fn only_mssp_v2_acquire_takes_a_grant_and_never_a_legacy_reply() -> Test {
    let bytes = request("store.acquire", json!({"session_id":ID}));
    for (protocol, version, history) in PAIRS {
        let call = protocol.decode(&bytes, Phase::Configured, 0)?;
        assert_eq!(call.protocol(), protocol);
        assert!(call.encode()? == bytes);
        let mut result = acquired(history);
        check_reply(&call, result.clone(), version == 1)?;
        for capacity in [0, 1, 100_001, u32::MAX] {
            result["guaranteed_commits"] = json!(capacity);
            check_grant(&call, &result, version == 2)?;
        }
        // Capacity is neither a revision delta nor a count of remaining entries.
        result["summary"]["revision"] = json!(u64::MAX.to_string());
        result["summary"]["count"] = json!(100_000);
        result["summary"]["head"] = json!(OP);
        check_grant(
            &protocol.request(1, call.command().clone())?,
            &result,
            version == 2,
        )?;

        let inspect = protocol.decode(
            &request("store.inspect", json!({"session_id":ID})),
            Phase::Configured,
            0,
        )?;
        check_grant(&inspect, &result, false)?;
        result.as_object_mut().expect("result").remove("claim");
        invalid_response(&inspect, &response(&result));
        result
            .as_object_mut()
            .expect("result")
            .remove("guaranteed_commits");
        check_reply(&inspect, result, true)?;
        let extra = request(
            "store.acquire",
            json!({"session_id":ID,"guaranteed_commits":1}),
        );
        rejected(
            protocol.decode(&extra, Phase::Configured, 0),
            Code::InvalidParams,
        );
    }
    Ok(())
}

#[test]
fn grant_validation_preserves_claim_summary_and_history_checks() -> Test {
    let bytes = request("store.acquire", json!({"session_id":ID}));
    for (history, other) in [(V1, V2), (V2, V1)] {
        let call = Protocol::V2(history).decode(&bytes, Phase::Configured, 0)?;
        let mut result = acquired(history);
        result["guaranteed_commits"] = json!(1);
        let mut unrelated = result.clone();
        unrelated["summary"]["session_id"] = json!(OP);
        unrelated["header"] = json!(result["header"].as_str().expect("header").replace(ID, OP));
        check_grant(&call, &unrelated, false)?;
        for (path, bad) in [
            ("/claim", json!("00000000-0000-0000-0000-000000000000")),
            ("/header", acquired(other)["header"].clone()),
            ("/header", unrelated["header"].clone()),
            ("/summary/session_id", json!(OP)),
            ("/summary/availability", json!("available")),
            ("/summary/availability", json!("unknown")),
            ("/summary/count", json!(1)),
            ("/summary/head", json!(OP)),
        ] {
            let mut changed = result.clone();
            *changed.pointer_mut(path).expect("grant field") = bad;
            check_grant(&call, &changed, false)?;
        }
        result["summary"]["revision"] = json!("100001");
        result["summary"]["count"] = json!(100_001);
        check_grant(&call, &result, false)?;
    }
    Ok(())
}

fn invalid_response(call: &Request, bytes: &[u8]) {
    assert_eq!(
        call.decode_response(bytes, None).err(),
        Some(Error::InvalidFrame)
    );
    assert_eq!(
        call.decode_reply(bytes, None).err(),
        Some(Error::InvalidFrame)
    );
}

#[test]
fn grant_fields_are_exact_and_correlated() -> Test {
    let call = Protocol::V2(V1).decode(
        &request("store.acquire", json!({"session_id":ID})),
        Phase::Configured,
        0,
    )?;
    let mut result = acquired(V1);
    result["guaranteed_commits"] = json!(0);
    check_grant(&call, &result, true)?;
    for field in ["summary", "header", "claim", "guaranteed_commits"] {
        let mut changed = result.clone();
        changed.as_object_mut().expect("grant").remove(field);
        invalid_response(&call, &response(&changed));
        changed[field] = Value::Null;
        invalid_response(&call, &response(&changed));
    }
    let mut missing = result.clone();
    missing["summary"]
        .as_object_mut()
        .expect("summary")
        .remove("head");
    invalid_response(&call, &response(&missing));
    let frame = json!({"type":"response","version":1,"id":1,"result":result});
    for (path, bad) in [
        ("/result/claim", json!(CLAIM.to_uppercase())),
        ("/id", json!(2)),
        ("/version", json!(2)),
        ("/type", json!("request")),
    ] {
        let mut changed = frame.clone();
        *changed.pointer_mut(path).expect("frame field") = bad;
        invalid_response(&call, &serde_json::to_vec(&changed)?);
    }
    for path in ["", "/result", "/result/summary"] {
        let mut changed = frame.clone();
        changed.pointer_mut(path).expect("object")["extra"] = Value::Null;
        invalid_response(&call, &serde_json::to_vec(&changed)?);
    }
    // Use raw tokens to retain negative zero, exponent syntax and duplicate keys.
    let raw = frame.to_string();
    for token in [
        "true",
        "\"0\"",
        "[]",
        "{}",
        "-1",
        "-0",
        "0.0",
        "1e0",
        "4294967296",
        r#"0,"guaranteed_\u0063ommits":1"#,
    ] {
        let changed = raw.replace(
            r#""guaranteed_commits":0"#,
            &format!(r#""guaranteed_commits":{token}"#),
        );
        invalid_response(&call, changed.as_bytes());
    }
    let refusal = encode_error(1, Code::InUse)?;
    let in_use = Some(Error::Rejected {
        id: 1,
        code: Code::InUse,
    });
    assert_eq!(call.decode_response(&refusal, None).err(), in_use);
    assert_eq!(call.decode_reply(&refusal, None).err(), in_use);
    invalid_response(&call, &encode_error(1, Code::StaleOwner)?);
    Ok(())
}
