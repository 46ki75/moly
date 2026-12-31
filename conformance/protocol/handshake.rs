//! Agent discovery negotiation and first requests, not a Store or a live connection.
use moly_protocol::{
    Body, Message, SessionId, decode_agent_json,
    model::ComponentCommand,
    saved::handshake::{Binding, Negotiation, Query, offer},
    store::{HistoryVersion, discovery::Scope},
};
use serde_json::{Value, json};
use uuid::Uuid;

type Test = Result<(), Box<dyn std::error::Error>>;

#[test]
fn handshake_schema_shares_discovery_limits_not_the_store_cursor() -> Test {
    let schema: Value = serde_json::from_str(include_str!("../schemas/saved-handshake-v1.json"))?;
    let store: Value =
        serde_json::from_str(include_str!("../schemas/session-store-discovery-v1.json"))?;
    let id = store["$id"].as_str().ok_or("discovery ID")?;
    let definitions = &schema["$defs"];
    let list = &definitions["List"]["properties"];
    assert!(list.get("after").is_none());
    assert_eq!(
        list["scope"]["$ref"],
        format!("{id}#/$defs/List/properties/scope")
    );
    assert_eq!(list["limit"]["$ref"], format!("{id}#/$defs/Limit"));
    assert_eq!(
        definitions["Identity"]["$ref"],
        format!("{id}#/$defs/Identity")
    );
    assert_eq!(
        definitions["Binding"]["properties"]["namespace"]["$ref"],
        format!("{id}#/$defs/Namespace")
    );
    for name in [
        "Offer",
        "Acknowledgment",
        "Initial",
        "List",
        "Inspect",
        "Command",
        "Binding",
    ] {
        let shape = &definitions[name];
        assert_eq!(shape["additionalProperties"], false);
        let required = shape["required"].as_array().ok_or("required")?;
        let fields = shape["properties"].as_object().ok_or("fields")?;
        assert_eq!(required.len(), fields.len());
        assert!(fields.keys().all(|key| required.contains(&json!(key))));
    }
    Ok(())
}

fn binding() -> Binding {
    Binding {
        command: ComponentCommand {
            executable: if cfg!(windows) {
                r"C:\fixture\store.exe"
            } else {
                "/fixture/store"
            }
            .into(),
            args: vec!["read-only".into()],
            env: [("SYNTHETIC".into(), "true".into())].into(),
        },
        namespace: "Example_A-1".into(),
        options: json!({"key":[u64::MAX,i64::MIN,0.125,"18446744073709551616"]}),
    }
}

#[test]
fn standalone_binding_has_the_same_closed_shape_and_limits_as_a_query() -> Test {
    use moly_protocol::MAX_FRAME_BYTES;
    let mut valid = serde_json::to_vec_pretty(&binding())?;
    valid.resize(MAX_FRAME_BYTES, b' ');
    let decoded = Binding::decode(&valid)?;
    assert_eq!(decoded.command, binding().command);
    assert_eq!(decoded.namespace, binding().namespace);
    assert_eq!(decoded.options, binding().options);
    valid.push(b' ');
    assert!(Binding::decode(&valid).is_err());

    let value = serde_json::to_value(binding())?;
    for path in ["", "/command"] {
        for key in value
            .pointer(path)
            .and_then(Value::as_object)
            .ok_or("object")?
            .keys()
        {
            let mut bad = value.clone();
            bad.pointer_mut(path)
                .and_then(Value::as_object_mut)
                .ok_or("object")?
                .remove(key);
            assert!(Binding::decode(&serde_json::to_vec(&bad)?).is_err());
        }
        let mut bad = value.clone();
        bad.pointer_mut(path).ok_or("object")?["credential"] = Value::Null;
        assert!(Binding::decode(&serde_json::to_vec(&bad)?).is_err());
    }
    for (path, replacement) in [
        ("/namespace", json!("bad name")),
        ("/options", nested(65)),
        ("/options", json!(null)),
        ("/command/executable", json!("relative")),
        ("/command/args", json!(["\0"])),
        ("/command/env", json!({"=":"x"})),
    ] {
        let mut bad = value.clone();
        *bad.pointer_mut(path).ok_or("field")? = replacement;
        assert!(Binding::decode(&serde_json::to_vec(&bad)?).is_err());
    }
    Ok(())
}

#[test]
fn standalone_binding_checks_original_bytes_before_normalization() -> Test {
    let valid = serde_json::to_string(&binding())?;
    for (before, after) in [
        (
            r#""namespace":"#,
            r#""\u006eamespace":"other","namespace":"#,
        ),
        (r#""env":"#, r#""env":{},"env":"#),
        (r#""SYNTHETIC":"#, r#""SYNTHETI\u0043":"x","SYNTHETIC":"#),
        (r#""key":"#, r#""key":1,"k\u0065y":"#),
        ("18446744073709551615", "18446744073709551616"),
        ("-9223372036854775808", "-9223372036854775809"),
        ("0.125", "1e9999"),
    ] {
        let changed = valid.replace(before, after);
        assert_ne!(changed, valid);
        assert!(Binding::decode(changed.as_bytes()).is_err(), "{before}");
    }
    for suffix in [b"{}".as_slice(), b"\xff", b"\0"] {
        assert!(Binding::decode(&[valid.as_bytes(), suffix].concat()).is_err());
    }
    Ok(())
}

fn list() -> Query {
    Query::List {
        scope: Scope::Workspace {
            workspace: "synthetic scope".into(),
        },
        limit: 64,
    }
}

fn inspect() -> Query {
    Query::Inspect {
        session_id: SessionId(Uuid::from_u128(7)),
    }
}

fn pair() -> Result<(Negotiation, Negotiation), Box<dyn std::error::Error>> {
    let h = HistoryVersion::V2;
    let (result, server) = Negotiation::accept(offer(h))?;
    Ok((Negotiation::confirm(h, result)?, server))
}

#[test]
fn affirmative_negotiation_is_independent_of_configuration() -> Test {
    for history in [HistoryVersion::V1, HistoryVersion::V2] {
        let params = offer(history);
        assert_eq!(
            params,
            json!({"saved_discovery":1,"history_version":history.number()})
        );
        let (result, server) = Negotiation::accept(params.clone())?;
        assert_eq!(server.history(), history);
        assert!(!server.id().is_nil());
        assert_eq!(
            result,
            json!({"role":"server","saved_discovery":1,"history_version":history.number(),"read_only":true,"negotiation_id":server.id()})
        );
        assert_ne!(Negotiation::accept(params)?.1.id(), server.id());
        let client = Negotiation::confirm(history, result)?;
        assert_eq!(client.id(), server.id());
        assert_eq!(client.history(), history);
        let params = client.encode(binding(), list())?;
        assert_eq!(
            params,
            json!({
                "negotiation_id":server.id(),"history_version":history.number(),
                "binding":{"command":binding().command,"namespace":"Example_A-1","options":binding().options},
                "query":{"kind":"list","scope":{"kind":"workspace","workspace":"synthetic scope"},"limit":64}
            })
        );
        let (selected, query) = server.decode(params)?;
        assert_eq!(selected.command, binding().command);
        assert_eq!(selected.namespace, binding().namespace);
        assert_eq!(selected.options, binding().options);
        assert!(matches!(
            query,
            Query::List { scope: Scope::Workspace { workspace }, limit: 64 }
                if workspace == "synthetic scope"
        ));
    }
    Ok(())
}

#[test]
fn malformed_offers_are_distinct_from_unsupported_versions() {
    for field in ["saved_discovery", "history_version"] {
        for (value, code) in [
            (json!(0), "incompatible_version"),
            (json!(3), "incompatible_version"),
            (json!(u16::MAX), "incompatible_version"),
            (json!(65536), "invalid_params"),
            (json!(-1), "invalid_params"),
            (json!(1.0), "invalid_params"),
            (json!(true), "invalid_params"),
            (Value::Null, "invalid_params"),
        ] {
            let mut params = offer(HistoryVersion::V2);
            params[field] = value;
            assert_eq!(
                Negotiation::accept(params).err().map(|e| e.code).as_deref(),
                Some(code)
            );
        }
    }
    for bad in [
        json!([1, 2]),
        json!({"saved_discovery":1}),
        json!({"saved_discovery":1,"history_version":2,"binding":{}}),
    ] {
        assert!(matches!(Negotiation::accept(bad), Err(e) if e.code == "invalid_params"));
    }
}

#[test]
fn require_the_exact_server_acknowledgment_before_querying() -> Test {
    let history = HistoryVersion::V2;
    let (reply, _) = Negotiation::accept(offer(history))?;
    for (key, replacement) in [
        ("role", json!("session_store")),
        ("read_only", json!(false)),
        ("read_only", json!(1)),
        ("history_version", json!(1)),
        ("saved_discovery", json!(2)),
        ("negotiation_id", json!(Uuid::nil())),
        (
            "negotiation_id",
            json!("AAAAAAAA-AAAA-AAAA-AAAA-AAAAAAAAAAAA"),
        ),
        ("negotiation_id", json!("0123456789abcdef0123456789abcdef")),
        ("extra", Value::Null),
    ] {
        let mut changed = reply.clone();
        changed[key] = replacement;
        assert!(Negotiation::confirm(history, changed).is_err(), "{key}");
    }
    for key in reply.as_object().ok_or("ack")?.keys() {
        let mut changed = reply.clone();
        changed.as_object_mut().ok_or("ack")?.remove(key);
        assert!(Negotiation::confirm(history, changed).is_err(), "{key}");
    }
    assert!(Negotiation::confirm(history, offer(history)).is_err());
    assert!(
        Negotiation::confirm(
            history,
            json!({"role":"server","protocol_version":3,"server_id":Uuid::new_v4()})
        )
        .is_err()
    );
    Ok(())
}

#[test]
fn agreement_cannot_be_spliced_or_downgraded() -> Test {
    let (client, _) = pair()?;
    let (_, server) = pair()?;
    assert!(server.decode(client.encode(binding(), list())?).is_err());
    for other in [json!(0), json!(1), json!(2.0), json!(3)] {
        let (client, server) = pair()?;
        let mut params = client.encode(binding(), inspect())?;
        params["history_version"] = other;
        assert!(server.decode(params).is_err());
    }
    Ok(())
}

#[test]
fn only_explicit_initial_queries_after_negotiation() -> Test {
    let (client, server) = pair()?;
    let params = client.encode(binding(), inspect())?;
    assert_eq!(
        params["query"],
        json!({"kind":"inspect","session_id":Uuid::from_u128(7)})
    );
    let (_, query) = server.decode(params)?;
    assert!(matches!(query, Query::Inspect { session_id } if session_id.0 == Uuid::from_u128(7)));
    let (client, server) = pair()?;
    let all = Query::List {
        scope: Scope::All,
        limit: 1,
    };
    let (_, query) = server.decode(client.encode(binding(), all)?)?;
    assert!(matches!(
        query,
        Query::List {
            scope: Scope::All,
            limit: 1
        }
    ));
    for query in [
        json!({"kind":"list","limit":1}),
        json!({"kind":"list","scope":{"kind":"all"}}),
        json!({"kind":"list","scope":{"kind":"workspace","workspace":""},"limit":1}),
        json!({"kind":"list","scope":{"kind":"all"},"limit":0}),
        json!({"kind":"list","scope":{"kind":"all"},"limit":65}),
        json!({"kind":"list","scope":{"kind":"all"},"limit":1,"after":null}),
        json!({"kind":"inspect","session_id":Uuid::nil()}),
        json!({"kind":"inspect","session_id":"AAAAAAAA-AAAA-AAAA-AAAA-AAAAAAAAAAAA"}),
        json!({"kind":"inspect","session_id":Uuid::new_v4(),"claim":null}),
        json!({"kind":"acquire","session_id":Uuid::new_v4()}),
    ] {
        let (client, server) = pair()?;
        let mut params = client.encode(binding(), list())?;
        params["query"] = query;
        assert!(server.decode(params).is_err());
    }
    Ok(())
}

#[test]
fn both_sides_check_the_command_namespace_and_opaque_options() -> Test {
    for (field, value) in [
        ("/binding/namespace", json!("")),
        ("/binding/namespace", json!("x".repeat(65))),
        ("/binding/namespace", json!("a/b")),
        ("/binding/options", json!([])),
        ("/binding/options", nested(65)),
        ("/binding/command/executable", json!("relative")),
        ("/binding/command/args", json!(vec!["ok"; 129])),
        ("/binding/command/env", json!({"a=b":""})),
        ("/query/limit", json!(65)),
        ("/query/scope/workspace", json!("λ".repeat(8193))),
    ] {
        let (client, server) = pair()?;
        let mut params = client.encode(binding(), list())?;
        *params.pointer_mut(field).ok_or("fixture field")? = value;
        let (other, _) = pair()?;
        let selected = serde_json::from_value(params["binding"].clone())?;
        let query = serde_json::from_value(params["query"].clone())?;
        assert!(other.encode(selected, query).is_err(), "{field}");
        assert!(server.decode(params).is_err(), "{field}");
    }
    let (client, _) = pair()?;
    assert!(
        client
            .encode(
                binding(),
                Query::Inspect {
                    session_id: SessionId(Uuid::nil())
                }
            )
            .is_err()
    );
    Ok(())
}

fn nested(depth: usize) -> Value {
    (0..depth).fold(Value::Null, |value, _| json!({"x": value}))
}

#[test]
fn the_binding_is_closed_even_for_defaultable_fields() -> Test {
    for path in ["", "/binding", "/binding/command", "/query", "/query/scope"] {
        let keys: Vec<_> = pair()?
            .0
            .encode(binding(), list())?
            .pointer(path)
            .and_then(Value::as_object)
            .ok_or("object")?
            .keys()
            .cloned()
            .collect();
        for key in keys {
            let (client, server) = pair()?;
            let mut params = client.encode(binding(), list())?;
            params
                .pointer_mut(path)
                .and_then(Value::as_object_mut)
                .ok_or("object")?
                .remove(&key);
            assert!(server.decode(params).is_err(), "{path}/{key}");
        }
        let (client, server) = pair()?;
        let mut params = client.encode(binding(), list())?;
        params.pointer_mut(path).ok_or("object")?["credential"] = Value::Null;
        assert!(server.decode(params).is_err(), "{path}");
    }
    Ok(())
}

#[test]
fn agent_query_round_trips_opaque_options_at_the_limits() -> Test {
    for options in [
        binding().options,
        nested(64),
        json!({"escaped":"\"\\18446744073709551616","opaque":{"method":"saved.discovery.query","type":0}}),
    ] {
        let (client, server) = pair()?;
        let mut selected = binding();
        selected.namespace = "a".repeat(64);
        selected.options = options.clone();
        let query = Query::List {
            scope: Scope::Workspace {
                workspace: "λ".repeat(8192),
            },
            limit: 64,
        };
        let params = client.encode(selected, query)?;
        let frame = request("saved.discovery.query", &serde_json::to_string(&params)?);
        let Body::Request { params, .. } =
            serde_json::from_value::<Message>(decode_agent_json(frame.as_bytes())?)?.body
        else {
            return Err("request".into());
        };
        let (binding, _) = server.decode(params)?;
        assert_eq!(binding.options, options);
    }
    Ok(())
}

fn request(method: &str, params: &str) -> String {
    format!(r#"{{"version":1,"type":"request","id":1,"method":"{method}","params":{params}}}"#)
}

#[test]
fn saved_discovery_methods_cannot_hide_repeated_fields_or_numeric_tags() {
    for method in ["saved.discovery.negotiate", "saved.discovery.query"] {
        for frame in [
            request(method, r#"{"binding":{"options":{"a":0,"\u0061":1}}}"#),
            request(method, "{}").replace(r#""request""#, "0"),
            request(method, "{}").replace(r#""params""#, r#""m\u0065thod":"config.get","params""#),
            request(method, "{}").replace(r#""method""#, r#""m\u0065thod":"config.get","method""#),
            request(method, "{}").replace(r#""id""#, r#""t\u0079pe":"event","id""#),
        ] {
            assert!(decode_agent_json(frame.as_bytes()).is_err());
        }
    }
}

#[test]
fn opaque_store_options_must_not_round_integer_tokens() -> Test {
    for token in ["18446744073709551616", "-9223372036854775809"] {
        let (client, _) = pair()?;
        let valid = client.encode(binding(), list())?;
        let params = serde_json::to_string(&valid)?.replacen(&u64::MAX.to_string(), token, 1);
        for method in ["session.create", "saved.discovery.query.extra"] {
            let frame = request(method, &params);
            let _: Message = serde_json::from_value(decode_agent_json(frame.as_bytes())?)?;
        }
        let frame = request("saved.discovery.query", &params);
        assert!(decode_agent_json(frame.as_bytes()).is_err());
        let escaped = frame.replace(".query", r#".\u0071uery"#);
        assert!(decode_agent_json(escaped.as_bytes()).is_err());
        let unrelated = frame.replace(r#""request""#, r#""response""#);
        assert!(decode_agent_json(unrelated.as_bytes()).is_ok());
    }
    Ok(())
}
