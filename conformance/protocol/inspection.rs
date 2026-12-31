//! Synthetic full trees; no Store, activation or execution.
use moly_protocol::{
    Body, MAX_FRAME_BYTES, Message, SessionId, decode_agent_json,
    history::{MAX_RECORD_BYTES, MAX_SNAPSHOT_BYTES},
    saved::{Assembly, Inspection, Invalid, MAX_CHUNK_BYTES, Progress, Transfer},
    store::{
        Availability, HistoryVersion, Revision,
        discovery::{Integrity, View},
    },
};
use serde_json::{Value, json};

type Test = Result<(), Box<dyn std::error::Error>>;

fn fixture(version: HistoryVersion, name: &str) -> Inspection {
    let session_id = SessionId::new();
    let header = json!({"type":"session", "session_id":session_id,
        "format_version":version.number(),"created_at_ms":u64::MAX,
        "scope":"full_tree","workspace":null,"name":name,"forked_from":null});
    let selection = json!({"type":"selection","revision":u64::MAX,"head":null});
    Inspection {
        view: View {
            session_id,
            revision: Revision(u64::MAX),
            count: 0,
            head: None,
            integrity: Integrity::LaterWritesMayBeLost {
                verified_bytes: u64::MAX,
            },
        },
        availability: Availability::InUse,
        snapshot: format!("{header}\n{selection}\n"),
    }
}

fn frame(body: Body) -> Result<Body, Box<dyn std::error::Error>> {
    let bytes = serde_json::to_vec(&Message::new(body))?;
    assert!(bytes.len() <= MAX_FRAME_BYTES);
    Ok(serde_json::from_value::<Message>(decode_agent_json(&bytes)?)?.body)
}

#[test]
fn transfer_schema_uses_shared_metadata_but_no_store_cursor() -> Test {
    let schema: Value = serde_json::from_str(include_str!("../schemas/saved-inspection-v1.json"))?;
    let store: Value =
        serde_json::from_str(include_str!("../schemas/session-store-discovery-v1.json"))?;
    let pos = &schema["$defs"]["Position"];
    assert_eq!(
        pos["properties"]["total_bytes"]["maximum"],
        MAX_SNAPSHOT_BYTES
    );
    assert_eq!(
        pos["properties"]["offset"]["maximum"],
        MAX_SNAPSHOT_BYTES - 1
    );
    for (field, kind) in [
        ("view", "View"),
        ("inspection_id", "Identity"),
        ("availability", "Availability"),
    ] {
        let id = store["$id"].as_str().ok_or("schema ID")?;
        assert_eq!(
            pos["properties"][field]["$ref"],
            format!("{id}#/$defs/{kind}")
        );
        assert!(store["$defs"][kind].is_object());
    }
    assert_eq!(pos["properties"].as_object().ok_or("position")?.len(), 6);
    assert_eq!(
        schema["$defs"]["Chunk"]["properties"]["text"]["maxLength"],
        MAX_CHUNK_BYTES
    );
    assert_eq!(MAX_CHUNK_BYTES, 384 * 1024);
    Ok(())
}

#[test]
fn valid_branch_exports_are_not_full_inspections() -> Test {
    let mut data = fixture(HistoryVersion::V1, "");
    data.snapshot = data.snapshot.replace("full_tree", "selected_branch");
    moly_protocol::history::ConversationHistory::from_jsonl(&data.snapshot)?;
    assert!(Transfer::start(HistoryVersion::V1, data).is_err());
    Ok(())
}

#[test]
fn maximum_original_headers_fit_agent_frames_without_changing_bytes() -> Test {
    for version in [HistoryVersion::V1, HistoryVersion::V2] {
        let mut original = fixture(version, "");
        let first = original.snapshot.find('\n').ok_or("header")?;
        original
            .snapshot
            .insert_str(first, &"\t".repeat(MAX_RECORD_BYTES - first));
        assert_eq!(original.snapshot.find('\n'), Some(MAX_RECORD_BYTES));
        let expected = original.snapshot.clone();
        let view = original.view;
        let (mut chunk, mut transfer) = Transfer::start(version, original)?;
        let mut partial: Option<Assembly> = None;
        let mut count = 0;
        loop {
            let Body::Response { result, .. } = frame(Body::Response {
                id: u64::MAX,
                result: chunk,
            })?
            else {
                return Err("reply".into());
            };
            count += 1;
            assert_eq!(result["saved_discovery"], 1);
            assert_eq!(result["position"]["view"], json!(view));
            let progress = match partial.take() {
                None => Assembly::start(version, view.session_id, result)?,
                Some(state) => state.push(result)?,
            };
            match progress {
                Progress::Complete(data) => {
                    assert!(transfer.is_none());
                    assert!(data.view == view && data.availability == Availability::InUse);
                    assert!(data.snapshot == expected);
                    break;
                }
                Progress::More(state) => {
                    let Body::Request { params, .. } = frame(Body::Request {
                        id: u64::MAX,
                        method: "saved.discovery.read".into(),
                        params: state.request(),
                    })?
                    else {
                        return Err("request".into());
                    };
                    (chunk, transfer) = transfer.ok_or("missing continuation")?.read(params)?;
                    partial = Some(state);
                }
            }
        }
        assert_eq!(count, 3);
    }
    Ok(())
}

fn start(
    version: HistoryVersion,
    data: Inspection,
) -> Result<(Assembly, Transfer), Box<dyn std::error::Error>> {
    let session = data.view.session_id;
    let (result, more) = Transfer::start(version, data)?;
    let Progress::More(state) = Assembly::start(version, session, result)? else {
        return Err("expected more".into());
    };
    Ok((state, more.ok_or("missing transfer")?))
}

#[test]
fn split_only_at_the_last_complete_utf8_scalar() -> Test {
    let version = HistoryVersion::V2;
    for (ch, spare) in [('a', 0), ('λ', 1), ('界', 2), ('🪐', 3)] {
        let mut data = fixture(version, "");
        data.view.integrity = Integrity::Intact;
        let mut header: Value =
            serde_json::from_str(data.snapshot.lines().next().ok_or("header")?)?;
        header["name"] = json!("MARK");
        let text = header.to_string();
        let at = text.find("MARK").ok_or("name")?;
        header["name"] = json!(format!("{}{ch}", "a".repeat(MAX_CHUNK_BYTES - at - spare)));
        data.snapshot = format!(
            "{header}\n{}\n",
            data.snapshot.lines().nth(1).ok_or("selection")?
        );
        let expected = data.snapshot.clone();
        let (client, server) = start(version, data)?;
        let read = client.request();
        assert_eq!(read["offset"], MAX_CHUNK_BYTES - spare);
        let (result, more) = server.read(read)?;
        assert!(more.is_none());
        assert!(result["text"].as_str().is_some_and(|s| s.starts_with(ch)));
        let Progress::Complete(full) = client.push(result)? else {
            return Err("incomplete".into());
        };
        assert!(full.view.integrity == Integrity::Intact && full.snapshot == expected);
    }
    Ok(())
}

fn multiple() -> Inspection {
    fixture(HistoryVersion::V1, &"a".repeat(MAX_CHUNK_BYTES))
}

#[test]
fn identical_views_on_different_transfers_cannot_be_spliced() -> Test {
    let data = multiple();
    let same = Inspection {
        snapshot: data.snapshot.clone(),
        ..data
    };
    let (a, first) = start(HistoryVersion::V1, data)?;
    let (b, second) = start(HistoryVersion::V1, same)?;
    assert_ne!(a.request()["inspection_id"], b.request()["inspection_id"]);
    assert!(first.read(b.request()).is_err());
    let (last, _) = second.read(b.request())?;
    assert!(a.push(last).is_err());
    Ok(())
}

#[test]
fn both_sides_require_every_position_field_and_exact_warning() -> Test {
    let version = HistoryVersion::V1;
    for (path, replacement) in [
        ("/inspection_id", json!(SessionId::new())),
        ("/history_version", json!(2)),
        ("/view/session_id", json!(SessionId::new())),
        ("/view/integrity", json!({"kind":"intact"})),
        ("/view/integrity/verified_bytes", json!("9")),
        ("/view/revision", json!("1")),
        ("/view/head", json!(SessionId::new())),
        ("/view/count", json!(1)),
        ("/availability", json!("available")),
        ("/total_bytes", json!(MAX_SNAPSHOT_BYTES)),
        ("/offset", json!(0)),
    ] {
        let (a, server) = start(version, multiple())?;
        let mut params = a.request();
        *params.pointer_mut(path).ok_or("position field")? = replacement.clone();
        assert!(server.read(params).is_err(), "{path}");
        let (b, server) = start(version, multiple())?;
        let (mut result, _) = server.read(b.request())?;
        *result["position"]
            .pointer_mut(path)
            .ok_or("position field")? = replacement;
        assert!(b.push(result).is_err(), "{path}");
    }
    Ok(())
}

#[test]
fn malformed_first_positions_fail_before_collecting_more_content() -> Test {
    let version = HistoryVersion::V1;
    let data = multiple();
    let id = data.view.session_id;
    let (chunk, _) = Transfer::start(version, data)?;
    for (path, replacement) in [
        ("/saved_discovery", json!(2)),
        (
            "/position/inspection_id",
            json!("00000000-0000-0000-0000-000000000000"),
        ),
        (
            "/position/inspection_id",
            json!("AAAAAAAA-AAAA-4AAA-8AAA-AAAAAAAAAAAA"),
        ),
        ("/position/history_version", json!(2)),
        ("/position/view/session_id", json!(SessionId::new())),
        ("/position/view/integrity/verified_bytes", json!("0")),
        ("/position/view/revision", json!("01")),
        ("/position/view/count", json!(100_001)),
        ("/position/total_bytes", json!(MAX_SNAPSHOT_BYTES + 1)),
        ("/position/total_bytes", json!(MAX_CHUNK_BYTES - 1)),
        ("/position/offset", json!(1)),
        ("/position/offset", json!(0.0)),
        ("/text", json!("x".repeat(MAX_CHUNK_BYTES + 1))),
        ("/text", json!("x".repeat(MAX_CHUNK_BYTES - 4))),
        ("/text", json!("")),
        ("/text", json!("\r".repeat(MAX_CHUNK_BYTES))),
    ] {
        let mut bad = chunk.clone();
        *bad.pointer_mut(path).ok_or("chunk field")? = replacement;
        assert!(
            matches!(Assembly::start(version, id, bad), Err(Invalid)),
            "{path}"
        );
    }
    for path in ["/position/view", "/position", ""] {
        let mut bad = chunk.clone();
        bad.pointer_mut(path).ok_or("container")?["extra"] = Value::Null;
        assert!(Assembly::start(version, id, bad).is_err(), "{path}");
    }
    let mut absent = chunk;
    absent["position"]["view"]
        .as_object_mut()
        .ok_or("view")?
        .remove("head");
    assert!(Assembly::start(version, id, absent).is_err());
    Ok(())
}

#[test]
fn premature_and_nonmaximal_splits_fail_even_if_the_tree_would_be_valid() -> Test {
    let version = HistoryVersion::V1;
    let data = multiple();
    let id = data.view.session_id;
    let (mut first, server) = Transfer::start(version, data)?;
    let Progress::More(client) = Assembly::start(version, id, first.clone())? else {
        return Err("first".into());
    };
    let (mut last, _) = server.ok_or("server")?.read(client.request())?;
    let mut truncated = last.clone();
    let short = truncated["text"].as_str().ok_or("last")?.trim_end();
    truncated["text"] = json!(short);
    assert!(client.push(truncated).is_err());

    let mut text = first["text"].as_str().ok_or("first")?.to_owned();
    let byte = text.pop().ok_or("last byte")?;
    assert_eq!(byte, 'a');
    first["text"] = json!(text);
    let Progress::More(client) = Assembly::start(version, id, first)? else {
        return Err("first".into());
    };
    last["position"] = client.request();
    last["text"] = json!(format!("{byte}{}", last["text"].as_str().ok_or("last")?));
    assert!(client.push(last).is_err());
    Ok(())
}

#[test]
fn complete_snapshot_must_agree_with_the_view_and_validate_all_branches() -> Test {
    use moly_protocol::history::{ConversationHistory, v2};
    for (version, fixture) in [
        (
            HistoryVersion::V1,
            include_str!("../history/branched.jsonl"),
        ),
        (HistoryVersion::V2, include_str!("../history/runs.jsonl")),
    ] {
        let (snapshot, session_id, selection, count) = match version {
            HistoryVersion::V1 => {
                let h = ConversationHistory::from_jsonl(fixture)?;
                (
                    h.to_jsonl()?,
                    h.header.session_id,
                    h.selection,
                    h.entries.len(),
                )
            }
            HistoryVersion::V2 => {
                let h = v2::ConversationHistory::from_jsonl(fixture)?;
                (
                    h.to_jsonl()?,
                    h.header.session_id,
                    h.selection,
                    h.entries.len(),
                )
            }
        };
        let view = View {
            session_id,
            head: selection.head,
            count: count as u32,
            revision: Revision(selection.revision),
            integrity: Integrity::Intact,
        };
        let data = |snapshot: String| Inspection {
            view,
            availability: Availability::Unknown,
            snapshot,
        };
        let (chunk, server) = Transfer::start(version, data(snapshot.clone()))?;
        assert!(server.is_none());
        assert!(matches!(
            Assembly::start(version, session_id, chunk.clone()),
            Ok(Progress::Complete(_))
        ));
        let mut lines: Vec<_> = snapshot.lines().map(str::to_owned).collect();
        // The final entry is outside the selected branch in both fixtures.
        let mut entry: Value = serde_json::from_str(&lines[count])?;
        entry["parent_id"] = json!(SessionId::new());
        lines[count] = entry.to_string();
        for bad in [
            fixture.to_owned(), // valid portable tree but not in Store order
            format!("{}\n", lines.join("\n")),
            snapshot.replace("full_tree", "selected_branch"),
            snapshot.replace('\n', "\r\n"),
            snapshot.replace(&session_id.to_string(), &SessionId::new().to_string()),
            snapshot.trim_end().to_owned(),
        ] {
            assert!(Transfer::start(version, data(bad.clone())).is_err());
            let mut altered = chunk.clone();
            altered["position"]["total_bytes"] = json!(bad.len());
            altered["text"] = json!(bad);
            assert!(Assembly::start(version, session_id, altered).is_err());
        }
        for other in [
            View { head: None, ..view },
            View {
                count: view.count - 1,
                ..view
            },
            View {
                revision: Revision(u64::MAX),
                ..view
            },
        ] {
            let mut changed = data(snapshot.clone());
            changed.view = other;
            assert!(Transfer::start(version, changed).is_err());
            let mut altered = chunk.clone();
            altered["position"]["view"] = json!(other);
            assert!(Assembly::start(version, session_id, altered).is_err());
        }
    }
    Ok(())
}

#[test]
fn final_chunk_must_validate_the_entire_inspection_before_completion() -> Test {
    let version = HistoryVersion::V1;
    let (client, server) = start(version, multiple())?;
    let (mut last, _) = server.read(client.request())?;
    // Same byte count and position; only the completed tree reveals this mismatch.
    let text = last["text"].as_str().ok_or("selection")?;
    let changed = text.replace("18446744073709551615", "18446744073709551614");
    assert!(changed != text);
    last["text"] = json!(changed);
    assert!(matches!(client.push(last), Err(Invalid)));
    Ok(())
}

#[test]
fn unrelated_envelope_fields_do_not_select_inspection_rules() -> Test {
    for fields in [
        r#""type":"request","method":"session.create","params":null,"result":{"saved_discovery":1,"k":1,"k":2}"#,
        r#""type":"response","result":{"k":1,"k":2},"method":"saved.discovery.read""#,
        r#""method":"saved.discovery.read","result":{"saved_discovery":1},"type":"event","event":"other","params":{"k":1,"k":2}"#,
    ] {
        let frame = format!(r#"{{"version":1,"id":1,{fields}}}"#);
        let value = decode_agent_json(frame.as_bytes())?;
        assert_eq!(value, serde_json::from_str::<Value>(&frame)?);
        serde_json::from_value::<Message>(value)?;
    }
    Ok(())
}

#[test]
fn inspection_envelopes_cannot_use_numeric_serde_variant_tags() -> Test {
    let version = HistoryVersion::V1;
    let data = multiple();
    let id = data.view.session_id;
    let (chunk, _) = Transfer::start(version, data)?;
    let Progress::More(client) = Assembly::start(version, id, chunk.clone())? else {
        return Err("expected continuation".into());
    };
    let params = client.request();
    for raw in [
        format!(
            r#"{{"type":0,"version":1,"id":1,"method":"saved.discovery.read","params":{params}}}"#
        ),
        format!(r#"{{"type":1,"version":1,"id":1,"result":{chunk}}}"#),
    ] {
        let duplicate = raw.replacen(r#""offset":"#, r#""offset":9,"offset":"#, 1);
        assert!(duplicate != raw);
        for frame in [duplicate, raw] {
            // The same two steps as both v3 transports. Never let normalization
            // hide a conflicting offset or turn an ordinal into a valid tag.
            let decoded = decode_agent_json(frame.as_bytes());
            assert!(decoded.and_then(serde_json::from_value::<Message>).is_err());
        }
    }
    Ok(())
}

#[test]
fn duplicate_keys_cannot_hide_inspection_requests_or_results() -> Test {
    let method = "saved.discovery.read";
    for (a, b) in [(method, "session.create"), ("session.create", method)] {
        let bytes = format!(
            r#"{{"type":"request","version":1,"id":1,"method":"{a}","m\u0065thod":"{b}","params":{{}}}}"#
        );
        assert!(decode_agent_json(bytes.as_bytes()).is_err());
    }
    for fields in [
        r#""type":"request","method":"saved.discovery.read","params":{"offset":0,"offset":1}"#,
        r#""type":"request","method":"saved.discovery.read","t\u0079pe":"response","result":null"#,
        r#""type":"response","method":"saved.discovery.read","type":"request","params":{}"#,
        r#""type":0,"type":"response","method":"saved.discovery.read","result":null"#,
        r#""type":1,"type":"request","result":{"saved_discovery":1},"method":"session.create""#,
        r#""type":"response","result":{"saved_discovery":1},"type":"request","method":"session.create""#,
        r#""type":"request","type":"response","result":{"saved_discovery":1}"#,
        r#""type":"response","result":{"saved_discovery":1,"position":{"view":{"integrity":0,"integrit\u0079":1}}}"#,
        r#""type":"response","result":{"saved_discovery":1,"saved_discover\u0079":1}"#,
        r#""type":"response","r\u0065sult":{"saved_discovery":1},"result":{}"#,
        r#""type":"response","result":{},"result":{"saved_discovery":1}"#,
    ] {
        assert!(
            decode_agent_json(format!(r#"{{"version":1,"id":1,{fields}}}"#).as_bytes()).is_err()
        );
    }
    // Do not tighten ordinary v3 decoding based on nested opaque data.
    let ordinary=br#"{"version":1,"id":2,"type":"response","result":{"output":{"saved_discovery":1,"k":1,"k":2}}}"#;
    assert_eq!(decode_agent_json(ordinary)?["result"]["output"]["k"], 2);
    Ok(())
}

#[test]
fn invalid_warning_cannot_start_a_transfer() {
    let mut data = multiple();
    data.view.integrity = Integrity::LaterWritesMayBeLost { verified_bytes: 0 };
    assert!(matches!(
        Transfer::start(HistoryVersion::V1, data),
        Err(Invalid)
    ));
}

#[test]
fn strict_shape_checks_apply_to_continuations_too() -> Test {
    let version = HistoryVersion::V1;
    let (client, server) = start(version, multiple())?;
    let (mut last, _) = server.read(client.request())?;
    last["position"]["view"]
        .as_object_mut()
        .ok_or("view")?
        .remove("head");
    assert!(client.push(last).is_err());
    let (client, server) = start(version, multiple())?;
    let mut read = client.request();
    read["extra"] = Value::Null;
    assert!(server.read(read).is_err());
    Ok(())
}

#[test]
fn a_single_chunk_cannot_be_split_even_one_byte_early() -> Test {
    let version = HistoryVersion::V2;
    let mut data = fixture(version, "");
    let id = data.view.session_id;
    let padding = MAX_CHUNK_BYTES - data.snapshot.len();
    data.snapshot.insert_str(0, &" ".repeat(padding));
    let (mut chunk, more) = Transfer::start(version, data)?;
    assert!(more.is_none());
    assert!(matches!(
        Assembly::start(version, id, chunk.clone()),
        Ok(Progress::Complete(_))
    ));
    let mut overflow = chunk.clone();
    overflow["position"]["total_bytes"] = json!(MAX_CHUNK_BYTES - 1);
    assert!(Assembly::start(version, id, overflow).is_err());
    chunk["text"] = json!(chunk["text"].as_str().ok_or("text")?.trim_end());
    assert!(Assembly::start(version, id, chunk).is_err());
    Ok(())
}
