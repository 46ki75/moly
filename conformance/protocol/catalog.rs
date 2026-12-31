//! Agent Server public catalog observations, never raw Store cursors.
use moly_protocol::{
    Body, MAX_FRAME_BYTES, Message, SessionId, decode_agent_json,
    saved::catalog::{Pages, Scan},
    store::{
        Availability, Code, MAX_ITEMS, Revision,
        discovery::{Integrity, Item, MAX_WORKSPACE_BYTES, Scope, View},
    },
};
use serde_json::{Value, json};
use uuid::Uuid;

type Test = Result<(), Box<dyn std::error::Error>>;

fn scope() -> Scope {
    Scope::Workspace {
        workspace: "synthetic workspace".into(),
    }
}

fn id(i: u128) -> SessionId {
    SessionId(Uuid::from_u128(i))
}

fn row(i: u128) -> Item {
    Item::Verified {
        view: View {
            session_id: id(i),
            count: 0,
            revision: Revision(u64::MAX),
            head: None,
            integrity: Integrity::LaterWritesMayBeLost {
                verified_bytes: u64::MAX,
            },
        },
        availability: Availability::InUse,
    }
}

fn problem(i: u128) -> Item {
    Item::Problem {
        session_id: id(i),
        code: Code::Corrupt,
    }
}

#[test]
fn catalog_schema_reuses_only_public_store_metadata() -> Test {
    let schema: Value = serde_json::from_str(include_str!("../schemas/saved-catalog-v1.json"))?;
    let store: Value =
        serde_json::from_str(include_str!("../schemas/session-store-discovery-v1.json"))?;
    let id = store["$id"].as_str().ok_or("discovery ID")?;
    let position = &schema["$defs"]["Position"]["properties"];
    assert_eq!(
        position["listing_id"]["$ref"],
        format!("{id}#/$defs/Identity")
    );
    assert_eq!(position["page"]["maximum"], u32::MAX);
    let page = &schema["$defs"]["Page"]["properties"];
    assert_eq!(page["items"]["maxItems"], MAX_ITEMS);
    assert_eq!(page["items"]["items"]["$ref"], format!("{id}#/$defs/Item"));
    assert!(store["$defs"]["Item"].is_object());
    assert_eq!(position.as_object().ok_or("position")?.len(), 2);
    assert_eq!(page.as_object().ok_or("page")?.len(), 5);
    Ok(())
}

#[test]
fn a_hidden_candidate_advances_even_an_empty_nonfinal_page() -> Test {
    let private = id(42);
    let scan = Scan::new(scope(), 2)?;
    let (filter, after, limit) = scan.query();
    assert!(matches!(filter, Scope::Workspace { workspace } if workspace == "synthetic workspace"));
    assert_eq!((after, limit), (None, 2));
    let (result, next) = scan.finish(vec![], true, Some(private))?;
    let listing = result["position"]["listing_id"].clone();
    assert_eq!(
        result,
        json!({"saved_discovery":1,"position":{"listing_id":listing,"page":0},
            "items":[],"unverified_scope":true,"more":true})
    );
    let page = Pages::start(scope(), 2, result)?;
    assert!(page.items.is_empty() && page.unverified_scope);
    let client = page.next.ok_or("not final")?;
    let request = client.request();
    assert_eq!(request, json!({"listing_id":listing,"page":1}));
    assert!(listing != json!(private));
    let scan = next.ok_or("hidden progress")?.resume(request)?;
    let (filter, after, limit) = scan.query();
    assert!(matches!(filter, Scope::Workspace { workspace } if workspace == "synthetic workspace"));
    assert_eq!((after, limit), (Some(private), 2));
    let (result, next) = scan.finish(vec![row(44)], false, None)?;
    assert!(next.is_none());
    let page = client.push(result)?;
    assert!(page.items == [row(44)] && !page.unverified_scope && page.next.is_none());
    Ok(())
}

#[test]
fn one_server_continuation_cannot_be_replayed_or_redirected() -> Test {
    let begin = || Scan::new(scope(), 1)?.finish(vec![], false, Some(id(9)));
    let (prior, first) = begin()?;
    let (other, second) = begin()?;
    let a = Pages::start(scope(), 1, prior.clone())?.next.ok_or("a")?;
    let b = Pages::start(scope(), 1, other)?.next.ok_or("b")?;
    assert!(first.ok_or("server a")?.resume(b.request()).is_err());
    let request = b.request();
    let (second, more) =
        second
            .ok_or("server b")?
            .resume(request.clone())?
            .finish(vec![], false, Some(id(10)))?;
    assert!(a.push(second).is_err());
    assert!(more.ok_or("second page")?.resume(request).is_err());
    assert!(b.push(prior).is_err());
    let (prior, _) = begin()?;
    let same = Pages::start(scope(), 1, prior.clone())?
        .next
        .ok_or("replay")?;
    assert!(same.push(prior).is_err());
    for extra in ["after", "scope", "limit", "namespace", "command"] {
        let (wire, next) = begin()?;
        let mut params = Pages::start(scope(), 1, wire)?
            .next
            .ok_or("more")?
            .request();
        params[extra] = Value::Null;
        assert!(next.ok_or("server")?.resume(params).is_err());
    }
    Ok(())
}

#[test]
fn no_hidden_store_fields_in_a_maximum_agent_page() -> Test {
    let rows: Vec<_> = (1..=MAX_ITEMS).map(|i| row(i as u128)).collect();
    let (wire, next) = Scan::new(scope(), MAX_ITEMS as u32)?.finish(
        rows.clone(),
        false,
        Some(id(MAX_ITEMS as u128)),
    )?;
    assert!(next.is_some());
    let frame = serde_json::to_vec(&Message::new(Body::Response {
        id: u64::MAX,
        result: wire,
    }))?;
    assert!(frame.len() <= MAX_FRAME_BYTES);
    let Body::Response { result, .. } =
        serde_json::from_value::<Message>(decode_agent_json(&frame)?)?.body
    else {
        return Err("envelope".into());
    };
    let page = Pages::start(scope(), MAX_ITEMS as u32, result)?;
    assert!(page.items == rows && page.next.is_some() && !page.unverified_scope);
    Ok(())
}

#[test]
fn only_all_accessible_can_return_item_problems() -> Test {
    let items = vec![problem(1), row(4), problem(9)];
    let (page, _) = Scan::new(Scope::All, 3)?.finish(items.clone(), false, None)?;
    assert!(Pages::start(scope(), 3, page.clone()).is_err());
    let all = Pages::start(Scope::All, 3, page)?;
    assert!(all.items == items && !all.unverified_scope && all.next.is_none());
    assert!(Scan::new(scope(), 3)?.finish(items, false, None).is_err());
    Ok(())
}

fn visible(items: Vec<Item>, gap: bool, more: bool) -> Value {
    json!({"saved_discovery":1,"position":{"listing_id":id(88),"page":0},
        "items":items,"unverified_scope":gap,"more":more})
}

#[test]
fn impossible_pages_are_rejected_before_and_after_projection() -> Test {
    for (scope, items, gap, next) in [
        (Scope::All, vec![], true, None),
        (Scope::All, vec![], false, Some(id(1))),
        (scope(), vec![row(1), row(2)], true, None),
        (scope(), vec![row(1), row(2), row(3)], false, None),
        (scope(), vec![row(2), row(1)], false, None),
        (scope(), vec![row(1), row(1)], false, None),
        (scope(), vec![row(0)], false, None),
        (scope(), vec![row(u128::MAX)], false, Some(id(u128::MAX))),
        (
            Scope::All,
            vec![Item::Problem {
                session_id: id(3),
                code: Code::Uncertain,
            }],
            false,
            None,
        ),
    ] {
        let result = visible(items.clone(), gap, next.is_some());
        assert!(
            Scan::new(scope.clone(), 2)?
                .finish(items, gap, next)
                .is_err()
        );
        assert!(Pages::start(scope, 2, result).is_err());
    }
    Ok(())
}

#[test]
fn the_server_checks_the_real_cursor_not_just_public_rows() -> Test {
    let (result, next) = Scan::new(scope(), 1)?.finish(vec![], false, Some(id(30)))?;
    let client = Pages::start(scope(), 1, result)?.next.ok_or("client")?;
    let params = client.request();
    let scan = next.ok_or("server")?.resume(params.clone())?;
    // ID 20 could follow some empty pages but not this one.
    assert!(scan.finish(vec![row(20)], false, None).is_err());
    let mut possible = visible(vec![row(20)], false, false);
    possible["position"] = params;
    assert!(client.push(possible)?.next.is_none());
    Ok(())
}

#[test]
fn the_client_checks_minimum_progress_across_omissions() -> Test {
    for (first, gap, minimum) in [
        (vec![], false, 1),
        (vec![], true, 1),
        (vec![row(1)], true, 2),
        (vec![row(4)], true, 4),
        (vec![row(u128::MAX - 1)], false, u128::MAX - 1),
    ] {
        for next in [minimum, minimum + 1] {
            let client = Pages::start(scope(), 2, visible(first.clone(), gap, true))?
                .next
                .ok_or("nonfinal")?;
            let mut result = visible(vec![row(next)], false, false);
            result["position"] = client.request();
            assert_eq!(client.push(result).is_ok(), next > minimum);
        }
    }
    let client = Pages::start(scope(), 2, visible(vec![row(u128::MAX - 1)], false, true))?
        .next
        .ok_or("nonfinal")?;
    let mut bad = visible(vec![], false, true);
    bad["position"] = client.request();
    assert!(client.push(bad).is_err());
    // Even the final page must leave space for all omitted candidates.
    let client = Pages::start(scope(), 2, visible(vec![row(u128::MAX - 1)], false, true))?
        .next
        .ok_or("next")?;
    let mut bad = visible(vec![row(u128::MAX)], true, false);
    bad["position"] = client.request();
    assert!(client.push(bad).is_err());
    Ok(())
}

#[test]
fn explicit_scope_and_candidate_limits_are_checked_on_both_sides() -> Test {
    for (size, limit, valid) in [
        (0, 1, false),
        (1, 0, false),
        (MAX_WORKSPACE_BYTES, 64, true),
        (MAX_WORKSPACE_BYTES + 1, 64, false),
        (1, 65, false),
    ] {
        let filter = Scope::Workspace {
            workspace: "λ".repeat(size / 2) + &"x".repeat(size % 2),
        };
        assert_eq!(Scan::new(filter.clone(), limit).is_ok(), valid);
        assert_eq!(
            Pages::start(filter, limit, visible(vec![], false, false)).is_ok(),
            valid
        );
    }
    Ok(())
}

#[test]
fn pages_and_next_requests_have_closed_shapes() -> Test {
    let page = visible(vec![row(8)], false, true);
    for (path, replacement) in [
        ("/position/listing_id", json!(id(0))),
        (
            "/position/listing_id",
            json!("AAAAAAAA-AAAA-AAAA-AAAA-AAAAAAAAAAAA"),
        ),
        ("/position/page", json!(1)),
        ("/position/page", json!(0.0)),
        ("/saved_discovery", json!(2)),
        ("/items/0/view/integrity/verified_bytes", json!("0")),
        ("/items/0/view/count", json!(100001)),
    ] {
        let mut changed = page.clone();
        *changed.pointer_mut(path).ok_or("field")? = replacement;
        assert!(Pages::start(scope(), 2, changed).is_err(), "{path}");
    }
    let mut missing = page.clone();
    missing["items"][0]["view"]
        .as_object_mut()
        .ok_or("view")?
        .remove("head");
    assert!(Pages::start(scope(), 2, missing).is_err());
    let mut with_cursor = page.clone();
    with_cursor["next_after"] = json!(id(9));
    assert!(Pages::start(scope(), 2, with_cursor).is_err());
    let client = Pages::start(scope(), 2, page)?.next.ok_or("next")?;
    let mut last = visible(vec![], false, false);
    last["position"] = client.request();
    last["position"]["after"] = Value::Null;
    assert!(client.push(last).is_err());
    for raw in [
        r#"{"version":1,"type":"request","id":1,"method":"saved.discovery.next","params":{"page":1,"p\u0061ge":2}}"#,
        r#"{"version":1,"type":"request","id":1,"method":"saved.discovery.next","method":"run.start"}"#,
        r#"{"version":1,"type":0,"id":1,"method":"saved.discovery.next","params":{}}"#,
    ] {
        assert!(decode_agent_json(raw.as_bytes()).is_err());
    }
    Ok(())
}

#[test]
fn invalid_store_progress_cannot_be_hidden_behind_a_valid_public_page() -> Test {
    for (scope, limit, items, after) in [
        (scope(), 1, vec![], 0),          // nonfinal with no examined candidate
        (scope(), 2, vec![row(6)], 4),    // cursor before a visible match
        (scope(), 1, vec![row(6)], 7),    // omitted cursor exceeds the scan budget
        (Scope::All, 2, vec![row(6)], 7), // no candidates can be omitted
    ] {
        let public = visible(items.clone(), false, true);
        assert!(Pages::start(scope.clone(), limit, public).is_ok());
        assert!(
            Scan::new(scope, limit)?
                .finish(items, false, Some(id(after)))
                .is_err()
        );
    }
    Ok(())
}

#[test]
fn gap_before_a_returned_cursor_requires_room_for_an_omission() -> Test {
    let items = vec![row(1)];
    // On the public wire, any cursor at or above 2 is possible. On the
    // private side cursor 1 cannot account for both the match and a gap.
    assert!(
        Scan::new(scope(), 2)?
            .finish(items.clone(), true, Some(id(1)))
            .is_err()
    );
    let (wire, more) = Scan::new(scope(), 2)?.finish(items, true, Some(id(2)))?;
    let first = Pages::start(scope(), 2, wire)?.next.ok_or("first")?;
    let scan = more.ok_or("progress")?.resume(first.request())?;
    let (wire, more) = scan.finish(vec![row(4)], true, Some(id(4)))?;
    let second = first.push(wire)?.next.ok_or("second")?;
    assert_eq!(second.request()["page"], 2);
    let server = more.ok_or("continuation")?.resume(second.request())?;
    assert_eq!(server.query().1, Some(id(4)));
    let (wire, more) = server.finish(vec![], false, None)?;
    assert!(more.is_none());
    let end = second.push(wire)?;
    assert!(end.next.is_none() && end.items.is_empty());
    Ok(())
}
