//! Structural checks for individual v2 records, not snapshot validation.
use super::*;
use std::collections::BTreeSet;

const RUN_SCHEMA: &str = include_str!("../schemas/conversation-history-v2.json");

#[test]
fn run_schema_is_self_contained_and_preserves_shared_v1_shapes() -> Result<(), Error> {
    let v2: Value = serde_json::from_str(RUN_SCHEMA)?;
    let mut v1: Value = serde_json::from_str(SCHEMA)?;
    assert_eq!(v2["$schema"], v1["$schema"]);
    assert_eq!(v2["$id"], "urn:moly:conversation-history:2");
    assert!(v2.get("$ref").is_none());
    assert_eq!(v2["oneOf"], v1["oneOf"]);
    schema::references(&v2, &v2);

    // Only the version, export scope and batch size change in these definitions.
    let expected = &mut v1["$defs"];
    let header = &mut expected["SessionRecord"]["properties"];
    header["format_version"] = json!({"const": 2});
    header["scope"] = json!({"const": "full_tree"});
    expected["Assistant"]["properties"]["tool_calls"]["maxItems"] = json!(32);
    for name in [
        "Identity",
        "NullableIdentity",
        "U64",
        "Sequence",
        "Nonblank",
        "ForkOrigin",
        "SessionRecord",
        "EntryRecord",
        "SelectionRecord",
        "ProviderData",
        "Attribution",
        "ToolCall",
        "Assistant",
    ] {
        assert_eq!(v2["$defs"][name], expected[name], "shared shape: {name}");
    }
    Ok(())
}

#[test]
fn run_entry_kinds_are_closed_with_exact_required_fields() -> Result<(), Error> {
    let v2: Value = serde_json::from_str(RUN_SCHEMA)?;
    let defs = &v2["$defs"];
    let alternatives = defs["EntryData"]["oneOf"]
        .as_array()
        .expect("entry alternatives");
    let kinds = [
        ("Start", "start", &["kind", "text"][..]),
        ("Steer", "steer", &["kind", "text"][..]),
        (
            "Assistant",
            "assistant",
            &["kind", "text", "tool_calls"][..],
        ),
        (
            "Admit",
            "admit",
            &["kind", "assistant_id", "max_output_bytes"][..],
        ),
        (
            "Dispatch",
            "dispatch",
            &["kind", "assistant_id", "call_index"][..],
        ),
        (
            "ToolResult",
            "tool_result",
            &["kind", "dispatch_id", "output"][..],
        ),
        ("End", "end", &["kind", "run_id", "disposition"][..]),
        ("Acknowledge", "acknowledge", &["kind", "dispatch_id"][..]),
    ];
    assert_eq!(alternatives.len(), kinds.len());
    for (name, kind, required) in kinds {
        assert!(
            alternatives.contains(&json!({"$ref": format!("#/$defs/{name}")})),
            "missing {name}"
        );
        let definition = &defs[name];
        assert_eq!(definition["type"], "object", "{name}");
        assert_eq!(definition["additionalProperties"], false, "{name}");
        assert_eq!(definition["properties"]["kind"]["const"], kind);
        let mut fields: BTreeSet<_> = required.iter().copied().collect();
        assert_eq!(
            schema::string_set(&definition["required"]),
            fields,
            "required: {name}"
        );
        if name == "Assistant" {
            fields.extend(["metadata", "attribution"]);
        }
        let properties = definition["properties"].as_object().expect("properties");
        assert_eq!(
            properties
                .keys()
                .map(String::as_str)
                .collect::<BTreeSet<_>>(),
            fields,
            "fields: {name}"
        );
    }
    Ok(())
}

#[test]
fn run_schema_preserves_correlations_bounds_and_opaque_results() -> Result<(), Error> {
    let v2: Value = serde_json::from_str(RUN_SCHEMA)?;
    let defs = &v2["$defs"];
    for (name, field) in [
        ("Admit", "assistant_id"),
        ("Dispatch", "assistant_id"),
        ("ToolResult", "dispatch_id"),
        ("End", "run_id"),
        ("Acknowledge", "dispatch_id"),
    ] {
        assert_eq!(
            defs[name]["properties"][field],
            json!({"$ref": "#/$defs/Identity"})
        );
    }
    for name in ["Start", "Steer"] {
        assert_eq!(
            defs[name]["properties"]["text"],
            json!({"$ref": "#/$defs/UserText"})
        );
    }
    assert_eq!(defs["UserText"]["type"], "string");
    assert_eq!(defs["UserText"]["minLength"], 1);
    assert_eq!(defs["UserText"]["maxLength"], 65536);
    let bounds = &defs["Admit"]["properties"]["max_output_bytes"];
    assert_eq!(bounds["type"], "array");
    assert_eq!(bounds["minItems"], 1);
    assert_eq!(bounds["maxItems"], 32);
    assert_eq!(
        bounds["items"],
        json!({"type": "integer", "minimum": 1, "maximum": 1048064})
    );
    assert_eq!(
        defs["Dispatch"]["properties"]["call_index"],
        json!({"type": "integer", "minimum": 0, "maximum": 31})
    );
    assert_eq!(defs["ToolResult"]["properties"]["output"], json!({}));
    assert_eq!(
        defs["End"]["properties"]["disposition"]["enum"],
        json!(["completed", "failed", "cancelled", "interrupted"])
    );
    Ok(())
}
