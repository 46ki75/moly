use super::*;
use serde_json::json;
use uuid::Uuid;

const ID: SessionId = SessionId(Uuid::from_u128(1));
const NODE: EntryId = EntryId(Uuid::from_u128(2));
const CREATE: OperationId = OperationId(Uuid::from_u128(3));

fn create() -> Record {
    let header = json!({"type":"session","format_version":1,"scope":"full_tree",
        "session_id":ID,"created_at_ms":u64::MAX})
    .to_string();
    Record::Create {
        version: VERSION,
        namespace: "a".into(),
        session_id: ID,
        operation_id: CREATE,
        header,
    }
}

fn change(
    op: u128,
    base: u64,
    revision: u64,
    head: Option<EntryId>,
    sequence: Option<u64>,
) -> Record {
    let entries = sequence
        .map(|n| {
            json!({"type":"entry","id":NODE,"parent_id":null,
        "sequence":n,"timestamp_ms":0,"data":{"kind":"user","text":"λ"}})
            .to_string()
        })
        .into_iter()
        .collect();
    Record::Commit(Append {
        operation_id: OperationId(Uuid::from_u128(op)),
        base_revision: Revision(base),
        revision: Revision(revision),
        head,
        entries,
    })
}

fn append() -> Record {
    change(4, 0, 4, Some(NODE), Some(2))
}
fn rewind() -> Record {
    change(5, 4, 8, None, None)
}

fn bytes(records: impl IntoIterator<Item = Record>) -> Result<Vec<u8>, Code> {
    let mut history = vec![];
    let mut last = [0; 32];
    for record in records {
        let (line, digest) = encode(record, last)?;
        history.extend(line);
        last = digest;
    }
    Ok(history)
}

#[test]
fn every_byte_cut_recovers_only_complete_commits_and_never_serves_a_torn_tail() -> Result<(), Code>
{
    let data = bytes([create(), append(), rewind()])?;
    let mut boundaries = data
        .iter()
        .enumerate()
        .filter_map(|(i, b)| (*b == b'\n').then_some(i + 1));
    let header = boundaries.next().expect("creation");
    let first = boundaries.next().expect("entry");
    for len in 0..=data.len() {
        let input = &data[..len];
        if len < header {
            assert!(matches!(
                scan(input, "a", ID, MAX_SNAPSHOT_BYTES),
                Err(Code::Corrupt)
            ));
            continue;
        }
        let (j, complete) = scan(input, "a", ID, MAX_SNAPSHOT_BYTES)?;
        let (end, rev, head) = if len == data.len() {
            (len, 8, None)
        } else if len >= first {
            (first, 4, Some(NODE))
        } else {
            (header, 0, None)
        };
        assert_eq!(j.bytes, end);
        assert!(j.tree.revision == Revision(rev) && j.tree.head == head);
        assert_eq!(complete, len == end);
        if complete {
            load(input, "a", ID)?;
        } else {
            assert!(matches!(load(input, "a", ID), Err(Code::Corrupt)))
        }
    }
    Ok(())
}

#[test]
fn historical_size_bound_applies_to_both_encodings() -> Result<(), Code> {
    // Rewinding shortens the final selection, hiding an oversized earlier
    // projection. Omitted nulls make compact encoding larger; whitespace
    // reverses that relation. Exercise the same scanner with a small budget.
    for padded in [false, true] {
        let mut creation = create();
        let Record::Create { header, .. } = &mut creation else {
            unreachable!()
        };
        if padded {
            header.push_str(&" ".repeat(128));
        }
        let data = bytes([creation, append(), rewind()])?;
        let tree = load(data.as_slice(), "a", ID)?.tree;
        let at_entry = tree.validate(&[], Some(NODE), Revision(4))?;
        let compact = at_entry.to_jsonl().expect("valid selection").len();
        let original = tree.header.len()
            + tree.entries[0].len()
            + selection(Some(NODE), Revision(4))?.len()
            + 3;
        assert!(if padded {
            original > compact
        } else {
            compact > original
        });
        let limit = original.max(compact);
        scan(data.as_slice(), "a", ID, limit)?;
        assert!(matches!(
            scan(data.as_slice(), "a", ID, limit - 1),
            Err(Code::Corrupt)
        ));
    }
    Ok(())
}

#[test]
fn verify_each_cut_even_if_the_final_projection_would_be_valid() -> Result<(), Code> {
    // All chains deliberately have correct checksums.
    for records in [
        vec![
            create(),
            change(4, 0, 1, Some(NODE), None),
            change(5, 1, 2, None, Some(2)),
        ],
        vec![
            create(),
            change(4, 0, 1, None, Some(2)),
            change(5, 1, 2, None, None),
        ],
        vec![
            create(),
            change(4, 0, 2, None, None),
            change(5, 2, 4, None, Some(2)),
        ],
        vec![create(), append(), change(5, 3, 8, None, None)],
        vec![create(), append(), change(4, 4, 8, None, None)],
        vec![create(), append(), append()],
        vec![create(), change(3, 0, 4, None, None)],
        vec![create(), append(), change(0, 4, 8, None, None)],
        vec![create(), append(), change(5, 4, 4, None, None)],
        vec![create(), append(), change(5, 4, 8, None, Some(6))],
        vec![create(), create()],
    ] {
        assert!(matches!(
            load(bytes(records)?.as_slice(), "a", ID),
            Err(Code::Corrupt)
        ));
    }
    let mut data = bytes([create(), append(), rewind()])?;
    let header = data.iter().position(|b| *b == b'\n').expect("header") + 1;
    data[header + 1] = b'?';
    data.pop();
    assert!(matches!(load(data.as_slice(), "a", ID), Err(Code::Corrupt)));
    let mut future = create();
    if let Record::Create { version, .. } = &mut future {
        *version += 1;
    }
    assert!(matches!(
        load(bytes([future])?.as_slice(), "a", ID),
        Err(Code::Unsupported)
    ));
    let data = bytes([create()])?;
    assert!(matches!(load(data.as_slice(), "b", ID), Err(Code::Corrupt)));
    assert!(matches!(
        load(data.as_slice(), "a", SessionId::new()),
        Err(Code::Corrupt)
    ));
    Ok(())
}
