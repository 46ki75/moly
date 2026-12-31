use super::*;
use serde_json::json;
use uuid::Uuid;

const ID: SessionId = SessionId(Uuid::from_u128(1));
const NODE: EntryId = EntryId(Uuid::from_u128(2));
const CREATE: OperationId = OperationId(Uuid::from_u128(3));

fn create() -> Record {
    create_for(HistoryVersion::V1)
}

fn create_for(history: HistoryVersion) -> Record {
    let header = json!({"type":"session","format_version":history.number(),"scope":"full_tree",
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
fn first_entry(history: HistoryVersion) -> Record {
    if history == HistoryVersion::V1 {
        return append();
    }
    let mut record = change(4, 0, 4, Some(NODE), None);
    let Record::Commit(ref mut write) = record else {
        unreachable!()
    };
    write.entries.push(
        json!({"type":"entry","id":NODE,"parent_id":null,
        "sequence":2,"timestamp_ms":0,"data":{"kind":"start","text":"λ"}})
        .to_string(),
    );
    record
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
    for history in [HistoryVersion::V1, HistoryVersion::V2] {
        verify_cuts(history)?;
    }
    Ok(())
}

fn verify_cuts(history: HistoryVersion) -> Result<(), Code> {
    let data = bytes([create_for(history), first_entry(history), rewind()])?;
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
                inspect(input, "a", ID, history),
                Err(Code::Corrupt)
            ));
            continue;
        }
        let inspection = inspect(input, "a", ID, history)?;
        let (end, rev, head) = if len == data.len() {
            (len, 8, None)
        } else if len >= first {
            (first, 4, Some(NODE))
        } else {
            (header, 0, None)
        };
        let view = match inspection {
            Inspection::Intact(view) if len == end => view,
            Inspection::LaterWritesMayBeLost(view) if len > end => view,
            _ => panic!("wrong recovery status at cut {len}"),
        };
        assert_eq!(view.verified_bytes, end);
        assert!(view.revision == Revision(rev) && view.head == head);
        let expected = load(&input[..end], "a", ID, history)?;
        assert!(view.header == expected.tree.header && view.entries == expected.tree.entries);
        if len > end {
            assert!(matches!(load(input, "a", ID, history), Err(Code::Corrupt)))
        }
    }
    Ok(())
}

#[test]
fn a_warning_requires_a_bounded_tail_and_actual_eof() -> Result<(), Code> {
    struct Fail;
    impl Read for Fail {
        fn read(&mut self, _: &mut [u8]) -> std::io::Result<usize> {
            Err(std::io::Error::other("injected"))
        }
    }

    let mut data = bytes([create(), append()])?;
    let end = data.len();
    for len in [0, 1, MAX_LINE] {
        data.resize(end + len, b'x');
        let failed = std::io::BufReader::new(data.as_slice().chain(Fail));
        assert!(matches!(
            inspect(failed, "a", ID, HistoryVersion::V1),
            Err(Code::Unavailable)
        ));
    }
    let Inspection::LaterWritesMayBeLost(view) =
        inspect(data.as_slice(), "a", ID, HistoryVersion::V1)?
    else {
        panic!("maximum unterminated line");
    };
    assert_eq!(view.verified_bytes, end);
    for &suffix in b"x\n" {
        data.truncate(end + MAX_LINE);
        data.push(suffix);
        assert!(matches!(
            inspect(data.as_slice(), "a", ID, HistoryVersion::V1),
            Err(Code::Corrupt)
        ));
    }
    Ok(())
}

#[test]
fn journal_byte_limits_cannot_shorten_a_commit_guarantee() -> Result<(), Code> {
    // Measure maximum fixed overhead (including LF) with empty string/array
    // payloads, a full namespace, UUID head and maximum-width revisions.
    let header = creation(&"a".repeat(64), ID, CREATE, "")?.len();
    let record = change(5, u64::MAX - 1, u64::MAX, Some(NODE), None);
    let commit = encode(record, [0; 32])?.0.len();
    // A valid single-line JSON text has no raw control characters except
    // whitespace tabs. Quoting tabs, quotes and backslashes at most doubles
    // it. Allow two delimiters and a comma per entry in the array.
    let per_line = header.max(commit + 3 * MAX_ITEMS) + 2 * MAX_RECORD_BYTES;
    assert!(per_line <= MAX_LINE + 1);
    let total = header
        + MAX_COMMITS * commit
        + 3 * moly_protocol::history::MAX_ENTRIES
        + 2 * MAX_SNAPSHOT_BYTES;
    assert!(total <= MAX_JOURNAL);
    Ok(())
}

#[test]
fn last_slot_allows_a_change_and_exhaustion_still_allows_retries() -> Result<(), Code> {
    let data = bytes([create(), append()])?;
    let mut j = load(data.as_slice(), "a", ID, HistoryVersion::V1)?;
    assert_eq!(j.guaranteed_commits(), 99_999);
    // Simulate prior head changes without replaying 100,000 in ordinary CI.
    j.commits = MAX_COMMITS - 1;
    assert_eq!(j.guaranteed_commits(), 1);
    let Record::Commit(select) = rewind() else {
        unreachable!()
    };
    assert!(j.prepare(select)?.is_some());
    j.commits += 1;
    assert_eq!(j.guaranteed_commits(), 0);
    let Record::Commit(select) = rewind() else {
        unreachable!()
    };
    assert!(matches!(j.prepare(select), Err(Code::LimitExceeded)));
    let Record::Commit(retry) = append() else {
        unreachable!()
    };
    assert!(j.prepare(retry)?.is_none());
    Ok(())
}

#[test]
fn historical_size_bound_applies_to_both_encodings() -> Result<(), Code> {
    // Rewinding shortens the final selection, hiding an oversized earlier
    // projection. Omitted nulls make compact encoding larger; whitespace
    // reverses that relation. Exercise the same scanner with a small budget.
    for history in [HistoryVersion::V1, HistoryVersion::V2] {
        for padded in [false, true] {
            let mut creation = create_for(history);
            let Record::Create { header, .. } = &mut creation else {
                unreachable!()
            };
            if padded {
                header.push_str(&" ".repeat(128));
            }
            let data = bytes([creation, first_entry(history), rewind()])?;
            let tree = load(data.as_slice(), "a", ID, history)?.tree;
            let compact = match tree.validate(&[], Some(NODE), Revision(4))? {
                Snapshot::V1(h) => h.to_jsonl(),
                Snapshot::V2(h) => h.to_jsonl(),
            }
            .expect("valid selection")
            .len();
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
            scan(data.as_slice(), "a", ID, history, limit)?;
            assert!(matches!(
                scan(data.as_slice(), "a", ID, history, limit - 1),
                Err(Code::Corrupt)
            ));
        }
    }
    Ok(())
}

#[test]
fn rechecksummed_root_selection_cannot_hide_an_unfinished_run() -> Result<(), Code> {
    let history = HistoryVersion::V2;
    // Both starts are individually valid. The second one violates run
    // order even though neither start is visible from the selected root.
    let mut second = change(5, 4, 8, None, None);
    let Record::Commit(ref mut write) = second else {
        unreachable!()
    };
    write.entries.push(
        json!({"type":"entry","id":EntryId(Uuid::from_u128(6)),
        "parent_id":null, "sequence":5,"timestamp_ms":0,
        "data":{"kind":"start","text":"next"}})
        .to_string(),
    );
    let mut data = bytes([create_for(history), first_entry(history), second])?;
    assert!(matches!(
        load(data.as_slice(), "a", ID, history),
        Err(Code::Corrupt)
    ));
    data.push(b'{');
    assert!(matches!(
        inspect(data.as_slice(), "a", ID, history),
        Err(Code::Corrupt)
    ));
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
        let mut invalid = bytes(records)?;
        assert!(matches!(
            load(invalid.as_slice(), "a", ID, HistoryVersion::V1),
            Err(Code::Corrupt)
        ));
        invalid.push(b'{');
        assert!(matches!(
            inspect(invalid.as_slice(), "a", ID, HistoryVersion::V1),
            Err(Code::Corrupt)
        ));
    }
    let mut data = bytes([create(), append(), rewind()])?;
    let header = data.iter().position(|b| *b == b'\n').expect("header") + 1;
    data[header + 1] = b'?';
    data.pop();
    assert!(matches!(
        load(data.as_slice(), "a", ID, HistoryVersion::V1),
        Err(Code::Corrupt)
    ));
    assert!(matches!(
        inspect(data.as_slice(), "a", ID, HistoryVersion::V1),
        Err(Code::Corrupt)
    ));
    let mut future = create();
    if let Record::Create { version, .. } = &mut future {
        *version += 1;
    }
    assert!(matches!(
        load(bytes([future])?.as_slice(), "a", ID, HistoryVersion::V1),
        Err(Code::Unsupported)
    ));
    let data = bytes([create()])?;
    assert!(matches!(
        load(data.as_slice(), "b", ID, HistoryVersion::V1),
        Err(Code::Corrupt)
    ));
    assert!(matches!(
        load(data.as_slice(), "a", SessionId::new(), HistoryVersion::V1),
        Err(Code::Corrupt)
    ));
    Ok(())
}
