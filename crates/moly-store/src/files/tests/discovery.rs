use super::*;
use catalog::{
    Catalog,
    Scope::{All, Workspace},
    Status::{Intact, LaterWritesMayBeLost, Problem},
};
use serde_json::json;

const EMPTY: catalog::Status = Intact {
    revision: Revision(0),
    head: None,
};

fn id(n: u128) -> SessionId {
    SessionId(Uuid::from_u128(n))
}

fn seed(store: &mut Files, n: u128, workspace: Option<&str>) -> Result<(), Code> {
    let header = json!({"type":"session","format_version":store.history.number(),
        "session_id":id(n),"scope":"full_tree","created_at_ms":0,"workspace":workspace})
    .to_string();
    store.execute(&Command::Create {
        session_id: id(n),
        operation_id: OperationId(Uuid::new_v4()),
        header,
    })?;
    Ok(())
}

fn suffix(dir: &Path, n: u128, data: &[u8]) -> usize {
    let mut file = disk::OpenOptions::new()
        .append(true)
        .open(dir.join(format!("{}.jsonl", id(n))))
        .expect("fixture");
    let before = file.metadata().expect("size").len();
    file.write_all(data).expect("damage");
    before as usize
}

#[test]
fn damage_is_local_to_a_canonical_id_and_does_not_release_ownership() -> Result<(), Code> {
    let root = root();
    let path = root.path();
    let dir = path.join("a");
    let mut writer = Files::bind(path, "a", HistoryVersion::V1)?;
    let mut other = Files::bind(path, "a", HistoryVersion::V2)?;
    for n in (1..=8).rev() {
        seed(if n == 4 { &mut other } else { &mut writer }, n, None)?;
    }
    let claim = acquire(&mut writer, id(8))?;
    let boundary = suffix(&dir, 2, b"{");
    suffix(&dir, 3, b"{}\n{");
    let missing = dir.join(format!("{}.lock", id(5)));
    disk::remove_file(&missing).expect("sidecar");
    for (n, extension) in [(6, "jsonl"), (7, "lock")] {
        disk::set_permissions(
            dir.join(format!("{}.{extension}", id(n))),
            disk::Permissions::from_mode(0o640),
        )
        .expect("unsafe");
    }

    let reader = Catalog::open(path, "a", HistoryVersion::V1)?;
    let expected = [
        (id(1), EMPTY),
        (
            id(2),
            LaterWritesMayBeLost {
                verified_bytes: boundary,
                revision: Revision(0),
                head: None,
            },
        ),
        (id(3), Problem(Code::Corrupt)),
        (id(4), Problem(Code::Unsupported)),
        (id(5), Problem(Code::Unavailable)),
        (id(6), Problem(Code::Denied)),
        (id(7), Problem(Code::Denied)),
        (id(8), EMPTY),
    ];
    for limit in [1, 2, 3, 7, 8, 64] {
        let mut after = None;
        for (i, chunk) in expected.chunks(limit).enumerate() {
            let page = reader.page(All, after, limit as u32)?;
            assert!(page.rows == chunk && !page.unverified_scope);
            after = page.next_after;
            assert!(
                after == ((i + 1) * limit < expected.len()).then(|| chunk.last().expect("row").0)
            );
        }
    }
    for n in 1..=8 {
        let scoped = reader.page(Workspace("x"), (n > 1).then(|| id(n - 1)), 1)?;
        assert!(scoped.rows.is_empty() && scoped.unverified_scope == (3..=7).contains(&n));
    }
    assert!(!missing.exists());
    for (n, code) in [
        (2, Code::Corrupt),
        (3, Code::Corrupt),
        (4, Code::Unsupported),
    ] {
        let list = Command::List {
            after: Some(id(n - 1)),
            limit: 1,
        };
        assert!(matches!(writer.execute(&list), Err(e) if e == code));
    }
    let mut rival = Files::bind(path, "a", HistoryVersion::V1)?;
    assert!(matches!(acquire(&mut rival, id(8)), Err(Code::InUse)));
    writer.execute(&update(id(8), claim))?;
    let page = reader.page(All, Some(id(7)), 1)?;
    let changed = Intact {
        revision: Revision(1),
        head: None,
    };
    assert!(page.rows == [(id(8), changed)] && page.next_after.is_none());
    Ok(())
}

#[test]
fn scope_matches_only_verified_hints_and_progress_is_not_a_result_id() -> Result<(), Code> {
    let root = root();
    let mut writer = Files::bind(root.path(), "a", HistoryVersion::V2)?;
    for (i, hint) in [
        None,
        Some("A"),
        Some("a"),
        Some("A/"),
        Some("A"),
        Some("A"),
        Some("B"),
    ]
    .into_iter()
    .enumerate()
    {
        seed(&mut writer, i as u128 + 1, hint)?;
    }
    let dir = root.path().join("a");
    // A plausible matching header must not identify a damaged session.
    suffix(&dir, 2, b"{}\n");
    let boundary = suffix(&dir, 5, b"{");
    let reader = Catalog::open(root.path(), "a", HistoryVersion::V2)?;
    let first = reader.page(Workspace("A"), None, 2)?;
    assert!(first.rows.is_empty() && first.unverified_scope && first.next_after == Some(id(2)));
    let second = reader.page(Workspace("A"), first.next_after, 2)?;
    assert!(second.rows.is_empty() && !second.unverified_scope && second.next_after == Some(id(4)));
    let last = reader.page(Workspace("A"), second.next_after, 3)?;
    assert!(last.next_after.is_none() && !last.unverified_scope);
    let warned = LaterWritesMayBeLost {
        verified_bytes: boundary,
        revision: Revision(0),
        head: None,
    };
    assert!(last.rows == [(id(5), warned), (id(6), EMPTY)]);
    let other = reader.page(Workspace("B"), None, 64)?;
    assert!(other.unverified_scope && other.next_after.is_none() && other.rows == [(id(7), EMPTY)]);
    assert!(matches!(
        reader.page(Workspace(""), None, 64),
        Err(Code::InvalidParams)
    ));
    Ok(())
}

#[test]
fn rejected_torn_and_filtered_journals_consume_page_work() -> Result<(), Code> {
    let root = root();
    let mut writer = Files::bind(root.path(), "a", HistoryVersion::V2)?;
    for n in 1..=5 {
        seed(&mut writer, n, Some("x"))?;
    }
    let dir = root.path().join("a");
    let size = |n| {
        dir.join(format!("{}.jsonl", id(n)))
            .metadata()
            .expect("fixture")
            .len()
    };
    let mut reader = Catalog::open(root.path(), "a", HistoryVersion::V2)?;
    reader.page_bytes = size(1) + size(2);
    suffix(&dir, 3, &vec![b'x'; reader.page_bytes as usize]);
    suffix(&dir, 4, &vec![b'y'; reader.page_bytes as usize]);
    suffix(&dir, 4, b"\n");

    // Stop exactly at the cumulative threshold, even without matches.
    let empty = reader.page(Workspace("y"), None, 64)?;
    assert!(empty.rows.is_empty() && !empty.unverified_scope && empty.next_after == Some(id(2)));
    reader.page_bytes += 1;
    let third = reader.page(All, None, 64)?;
    assert!(third.rows.len() == 3 && third.next_after == Some(id(3)));
    for n in [3, 4] {
        let page = reader.page(All, Some(id(n - 1)), 64)?;
        assert!(page.rows.len() == 1 && page.next_after == Some(id(n)));
        if n == 3 {
            assert!(matches!(page.rows[0].1, LaterWritesMayBeLost { .. }));
        } else {
            assert!(page.rows[0].1 == Problem(Code::Corrupt));
        }
    }
    reader.page_bytes = 1;
    let last = reader.page(All, Some(id(4)), 64)?;
    assert!(last.rows == [(id(5), EMPTY)] && last.next_after.is_none());
    Ok(())
}

#[test]
fn an_unexpected_read_failure_invalidates_even_a_partially_built_page() -> Result<(), Code> {
    let root = root();
    let mut writer = Files::bind(root.path(), "a", HistoryVersion::V2)?;
    for n in 1..=3 {
        seed(&mut writer, n, Some("A"))?;
    }
    let mut reader = Catalog::open(root.path(), "a", HistoryVersion::V2)?;
    reader.inspect_file = |file, namespace, session, history| {
        if session == id(2) {
            return Err(Code::Unavailable);
        }
        assert!(session == id(1), "continued past a read failure");
        journal::inspect(file, namespace, session, history)
    };
    for scope in [All, Workspace("A"), Workspace("B")] {
        let first = reader.page(scope, None, 1)?;
        assert!(first.next_after == Some(id(1)));
        assert!(matches!(
            reader.page(scope, None, 3),
            Err(Code::Unavailable)
        ));
    }
    Ok(())
}

#[test]
fn namespace_failures_never_return_partial_or_empty_pages() -> Result<(), Code> {
    use std::os::unix::ffi::OsStrExt;

    let root = root();
    let path = root.path();
    let dir = path.join("a");
    let open = || Catalog::open(path, "a", HistoryVersion::V1);
    assert!(matches!(open(), Err(Code::NotFound)));
    assert!(!dir.exists());
    let mut writer = Files::bind(path, "a", HistoryVersion::V1)?;
    let mut reader = open()?;
    let empty = reader.page(All, None, 64)?;
    assert!(empty.rows.is_empty() && empty.next_after.is_none() && !empty.unverified_scope);
    assert_eq!(dir.read_dir().expect("namespace").count(), 0);
    for n in 1..=3 {
        writer.execute(&create(id(n)))?;
    }
    for (after, limit) in [(None, 0), (None, 65), (Some(id(0)), 1)] {
        assert!(matches!(
            reader.page(All, after, limit),
            Err(Code::InvalidParams)
        ));
    }
    let gate = transaction(&writer.dir)?;
    let retained = candidates(&writer.dir, DIRECTORY_LIMIT, None, 1)?;
    assert!(retained.into_iter().eq([id(1).0, id(2).0]));
    assert!(matches!(reader.page(All, None, 1), Err(Code::Unavailable)));
    drop(gate);
    reader.directory_limit = 7; // Three pairs plus dot entries need eight.
    assert!(matches!(
        reader.page(All, None, 1),
        Err(Code::LimitExceeded)
    ));
    reader.directory_limit = 8;
    assert!(reader.page(All, None, 1)?.next_after == Some(id(1)));
    reader.directory_limit = DIRECTORY_LIMIT;
    for name in [
        b"\xff.jsonl".as_slice(),
        b"invalid.jsonl",
        b"00000000-0000-0000-0000-000000000000.jsonl",
        b"00000000-0000-0000-0000-00000000000A.jsonl",
    ] {
        let bad = dir.join(std::ffi::OsStr::from_bytes(name));
        disk::write(&bad, []).expect("bad name");
        for after in [None, Some(id(3))] {
            assert!(matches!(
                reader.page(Workspace("x"), after, 1),
                Err(Code::Corrupt)
            ));
            let list = Command::List { after, limit: 1 };
            assert!(matches!(writer.execute(&list), Err(Code::Corrupt)));
        }
        disk::remove_file(bad).expect("fixture");
    }
    Ok(())
}
