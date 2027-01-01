use super::*;
use catalog::Catalog;
use moly_protocol::store::discovery::{Integrity, Item, Scope, View};
use serde_json::json;

fn empty(n: u128, revision: u64, availability: Availability, integrity: Integrity) -> Item {
    Item::Verified {
        view: View {
            session_id: id(n),
            revision: Revision(revision),
            head: None,
            count: 0,
            integrity,
        },
        availability,
    }
}

fn workspace(hint: &str) -> Scope {
    Scope::Workspace {
        workspace: hint.into(),
    }
}

fn available(n: u128) -> Item {
    empty(n, 0, Availability::Available, Integrity::Intact)
}

fn problem(n: u128, code: Code) -> Item {
    Item::Problem {
        session_id: id(n),
        code,
    }
}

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
        available(1),
        empty(
            2,
            0,
            Availability::Available,
            Integrity::LaterWritesMayBeLost {
                verified_bytes: boundary as u64,
            },
        ),
        problem(3, Code::Corrupt),
        problem(4, Code::Unsupported),
        problem(5, Code::Unavailable),
        problem(6, Code::Denied),
        problem(7, Code::Denied),
        empty(8, 0, Availability::InUse, Integrity::Intact),
    ];
    for limit in [1, 2, 3, 7, 8, 64] {
        let mut after = None;
        for (i, chunk) in expected.chunks(limit).enumerate() {
            let page = reader.page(&Scope::All, after, limit as u32)?;
            assert!(page.rows == chunk && !page.unverified_scope);
            after = page.next_after;
            assert!(
                after == ((i + 1) * limit < expected.len()).then(|| id(((i + 1) * limit) as u128))
            );
        }
    }
    for n in 1..=8 {
        let scoped = reader.page(&workspace("x"), (n > 1).then(|| id(n - 1)), 1)?;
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
    let page = reader.page(&Scope::All, Some(id(7)), 1)?;
    let changed = empty(8, 1, Availability::InUse, Integrity::Intact);
    assert!(page.rows == [changed] && page.next_after.is_none());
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
    let first = reader.page(&workspace("A"), None, 2)?;
    assert!(first.rows.is_empty() && first.unverified_scope && first.next_after == Some(id(2)));
    let second = reader.page(&workspace("A"), first.next_after, 2)?;
    assert!(second.rows.is_empty() && !second.unverified_scope && second.next_after == Some(id(4)));
    let last = reader.page(&workspace("A"), second.next_after, 3)?;
    assert!(last.next_after.is_none() && !last.unverified_scope);
    let warned = empty(
        5,
        0,
        Availability::Available,
        Integrity::LaterWritesMayBeLost {
            verified_bytes: boundary as u64,
        },
    );
    assert!(last.rows == [warned, available(6)]);
    let other = reader.page(&workspace("B"), None, 64)?;
    assert!(other.unverified_scope && other.next_after.is_none() && other.rows == [available(7)]);
    assert!(matches!(
        reader.page(&workspace(""), None, 64),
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
    let empty = reader.page(&workspace("y"), None, 64)?;
    assert!(empty.rows.is_empty() && !empty.unverified_scope && empty.next_after == Some(id(2)));
    reader.page_bytes += 1;
    let third = reader.page(&Scope::All, None, 64)?;
    assert!(third.rows.len() == 3 && third.next_after == Some(id(3)));
    for n in [3, 4] {
        let page = reader.page(&Scope::All, Some(id(n - 1)), 64)?;
        assert!(page.rows.len() == 1 && page.next_after == Some(id(n)));
        if n == 3 {
            assert!(matches!(
                page.rows[0],
                Item::Verified {
                    view: View {
                        integrity: Integrity::LaterWritesMayBeLost { .. },
                        ..
                    },
                    ..
                }
            ));
        } else {
            assert!(page.rows[0] == problem(n, Code::Corrupt));
        }
    }
    reader.page_bytes = 1;
    let last = reader.page(&Scope::All, Some(id(4)), 64)?;
    assert!(last.rows == [available(5)] && last.next_after.is_none());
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
    reader.before_read = Box::new(|session| {
        if session == id(2) {
            return Err(Code::Unavailable);
        }
        assert!(session == id(1), "continued past a read failure");
        Ok(())
    });
    for scope in [&Scope::All, &workspace("A"), &workspace("B")] {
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
fn premature_eof_is_not_an_intact_warned_or_damaged_session() -> Result<(), Code> {
    for scope in [None, Some(Scope::All), Some(workspace("B"))] {
        for cut in [0, 1, 2] {
            let root = root();
            let path = root.path();
            let mut writer = Files::bind(path, "a", HistoryVersion::V2)?;
            for n in 1..=2 {
                seed(&mut writer, n, Some("A"))?;
            }
            let claim = acquire(&mut writer, id(2))?;
            let boundary = suffix(&path.join("a"), 2, b"") as u64;
            writer.execute(&update(id(2), claim))?;
            let mut reader = Catalog::open(path, "a", HistoryVersion::V2)?;
            let length = [boundary, boundary + 1, 0][cut];
            reader.before_read = shorten(path, id(2), length);
            let result = match &scope {
                None => reader.inspect(id(2)).map(drop),
                Some(scope) => reader.page(scope, None, 2).map(drop),
            };
            assert_eq!(result, Err(Code::Unavailable));
        }
    }
    Ok(())
}

#[test]
fn inspection_validates_outside_the_transaction_at_the_captured_length() -> Result<(), Code> {
    let root = root();
    let mut writer = Files::bind(root.path(), "a", HistoryVersion::V1)?;
    writer.execute(&create(id(1)))?;
    let mut reader = Catalog::open(root.path(), "a", HistoryVersion::V1)?;
    let writer = RefCell::new(writer);
    reader.before_read = Box::new(move |session| {
        let mut writer = writer.borrow_mut();
        let claim = acquire(&mut writer, session)?;
        writer.execute(&update(session, claim))?;
        Ok(())
    });
    let first = reader.inspect(id(1))?;
    assert!(first.view.revision == Revision(0) && first.availability == Availability::Available);
    let later = Catalog::open(root.path(), "a", HistoryVersion::V1)?.inspect(id(1))?;
    assert!(later.view.revision == Revision(1) && later.availability == Availability::InUse);
    Ok(())
}

#[test]
fn a_page_captures_all_lengths_and_probes_before_validating_unlocked() -> Result<(), Code> {
    let root = root();
    let mut writer = Files::bind(root.path(), "a", HistoryVersion::V2)?;
    for n in [1, 3, 5] {
        seed(&mut writer, n, Some("A"))?;
    }
    let mut reader = Catalog::open(root.path(), "a", HistoryVersion::V2)?;
    let writer = RefCell::new(writer);
    reader.before_read = Box::new(move |session| {
        if session == id(1) {
            let mut writer = writer.borrow_mut();
            seed(&mut writer, 2, Some("A"))?;
            for n in [1, 3] {
                let claim = acquire(&mut writer, id(n))?;
                writer.execute(&update(id(n), claim))?;
            }
        }
        Ok(())
    });
    let page = reader.page(&workspace("A"), None, 2)?;
    assert!(page.rows == [available(1), available(3)] && !page.unverified_scope);
    assert!(page.next_after == Some(id(3)));
    let other = Catalog::open(root.path(), "a", HistoryVersion::V2)?;
    let later = other.page(&Scope::All, None, 64)?;
    let changed = |n| empty(n, 1, Availability::InUse, Integrity::Intact);
    assert!(later.rows == [changed(1), available(2), changed(3), available(5)]);
    Ok(())
}

#[test]
fn a_missing_or_displaced_journal_fails_the_whole_captured_page() -> Result<(), Code> {
    for replace in [false, true] {
        let root = root();
        let mut writer = Files::bind(root.path(), "a", HistoryVersion::V2)?;
        for n in 1..=2 {
            seed(&mut writer, n, Some("A"))?;
        }
        let mut reader = Catalog::open(root.path(), "a", HistoryVersion::V2)?;
        let journal = root.path().join("a").join(format!("{}.jsonl", id(2)));
        let original = root.path().join("original");
        reader.before_read = Box::new(move |session| {
            assert!(session == id(1));
            // Simulate accidental displacement before the second reopen.
            disk::rename(&journal, &original).expect("move journal");
            if replace {
                disk::copy(&original, &journal).expect("identical bytes on a different inode");
            }
            Ok(())
        });
        assert!(matches!(
            reader.page(&Scope::All, None, 2),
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
    let empty = reader.page(&Scope::All, None, 64)?;
    assert!(empty.rows.is_empty() && empty.next_after.is_none() && !empty.unverified_scope);
    assert_eq!(dir.read_dir().expect("namespace").count(), 0);
    for n in 1..=3 {
        writer.execute(&create(id(n)))?;
    }
    for (after, limit) in [(None, 0), (None, 65), (Some(id(0)), 1)] {
        assert!(matches!(
            reader.page(&Scope::All, after, limit),
            Err(Code::InvalidParams)
        ));
    }
    let gate = transaction(&writer.dir)?;
    let retained = candidates(&writer.dir, DIRECTORY_LIMIT, None, 1)?;
    assert!(retained.into_iter().eq([id(1).0, id(2).0]));
    assert!(matches!(
        reader.page(&Scope::All, None, 1),
        Err(Code::Unavailable)
    ));
    drop(gate);
    reader.directory_limit = 7; // Three pairs plus dot entries need eight.
    assert!(matches!(
        reader.page(&Scope::All, None, 1),
        Err(Code::LimitExceeded)
    ));
    reader.directory_limit = 8;
    assert!(reader.page(&Scope::All, None, 1)?.next_after == Some(id(1)));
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
                reader.page(&workspace("x"), after, 1),
                Err(Code::Corrupt)
            ));
            let list = Command::List { after, limit: 1 };
            assert!(matches!(writer.execute(&list), Err(Code::Corrupt)));
        }
        disk::remove_file(bad).expect("fixture");
    }
    Ok(())
}
