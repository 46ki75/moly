use super::*;
use journal::PARSED_LINES;
use moly_protocol::history::{EntryId, MAX_RECORD_BYTES};
use serde_json::json;

fn node(n: u64) -> EntryId {
    EntryId(Uuid::from_u128(u128::from(n)))
}

// Three multi-entry commits and a selection-only suffix.
fn populate(
    store: &mut Files,
    id: SessionId,
    widths: [usize; 6],
) -> Result<(Claim, Vec<String>), Code> {
    store.execute(&create(id))?;
    let claim = acquire(store, id)?;
    let mut entries = vec![];
    for n in 1..=6 {
        let mut text = json!({
            "type":"entry","id":node(n),"sequence":n,"timestamp_ms":0,
            "parent_id":(n>1).then(||node(n-1)),"data":{"kind":"user","text":"λ"}
        })
        .to_string();
        text.push_str(&" ".repeat(widths[entries.len()] - text.len()));
        entries.push(text);
        if n % 2 == 0 {
            store.execute(&Command::Commit {
                session_id: id,
                claim,
                operation_id: OperationId(Uuid::new_v4()),
                base_revision: Revision(n - 2),
                revision: Revision(n),
                head: Some(node(n)),
                entries: entries[entries.len() - 2..].to_vec(),
            })?;
        }
    }
    store.execute(&Command::Commit {
        session_id: id,
        claim,
        operation_id: OperationId(Uuid::new_v4()),
        base_revision: Revision(6),
        revision: Revision(9),
        head: Some(node(2)),
        entries: vec![],
    })?;
    Ok((claim, entries))
}

fn read(session_id: SessionId, offset: u32, limit: u32) -> Command {
    Command::Read {
        session_id,
        revision: Revision(9),
        offset,
        limit,
    }
}

fn page(
    store: &mut Files,
    id: SessionId,
    start: u32,
    limit: u32,
    want: &[String],
) -> Result<usize, Code> {
    PARSED_LINES.set(0);
    let result = store.execute(&read(id, start, limit))?;
    let end = start + want.len() as u32;
    assert!(matches!(result, Response::Standard(Reply::Page {
        session_id, revision: Revision(9), count: 6, head, offset, entries, next_offset,
    }) if session_id == id && head == Some(node(2)) && offset == start &&
          entries == want && next_offset == (end < 6).then_some(end)));
    Ok(PARSED_LINES.get())
}

#[test]
fn repeated_pages_decode_only_overlapping_blocks_until_the_last_page() -> Result<(), Code> {
    let folder = root();
    let mut store = Files::bind(folder.path(), "a", HistoryVersion::V1)?;
    let id = SessionId::new();
    let half = MAX_RECORD_BYTES / 2;
    let (_, entries) = populate(&mut store, id, [256, half + 1, half, half, half, 256])?;
    assert_eq!(page(&mut store, id, 0, 1, &entries[..1])?, 5);
    // A non-fitting record ends the page even if the final record would fit.
    assert_eq!(page(&mut store, id, 1, 64, &entries[1..2])?, 3);
    // Start and finish inside different commits. The byte limit binds before the item limit.
    assert_eq!(page(&mut store, id, 3, 64, &entries[3..5])?, 2);
    assert_eq!(page(&mut store, id, 2, 1, &entries[2..3])?, 1);
    assert_eq!(page(&mut store, id, 5, 1, &entries[5..])?, 1);
    assert_eq!(page(&mut store, id, 0, 2, &entries[..2])?, 5);
    assert_eq!(page(&mut store, id, 6, 1, &[])?, 0);
    assert!(store.pages.is_none());
    Ok(())
}

#[test]
fn a_changed_selection_after_the_page_requires_a_fresh_scan() -> Result<(), Code> {
    let folder = root();
    let id = SessionId::new();
    let bind = || Files::bind(folder.path(), "a", HistoryVersion::V1);
    let mut reader = bind()?;
    let (_, entries) = populate(&mut bind()?, id, [17000; 6])?;
    page(&mut reader, id, 0, 1, &entries[..1])?;

    // Change only the last line in this disposable fixture. Same length,
    // revision and entry bytes, but a different valid selection and chain.
    let path = folder.path().join("a").join(format!("{id}.jsonl"));
    let bytes = disk::read(&path).expect("original");
    let cut = bytes[..bytes.len() - 1]
        .iter()
        .rposition(|&b| b == b'\n')
        .expect("last commit")
        + 1;
    disk::write(&path, &bytes[..cut]).expect("remove selection");
    let mut writer = bind()?;
    let claim = acquire(&mut writer, id)?;
    writer.execute(&Command::Commit {
        session_id: id,
        claim,
        operation_id: OperationId(Uuid::new_v4()),
        base_revision: Revision(6),
        revision: Revision(9),
        head: Some(node(3)),
        entries: vec![],
    })?;
    let changed = disk::read(&path).expect("changed");
    assert!(changed.len() == bytes.len() && changed[..cut] == bytes[..cut]);
    for expected in [2 + 5, 2] {
        PARSED_LINES.set(0);
        let result = reader.execute(&read(id, 0, 1))?;
        assert!(matches!(result, Response::Standard(Reply::Page {
            head, entries: got, next_offset: Some(1), ..
        }) if head == Some(node(3)) && got == entries[..1]));
        assert_eq!(PARSED_LINES.get(), expected);
    }

    // Neither a full page nor an invalid offset may conceal a damaged suffix.
    let mut damaged = changed.clone();
    *damaged.last_mut().expect("LF") = b' ';
    for offset in [0, 7] {
        reader.execute(&read(id, 0, 1))?;
        disk::write(&path, &damaged).expect("remove LF");
        assert!(matches!(
            reader.execute(&read(id, offset, 1)),
            Err(Code::Corrupt)
        ));
        assert!(reader.pages.is_none());
        assert!(disk::read(&path).expect("no repair") == damaged);
        disk::write(&path, &changed).expect("intact");
    }
    Ok(())
}

#[test]
fn repeated_reads_check_skipped_blocks_and_concurrent_appends() -> Result<(), Code> {
    let folder = root();
    let id = SessionId::new();
    let bind = || Files::bind(folder.path(), "a", HistoryVersion::V1);
    let mut writer = bind()?;
    let mut reader = bind()?;
    let (claim, entries) = populate(&mut writer, id, [17000; 6])?;
    let path = folder.path().join("a").join(format!("{id}.jsonl"));
    let original = disk::read(&path).expect("intact");
    // Corrupt a checksum without changing the length or JSON structure.
    let mut damaged = original.clone();
    let lf = damaged.iter().position(|&b| b == b'\n').expect("creation");
    damaged[lf - 3] = if damaged[lf - 3] == b'0' { b'1' } else { b'0' };
    for offset in [4, 6] {
        page(&mut reader, id, 0, 1, &entries[..1])?;
        disk::write(&path, &damaged).expect("change creation");
        assert!(matches!(
            reader.execute(&read(id, offset, 1)),
            Err(Code::Corrupt)
        ));
        disk::write(&path, &original).expect("intact");
    }

    page(&mut reader, id, 0, 1, &entries[..1])?;
    let stale = Command::Read {
        session_id: id,
        revision: Revision(6),
        offset: 7,
        limit: 1,
    };
    assert!(matches!(
        reader.execute(&stale),
        Err(Code::RevisionConflict)
    ));
    page(&mut reader, id, 0, 1, &entries[..1])?;
    writer.execute(&Command::Commit {
        session_id: id,
        claim,
        operation_id: OperationId(Uuid::new_v4()),
        base_revision: Revision(9),
        revision: Revision(10),
        head: None,
        entries: vec![],
    })?;
    assert!(matches!(
        reader.execute(&read(id, 1, 1)),
        Err(Code::RevisionConflict)
    ));
    assert!(reader.pages.is_none());
    Ok(())
}

#[test]
fn a_short_reread_cannot_return_an_already_decoded_page() -> Result<(), Code> {
    let folder = root();
    let mut store = Files::bind(folder.path(), "a", HistoryVersion::V1)?;
    let id = SessionId::new();
    let (_, entries) = populate(&mut store, id, [17000; 6])?;
    page(&mut store, id, 0, 1, &entries[..1])?;
    let path = folder.path().join("a").join(format!("{id}.jsonl"));
    let length = path.metadata().expect("intact").len();
    store.before_read = shorten(folder.path(), id, length - 1);
    PARSED_LINES.set(0);
    assert!(matches!(
        store.execute(&read(id, 0, 1)),
        Err(Code::Unavailable)
    ));
    assert_eq!(PARSED_LINES.get(), 2);
    assert!(store.pages.is_none());
    Ok(())
}

#[test]
fn only_successful_nonfinal_reads_keep_one_index() -> Result<(), Code> {
    let folder = root();
    let mut store = Files::bind(folder.path(), "a", HistoryVersion::V1)?;
    let a = SessionId::new();
    let b = SessionId::new();
    let (claim, entries) = populate(&mut store, a, [256; 6])?;
    populate(&mut store, b, [256; 6])?;
    for id in [a, b, a] {
        assert_eq!(page(&mut store, id, 0, 1, &entries[..1])?, 5);
        assert_eq!(page(&mut store, id, 3, 2, &entries[3..5])?, 4);
    }
    assert!(matches!(
        store.execute(&read(a, 7, 1)),
        Err(Code::InvalidParams)
    ));
    assert!(store.pages.is_none());
    let dir = folder.path().join("a");
    let gate = File::open(&dir).expect("directory");
    page(&mut store, a, 0, 1, &entries[..1])?;
    gate.try_lock().expect("lock");
    assert!(matches!(
        store.execute(&read(a, 0, 1)),
        Err(Code::Unavailable)
    ));
    assert!(store.pages.is_none());
    drop(gate);

    let path = dir.join(format!("{a}.jsonl"));
    page(&mut store, a, 0, 1, &entries[..1])?;
    disk::set_permissions(&path, disk::Permissions::from_mode(0o640)).expect("unsafe");
    assert!(matches!(store.execute(&read(a, 0, 1)), Err(Code::Denied)));
    assert!(store.pages.is_none());
    disk::set_permissions(&path, disk::Permissions::from_mode(0o600)).expect("private");
    page(&mut store, a, 0, 1, &entries[..1])?;
    store.execute(&Command::Release {
        session_id: a,
        claim,
    })?;
    assert!(store.pages.is_none());
    let claim = acquire(&mut store, a)?;
    page(&mut store, a, 0, 1, &entries[..1])?;
    store.execute(&Command::Commit {
        session_id: a,
        claim,
        operation_id: OperationId(Uuid::new_v4()),
        base_revision: Revision(9),
        revision: Revision(10),
        head: None,
        entries: vec![],
    })?;
    assert!(store.pages.is_none());
    assert!(matches!(
        store.execute(&read(a, 0, 1)),
        Err(Code::RevisionConflict)
    ));
    Ok(())
}
