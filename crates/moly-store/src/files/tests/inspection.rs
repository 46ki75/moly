use super::*;
use catalog::Catalog;
use journal::Inspection::{Intact, LaterWritesMayBeLost};
use moly_protocol::history::EntryId;
use serde_json::json;

fn fingerprint(path: &Path) -> (u64, u64, i64, i64, i64, i64, Vec<u8>) {
    let m = path.metadata().expect("metadata");
    (
        m.dev(),
        m.ino(),
        m.mtime(),
        m.mtime_nsec(),
        m.ctime(),
        m.ctime_nsec(),
        disk::read(path).expect("fixture"),
    )
}

#[test]
fn inspection_requires_an_existing_private_namespace_and_transaction() -> Result<(), Code> {
    let folder = root();
    let path = folder.path();
    let dir = path.join("a");
    let id = SessionId::new();
    let inspect = || Catalog::open(path, "a", HistoryVersion::V1)?.inspect(id);
    assert!(matches!(inspect(), Err(Code::NotFound)));
    assert!(!dir.exists());
    let mut writer = Files::bind(path, "a", HistoryVersion::V1)?;
    assert!(matches!(inspect(), Err(Code::NotFound)));
    assert_eq!(disk::read_dir(&dir).expect("dir").count(), 0);
    writer.execute(&create(id))?;
    let claim = acquire(&mut writer, id)?;
    let gate = File::open(&dir).expect("directory");
    gate.try_lock().expect("transaction");
    assert!(matches!(inspect(), Err(Code::Unavailable)));
    drop(gate);

    let journal = dir.join(format!("{id}.jsonl"));
    let sidecar = dir.join(format!("{id}.lock"));
    let saved = fingerprint(&journal);
    let lock = fingerprint(&sidecar);
    assert!(matches!(inspect(), Ok(Intact(_))));
    assert!(saved == fingerprint(&journal) && lock == fingerprint(&sidecar));
    let mut other = Files::bind(path, "a", HistoryVersion::V1)?;
    assert!(matches!(acquire(&mut other, id), Err(Code::InUse)));
    writer.execute(&update(id, claim))?;

    for (target, unsafe_mode, private) in [
        (path, 0o750, 0o700),
        (dir.as_path(), 0o750, 0o700),
        (&journal, 0o640, 0o600),
        (&sidecar, 0o640, 0o600),
    ] {
        disk::set_permissions(target, disk::Permissions::from_mode(unsafe_mode)).expect("broaden");
        if target == path || target == dir {
            assert!(matches!(
                Files::bind(path, "a", HistoryVersion::V1),
                Err(Code::Denied)
            ));
        }
        assert!(matches!(inspect(), Err(Code::Denied)));
        disk::set_permissions(target, disk::Permissions::from_mode(private)).expect("restore");
    }
    drop(writer);
    disk::remove_file(&sidecar).expect("remove disposable sidecar");
    assert!(matches!(inspect(), Err(Code::Unavailable)));
    assert!(!sidecar.exists());
    Ok(())
}

#[test]
fn partial_result_leaves_the_exact_dispatch_visible_but_never_writable() -> Result<(), Code> {
    let folder = root();
    let path = folder.path();
    let dir = path.join("a");
    let id = SessionId::new();
    let healthy = SessionId::new();
    let h = HistoryVersion::V2;
    let mut writer = Files::bind(path, "a", h)?;
    let mut other = Files::bind(path, "a", h)?;
    let creation = |session_id| Command::Create {
        session_id,
        operation_id: OperationId(Uuid::new_v4()),
        header: json!({"type":"session","format_version":2,"scope":"full_tree",
            "session_id":session_id,"created_at_ms":0})
        .to_string(),
    };
    let original = creation(id);
    writer.execute(&original)?;
    other.execute(&creation(healthy))?;
    let active = acquire(&mut other, healthy)?;
    let claim = acquire(&mut writer, id)?;
    let entry = |n| EntryId(Uuid::from_u128(n));
    let mut records = Vec::new();
    let mut head = None;
    let evidence = [
        json!({"kind":"start","text":"λ"}),
        json!({"kind":"assistant","text":null,
            "tool_calls":[{"id":"t","name":"echo","arguments":{}}]}),
        json!({"kind":"admit","assistant_id":entry(2),"max_output_bytes":[32]}),
        json!({"kind":"dispatch","assistant_id":entry(2),"call_index":0}),
        json!({"kind":"tool_result","dispatch_id":entry(4),"output":"λ"}),
    ];
    for (i, data) in evidence.into_iter().enumerate() {
        let n = i as u64 + 1;
        let node = entry(u128::from(n));
        let mut record = json!({"type":"entry","id":node,"sequence":n,"timestamp_ms":0,
            "parent_id":head,"data":data})
        .to_string();
        record.push(' '); // Exact record bytes, not compact re-encoding.
        records.push(record.clone());
        head = Some(node);
        writer.execute(&Command::Commit {
            session_id: id,
            claim,
            operation_id: OperationId(Uuid::new_v4()),
            base_revision: Revision(n - 1),
            revision: Revision(n),
            head,
            entries: vec![record],
        })?;
    }
    let intact = catalog::Status::Intact {
        revision: Revision(5),
        head,
    };
    let catalog = Catalog::open(path, "a", h)?;
    assert!(
        catalog
            .page(catalog::Scope::All, None, 64)?
            .rows
            .contains(&(id, intact))
    );
    drop(writer);
    // Seed the fixture after writer exit. Even a missing final LF invalidates
    // the whole last commit, not just its terminator.
    let journal = dir.join(format!("{id}.jsonl"));
    let sidecar = dir.join(format!("{id}.lock"));
    let mut data = disk::read(&journal).expect("fixture");
    assert_eq!(data.pop(), Some(b'\n'));
    let end = data.iter().rposition(|b| *b == b'\n').expect("dispatch") + 1;
    disk::write(&journal, data).expect("cut");
    let before = fingerprint(&journal);
    let lock = fingerprint(&sidecar);
    let page = catalog.page(catalog::Scope::All, None, 64)?;
    let warning = catalog::Status::LaterWritesMayBeLost {
        verified_bytes: end,
        revision: Revision(4),
        head: Some(entry(4)),
    };
    assert!(page.rows.contains(&(id, warning)));
    assert!(page.rows.contains(&(
        healthy,
        catalog::Status::Intact {
            revision: Revision(0),
            head: None
        }
    )));
    let LaterWritesMayBeLost(view) = catalog.inspect(id)? else {
        panic!("missing loss warning");
    };
    assert_eq!(view.verified_bytes, end);
    assert!(view.head == Some(entry(4)) && view.revision == Revision(4));
    assert!(view.entries == records[..4]);
    assert!(matches!(&original, Command::Create { header, .. } if *header == view.header));
    assert!(matches!(
        Catalog::open(path, "a", HistoryVersion::V1)?.inspect(id),
        Err(Code::Unsupported)
    ));
    for request in [
        original,
        Command::Inspect { session_id: id },
        Command::Read {
            session_id: id,
            revision: Revision(4),
            offset: 0,
            limit: 4,
        },
        Command::Acquire { session_id: id },
        Command::List {
            after: None,
            limit: 2,
        },
    ] {
        assert!(matches!(other.execute(&request), Err(Code::Corrupt)));
    }
    assert!(before == fingerprint(&journal) && lock == fingerprint(&sidecar));
    other.execute(&update(healthy, active))?;
    Ok(())
}
