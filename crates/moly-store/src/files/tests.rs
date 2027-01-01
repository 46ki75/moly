use super::*;
use std::{
    cell::RefCell,
    fs as disk,
    os::unix::fs::{PermissionsExt, symlink},
};
use tempfile::TempDir;

mod discovery;
mod inspection;
mod pages;

fn root() -> TempDir {
    tempfile::Builder::new()
        .permissions(disk::Permissions::from_mode(0o700))
        .tempdir()
        .expect("root")
}
fn create(id: SessionId) -> Command {
    Command::Create {
        session_id: id,
        operation_id: OperationId(Uuid::new_v4()),
        header: serde_json::json!({"type":"session","format_version":1,"session_id":id,
            "scope":"full_tree","created_at_ms":0})
        .to_string(),
    }
}
fn acquire(store: &mut Files, id: SessionId) -> Result<Claim, Code> {
    match store.execute(&Command::Acquire { session_id: id })? {
        Response::Granted(grant) => Ok(grant.claim),
        _ => Err(Code::Unavailable),
    }
}
fn update(id: SessionId, claim: Claim) -> Command {
    Command::Commit {
        session_id: id,
        claim,
        operation_id: OperationId(Uuid::new_v4()),
        base_revision: Revision(0),
        revision: Revision(1),
        head: None,
        entries: vec![],
    }
}

#[test]
fn private_directories_and_regular_single_link_files_only() -> Result<(), Code> {
    let folder = root();
    let path = folder.path();
    assert!(matches!(
        Files::bind(Path::new("."), "a", HistoryVersion::V1),
        Err(Code::InvalidParams)
    ));
    disk::set_permissions(path, disk::Permissions::from_mode(0o750)).expect("open root");
    assert!(matches!(
        Files::bind(path, "a", HistoryVersion::V1),
        Err(Code::Denied)
    ));
    assert!(!path.join("a").exists());
    disk::set_permissions(path, disk::Permissions::from_mode(0o700)).expect("private root");
    symlink(path, path.join("alias")).expect("link");
    assert!(matches!(
        Files::bind(&path.join("alias"), "a", HistoryVersion::V1),
        Err(Code::Denied)
    ));
    assert!(matches!(
        Files::bind(path, "alias", HistoryVersion::V1),
        Err(Code::Denied)
    ));
    let mut store = Files::bind(path, "a", HistoryVersion::V1)?;
    let dir = path.join("a");
    assert_eq!(dir.metadata().expect("dir").mode() & 0o7777, 0o700);
    let id = SessionId::new();
    let journal = dir.join(format!("{id}.jsonl"));
    let claim = dir.join(format!("{id}.lock"));
    let cmd = create(id);
    let sentinel = path.join("untouched");
    disk::write(&sentinel, b"x").expect("fixture");
    for target in [&journal, &claim] {
        symlink(&sentinel, target).expect("link");
        assert!(matches!(store.execute(&cmd), Err(Code::Denied)));
        disk::remove_file(target).expect("remove link");
        fs::mknodat(fs::CWD, target, fs::FileType::Fifo, PRIVATE, 0).expect("fifo");
        assert!(matches!(store.execute(&cmd), Err(Code::Denied)));
        disk::remove_file(target).expect("remove fifo");
    }
    assert!(disk::read(&sentinel).expect("read") == b"x");
    store.execute(&cmd)?;
    for target in [&journal, &claim] {
        assert_eq!(target.metadata().expect("file").mode() & 0o7777, 0o600);
        disk::hard_link(target, path.join("other")).expect("alias");
        assert!(acquire(&mut store, id).is_err());
        disk::remove_file(path.join("other")).expect("remove alias");
        disk::set_permissions(target, disk::Permissions::from_mode(0o640)).expect("unsafe");
        assert!(acquire(&mut store, id).is_err());
        disk::set_permissions(target, disk::Permissions::from_mode(0o600)).expect("safe");
    }
    acquire(&mut store, id)?;
    Ok(())
}

#[test]
fn transaction_gate_excludes_readers_and_writers_but_does_not_hold_the_claim() -> Result<(), Code> {
    let folder = root();
    let mut store = Files::bind(folder.path(), "a", HistoryVersion::V1)?;
    let id = SessionId::new();
    let cmd = create(id);
    let gate = File::open(folder.path().join("a")).expect("transaction gate");
    gate.try_lock().expect("exclusive");
    assert!(matches!(store.execute(&cmd), Err(Code::Unavailable)));
    gate.unlock().expect("unlock");
    store.execute(&cmd)?;
    let claim = acquire(&mut store, id)?;
    let append = update(id, claim);
    gate.try_lock().expect("exclusive");
    for request in [
        Command::List {
            after: None,
            limit: 1,
        },
        Command::Inspect { session_id: id },
        Command::Read {
            session_id: id,
            revision: Revision(0),
            offset: 0,
            limit: 1,
        },
        Command::Acquire { session_id: id },
        cmd,
        append.clone(),
        Command::Release {
            session_id: id,
            claim,
        },
    ] {
        assert!(matches!(store.execute(&request), Err(Code::Unavailable)));
    }
    drop(gate);
    assert!(store.load(id, false)?.1.tree.revision == Revision(0));

    // Unlike discovery, ordinary operations keep the gate while reading.
    let dir = File::open(folder.path().join("a")).expect("directory");
    store.before_read = Box::new(move |_| {
        assert!(matches!(dir.try_lock(), Err(TryLockError::WouldBlock)));
        Ok(())
    });
    store.execute(&append)?;
    Ok(())
}

#[test]
fn discovery_and_creation_share_name_capacity_and_page_work_is_bounded() -> Result<(), Code> {
    let folder = root();
    let mut store = Files::bind(folder.path(), "a", HistoryVersion::V1)?;
    let a = SessionId(Uuid::from_u128(1));
    let b = SessionId(Uuid::from_u128(2));
    let first = create(b);
    store.directory_limit = 5; // "." + ".." + lock + journal + one spare
    store.execute(&first)?;
    assert!(matches!(
        store.execute(&create(a)),
        Err(Code::LimitExceeded)
    ));
    assert_eq!(
        folder.path().join("a").read_dir().expect("names").count(),
        2
    );
    store.execute(&first)?;
    store.directory_limit = 6;
    store.execute(&create(a))?;
    for (after, id, expected) in [(None, a, Some(a)), (Some(a), b, None)] {
        let Reply::Listed {
            sessions,
            next_after,
        } = store.list(after, 64, 1)?
        else {
            panic!("list")
        };
        assert!(sessions.len() == 1 && sessions[0].session_id == id && next_after == expected);
    }
    Ok(())
}

// Simulate a premature EOF after the reader has observed the file size.
// This is a fault in a disposable fixture, not a supported writer action.
fn shorten(path: &Path, id: SessionId, length: u64) -> BeforeRead {
    let journal = path.join("a").join(format!("{id}.jsonl"));
    Box::new(move |session| {
        if session == id {
            let file = disk::OpenOptions::new()
                .write(true)
                .open(&journal)
                .expect("fixture");
            assert!(file.metadata().expect("length").len() > length);
            file.set_len(length).expect("inject early EOF");
        }
        Ok(())
    })
}

#[test]
fn premature_eof_cannot_authorize_a_duplicate_append_or_create_receipt() -> Result<(), Code> {
    for retry_create in [false, true] {
        let folder = root();
        let mut store = Files::bind(folder.path(), "a", HistoryVersion::V1)?;
        let id = SessionId::new();
        let creation = create(id);
        store.execute(&creation)?;
        let claim = acquire(&mut store, id)?;
        let append = update(id, claim);
        let journal = folder.path().join("a").join(format!("{id}.jsonl"));
        let header = disk::read(&journal).expect("creation");
        store.execute(&append)?;
        store.before_read = shorten(folder.path(), id, header.len() as u64);
        let retry = if retry_create { &creation } else { &append };
        let result = store.execute(retry);
        assert!(
            disk::read(journal).expect("after retry") == header,
            "appended twice"
        );
        assert!(matches!(result, Err(Code::Unavailable)));
    }
    Ok(())
}

#[test]
fn displaced_sidecar_cannot_authorize_an_append() -> Result<(), Code> {
    let folder = root();
    let path = folder.path();
    let mut first = Files::bind(path, "a", HistoryVersion::V1)?;
    let mut second = Files::bind(path, "a", HistoryVersion::V1)?;
    let id = SessionId::new();
    first.execute(&create(id))?;
    let old = acquire(&mut first, id)?;
    let name = format!("{id}.lock");
    let lock = path.join("a").join(&name);
    disk::rename(&lock, path.join("retired")).expect("simulate displacement");
    exclusive(&second.dir, &name, |_| Ok(()))?;
    let fresh = acquire(&mut second, id)?;
    assert!(matches!(
        first.execute(&update(id, old)),
        Err(Code::StaleOwner)
    ));
    second.execute(&update(id, fresh))?;
    Ok(())
}

#[test]
fn failed_creation_reclaims_only_fresh_unpublished_names() -> Result<(), Code> {
    let a = SessionId::new();
    let b = SessionId::new();
    for fail in [0, 1, 2] {
        let folder = root();
        let mut store = Files::bind(folder.path(), "a", HistoryVersion::V1)?;
        store.directory_limit = 4; // dots and one complete session
        store.sync = match fail {
            0 => |_| Err(io::Error::other("sidecar")),
            1 => |file| {
                if file.metadata()?.len() > 0 {
                    return Err(io::Error::other("staging"));
                }
                file.sync_all()
            },
            _ => |file| {
                if file.metadata()?.is_dir() {
                    return Err(io::Error::other("publication"));
                }
                file.sync_all()
            },
        };
        let cmd = create(a);
        let result = store.execute(&cmd);
        let injected = store.sync;
        store.sync = File::sync_all;
        if fail == 2 {
            assert!(matches!(result, Err(Code::Uncertain)));
            store.execute(&cmd)?;
            acquire(&mut store, a)?;
        } else {
            assert!(matches!(result, Err(Code::Unavailable)));
            store.execute(&create(b))?;
            acquire(&mut store, b)?;
        }
        // Never clean up an existing sidecar, even if no journal was
        // published by a previous process before its death.
        let mut store = Files::bind(folder.path(), "other", HistoryVersion::V1)?;
        let name = format!("{a}.lock");
        exclusive(&store.dir, &name, |_| Ok(()))?;
        let original = store.lock(a)?;
        store.sync = injected;
        let expected = if fail == 2 {
            Code::Uncertain
        } else {
            Code::Unavailable
        };
        assert!(matches!(store.execute(&cmd), Err(code) if code == expected));
        assert_eq!(
            original.metadata().expect("original").ino(),
            store.lock(a)?.metadata().expect("retained").ino()
        );
    }
    Ok(())
}

#[test]
fn creation_sync_order_failure_and_no_replace() -> Result<(), Code> {
    let folder = root();
    let dir = File::open(folder.path()).expect("dir");
    let path = folder.path().join("test");
    let seen = RefCell::new(Vec::new());
    let publish = |fail: usize| {
        seen.borrow_mut().clear();
        install(&dir, "test", b"first\n", |file| {
            let is_dir = file.metadata()?.is_dir();
            assert_eq!(path.exists(), is_dir);
            let mut calls = seen.borrow_mut();
            calls.push(is_dir);
            if fail == calls.len() {
                return Err(io::Error::other("fault"));
            }
            file.sync_all()
        })
    };
    assert_eq!(rename_error(Errno::IO), Code::Uncertain);
    assert_eq!(rename_error(Errno::NOSPC), Code::Unavailable);
    assert_eq!(publish(1), Err(Code::Unavailable));
    assert_eq!(*seen.borrow(), [false]);
    assert_eq!(folder.path().read_dir().expect("list").count(), 0);
    assert_eq!(publish(2), Err(Code::Uncertain));
    assert_eq!(*seen.borrow(), [false, true]);
    assert!(install(&dir, "test", b"second\n", File::sync_all).is_err());
    assert_eq!(folder.path().read_dir().expect("list").count(), 1);
    assert!(disk::read(path).expect("published") == b"first\n");
    Ok(())
}

#[test]
fn recovery_requires_sync_and_duplicate_writes_remain_uncertain_on_failure() -> Result<(), Code> {
    let folder = root();
    let mut store = Files::bind(folder.path(), "a", HistoryVersion::V1)?;
    let id = SessionId::new();
    let cmd = create(id);
    store.execute(&cmd)?;
    let path = folder.path().join("a").join(format!("{id}.jsonl"));
    let before = disk::read(&path).expect("creation");
    let fail = |_: &File| Err(io::Error::other("injected"));
    store.sync = fail;
    assert!(matches!(store.execute(&cmd), Err(Code::Uncertain)));
    assert!(matches!(acquire(&mut store, id), Err(Code::Unavailable)));
    assert!(store.availability(id) == Availability::Available);
    assert!(disk::read(&path).expect("no changes") == before);
    store.sync = File::sync_all;
    let claim = acquire(&mut store, id)?;
    let append = update(id, claim);
    store.sync = fail;
    assert!(matches!(store.execute(&append), Err(Code::Uncertain)));
    let after = disk::read(&path).expect("complete but uncertain");
    assert!(after.starts_with(&before) && after.len() > before.len());
    assert!(matches!(store.execute(&append), Err(Code::Uncertain)));
    drop(store);
    let mut reopened = Files::bind(folder.path(), "a", HistoryVersion::V1)?;
    reopened.sync = fail;
    assert!(matches!(acquire(&mut reopened, id), Err(Code::Unavailable)));
    reopened.sync = File::sync_all;
    let fresh = acquire(&mut reopened, id)?;
    let mut retry = append;
    if let Command::Commit { claim, .. } = &mut retry {
        *claim = fresh
    }
    assert!(matches!(
        reopened.execute(&retry)?,
        Response::Standard(Reply::Receipt {
            durable_through: Some(Revision(1)),
            ..
        })
    ));
    assert!(disk::read(path).expect("idempotent retry") == after);
    Ok(())
}

#[test]
fn short_appends_and_sync_errors_are_uncertain() {
    for n in 0..5 {
        let mut limited = vec![0; n];
        let result = publish(&mut limited.as_mut_slice(), b"test\n", |_| {
            panic!("incomplete write")
        });
        assert_eq!(result, Err(Code::Uncertain));
        assert!(limited == b"test\n"[..n]);
    }
    let mut out = vec![];
    let result = publish(&mut out, b"test\n", |content| {
        assert!(content == b"test\n");
        Err(io::Error::other("sync failure"))
    });
    assert_eq!(result, Err(Code::Uncertain));
}
