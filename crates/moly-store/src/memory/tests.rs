//! Reduced capacity rather than filling a whole instance in ordinary CI.
use super::*;
use moly_protocol::{history::EntryId, store::OperationId};

#[test]
fn capacity_is_shared_and_only_charged_for_new_successful_writes() -> Result<(), Code> {
    let mut store = Memory::new(HistoryVersion::V1);
    let create = |session_id| Command::Create {
        session_id,
        operation_id: OperationId(Uuid::new_v4()),
        header: serde_json::json!({"type":"session","format_version":1,"session_id":session_id,
            "scope":"full_tree","created_at_ms":0})
        .to_string(),
    };
    let a = SessionId::new();
    let b = SessionId::new();
    for cmd in [create(a), create(b)] {
        store.execute(&cmd)?;
        store.execute(&cmd)?;
    }
    let before = store.capacity.bytes;
    let excessive = create(SessionId::new());
    let acquire =
        |store: &mut Memory, session_id| match store.execute(&Command::Acquire { session_id })? {
            Response::Granted(grant) if grant.guaranteed_commits == 0 => Ok(grant.claim),
            _ => Err(Code::Unavailable),
        };
    let owner = acquire(&mut store, a)?;
    let other = acquire(&mut store, b)?;
    let id = EntryId(Uuid::new_v4());
    let entry = serde_json::json!({"type":"entry","id":id,"parent_id":null,"sequence":1,
        "timestamp_ms":0,"data":{"kind":"user","text":"a"}})
    .to_string();
    assert_eq!(
        before,
        MAX_RECORD_STORAGE
            - store.session(a)?.tree.header.len()
            - store.session(b)?.tree.header.len()
    );
    store.capacity.bytes = entry.len();
    store.capacity.commits = 2;
    let write = |session_id, claim, head, entries| Command::Commit {
        session_id,
        claim,
        operation_id: OperationId(Uuid::new_v4()),
        base_revision: Revision(0),
        revision: Revision(1),
        head,
        entries,
    };
    assert!(matches!(
        store.execute(&write(a, owner, Some(id), vec![])),
        Err(Code::InvalidParams)
    ));
    let append = write(a, owner, Some(id), vec![entry.clone()]);
    store.execute(&append)?;
    store.execute(&append)?;
    assert_eq!(store.capacity.bytes, 0);
    assert_eq!(store.capacity.commits, 1);
    assert!(matches!(
        store.execute(&excessive),
        Err(Code::LimitExceeded)
    ));
    assert!(matches!(
        store.execute(&write(b, other, None, vec![entry])),
        Err(Code::LimitExceeded)
    ));
    assert!(store.session(b)?.tree.entries.is_empty());
    let select = write(b, other, None, vec![]);
    store.execute(&select)?;
    store.execute(&select)?;
    assert_eq!(store.capacity.commits, 0);
    let exhausted = Command::Commit {
        session_id: a,
        claim: owner,
        operation_id: OperationId(Uuid::new_v4()),
        base_revision: Revision(1),
        revision: Revision(2),
        head: None,
        entries: vec![],
    };
    assert!(matches!(
        store.execute(&exhausted),
        Err(Code::LimitExceeded)
    ));
    assert!(store.session(a)?.tree.head == Some(id));
    store.execute(&append)?;
    Ok(())
}
