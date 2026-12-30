//! A fresh supervised JSONL Store per binding, sharing only a private test root.
use super::super::{
    Refusal,
    live::{entry, grant, id, run},
};
use super::{Failure, Writer};
use moly_protocol::{
    SessionId,
    history::v2::Inspection,
    model::ComponentCommand,
    store::{
        Code, Command, Durability, HistoryVersion, MAX_ITEMS, OperationId, Protocol, Revision,
    },
};
use moly_store_client::{Config, Error, StoreClient};
use serde_json::json;
use std::{env, fs::Permissions, os::unix::fs::PermissionsExt};
use tempfile::TempDir;

type Test = Result<(), Failure>;

struct Fixture {
    root: TempDir,
    session_id: SessionId,
}

impl Fixture {
    fn config(&self) -> Config {
        let path = match env::var_os("MOLY_TEST_STORE_BIN") {
            Some(path) => std::path::absolute(path).expect("absolute Store executable"),
            None => env::current_exe()
                .expect("test executable")
                .parent()
                .and_then(|deps| deps.parent())
                .expect("test profile directory")
                .join("moly-store"),
        };
        assert!(
            path.is_file(),
            "build moly-store or set MOLY_TEST_STORE_BIN"
        );
        Config {
            command: ComponentCommand {
                executable: path.to_str().expect("UTF-8 Store path").to_owned(),
                args: vec!["--jsonl".into()],
                env: Default::default(),
            },
            namespace: "owned_fixture".into(),
            options: json!({"root":self.root.path().canonicalize().expect("absolute root")}),
            durability: Durability::ProcessCrash,
        }
    }

    async fn open(&self) -> Result<Writer, Failure> {
        Writer::open(self.config(), None, self.session_id).await
    }

    async fn seed(entries: &[String]) -> Result<Self, Error> {
        let empty = grant(0, 0);
        let session_id = empty.summary.session_id;
        let fixture = Self {
            root: tempfile::Builder::new()
                .permissions(Permissions::from_mode(0o700))
                .tempdir()
                .expect("private Store root"),
            session_id,
        };
        assert!(matches!(
            fixture.open().await,
            Err(Failure::Store(Error::Rejected(Code::NotFound)))
        ));
        let mut client = StoreClient::launch_with_protocol(
            fixture.config(),
            None,
            Protocol::V2(HistoryVersion::V2),
        )
        .await?;
        client
            .request(Command::Create {
                session_id,
                operation_id: OperationId(SessionId::new().0),
                header: empty.header,
            })
            .await?;
        if !entries.is_empty() {
            let claim = client.acquire_with_capacity(session_id).await?.claim;
            let mut base = 0;
            for batch in entries.chunks(MAX_ITEMS) {
                let revision = base + batch.len() as u64;
                client
                    .request(Command::Commit {
                        session_id,
                        claim,
                        operation_id: OperationId(SessionId::new().0),
                        base_revision: Revision(base),
                        revision: Revision(revision),
                        head: None,
                        entries: batch.to_vec(),
                    })
                    .await?;
                base = revision;
            }
            client
                .request(Command::Release { session_id, claim })
                .await?;
        }
        client.close().await?;
        Ok(fixture)
    }

    async fn reopen(&self, writer: &mut Writer) -> Result<Writer, Failure> {
        let claim = writer.view.grant.claim;
        writer.release().await?;
        assert!(writer.is_fenced());
        let fresh = self.open().await?;
        assert!(fresh.view.grant.claim != claim);
        Ok(fresh)
    }
}

fn evidence(writer: &Writer) -> Inspection<'_> {
    writer.view.recording.history.inspect().expect("valid tree")
}

#[tokio::test]
async fn a_pair_spends_one_grant_and_cannot_be_released_twice() -> Test {
    let entries: Vec<_> = run(1)
        .iter()
        .take(4)
        .enumerate()
        .map(|(i, data)| entry(i + 1, data))
        .collect();
    let fixture = Fixture::seed(&entries).await?;
    let mut writer = fixture.open().await?;
    let ack = entry(5, &json!({"kind":"acknowledge", "dispatch_id":id(4)}));
    let end = json!({"type":"entry", "id":id(6), "parent_id":id(4),
        "sequence":6, "timestamp_ms":0,
        "data":{"kind":"end","run_id":id(1),"disposition":"interrupted"}})
    .to_string();
    writer.commit(None, vec![ack, end]).await?;
    assert_eq!(writer.view.grant.guaranteed_commits, 99_998);
    let mut fresh = fixture.reopen(&mut writer).await?;
    assert!(matches!(writer.release().await, Err(Failure::Fenced)));
    assert!(matches!(writer.reconcile(None).await, Err(Failure::Fenced)));
    assert_eq!(fresh.view.grant.guaranteed_commits, 99_998);
    assert_eq!(fresh.view.grant.summary.revision.0, 6);
    let view = evidence(&fresh);
    assert!(view.selected.is_empty() && view.open_run.is_none() && view.unacknowledged.is_none());
    fresh.release().await?;
    Ok(())
}

#[tokio::test]
async fn exclusive_writer_recovers_confirmed_input_and_failure_without_charging_refusal() -> Test {
    let fixture = Fixture::seed(&[]).await?;
    let mut writer = fixture.open().await?;
    assert!(writer.view.entries.is_empty());
    assert_eq!(writer.view.grant.guaranteed_commits, 100_000);
    assert!(matches!(
        fixture.open().await,
        Err(Failure::Store(Error::Rejected(Code::InUse)))
    ));

    let start = entry(1, &json!({"kind":"start", "text":"synthetic"}));
    writer.commit(Some(id(1)), vec![start.clone()]).await?;
    assert!(evidence(&writer).open_run == Some(id(1)));
    assert!(writer.view.recording.check_model().is_ok());
    assert_eq!(writer.view.grant.guaranteed_commits, 99_999);
    // The Store allows a rewind here, but the recording preview must not.
    assert!(matches!(
        writer.commit(None, vec![]).await,
        Err(Failure::Refused(Refusal::Invalid))
    ));
    assert!(!writer.is_fenced() && writer.pending.is_none());
    assert!(writer.view.grant.summary.head == Some(id(1)));
    assert_eq!(writer.view.grant.summary.revision.0, 1);
    assert_eq!(writer.view.grant.guaranteed_commits, 99_999);

    let failed = entry(
        2,
        &json!({"kind":"end", "run_id":id(1), "disposition":"failed"}),
    );
    writer.commit(Some(id(2)), vec![failed.clone()]).await?;
    assert_eq!(writer.view.grant.guaranteed_commits, 99_998);
    let mut fresh = fixture.reopen(&mut writer).await?;
    assert!(fresh.view.entries == [start, failed]);
    assert_eq!(fresh.view.grant.summary.revision.0, 2);
    assert!(fresh.view.grant.summary.head == Some(id(2)));
    assert_eq!(fresh.view.grant.guaranteed_commits, 99_998);
    let view = evidence(&fresh);
    assert!(view.at_boundary && view.open_run.is_none() && view.unacknowledged.is_none());
    assert!(view.selected.iter().map(|e| e.id).eq([id(1), id(2)]));
    fresh.commit(None, Vec::new()).await?;
    assert_eq!(fresh.view.grant.guaranteed_commits, 99_997);
    let mut root = fixture.reopen(&mut fresh).await?;
    assert_eq!(root.view.grant.guaranteed_commits, 99_997);
    assert_eq!(root.view.entries.len(), 2);
    assert_eq!(root.view.grant.summary.revision.0, 3);
    assert!(evidence(&root).selected.is_empty());
    root.release().await?;
    Ok(())
}

#[tokio::test]
async fn second_page_hidden_dispatch_requires_acknowledgment_then_interrupted_closure() -> Test {
    // The 32nd dispatch is entry 66. Both seed commits leave the root selected.
    let mut entries: Vec<_> = run(32)
        .iter()
        .take(66)
        .enumerate()
        .map(|(i, data)| entry(i + 1, data))
        .collect();
    entries[64].push(' '); // Detect normalization on the second page.
    let fixture = Fixture::seed(&entries).await?;
    let mut writer = fixture.open().await?;
    assert!(writer.view.entries == entries);
    assert_eq!(writer.view.grant.guaranteed_commits, 99_998);
    let view = evidence(&writer);
    assert!(view.selected.is_empty() && view.open_run == Some(id(1)));
    assert!(view.unacknowledged == Some(id(66)));

    let end = json!({"kind":"end", "run_id":id(1), "disposition":"interrupted"});
    assert!(matches!(
        writer.commit(None, vec![entry(67, &end)]).await,
        Err(Failure::Refused(Refusal::Invalid))
    ));
    let ack = entry(67, &json!({"kind":"acknowledge", "dispatch_id":id(66)}));
    writer.commit(None, vec![ack.clone()]).await?;
    entries.push(ack);
    let mut acknowledged = fixture.reopen(&mut writer).await?;
    let view = evidence(&acknowledged);
    assert!(view.open_run == Some(id(1)) && view.unacknowledged.is_none());
    assert!(view.selected.is_empty());
    assert_eq!(acknowledged.view.grant.guaranteed_commits, 99_997);

    // The acknowledgment is a leaf; the run tip is still the dispatch.
    let close = json!({"type":"entry", "id":id(68), "parent_id":id(66),
        "sequence":68, "timestamp_ms":0, "data":end})
    .to_string();
    acknowledged.commit(None, vec![close.clone()]).await?;
    entries.push(close);
    let mut fresh = fixture.reopen(&mut acknowledged).await?;
    assert!(fresh.view.entries == entries);
    assert_eq!(fresh.view.grant.guaranteed_commits, 99_996);
    assert_eq!(fresh.view.grant.summary.revision.0, 68);
    let view = evidence(&fresh);
    assert!(view.selected.is_empty() && view.open_run.is_none() && view.unacknowledged.is_none());
    fresh.release().await?;
    Ok(())
}
