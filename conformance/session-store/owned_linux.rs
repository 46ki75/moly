//! A fresh supervised JSONL Store per binding, sharing only a private test root.
use super::super::{
    Refusal,
    live::{entry, grant, id, run},
};
use super::creation::{Association, Creation};
use super::peer::{EXECUTION, configure, handoff::abandon_after_ready};
use super::recovery::{Decision, Selection};
use super::{Failure, Writer};
use crate::core::Server;
use crate::core::reconstruction::{Blocked, project};
use moly_protocol::{
    SessionId,
    history::{
        EntryId,
        v2::{Disposition, EntryData, Inspection},
    },
    model::{ComponentCommand, ModelMessage},
    store::{
        Code, Command, Durability, HistoryVersion, MAX_ITEMS, OperationId, Protocol, Revision,
    },
};
use moly_store_client::{Config, Error, StoreClient};
use serde_json::json;
use std::{env, fs::Permissions, os::unix::fs::PermissionsExt};
use tempfile::TempDir;

#[path = "fork_linux.rs"]
mod fork;
#[path = "mailbox_linux.rs"]
mod mailbox;

type Test = Result<(), Failure>;

#[tokio::test]
async fn fresh_creation_returns_only_the_exclusive_empty_writer()
-> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let mut root = Fixture::root();
    let mut previous = None;
    let server = Server::with_local_executor(None)?;
    configure(&server, EXECUTION)?;
    for time in [0, u64::MAX] {
        let pin =
            Association::prepare(&server, |path| (path == EXECUTION).then(|| "tree-A".into()))?;
        let mut creation = Creation::begin(&server, pin, Fixture::binding(&root), None, time)?;
        abandon_after_ready(creation.wait()).await?;
        let mut writer = creation.take_result()?;
        let header = &writer.view.recording.history.header;
        assert_eq!(header.created_at_ms, time);
        assert!(header.name.is_none() && header.forked_from.is_none());
        assert!(
            header.workspace.as_deref() == Some("tree-A"),
            "missing Server association"
        );
        let fixture = Fixture {
            root,
            session_id: header.session_id,
        };
        assert_ne!(previous, Some(fixture.session_id));
        previous = Some(fixture.session_id);
        let exact = writer.view.grant.header.clone();
        assert_eq!(writer.view.grant.guaranteed_commits, 100_000);
        assert!(writer.view.entries.is_empty());
        assert!(matches!(
            fixture.open().await,
            Err(Failure::Store(Error::Rejected(Code::InUse)))
        ));
        let mut reopened = fixture.reopen(&mut writer).await?;
        assert!(reopened.view.grant.header == exact);
        let pin = &reopened.view.grant.summary;
        assert_eq!(pin.session_id, fixture.session_id);
        assert_eq!((pin.revision.0, pin.head, pin.count), (0, None, 0));
        assert_eq!(reopened.view.grant.guaranteed_commits, 100_000);
        assert!(project(&reopened.view.recording.history).is_ok());
        reopened.release().await?;
        root = fixture.root;
    }
    Ok(())
}

#[tokio::test]
async fn fresh_creation_is_discoverable_only_under_its_original_exact_key_or_all()
-> crate::tests::Test {
    use moly_protocol::store::{
        Availability,
        discovery::{Item, MAX_WORKSPACE_BYTES, Scope},
    };
    let server = Server::with_local_executor(None)?;
    configure(&server, EXECUTION)?;
    let root = Fixture::root();
    let key = format!("{} \tλ\n", "a".repeat(MAX_WORKSPACE_BYTES - 5));
    assert_eq!(key.len(), MAX_WORKSPACE_BYTES);
    let pin = Association::prepare(&server, |path| (path == EXECUTION).then(|| key.clone()))?;
    let mut creation = Creation::begin(&server, pin, Fixture::binding(&root), None, 0)?;
    creation.wait().await;
    let mut writer = creation.take_result()?;
    let fixture = Fixture {
        root,
        session_id: writer.view.grant.summary.session_id,
    };
    configure(&server, &format!("{EXECUTION}-changed"))?;
    let scoped = |workspace: &str| Scope::Workspace {
        workspace: workspace.into(),
    };
    for status in [Availability::InUse, Availability::Available] {
        if status == Availability::Available {
            writer.release().await?;
        }
        for (scope, expected) in [
            (scoped("tree-B"), false),
            (scoped(key.trim_end()), false),
            (scoped(&key), true),
            (Scope::All, true),
        ] {
            let page = fixture.reader().list(scope, None, 1).await?;
            assert!(!page.unverified_scope && page.next_after.is_none());
            if expected {
                assert!(matches!(
                    page.items.as_slice(),
                    [Item::Verified {view, availability}]
                        if view.session_id == fixture.session_id
                            && *availability == status
                ));
            } else {
                assert!(page.items.is_empty());
            }
        }
    }
    Ok(())
}

struct Fixture {
    root: TempDir,
    session_id: SessionId,
}

impl Fixture {
    fn config(&self) -> Config {
        Self::binding(&self.root)
    }

    fn binding(root: &TempDir) -> Config {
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
            options: json!({"root":root.path().canonicalize().expect("absolute root")}),
            durability: Durability::ProcessCrash,
        }
    }

    fn reader(&self) -> moly_store_client::discovery::Config {
        let Config {
            mut command,
            namespace,
            options,
            ..
        } = self.config();
        command.args = vec!["--jsonl-discovery".into()];
        moly_store_client::discovery::Config {
            command,
            namespace,
            options,
            history: HistoryVersion::V2,
        }
    }

    async fn open(&self) -> Result<Writer, Failure> {
        Writer::open(self.config(), None, self.session_id).await
    }

    async fn seed(entries: &[String]) -> Result<Self, Error> {
        Self::seed_at(entries, None).await
    }

    fn root() -> TempDir {
        tempfile::Builder::new()
            .permissions(Permissions::from_mode(0o700))
            .tempdir()
            .expect("private Store root")
    }

    async fn seed_at(entries: &[String], head: Option<EntryId>) -> Result<Self, Error> {
        let empty = grant(0, 0);
        Self::seed_tree(empty.summary.session_id, empty.header, entries, head).await
    }

    async fn seed_tree(
        session_id: SessionId,
        header: String,
        entries: &[String],
        head: Option<EntryId>,
    ) -> Result<Self, Error> {
        let fixture = Self {
            root: Self::root(),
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
                header,
            })
            .await?;
        if !entries.is_empty() {
            let claim = client.acquire_with_capacity(session_id).await?.claim;
            let mut base = 0;
            for batch in entries.chunks(MAX_ITEMS) {
                // A branch copy can have gaps in its original sequence numbers.
                let last = batch.last().expect("nonempty chunk");
                let revision = serde_json::from_str::<serde_json::Value>(last)
                    .expect("fixture record")["sequence"]
                    .as_u64()
                    .expect("fixture sequence");
                client
                    .request(Command::Commit {
                        session_id,
                        claim,
                        operation_id: OperationId(SessionId::new().0),
                        base_revision: Revision(base),
                        revision: Revision(revision),
                        head,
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

#[tokio::test]
async fn isolated_discovery_checks_multiple_pages_without_replacing_the_writer()
-> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    use moly_protocol::store::{
        Availability,
        discovery::{Integrity, Item, Scope},
    };
    let entries: Vec<_> = run(32)
        .iter()
        .enumerate()
        .map(|(i, data)| format!(" {}\t", entry(i + 1, data)))
        .collect();
    assert!(entries.len() > MAX_ITEMS);
    let fixture = Fixture::seed(&entries).await?;
    let id = fixture.session_id;
    let mut owner = fixture.open().await?;
    let intact = fixture.reader().inspect(id).await?;
    assert!(
        intact.view.integrity == Integrity::Intact && intact.availability == Availability::InUse
    );
    assert!(
        intact
            .snapshot
            .lines()
            .skip(1)
            .take(entries.len())
            .eq(entries.iter().map(String::as_str))
    );
    assert!(matches!(
        fixture.open().await,
        Err(Failure::Store(Error::Rejected(Code::InUse)))
    ));
    owner.release().await?;

    // Simulate an incomplete later write only in this unowned fixture.
    let journal = fixture
        .root
        .path()
        .join("owned_fixture")
        .join(format!("{id}.jsonl"));
    let mut raw = std::fs::read(&journal)?;
    let verified_bytes = raw.len() as u64;
    raw.extend_from_slice(b"{");
    std::fs::write(&journal, &raw)?;
    let mut view = intact.view;
    view.integrity = Integrity::LaterWritesMayBeLost { verified_bytes };
    let page = fixture.reader().list(Scope::All, None, 1).await?;
    assert!(
        page.items
            == [Item::Verified {
                view,
                availability: Availability::Available
            }]
    );
    let warned = fixture.reader().inspect(id).await?;
    assert!(warned.view == view && warned.snapshot == intact.snapshot);
    assert!(std::fs::read(&journal)? == raw);
    Ok(())
}

#[tokio::test]
async fn opted_in_server_discovers_a_warned_journal_without_creating_or_repairing()
-> crate::tests::Test {
    use crate::transport::{Peer, serve_connection};
    use moly_protocol::{
        saved::{
            Assembly, Progress,
            catalog::Pages,
            handshake::{Binding, Negotiation, Query, offer},
        },
        store::{
            HistoryVersion::V2,
            discovery::{Integrity, Item, Scope},
        },
    };
    use std::time::Duration;

    tokio::time::timeout(Duration::from_secs(20), async {
        let fixture = Fixture::seed(&[]).await?;
        let session_id = fixture.session_id;
        let namespace = fixture.root.path().join("owned_fixture");
        let journal = namespace.join(format!("{session_id}.jsonl"));
        let mut raw = std::fs::read(&journal)?;
        let verified_bytes = raw.len() as u64;
        raw.extend_from_slice(b"{");
        std::fs::write(&journal, &raw)?;
        for missing in [true, false] {
            let Config {
                mut command,
                mut namespace,
                options,
                ..
            } = fixture.config();
            command.args = vec!["--jsonl-discovery".into()];
            if missing {
                namespace = "absent".into();
            }
            let selected = json!({"command":command,"namespace":namespace,"options":options});
            let server = Server::with_components(None, Some(&serde_json::to_vec(&selected)?))?;
            let (remote, local) = tokio::io::duplex(4096);
            let service = tokio::spawn(serve_connection(server.clone(), local));
            let (wire, inbox) = Peer::spawn(remote);
            wire.request("initialize", json!({"protocol_version":3}))
                .await?;
            let observe = async |query| -> crate::tests::Test<serde_json::Value> {
                let ack = wire.request("saved.discovery.negotiate", offer(V2)).await?;
                let binding: Binding = serde_json::from_value(selected.clone())?;
                let params = Negotiation::confirm(V2, ack)?.encode(binding, query)?;
                Ok(wire.request("saved.discovery.query", params).await?)
            };
            let result = observe(Query::List {
                scope: Scope::All,
                limit: 1,
            })
            .await;
            if missing {
                let error = result.expect_err("absent namespace listed");
                assert!(matches!(error.downcast_ref::<crate::transport::Error>(),
                    Some(crate::transport::Error::Remote(e)) if e.code == "discovery_not_found"));
                assert!(!fixture.root.path().join("absent").try_exists()?);
            } else {
                let page = Pages::start(Scope::All, 1, result?)?;
                assert!(page.next.is_none());
                let [Item::Verified { view, .. }] = page.items.as_slice() else {
                    return Err("missing verified item".into());
                };
                assert!(view.integrity == Integrity::LaterWritesMayBeLost { verified_bytes });
                let chunk = observe(Query::Inspect { session_id }).await?;
                let Progress::Complete(data) = Assembly::start(V2, session_id, chunk)? else {
                    return Err("unexpected continuation".into());
                };
                assert!(data.view == *view);
                assert_eq!(data.view.session_id, session_id);
            }
            drop(inbox);
            service.await?;
            server.shutdown();
            assert!(server.discovery().ok_or("disabled")?.settled().await);
            assert!(std::fs::read(&journal)? == raw);
        }
        crate::tests::Test::Ok(())
    })
    .await?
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
    let review = writer.inspect_recovery()?.expect("open");
    assert!(review.history.selection.head.is_none() && review.open_run == Some(id(1)));
    let dispatch = review.attempt.expect("unknown outcome");
    assert!(dispatch.dispatch_id == id(4) && dispatch.call.id == "c0");
    writer
        .recover(
            review.pin,
            Decision::CloseInterrupted {
                run_id: id(1),
                acknowledge_after_inspection: Some(id(4)),
                selection: Selection::Preserve,
            },
            u64::MAX,
        )
        .await?;
    assert_eq!(writer.view.grant.guaranteed_commits, 99_998);
    let mut fresh = fixture.reopen(&mut writer).await?;
    assert!(matches!(writer.release().await, Err(Failure::Fenced)));
    assert!(matches!(writer.reconcile(None).await, Err(Failure::Fenced)));
    assert_eq!(fresh.view.grant.guaranteed_commits, 99_998);
    assert_eq!(fresh.view.grant.summary.revision.0, 6);
    assert!(fresh.view.entries == writer.view.entries && fresh.view.entries.starts_with(&entries));
    let tail = &fresh.view.recording.history.entries[4..];
    for (index, e) in tail.iter().enumerate() {
        assert!(e.parent_id == Some(id(4)) && e.timestamp_ms == u64::MAX);
        assert_eq!(e.sequence, 5 + index as u64);
    }
    assert!(matches!(tail[0].data, EntryData::Acknowledge { dispatch_id } if dispatch_id == id(4)));
    assert!(matches!(tail[1].data,
        EntryData::End { run_id, disposition: Disposition::Interrupted } if run_id == id(1)
    ));
    assert!(fresh.inspect_recovery()?.is_none());
    let view = evidence(&fresh);
    assert!(view.selected.is_empty() && view.open_run.is_none() && view.unacknowledged.is_none());
    fresh.release().await?;
    Ok(())
}

#[tokio::test]
async fn selecting_an_interrupted_end_preserves_steering_but_not_provisional_context() -> Test {
    let mut steps = run(1);
    steps.pop(); // Accepted steering followed by a provisional final answer.
    let entries: Vec<_> = steps
        .iter()
        .enumerate()
        .map(|(i, d)| entry(i + 1, d))
        .collect();
    let fixture = Fixture::seed(&entries).await?;
    let mut writer = fixture.open().await?;
    let report = writer.inspect_recovery()?.expect("interrupted");
    assert!(report.attempt.is_none());
    assert!(matches!(
        project(report.history),
        Err(Blocked::Unsettled { .. })
    ));
    let close = |run_id, acknowledge_after_inspection| Decision::CloseInterrupted {
        run_id,
        acknowledge_after_inspection,
        selection: Selection::SelectEnd,
    };
    // A confirmed result cannot be reclassified as an unknown effect.
    for wrong in [
        close(id(2), None),
        close(id(1), Some(id(4))),
        Decision::AcknowledgeAfterInspection { dispatch_id: id(4) },
    ] {
        let pin = writer.inspect_recovery()?.expect("interrupted").pin;
        assert!(matches!(
            writer.recover(pin, wrong, 1).await,
            Err(Failure::InvalidRecovery)
        ));
    }
    let pin = writer.inspect_recovery()?.expect("interrupted").pin;
    writer.recover(pin, close(id(1), None), 2).await?;
    let mut fresh = fixture.reopen(&mut writer).await?;
    assert!(fresh.inspect_recovery()?.is_none());
    assert!(fresh.view.entries == writer.view.entries && fresh.view.entries.starts_with(&entries));
    let history = &fresh.view.recording.history;
    let end = history.entries.last().expect("closed");
    assert!(matches!(
        end.data,
        EntryData::End {
            disposition: Disposition::Interrupted,
            ..
        }
    ));
    assert!(end.parent_id == Some(id(7)) && history.selection.head == Some(end.id));
    let context = project(history).expect("settled");
    assert!(context.assistants.is_empty());
    assert!(matches!(context.messages.as_slice(), [
        ModelMessage::User { text: start }, ModelMessage::User { text: steer }
    ] if start == "x" && steer == "y"));
    fresh.release().await?;
    Ok(())
}

#[tokio::test]
async fn recovery_targets_the_hidden_attempt_not_a_reused_provider_id_on_the_selected_branch()
-> Test {
    let mut entries: Vec<_> = run(1)
        .iter()
        .enumerate()
        .map(|(i, d)| entry(i + 1, d))
        .collect();
    // A second run at the root reuses "c0" for a different request.
    entries.push(
        json!({"type":"entry", "id":id(9), "parent_id":null,
        "sequence":9, "timestamp_ms":0, "data":{"kind":"start","text":"second"}})
        .to_string(),
    );
    entries.push(entry(
        10,
        &json!({"kind":"assistant","text":null,
        "tool_calls":[{"id":"c0","name":"other","arguments":{"n":2}}]}),
    ));
    entries.push(entry(
        11,
        &json!({"kind":"admit","assistant_id":id(10),"max_output_bytes":[4]}),
    ));
    entries.push(entry(
        12,
        &json!({"kind":"dispatch","assistant_id":id(10),"call_index":0}),
    ));
    let fixture = Fixture::seed_at(&entries, Some(id(8))).await?;
    let mut writer = fixture.open().await?;
    let review = writer.inspect_recovery()?.expect("open");
    assert!(review.history.selection.head == Some(id(8)) && review.open_run == Some(id(9)));
    let attempt = review.attempt.expect("unknown");
    assert!(attempt.dispatch_id == id(12) && attempt.call.id == "c0");
    assert!(attempt.call.name == "other" && attempt.call.arguments == json!({"n":2}));
    let close = |run_id, acknowledge_after_inspection| Decision::CloseInterrupted {
        run_id,
        acknowledge_after_inspection,
        selection: Selection::Preserve,
    };
    for wrong in [
        close(id(9), None),
        close(id(9), Some(id(4))),
        close(id(1), Some(id(12))),
        Decision::AcknowledgeAfterInspection { dispatch_id: id(4) },
    ] {
        let pin = writer.inspect_recovery()?.expect("open").pin;
        assert!(matches!(
            writer.recover(pin, wrong, 1).await,
            Err(Failure::InvalidRecovery)
        ));
    }
    let pin = writer.inspect_recovery()?.expect("open").pin;
    writer.recover(pin, close(id(9), Some(id(12))), 2).await?;
    let mut fresh = fixture.reopen(&mut writer).await?;
    assert!(fresh.inspect_recovery()?.is_none());
    assert_eq!(fresh.view.grant.guaranteed_commits, 99_998);
    assert!(fresh.view.entries.starts_with(&entries));
    let history = &fresh.view.recording.history;
    assert!(history.selection.head == Some(id(8)));
    assert_eq!(history.selection.revision, 14);
    assert!(
        history.entries[12..]
            .iter()
            .all(|e| e.parent_id == Some(id(12)))
    );
    fresh.release().await?;
    Ok(())
}

#[tokio::test]
async fn closed_run_with_an_unanswered_dispatch_only_accepts_targeted_acknowledgment() -> Test {
    for disposition in ["failed", "cancelled"] {
        let mut steps = run(1);
        steps.truncate(4);
        steps.push(json!({"kind":"end","run_id":id(1),"disposition":disposition}));
        let entries: Vec<_> = steps
            .iter()
            .enumerate()
            .map(|(i, d)| entry(i + 1, d))
            .collect();
        let fixture = Fixture::seed(&entries).await?;
        let mut writer = fixture.open().await?;
        let review = writer.inspect_recovery()?.expect("unanswered");
        assert!(review.open_run.is_none());
        assert!(review.attempt.expect("dispatch").dispatch_id == id(4));
        let close = Decision::CloseInterrupted {
            run_id: id(1),
            acknowledge_after_inspection: Some(id(4)),
            selection: Selection::SelectEnd,
        };
        assert!(matches!(
            writer.recover(review.pin, close, 1).await,
            Err(Failure::InvalidRecovery)
        ));
        let pin = writer.inspect_recovery()?.expect("unanswered").pin;
        writer
            .recover(
                pin,
                Decision::AcknowledgeAfterInspection { dispatch_id: id(4) },
                2,
            )
            .await?;
        let mut fresh = fixture.reopen(&mut writer).await?;
        assert!(fresh.inspect_recovery()?.is_none());
        assert!(fresh.view.grant.summary.head.is_none());
        assert_eq!(fresh.view.grant.summary.revision.0, 6);
        assert!(fresh.view.entries.starts_with(&entries));
        let last = &fresh.view.recording.history.entries[5];
        assert!(last.parent_id == Some(id(4)));
        assert!(
            matches!(last.data, EntryData::Acknowledge { dispatch_id } if dispatch_id == id(4))
        );
        fresh.release().await?;
    }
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
    let stale = writer.inspect_recovery()?.expect("open").pin;
    let report = writer.inspect_recovery()?.expect("open");
    let attempt = report.attempt.expect("unknown outcome");
    assert!(attempt.dispatch_id == id(66) && attempt.call.id == "c31");
    let ack = || Decision::AcknowledgeAfterInspection {
        dispatch_id: id(66),
    };
    writer.recover(report.pin, ack(), 32).await?;
    assert!(matches!(
        writer.recover(stale, ack(), 33).await,
        Err(Failure::StaleInspection)
    ));
    assert!(writer.view.entries.starts_with(&entries));
    let last = &writer.view.recording.history.entries[66];
    assert!(last.parent_id == Some(id(66)) && last.timestamp_ms == 32);
    entries.push(writer.view.entries[66].clone());
    let mut acknowledged = fixture.reopen(&mut writer).await?;
    let view = evidence(&acknowledged);
    assert!(view.open_run == Some(id(1)) && view.unacknowledged.is_none());
    assert!(view.selected.is_empty());
    assert_eq!(acknowledged.view.grant.guaranteed_commits, 99_997);

    // The acknowledgment is a leaf; the run tip is still the dispatch.
    let report = acknowledged.inspect_recovery()?.expect("still open");
    assert!(report.attempt.is_none());
    assert!(matches!(
        acknowledged.recover(report.pin, ack(), 33).await,
        Err(Failure::InvalidRecovery)
    ));
    let current = acknowledged.inspect_recovery()?.expect("still open").pin;
    acknowledged
        .recover(
            current,
            Decision::CloseInterrupted {
                run_id: id(1),
                acknowledge_after_inspection: None,
                selection: Selection::Preserve,
            },
            34,
        )
        .await?;
    let last = &acknowledged.view.recording.history.entries[67];
    assert!(last.parent_id == Some(id(66)) && last.timestamp_ms == 34);
    entries.push(acknowledged.view.entries[67].clone());
    let mut fresh = fixture.reopen(&mut acknowledged).await?;
    assert!(fresh.view.entries == entries);
    assert_eq!(fresh.view.grant.guaranteed_commits, 99_996);
    assert_eq!(fresh.view.grant.summary.revision.0, 68);
    let view = evidence(&fresh);
    assert!(view.selected.is_empty() && view.open_run.is_none() && view.unacknowledged.is_none());
    assert!(fresh.fork_evidence()?.entries.is_empty());
    let end = fresh.view.recording.history.entries[67].id;
    fresh.commit(Some(end), vec![]).await?;
    assert!(fresh.fork_evidence()?.entries == entries);
    fresh.release().await?;
    Ok(())
}
