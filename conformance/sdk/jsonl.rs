//! Public SDK → private socket → standalone Server → bundled read-only Store.
//! A separate fixture owns the writer and checks the returned snapshot bytes.
use super::{
    Binding, Client, ComponentCommand, Error, Integrity, Path, Scope, ServerProcess, SessionId,
    TestError, interpreter, json, private_endpoint,
};
use moly_client::protocol::{
    history::EntryId,
    store::{
        Availability::{Available, InUse},
        Code, HistoryVersion, Revision,
        discovery::{Item, View},
    },
};
use std::{fs::File, process::Stdio, time::Duration};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

#[path = "../session-store/jsonl_fixture.rs"]
mod jsonl_fixture;

fn refused<T>(response: Result<T, Error>, expected: &str) {
    let Err(Error::Remote(e)) = response else {
        panic!("expected correlated {expected}");
    };
    assert!(e.code == expected, "expected {expected}");
}

async fn check_scoped(
    client: &Client,
    history: HistoryVersion,
    binding: Binding,
    session_id: SessionId,
) -> Result<(), TestError> {
    // A nonmatch and a damaged candidate both advance the private cursor.
    // Only the second causes a scope gap. Neither ID may reach the Client.
    let scope = Scope::Workspace {
        workspace: "/synthetic/workspace".into(),
    };
    let mut page = client.list_saved(history, binding, scope, 1).await?;
    for gap in [false, true] {
        assert!(page.items.is_empty());
        assert_eq!(page.unverified_scope, gap);
        page = page
            .next
            .ok_or("missing scoped continuation")?
            .fetch()
            .await?;
    }
    let live = View {
        session_id,
        revision: Revision(1),
        head: None,
        count: 1,
        integrity: Integrity::Intact,
    };
    assert!(!page.unverified_scope && page.next.is_none());
    assert!(
        page.items
            == [Item::Verified {
                view: live,
                availability: InUse
            }]
    );
    Ok(())
}

fn id(n: u8) -> SessionId {
    SessionId(
        format!("00000000-0000-0000-0000-{n:012}")
            .parse()
            .expect("fixture ID"),
    )
}

async fn check_all(
    client: &Client,
    history: HistoryVersion,
    binding: Binding,
    view: View,
) -> Result<(), TestError> {
    let all = client.list_saved(history, binding, Scope::All, 3).await?;
    assert!(!all.unverified_scope && all.next.is_none());
    assert!(
        all.items
            == [
                Item::Verified {
                    view: View {
                        session_id: id(1),
                        revision: Revision(0),
                        count: 0,
                        head: None,
                        integrity: Integrity::Intact,
                    },
                    availability: Available,
                },
                Item::Problem {
                    session_id: id(2),
                    code: Code::Corrupt
                },
                Item::Verified {
                    view,
                    availability: Available
                },
            ]
    );
    Ok(())
}

async fn exercise(history: HistoryVersion) -> Result<(), TestError> {
    let (_socket, endpoint) = private_endpoint()?;
    let root = jsonl_fixture::root();
    let path = root.path().canonicalize()?;
    let store = jsonl_fixture::executable();
    let binding = || Binding {
        command: ComponentCommand {
            executable: store.clone(),
            args: vec!["--jsonl-discovery".into()],
            env: Default::default(),
        },
        namespace: "fixture".into(),
        options: json!({"root":path}),
    };
    let mut server = ServerProcess::spawn_with_input(
        &endpoint,
        &["--tools", "none", "--saved-discovery-stdin"],
        Some(&serde_json::to_vec(&binding())?),
    )
    .await?;
    let (client, _events) = Client::connect(&endpoint).await?;
    refused(
        client.list_saved(history, binding(), Scope::All, 1).await,
        "discovery_not_found",
    );
    assert!(path.read_dir()?.next().is_none());

    let script = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../conformance/session-store/sdk_writer.py")
        .canonicalize()?;
    let mut fixture = interpreter::isolated(interpreter::executable().await?)?
        .args(["-I", "-S"])
        .arg(script)
        .arg(&store)
        .arg(history.number().to_string())
        .current_dir(&path)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()?;
    let mut input = fixture.stdin.take().ok_or("writer input")?;
    let mut output = fixture.stdout.take().ok_or("writer output")?;
    assert_eq!(output.read_u8().await?, b'L');

    let session_id = SessionId("aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa".parse()?);
    check_scoped(&client, history, binding(), session_id).await?;

    // Advance the same journal, release the claim and leave an incomplete
    // final write. Inspection must not use the earlier listing as a pin.
    input.write_all(b"!").await?;
    let verified_bytes = output.read_u64().await?;
    let (revision, count, head, other) = match history {
        HistoryVersion::V1 => (31, 13, 20, HistoryVersion::V2),
        HistoryVersion::V2 => (40, 26, 26, HistoryVersion::V1),
    };
    let view = View {
        session_id,
        revision: Revision(revision),
        head: Some(EntryId(
            format!("00000000-0000-4000-8000-{head:012}").parse()?,
        )),
        count,
        integrity: Integrity::LaterWritesMayBeLost { verified_bytes },
    };
    let inspection = client.inspect_saved(history, binding(), session_id).await?;
    assert!(inspection.view == view && inspection.availability == Available);

    check_all(&client, history, binding(), view).await?;
    refused(
        client.inspect_saved(history, binding(), id(2)).await,
        "discovery_corrupt",
    );
    refused(
        client.inspect_saved(history, binding(), id(3)).await,
        "discovery_not_found",
    );
    refused(
        client.inspect_saved(other, binding(), session_id).await,
        "discovery_incompatible",
    );

    let gate = File::open(path.join("fixture"))?;
    gate.try_lock()?;
    refused(
        client.list_saved(history, binding(), Scope::All, 1).await,
        "discovery_unavailable",
    );
    drop(gate);
    assert!(client.config().await?.config.is_none());
    server.stop().await?;
    input.write_all(inspection.snapshot.as_bytes()).await?;
    drop(input);
    assert!(
        fixture.wait().await?.success(),
        "snapshot or Store fingerprint changed"
    );
    Ok(())
}

#[tokio::test]
async fn branched_history_survives_read_only_discovery() -> Result<(), TestError> {
    tokio::time::timeout(Duration::from_secs(45), exercise(HistoryVersion::V1)).await?
}

#[tokio::test]
async fn run_evidence_survives_read_only_discovery() -> Result<(), TestError> {
    tokio::time::timeout(Duration::from_secs(45), exercise(HistoryVersion::V2)).await?
}
