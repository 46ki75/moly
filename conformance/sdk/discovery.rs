//! Native public SDK → standalone Agent Server → scripted or Linux JSONL Store.
use super::{Client, Error, ServerProcess, TestError, json};
use moly_client::protocol::{
    SessionId,
    model::ComponentCommand,
    saved::handshake::Binding,
    store::{
        HistoryVersion::V2,
        discovery::{Integrity, Scope},
    },
};
use std::{path::Path, time::Duration};

#[path = "../session-store/interpreter.rs"]
mod interpreter;
#[cfg(target_os = "linux")]
#[path = "jsonl.rs"]
mod jsonl;

fn private_endpoint() -> Result<(tempfile::TempDir, String), TestError> {
    #[cfg(unix)]
    use std::os::unix::fs::PermissionsExt;
    #[cfg(unix)]
    let directory = tempfile::Builder::new()
        .permissions(std::fs::Permissions::from_mode(0o700))
        .tempdir_in("/tmp")?;
    #[cfg(windows)]
    let directory = tempfile::tempdir()?;
    #[cfg(unix)]
    let endpoint = directory
        .path()
        .join("s")
        .into_os_string()
        .into_string()
        .map_err(|_| "endpoint")?;
    #[cfg(windows)]
    let endpoint = format!("moly-sdk-{}", SessionId::new());
    Ok((directory, endpoint))
}

#[tokio::test]
async fn invalid_stdin_never_announces_readiness_or_echoes_the_binding() -> Result<(), TestError> {
    use std::process::Stdio;
    use tokio::io::AsyncWriteExt;

    let (_directory, endpoint) = private_endpoint()?;
    let binary = crate::server_process::binary()?;
    let mut padded = serde_json::to_vec(&json!({
        "command":{"executable":binary,"args":[],"env":{}},
        "namespace":"private_marker", "options":{}
    }))?;
    padded.resize(moly_client::protocol::MAX_FRAME_BYTES + 1, b' ');
    for input in [Vec::new(), br#"{"private_marker":true}"#.to_vec(), padded] {
        let mut command = tokio::process::Command::new(&binary);
        command
            .env_clear()
            .args(["--endpoint", &endpoint, "--saved-discovery-stdin"])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        #[cfg(windows)]
        command.env("SystemRoot", std::env::var("SystemRoot")?);
        let mut child = command.spawn()?;
        let result = tokio::time::timeout(Duration::from_secs(10), async move {
            let mut stdin = child.stdin.take().ok_or("startup pipe")?;
            stdin.write_all(&input).await?;
            drop(stdin);
            Ok::<_, TestError>(child.wait_with_output().await?)
        })
        .await??;
        assert!(!result.status.success() && result.stdout.is_empty());
        let diagnostic = String::from_utf8(result.stderr)?;
        assert!(diagnostic.contains("Invalid saved discovery binding"));
        assert!(!diagnostic.contains("private_marker"));
    }
    Ok(())
}

async fn exercise(scenario: &str) -> Result<(), TestError> {
    let (directory, endpoint) = private_endpoint()?;
    // Observe launches independently of successful Store negotiation.
    let launches = directory.path().join("launches");
    let script = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../conformance/session-store/discovery_peer.py")
        .canonicalize()?;
    let command = ComponentCommand {
        executable: interpreter::executable().await?,
        args: vec![
            "-I".into(), "-S".into(), "-c".into(),
            "import sys, runpy; p=sys.argv.pop(1); open(p,'ab').write(b'!'); sys.argv.pop(0); runpy.run_path(sys.argv[0], run_name='__main__')".into(),
            launches.to_str().ok_or("marker")?.into(),
            script.to_str().ok_or("script")?.into(),
            scenario.into(), "2".into(),
        ],
        env: [
            ("STORE_EXPLICIT".into(), "fixture".into()),
            #[cfg(windows)]
            ("SystemRoot".into(), std::env::var("SystemRoot")?),
        ].into(),
    };
    let binding = || Binding {
        command: command.clone(),
        namespace: "fixture".into(),
        options: json!({"synthetic":true}),
    };
    let mut server = ServerProcess::spawn_with_input(
        &endpoint,
        &["--tools", "none", "--saved-discovery-stdin"],
        Some(&serde_json::to_vec_pretty(&binding())?),
    )
    .await?;
    let (client, _events) = Client::connect(&endpoint).await?;
    let (other, _events2) = Client::connect(&endpoint).await?;
    let session = SessionId::new();
    let scope = || Scope::Workspace {
        workspace: "A".into(),
    };
    for field in ["namespace", "options", "args", "env", "executable"] {
        let mut bad = binding();
        match field {
            "namespace" => bad.namespace.push('x'),
            "options" => bad.options["extra"] = json!(null),
            "args" => bad.command.args.swap(0, 1),
            "env" => {
                bad.command.env.insert("OTHER".into(), String::new());
            }
            _ => bad.command.executable.push_str(".absent.exe"),
        }
        assert!(
            matches!(other.list_saved(V2, bad, scope(), 1).await,
            Err(Error::Remote(e)) if e.code == "discovery_denied"),
            "{field}"
        );
    }
    assert!(!launches.try_exists()?);
    assert_eq!(client.config().await?.revision, 0);
    match scenario {
        "catalog" => {
            let mut page = client.list_saved(V2, binding(), scope(), 1).await?;
            for index in 0..3 {
                assert!(page.items.is_empty());
                assert_eq!(page.unverified_scope, index == 0);
                assert_eq!(std::fs::read(&launches)?.len(), index + 1);
                if index != 2 {
                    page = page.next.ok_or("missing continuation")?.fetch().await?;
                }
            }
            assert!(page.next.is_none());
        }
        "long" => {
            let mut denied = binding();
            denied.options = json!({"synthetic":false});
            assert!(matches!(client.inspect_saved(V2, denied, session).await,
                Err(Error::Remote(e)) if e.code == "discovery_denied"));
            let inspection = other.inspect_saved(V2, binding(), session).await?;
            assert_eq!(inspection.view.session_id, session);
            assert!(matches!(
                inspection.view.integrity,
                Integrity::LaterWritesMayBeLost {
                    verified_bytes: 909
                }
            ));
            assert_eq!(
                inspection
                    .snapshot
                    .bytes()
                    .take_while(|b| *b == b'\t')
                    .count(),
                800_000
            );
            assert_eq!(std::fs::read(&launches)?, b"!");
        }
        _ => {
            let expected = match scenario {
                "writer" => "discovery_incompatible",
                "missing" => "discovery_not_found",
                "expired" | "empty_expired" => "discovery_view_lost",
                "orphan" => "discovery_protocol",
                _ => return Err("unexpected scenario".into()),
            };
            let Err(Error::Remote(e)) = client.inspect_saved(V2, binding(), session).await else {
                return Err("expected correlated refusal".into());
            };
            assert_eq!(e.code, expected, "{scenario}");
            assert_eq!(std::fs::read(&launches)?, b"!");
        }
    }
    assert!(other.config().await?.config.is_none());
    assert_eq!(client.config().await?.revision, 0);
    assert!(server.is_running()?);
    server.stop().await?;
    Ok(())
}

#[tokio::test]
async fn pinned_catalog_pages_use_one_process_per_page() -> Result<(), TestError> {
    tokio::time::timeout(Duration::from_secs(30), exercise("catalog")).await?
}

#[tokio::test]
async fn pinned_inspection_reads_only_one_warned_snapshot() -> Result<(), TestError> {
    tokio::time::timeout(Duration::from_secs(30), exercise("long")).await?
}

#[tokio::test]
async fn store_failures_are_not_empty_results_or_retries() -> Result<(), TestError> {
    for scenario in ["writer", "missing", "orphan", "expired", "empty_expired"] {
        tokio::time::timeout(Duration::from_secs(30), exercise(scenario)).await??;
    }
    Ok(())
}
