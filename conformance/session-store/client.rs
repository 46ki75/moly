//! Process-boundary faults against a synthetic MSSP peer, not a persistence test.
use moly_protocol::{
    SessionId,
    model::ComponentCommand,
    store::{Claim, Code, Command, Durability, HistoryVersion, OperationId, Reply, Revision},
};
use moly_store_client::{Config, Error, StoreClient};
use serde_json::json;
use std::{env, future::Future, path::Path, process::Stdio, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    time::timeout,
};

#[path = "../support/provider_gate.rs"]
mod gate;

type Test<T = ()> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

async fn bounded(test: impl Future<Output = Test>) -> Test {
    timeout(Duration::from_secs(25), test).await?
}

mod interpreter;

pub(super) async fn fixture(script: &str) -> Test<ComponentCommand> {
    let executable = interpreter::executable().await?;
    let script = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../conformance/session-store")
        .join(script)
        .canonicalize()?;
    Ok(ComponentCommand {
        executable,
        args: vec![
            "-I".into(),
            "-S".into(),
            script.to_str().ok_or("non-UTF-8 fixture path")?.into(),
        ],
        env: [
            ("STORE_EXPLICIT".into(), "fixture".into()),
            #[cfg(windows)]
            ("SystemRoot".into(), env::var("SystemRoot")?),
        ]
        .into(),
    })
}

async fn peer() -> Test<ComponentCommand> {
    let mut command = fixture("fault.py").await?;
    command
        .args
        .push("literal $STORE_EXPLICIT %STORE_EXPLICIT% ; &".into());
    Ok(command)
}

fn config(peer: &ComponentCommand, scenario: &str) -> Config {
    let mut command = peer.clone();
    command.args.push(scenario.into());
    Config {
        command,
        namespace: "fixture".into(),
        options: json!({"synthetic": true}),
        durability: Durability::Volatile,
    }
}

fn marked(peer: &ComponentCommand, scenario: &str, path: &Path) -> Test<Config> {
    let mut binding = config(peer, scenario);
    let marker = path.to_str().ok_or("non-UTF-8 marker path")?;
    binding.command.args.push(marker.into());
    Ok(binding)
}

const CREDENTIAL: &str = "synthetic-store-credential";

async fn launch(config: Config) -> Result<StoreClient, Error> {
    StoreClient::launch(config, Some(CREDENTIAL.into())).await
}

async fn launch_v2(config: Config) -> Result<StoreClient, Error> {
    StoreClient::launch_with_history(config, Some(CREDENTIAL.into()), HistoryVersion::V2).await
}

#[tokio::test]
async fn invalid_launch_inputs_are_local_errors() -> Test {
    bounded(async {
        // If launch tries to spawn before validation, the missing executable
        // would give a process error instead of the configuration refusal.
        let mut peer = peer().await?;
        let dir = tempfile::tempdir()?;
        peer.executable = dir
            .path()
            .join("missing.exe")
            .to_string_lossy()
            .into_owned();
        // The native command builder merges case aliases on Windows.
        // Reject this before launch instead of silently choosing a value.
        let mut collision = config(&peer, "unused");
        let env = &mut collision.command.env;
        env.insert("STORE_ROOT".into(), "one".into());
        env.insert("store_root".into(), "two".into());
        let mut builder = std::process::Command::new(&peer.executable);
        builder.env_clear().envs(&*env);
        assert_eq!(
            builder.get_envs().count(),
            env.len() - usize::from(cfg!(windows))
        );
        let expected = if cfg!(windows) {
            Error::InvalidConfig
        } else {
            Error::Unavailable
        };
        assert!(
            matches!(launch(collision).await,Err(error) if error==expected),
            "case alias launch policy"
        );
        let mut relative = config(&peer, "unused");
        relative.command.executable = "relative-store.exe".into();
        let mut bad_env = config(&peer, "unused");
        bad_env.command.env.insert("bad=key".into(), "x".into());
        let mut options = config(&peer, "unused");
        options.options = json!([]);
        let mut namespace = config(&peer, "unused");
        namespace.namespace = "not/valid".into();
        let mut oversized = config(&peer, "unused");
        // The decoded text fits, but each NUL expands to six JSON bytes.
        oversized.options =
            json!({"escaped": "\0".repeat(moly_protocol::store::MAX_FRAME_BYTES / 6)});
        #[cfg(windows)]
        for script in ["missing.cmd", "missing.bat"] {
            let mut shell = config(&peer, "unused");
            shell.command.executable = dir.path().join(script).to_string_lossy().into_owned();
            shell.command.args.clear();
            assert!(matches!(launch(shell).await, Err(Error::InvalidConfig)));
        }
        for invalid in [relative, bad_env, options, namespace, oversized] {
            assert!(matches!(launch(invalid).await, Err(Error::InvalidConfig)));
        }
        Ok(())
    })
    .await
}

#[tokio::test]
async fn require_role_and_both_versions_before_configuration_and_pin_binding() -> Test {
    bounded(async {
        let peer = peer().await?;
        for scenario in [
            "role",
            "protocol_version",
            "history_version",
            "stronger",
            "weaker",
        ] {
            let mut binding = config(&peer, scenario);
            if scenario == "weaker" {
                binding.durability = Durability::ProcessCrash;
            }
            assert!(
                matches!(launch(binding).await, Err(Error::Incompatible)),
                "{scenario}"
            );
        }
        assert!(matches!(
            launch_v2(config(&peer, "v2_wrong_echo")).await,
            Err(Error::Incompatible)
        ));
        assert!(matches!(
            launch(config(&peer, "namespace")).await,
            Err(Error::Protocol)
        ));
        assert!(matches!(
            launch(config(&peer, "denied")).await,
            Err(Error::Rejected(Code::Denied))
        ));
        Ok(())
    })
    .await
}

fn create() -> Command {
    let session_id = SessionId::new();
    Command::Create {
        session_id,
        operation_id: OperationId(SessionId::new().0),
        header: json!({
            "type": "session", "format_version": 1, "session_id": session_id,
            "created_at_ms": 0, "scope": "full_tree",
        })
        .to_string(),
    }
}

fn commit() -> Command {
    commit_with(SessionId::new(), Claim(SessionId::new().0), vec![])
}

fn commit_with(session_id: SessionId, claim: Claim, entries: Vec<String>) -> Command {
    Command::Commit {
        session_id,
        claim,
        operation_id: OperationId(SessionId::new().0),
        base_revision: Revision(0),
        revision: Revision(1),
        head: None,
        entries,
    }
}

fn list(limit: u32) -> Command {
    Command::List { after: None, limit }
}

async fn fenced(client: &mut StoreClient) {
    assert!(matches!(client.request(list(1)).await, Err(Error::Closed)));
}

#[tokio::test]
async fn pinned_history_rejects_wrong_commits_locally_and_wrong_pages_permanently() -> Test {
    bounded(async {
        let peer = peer().await?;
        let dir = tempfile::tempdir()?;
        for (scenario, kind, wrong_kind) in [
            ("history_v1", "user", "start"),
            ("history_v2", "start", "user"),
        ] {
            let marker = dir.path().join(scenario);
            let binding = marked(&peer, scenario, &marker)?;
            let mut client = if scenario == "history_v1" {
                launch(binding).await?
            } else {
                launch_v2(binding).await?
            };
            let session_id = SessionId::new();
            let acquired = client.request(Command::Acquire { session_id }).await?;
            let Reply::Acquired { claim, .. } = acquired else {
                return Err("missing claim".into());
            };
            let id = SessionId::new();
            let entry = |kind: &str| {
                json!({"type":"entry","id":id,"parent_id":null,"sequence":1,
                    "timestamp_ms":0,"data":{"kind":kind,"text":"fixture"}})
                .to_string()
            };
            let append = |kind| commit_with(session_id, claim, vec![entry(kind)]);
            assert!(matches!(
                client.request(append(wrong_kind)).await,
                Err(Error::InvalidRequest)
            ));
            assert!(!client.is_closed());
            client.request(append(kind)).await?;
            let read = Command::Read {
                session_id,
                revision: Revision(1),
                offset: 0,
                limit: 1,
            };
            let page = client.request(read.clone()).await?;
            assert!(matches!(page, Reply::Page { entries, .. } if entries == [entry(kind)]));
            assert!(matches!(client.request(read).await, Err(Error::Protocol)));
            assert!(marker.is_file());
            assert!(client.is_closed());
            fenced(&mut client).await;
        }
        Ok(())
    })
    .await
}

#[tokio::test]
async fn unsolicited_refusal_cannot_be_applied_to_a_later_commit() -> Test {
    bounded(async {
        match launch(config(&peer().await?, "unsolicited")).await {
            Err(Error::Protocol) => (),
            Ok(mut client) => {
                // If the read split the frames, reject unsolicited data before
                // dispatch or fence the write as uncertain, never as refused.
                assert!(matches!(
                    client.request(commit()).await,
                    Err(Error::Protocol
                        | Error::Uncertain
                        | Error::Unconfirmed(Code::InvalidParams))
                ));
                fenced(&mut client).await;
            }
            _ => return Err("unexpected setup outcome".into()),
        }
        Ok(())
    })
    .await
}

#[tokio::test]
async fn process_crash_binding_requires_a_matching_durable_revision() -> Test {
    // This synthetic child acknowledges a policy; it does not store data.
    bounded(async {
        let peer = peer().await?;
        let dir = tempfile::tempdir()?;
        let marker = dir.path().join("replayed");
        for write in [create(), commit()] {
            let mut binding = marked(&peer, "persistent_receipt", &marker)?;
            binding.durability = Durability::ProcessCrash;
            let mut client = launch(binding).await?;
            let receipt = client.request(write.clone()).await?;
            assert!(matches!(receipt,Reply::Receipt {
                revision,durable_through:Some(through),..
            } if revision==through));
            assert!(matches!(client.request(write).await, Err(Error::Uncertain)));
            std::fs::remove_file(&marker)?;
            fenced(&mut client).await;
        }
        Ok(())
    })
    .await
}

#[tokio::test]
async fn damaged_or_lost_write_receipts_are_uncertain_and_fence_the_channel() -> Test {
    bounded(async {
        let peer = peer().await?;
        let dir = tempfile::tempdir()?;
        for scenario in [
            "malformed",
            "wrong_id",
            "wrong_operation",
            "wrong_error",
            "durability",
            "oversized",
            "eof",
            "uncertain",
        ] {
            for write in [create(), commit()] {
                // An early fixture exit would otherwise look like the expected lost receipt.
                let dispatched = dir.path().join(scenario);
                let mut client = launch(marked(&peer, scenario, &dispatched)?).await?;
                let Err(error) = client.request(write).await else {
                    return Err("write unexpectedly succeeded".into());
                };
                assert!(matches!(error, Error::Uncertain), "{scenario}");
                assert!(!format!("{error} {error:?}").contains("mssp-private-diagnostic"));
                std::fs::remove_file(dispatched)?;
                fenced(&mut client).await;
            }
        }
        Ok(())
    })
    .await
}

#[tokio::test]
async fn local_refusals_preserve_the_channel_but_stale_ownership_and_bad_reads_do_not() -> Test {
    bounded(async {
        let peer = peer().await?;
        let mut client = launch(config(&peer, "revision_conflict")).await?;
        for invalid in [
            Command::Initialize {
                protocol_version: 1,
                history_version: 1,
            },
            Command::Configure {
                namespace: "other".into(),
                options: json!({}),
                credential: None,
            },
            list(0),
        ] {
            assert!(matches!(
                client.request(invalid).await,
                Err(Error::InvalidRequest)
            ));
        }
        assert!(matches!(
            client.request(commit()).await,
            Err(Error::Unconfirmed(Code::RevisionConflict))
        ));
        fenced(&mut client).await;
        let mut client = launch(config(&peer, "stale_owner")).await?;
        assert!(matches!(
            client.request(commit()).await,
            Err(Error::Unconfirmed(Code::StaleOwner))
        ));
        fenced(&mut client).await;
        let mut client = launch(config(&peer, "release")).await?;
        assert!(matches!(
            client
                .request(Command::Release {
                    session_id: SessionId::new(),
                    claim: Claim(SessionId::new().0)
                })
                .await,
            Err(Error::Unconfirmed(Code::InvalidParams))
        ));
        fenced(&mut client).await;
        let mut client = launch(config(&peer, "bad_read")).await?;
        assert!(matches!(
            client.request(list(1)).await,
            Err(Error::Protocol)
        ));
        fenced(&mut client).await;
        Ok(())
    })
    .await
}

#[tokio::test]
async fn retirement_is_observable_without_risking_another_dispatch() -> Test {
    bounded(async {
        let mut client = launch(config(&peer().await?, "retirement")).await?;
        let session_id = SessionId::new();
        client.request(Command::Acquire { session_id }).await?;
        let other = Command::Inspect {
            session_id: SessionId::new(),
        };
        assert!(matches!(
            client.request(other.clone()).await,
            Err(Error::Rejected(Code::NotFound))
        ));
        assert!(!client.is_closed());
        assert!(matches!(
            client.request(other).await,
            Err(Error::Rejected(Code::Denied))
        ));
        assert!(client.is_closed());
        fenced(&mut client).await;
        Ok(())
    })
    .await
}

async fn ready(listener: &TcpListener) -> Test<BufReader<TcpStream>> {
    let (mut socket, _) = listener.accept().await?;
    socket.write_all(b"?").await?;
    assert!(socket.read_u8().await? == b'!');
    Ok(BufReader::new(socket))
}

async fn cancel<T>(
    operation: impl Future<Output = T>,
    listener: &TcpListener,
) -> Test<BufReader<TcpStream>> {
    let mut operation = Box::pin(operation);
    let child = tokio::select! {
        _ = &mut operation => return Err("operation completed before cancellation gate".into()),
        child = ready(listener) => child?,
    };
    drop(operation);
    Ok(child)
}

#[tokio::test]
async fn cancel_launch_or_dispatched_commit_retires_the_child() -> Test {
    bounded(async {
        let peer = peer().await?;
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let port = listener.local_addr()?.port().to_string();
        let mut handshake = config(&peer, "initialize_gate");
        handshake.command.args.push(port.clone());
        let mut child = cancel(launch(handshake), &listener).await?;
        gate::child_stopped(&mut child).await?;

        let mut write = config(&peer, "commit_gate");
        write.command.args.push(port);
        let mut client = launch(write).await?;
        let mut child = cancel(client.request(commit()), &listener).await?;
        gate::child_stopped(&mut child).await?;
        fenced(&mut client).await;
        assert_eq!(client.close().await, Err(Error::Closed));
        Ok(())
    })
    .await
}

#[tokio::test]
async fn cancellation_after_a_prefix_fences_the_entire_channel() -> Test {
    bounded(async {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let mut binding = config(&peer().await?, "prefix_gate");
        binding
            .command
            .args
            .push(listener.local_addr()?.port().to_string());
        let mut client = launch(binding).await?;
        let mut write = commit();
        let Command::Commit { entries, .. } = &mut write else {
            return Err("expected commit".into());
        };
        entries.push(
            json!({"type":"entry","id":SessionId::new(),"parent_id":null,
            "sequence":1,"timestamp_ms":0,"data":{"kind":"user","text":"x".repeat(900_000)}})
            .to_string(),
        );
        // The child consumes only a prefix. Don't assume any OS pipe capacity.
        let mut child = cancel(client.request(write), &listener).await?;
        fenced(&mut client).await;
        gate::child_stopped(&mut child).await?;
        Ok(())
    })
    .await
}

#[tokio::test]
async fn closing_only_child_stdin_is_detected_on_send_not_by_the_idle_monitor() -> Test {
    bounded(async {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let mut binding = config(&peer().await?, "closed_input");
        binding
            .command
            .args
            .push(listener.local_addr()?.port().to_string());
        let mut client = launch(binding).await?;
        let mut child = ready(&listener).await?;
        tokio::select! {
            biased;
            _=client.wait_for_loss()=>return Err("unexpected child or stdout failure".into()),
            _=std::future::ready(())=>(),
        }
        assert!(matches!(
            client.request(list(1)).await,
            Err(Error::Unavailable)
        ));
        fenced(&mut client).await;
        gate::child_stopped(&mut child).await?;
        Ok(())
    })
    .await
}

#[test]
fn idle_loss_is_observable_and_dropping_the_monitor_preserves_a_live_channel() -> Test {
    // Exercise the documented per-channel blocking-pool allowance, including
    // Windows where a pending stdout read can outlive the monitor future.
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(2)
        .build()?
        .block_on(bounded(async {
            let peer = peer().await?;
            let listener = TcpListener::bind("127.0.0.1:0").await?;
            let mut binding = config(&peer, "idle_exit");
            binding
                .command
                .args
                .push(listener.local_addr()?.port().to_string());
            let mut client = launch(binding).await?;
            let mut child = ready(&listener).await?;
            assert_eq!(client.wait_for_loss().await, Error::Unavailable);
            gate::child_stopped(&mut child).await?;
            fenced(&mut client).await;
            let mut client = launch(config(&peer, "stale_owner")).await?;
            tokio::select! {
                biased;
                _ = client.wait_for_loss()=>return Err("monitor ended prematurely".into()),
                _ = std::future::ready(())=>(),
            }
            assert!(matches!(
                client.request(commit()).await,
                Err(Error::Unconfirmed(Code::StaleOwner))
            ));
            Ok(())
        }))
}

#[tokio::test]
async fn expiry_after_dispatch_is_uncertain_and_fences_the_process() -> Test {
    bounded(async {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let mut binding = config(&peer().await?, "commit_gate");
        binding
            .command
            .args
            .push(listener.local_addr()?.port().to_string());
        let mut client = launch(binding).await?;
        let mut pending = Box::pin(client.request(commit()));
        let mut child = tokio::select! {
            _=&mut pending=>return Err("ended before dispatch gate".into()),
            child=ready(&listener)=>child?,
        };
        // Don't pause the clock until a real subprocess has read the request.
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(11)).await;
        assert!(matches!(pending.await, Err(Error::Uncertain)));
        tokio::time::resume();
        fenced(&mut client).await;
        gate::child_stopped(&mut child).await?;
        Ok(())
    })
    .await
}

#[tokio::test]
async fn isolated_store_launch_and_shutdown() -> Test {
    bounded(async {
        // Re-enter just this test to install a host-only sentinel without mutating
        // the shared runner environment. The peer sees the gate port only via argv.
        const SENTINEL: &str = "MOLY_STORE_TEST_HOST_ONLY";
        if let Ok(port) = env::var(SENTINEL) {
            let peer = peer().await?;
            for close in [false, true] {
                let mut binding = config(&peer, "hold");
                binding.command.args.push(port.clone());
                let client = launch(binding).await?;
                if close {
                    client.close().await?;
                } else {
                    drop(client);
                }
            }
            return Ok(());
        }
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let capture = tempfile::NamedTempFile::new()?;
        let mut host = interpreter::isolated(env::current_exe()?)?
            .stderr(Stdio::from(capture.reopen()?))
            .env(SENTINEL, listener.local_addr()?.port().to_string())
            .arg("isolated_store_launch_and_shutdown")
            .stdout(Stdio::null())
            .spawn()?;
        for _ in 0..2 {
            let mut child = tokio::select! {
                _ = host.wait() => return Err("isolated host exited before gate".into()),
                child = ready(&listener) => child?,
            };
            child.get_mut().write_all(b"+").await?;
            gate::child_stopped(&mut child).await?;
        }
        assert!(host.wait().await?.success(), "isolated host failed");
        let diagnostics = std::fs::read(capture.path())?;
        assert!(
            !diagnostics
                .windows(b"mssp-private-diagnostic".len())
                .any(|w| w == b"mssp-private-diagnostic"),
            "child diagnostic reached host stderr"
        );
        Ok(())
    })
    .await
}
