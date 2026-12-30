//! Real CLI, Server and Provider with a fixture-owned Server lifetime.
use super::*;
use std::{fs, os::unix::fs::PermissionsExt, path::Path};

const SELECTED: &str = "draft.txt";

fn editor(directory: &Path, endpoint: &str) -> Result<Cli, TestError> {
    let binary = directory.join("moly");
    fs::copy(env!("CARGO_BIN_EXE_moly"), &binary)?;
    // Verify the exact spawn arguments, then route the fresh socket to our
    // independently supervised Server. Never leave an unmanaged process in CI.
    let shim = directory.join("moly-server");
    fs::write(
        &shim,
        r#"#!/bin/sh
set -eu
test "$#" = 4 && test "$1" = --endpoint && test "$3" = --tools && test "$4" = none || exit 1
/bin/ln -s "$TEST_SOCKET" "$2"
echo '{"ready":true}'
"#,
    )?;
    fs::set_permissions(&shim, fs::Permissions::from_mode(0o700))?;
    Cli::launch(
        Command::new(binary)
            .args(["--edit", SELECTED])
            .env_clear()
            .env("TMPDIR", directory)
            .env("TEST_SOCKET", endpoint)
            .env("RUST_LOG", "off")
            .current_dir(directory)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true),
    )
}

async fn interrupt(child: &Child) -> Result<(), TestError> {
    let pid = child.id().ok_or("missing CLI process")?.to_string();
    assert!(
        Command::new("/bin/kill")
            .args(["-INT", &pid])
            .status()
            .await?
            .success()
    );
    Ok(())
}

#[tokio::test]
async fn interrupt_before_readiness_does_not_abandon_an_unreported_server() -> Result<(), TestError>
{
    for input in ["run\n", "/auth\n"] {
        tokio::time::timeout(Duration::from_secs(8), async {
            let root = tempfile::tempdir()?;
            let directory = root.path();
            fs::write(directory.join(SELECTED), "original")?;
            let binary = directory.join("moly");
            fs::copy(env!("CARGO_BIN_EXE_moly"), &binary)?;
            let listener = tokio::net::UnixListener::bind(directory.join("gate"))?;
            let shim = directory.join("moly-server");
            // Keep a separate socket open until killed. Dropping the test end
            // also releases the fixture on failure.
            fs::write(
                &shim,
                r#"#!/usr/bin/env python3
import socket, sys
endpoint = socket.socket(socket.AF_UNIX)
endpoint.bind(sys.argv[2])
with socket.socket(socket.AF_UNIX) as gate:
    gate.connect("gate")
    gate.settimeout(15)
    gate.recv(1)
"#,
            )?;
            fs::set_permissions(&shim, fs::Permissions::from_mode(0o700))?;
            let mut child = Command::new(binary)
                .args(["--edit", SELECTED])
                .env_clear()
                .env("TMPDIR", directory)
                .current_dir(directory)
                .stdin(Stdio::piped())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .kill_on_drop(true)
                .spawn()?;
            child
                .stdin
                .take()
                .ok_or("missing stdin")?
                .write_all(input.as_bytes())
                .await?;
            let (mut gate, _) = listener.accept().await?;
            interrupt(&child).await?;
            assert_eq!(child.wait().await?.code(), Some(1));
            assert_eq!(gate.read(&mut [0u8; 1]).await?, 0);
            for entry in fs::read_dir(directory)? {
                assert!(!entry?.file_type()?.is_dir(), "abandoned IPC directory");
            }
            assert_eq!(fs::read(directory.join(SELECTED))?, b"original");
            Ok::<_, TestError>(())
        })
        .await??;
    }
    Ok(())
}

#[tokio::test]
async fn ctrl_c_before_start_ack_cancels_the_acknowledged_run() -> Result<(), TestError> {
    interrupt_rpc(Gate::Start).await
}

#[tokio::test]
async fn interrupted_edit_preflight_never_sends_after_cancellation() -> Result<(), TestError> {
    interrupt_rpc(Gate::FollowUp).await
}

#[tokio::test]
async fn rejected_edit_preflight_keeps_the_original_run_cancelable() -> Result<(), TestError> {
    interrupt_rpc(Gate::Rejected).await
}

#[tokio::test]
async fn malformed_edit_preflight_closes_the_grant() -> Result<(), TestError> {
    interrupt_rpc(Gate::Malformed).await
}

enum Gate {
    Start,
    FollowUp,
    Rejected,
    Malformed,
}

async fn interrupt_rpc(gate: Gate) -> Result<(), TestError> {
    let during_followup = !matches!(gate, Gate::Start);
    use moly_client::protocol::{ExecutorId, RunId, ServerId};
    let exercise = async {
        let root = tempfile::tempdir()?;
        let directory = root.path();
        fs::write(directory.join(SELECTED), "original")?;
        let endpoint = directory.join("s").to_string_lossy().into_owned();
        let server = tokio::net::UnixListener::bind(&endpoint)?;
        let mut cli = editor(directory, &endpoint)?;
        cli.send("first\n").await?;
        let (peer, _) = server.accept().await?;
        let mut peer = BufReader::new(peer);
        let session = SessionId::new();
        let run = RunId::new();
        let provider = provider_process::provider(json!({}))?;
        let config = json!({"revision":1,"config":{"provider":provider,"workspace":directory}});
        let mut pending = None;
        for (method, result) in [
            (
                "initialize",
                json!({"role":"server","server_id":ServerId::new(),"protocol_version":3}),
            ),
            ("config.get", config.clone()),
            ("session.create", json!({"session_id":session})),
            ("subscribe", json!({"live_head":0})),
            (
                "tools.register_guarded",
                json!({"executor_id":ExecutorId::new(),"guarded":true}),
            ),
            ("run.start", json!({"run_id":run})),
            ("run.cancel", Value::Null),
        ] {
            let mut line = String::new();
            peer.read_line(&mut line).await?;
            let frame: Value = serde_json::from_str(&line)?;
            assert_eq!(frame["method"], method);
            if method == "run.start" && !during_followup {
                // Hold back the run ID until after signal delivery.
                interrupt(&cli.child).await?;
            } else if method == "run.cancel" {
                assert_eq!(frame["params"], json!({"run_id":run,"session_id":session}));
            }
            let response = json!({"version":1,"type":"response","id":frame["id"],"result": result});
            peer.get_mut()
                .write_all(format!("{response}\n").as_bytes())
                .await?;
            if method == "run.start" && during_followup {
                cli.send("/followup unsent\n").await?;
                line.clear();
                peer.read_line(&mut line).await?;
                let check: Value = serde_json::from_str(&line)?;
                assert_eq!(check["method"], "config.get");
                let id = check["id"].clone();
                match gate {
                    Gate::FollowUp => pending = Some(id),
                    Gate::Rejected => {
                        let error = json!({"type":"error","version":1,"id":id,
                            "error":{"code":"denied","message":"private"}});
                        peer.get_mut()
                            .write_all(format!("{error}\n").as_bytes())
                            .await?;
                        // Wait for the rejection diagnostic, not the idle prompt.
                        for _ in 0..3 {
                            cli.diagnostic().await?;
                        }
                        let rejected = cli.diagnostic().await?;
                        assert!(rejected.contains("denied") && !rejected.contains("private"));
                    }
                    Gate::Malformed => {
                        let bad = json!({"type":"response","version":1,"id":id,"result":null});
                        cli.send("/quit\n").await?;
                        peer.get_mut()
                            .write_all(format!("{bad}\n").as_bytes())
                            .await?;
                        assert_eq!(cli.child.wait().await?.code(), Some(1));
                        assert_eq!(fs::read(directory.join(SELECTED))?, b"original");
                        return Ok(());
                    }
                    Gate::Start => unreachable!(),
                }
                interrupt(&cli.child).await?;
            }
        }
        if let Some(id) = pending {
            // The canceled run has ended before the file check could finish.
            let late = json!({"version":1,"type":"response","id":id,"result":config});
            peer.get_mut()
                .write_all(format!("{late}\n").as_bytes())
                .await?;
        }
        let terminal = json!({"version":1,"type":"event","event":"session.event",
            "params":{"session_id":session,"seq":1,"kind":"run_cancelled","run_id":run}});
        peer.get_mut()
            .write_all(format!("{terminal}\n").as_bytes())
            .await?;
        cli.prompt().await?;
        let mut extra = String::new();
        tokio::select! {
            result=cli.prompt()=>assert_eq!(result?,"moly> "),
            result=peer.read_line(&mut extra)=>{
                result?;
                let frame:Value=serde_json::from_str(&extra)?;
                assert_ne!(frame["method"],"message.send","submitted follow-up after cancellation");
                return Err("unexpected request".into());
            }
        }
        let (_, diagnostic) = cli.finish().await?;
        assert!(diagnostic.contains("run cancelled"));
        assert_eq!(fs::read(directory.join(SELECTED))?, b"original");
        Ok::<_, TestError>(())
    };
    tokio::time::timeout(Duration::from_secs(12), exercise).await?
}

#[tokio::test]
async fn steering_reaches_the_edit_continuation_and_ctrl_c_holds_the_followup()
-> Result<(), TestError> {
    let exercise = async {
        let root = tempfile::tempdir()?;
        let directory = root.path();
        let selected = directory.join(SELECTED);
        fs::write(&selected, "before")?;
        let endpoint = directory.join("s").to_string_lossy().into_owned();
        let mut server = ServerProcess::spawn_with_args(&endpoint, &["--tools", "none"]).await?;
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let (observer, _events) = Client::connect(&endpoint).await?;
        configure(&observer, &listener, directory).await?;
        let mut cli = editor(directory, &endpoint)?;
        cli.prompt().await?;
        assert!(cli.diagnostic().await?.contains("without prompting"));
        cli.send("first\n").await?;
        assert!(cli.diagnostic().await?.starts_with("Spawned unmanaged"));
        let session = cli.session(&server).await?;
        let (_, first) = request(&listener).await?;
        cli.send("/steer private-guide\n/followup private-held\n")
            .await?;
        for _ in 0..2 {
            assert!(cli.diagnostic().await?.starts_with("Queued message "));
        }
        let edit = json!({"path":SELECTED,"edits":[{"oldText":"before","newText":"after"}]});
        respond_body(
            first,
            200,
            json!({"choices":[{"message":{
            "role":"assistant","content":null,"tool_calls":[{"id":"a","type":"function",
            "function":{"name":"edit_file","arguments":edit.to_string()}}]
        },"finish_reason":"tool_calls"}]}),
        )
        .await?;
        let (body, blocked) = request(&listener).await?;
        let input = body["messages"].as_array().ok_or("missing continuation")?;
        assert_eq!(input.len(), 4);
        assert!(input[2]["tool_call_id"] == "a");
        assert!(input[3] == json!({"role":"user","content":"private-guide"}));
        assert_eq!(fs::read(&selected)?, b"after");
        assert!(cli.diagnostic().await?.starts_with("Delivered message "));
        interrupt(&cli.child).await?;
        assert_eq!(cli.prompt().await?, "moly> ");
        drop(blocked);
        let snapshot = observer.list_pending(session).await?;
        assert!(snapshot.active_run_id.is_none());
        assert_eq!(snapshot.pending.len(), 1);
        assert!(snapshot.pending[0].held && snapshot.pending[0].message == "private-held");
        let (_, stderr) = cli.finish().await?;
        assert!(stderr.contains("run cancelled") && stderr.contains("Check for tool effects"));
        assert!(stderr.contains("held") && !stderr.contains("private-"));
        assert_eq!(fs::read(&selected)?, b"after");
        observer.close();
        server.stop().await?;
        Ok::<_, TestError>(())
    };
    tokio::time::timeout(Duration::from_secs(15), exercise).await?
}

#[tokio::test]
async fn provider_executable_alias_cannot_be_selected_for_editing() -> Result<(), TestError> {
    tokio::time::timeout(Duration::from_secs(12), async {
        let root = tempfile::tempdir()?;
        let directory = root.path();
        let endpoint = directory.join("s").to_string_lossy().into_owned();
        let _server = ServerProcess::spawn_with_args(&endpoint, &["--tools", "none"]).await?;
        let (observer, _events) = Client::connect(&endpoint).await?;
        let script = directory.join(SELECTED);
        // Unmodified independent MPP test peer with a fixed, tool-free response.
        let source = concat!(
            "#!/usr/bin/env python3\n",
            include_str!("../model-provider/provider.py")
        );
        fs::write(&script, source)?;
        fs::set_permissions(&script, fs::Permissions::from_mode(0o700))?;
        let alias = directory.join("provider");
        std::os::unix::fs::symlink(&script, &alias)?;
        let mut provider = provider_process::provider(json!({}))?;
        provider.command.executable = alias.to_string_lossy().into_owned();
        provider.command.args = vec![
            "complete".into(),
            directory.join("audit").to_string_lossy().into_owned(),
        ];
        observer
            .apply_config(
                0,
                ResolvedConfig {
                    provider,
                    workspace: directory.to_string_lossy().into_owned(),
                    secret_ref: None,
                },
            )
            .await?;
        let mut cli = editor(directory, &endpoint)?;
        cli.prompt().await?;
        cli.send("fixture\n/quit\n").await?;
        assert_eq!(cli.child.wait().await?.code(), Some(1));
        let mut diagnostic = String::new();
        cli.stderr.read_to_string(&mut diagnostic).await?;
        assert!(!diagnostic.contains("; session "));
        assert!(diagnostic.contains("Provider executable"));
        assert_eq!(fs::read_to_string(script)?, source);
        Ok::<_, TestError>(())
    })
    .await?
}

#[tokio::test]
async fn failed_guarded_registration_never_submits_a_run() -> Result<(), TestError> {
    tokio::time::timeout(Duration::from_secs(12), async {
        let root = tempfile::tempdir()?;
        let directory = root.path();
        fs::write(directory.join(SELECTED), "original")?;
        let endpoint = directory.join("s").to_string_lossy().into_owned();
        // Simulate a misconfigured launch: bundled read_file is reserved.
        let _server = ServerProcess::spawn(&endpoint).await?;
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let (observer, _events) = Client::connect(&endpoint).await?;
        configure(&observer, &listener, directory).await?;
        let mut cli = editor(directory, &endpoint)?;
        cli.prompt().await?;
        cli.send("first\nsecond\n").await?;
        let status = tokio::select! {
            result = cli.child.wait() => result?,
            _ = listener.accept() => return Err("model contacted after registration rejection".into()),
        };
        assert_eq!(status.code(), Some(1));
        let mut diagnostic = String::new();
        cli.stderr.read_to_string(&mut diagnostic).await?;
        assert!(diagnostic.contains("could not update guarded file tools"));
        assert!(!diagnostic.contains(SELECTED));
        assert_eq!(fs::read(directory.join(SELECTED))?, b"original");
        Ok::<_,TestError>(())
    }).await?
}

#[tokio::test]
async fn rejected_retirement_closes_the_grant_without_submitting_queued_input()
-> Result<(), TestError> {
    let exercise = async {
        let root = tempfile::tempdir()?;
        let directory = root.path();
        fs::write(directory.join(SELECTED), "original")?;
        let endpoint = directory.join("s").to_string_lossy().into_owned();
        let server = ServerProcess::spawn_with_args(&endpoint, &["--tools", "none"]).await?;
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let (observer, mut events) = Client::connect(&endpoint).await?;
        configure(&observer, &listener, directory).await?;
        let mut cli = editor(directory, &endpoint)?;
        cli.prompt().await?;
        cli.send("first\n").await?;
        cli.diagnostic().await?;
        cli.diagnostic().await?;
        let session = cli.session(&server).await?;
        let (_, stream) = request(&listener).await?;
        respond(stream, 200, "ok").await?;
        cli.prompt().await?;
        observer.subscribe(session, 0).await?;
        let run = observer.start_run(session, "occupy".into()).await?;
        let (body, stream) = request(&listener).await?;
        assert_eq!(body["tools"].as_array().map(Vec::len), Some(2));
        cli.send("/new\nqueued\n").await?;
        let status = tokio::select! {
            result = cli.child.wait() => result?,
            _ = listener.accept() => return Err("queued input submitted after rejected retirement".into()),
        };
        assert_eq!(status.code(), Some(1));
        let mut diagnostic = String::new();
        cli.stderr.read_to_string(&mut diagnostic).await?;
        assert!(diagnostic.contains("could not update guarded file tools"));
        respond(stream, 200, "done").await?;
        while events
            .recv()
            .await
            .ok_or("lost session")?
            .kind
            .terminal_run()
            != Some(run)
        {}
        observer.start_run(session, "inspect".into()).await?;
        let (body, stream) = request(&listener).await?;
        assert!(body.get("tools").is_none_or(|tools| tools == &json!([])));
        respond(stream, 200, "done").await?;
        assert_eq!(fs::read(directory.join(SELECTED))?, b"original");
        Ok::<_, TestError>(())
    };
    tokio::time::timeout(Duration::from_secs(20), exercise).await?
}

async fn invoke(
    listener: &TcpListener,
    stream: TcpStream,
    id: &str,
    name: &str,
    args: Value,
) -> Result<(Value, TcpStream), TestError> {
    respond_body(
        stream,
        200,
        json!({"choices":[{"message":{
        "role":"assistant", "content":null,"tool_calls":[{"id":id,"type":"function","function":{
            "name":name,"arguments":args.to_string()
        }}]},"finish_reason":"tool_calls"}]}),
    )
    .await?;
    let (body, stream) = request(listener).await?;
    let result = body["messages"]
        .as_array()
        .and_then(|messages| messages.last())
        .ok_or("no continuation")?;
    assert_eq!(result["tool_call_id"], id);
    Ok((
        serde_json::from_str(result["content"].as_str().ok_or("no result")?)?,
        stream,
    ))
}

#[tokio::test]
async fn edit_cli_writes_only_the_selection_and_retires_the_old_grant() -> Result<(), TestError> {
    let exercise = async {
        let root = tempfile::tempdir()?;
        let directory = root.path();
        let selected = directory.join(SELECTED);
        let other = directory.join("other");
        fs::write(&selected, "λ before\r\n")?;
        fs::write(&other, "λ before\r\n")?;
        let endpoint = directory.join("s").to_string_lossy().into_owned();
        let server = ServerProcess::spawn_with_args(&endpoint, &["--tools", "none"]).await?;
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let (observer, _events) = Client::connect(&endpoint).await?;
        configure(&observer, &listener, directory).await?;
        let mut cli = editor(directory, &endpoint)?;
        cli.prompt().await?;
        assert!(cli.diagnostic().await?.contains("without prompting"));
        cli.send("repair\n").await?;
        assert!(cli.diagnostic().await?.starts_with("Spawned unmanaged"));
        let old = cli.session(&server).await?;
        let (body, stream) = request(&listener).await?;
        let tools = body["tools"].as_array().ok_or("missing tools")?;
        assert_eq!(tools.len(), 2);
        for (tool, name) in tools.iter().zip(["edit_file", "read_file"]) {
            assert_eq!(tool["function"]["name"], name);
            assert_eq!(
                tool["function"]["parameters"]["properties"]["path"]["enum"],
                json!([SELECTED])
            );
        }
        let read = json!({"path":SELECTED});
        let (output, stream) =
            invoke(&listener, stream, "first", "read_file", read.clone()).await?;
        assert_eq!(output, json!({"content":"λ before\r\n"}));
        let edit = |path: &str, old: &str| json!({"path":path,"edits":[{"oldText":old,"newText":"after"}]});
        let (output, stream) = invoke(
            &listener,
            stream,
            "wrong",
            "edit_file",
            edit("other", "before"),
        )
        .await?;
        assert_eq!(output["error"]["code"], "tool_file_not_found");
        let (output, stream) = invoke(
            &listener,
            stream,
            "missing",
            "edit_file",
            edit(SELECTED, "missing"),
        )
        .await?;
        assert_eq!(output["error"]["code"], "missing_match");
        assert_eq!(fs::read_to_string(&selected)?, "λ before\r\n");
        let (output, stream) = invoke(
            &listener,
            stream,
            "apply",
            "edit_file",
            edit(SELECTED, "before"),
        )
        .await?;
        assert_eq!(output, json!({"applied":true,"version":2}));
        assert_eq!(fs::read_to_string(&selected)?, "λ after\r\n");
        assert_eq!(fs::read_to_string(&other)?, "λ before\r\n");
        let (output, stream) =
            invoke(&listener, stream, "check", "read_file", read.clone()).await?;
        assert_eq!(output, json!({"content":"λ after\r\n"}));
        respond(stream, 200, "done").await?;
        cli.prompt().await?;
        cli.send("/new\n").await?;
        cli.prompt().await?;
        observer.start_run(old, "check old grant".into()).await?;
        let (body, stream) = request(&listener).await?;
        assert!(body.get("tools").is_none_or(|tools| tools == &json!([])));
        respond(stream, 200, "retired").await?;

        // /new resets context, not which file the operator authorized.
        fs::rename(&other, &selected)?;
        cli.send("fresh\n").await?;
        assert_ne!(cli.session(&server).await?, old);
        let (body, stream) = request(&listener).await?;
        assert_eq!(body["messages"].as_array().map(Vec::len), Some(1));
        let (output, stream) = invoke(&listener, stream, "fresh", "read_file", read).await?;
        assert_eq!(output["error"]["code"], "tool_file_not_found");
        respond(stream, 200, "reselect").await?;
        cli.prompt().await?;
        cli.finish().await?;
        assert_eq!(fs::read_to_string(selected)?, "λ before\r\n");
        Ok::<_, TestError>(())
    };
    tokio::time::timeout(Duration::from_secs(20), exercise).await?
}
