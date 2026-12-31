//! Hermetic end-to-end checks through a Server process, local IPC, and gated HTTP inference.

use crate::{
    client::{Client, Events, Tool, ToolApproval},
    tests::server_process::ServerProcess,
    transport::{self, Incoming, Peer},
};
use moly_protocol::{
    ConfigSnapshot, EventKind, ExecutorId, Initialized, ResolvedConfig, RunId,
    SERVER_VERSION as VERSION, ServerId, SessionEvent, SessionId, ToolDefinition, ToolExecute,
    ToolResult, ToolsRegister,
};
use serde_json::{Value, json};
#[path = "guarded.rs"]
mod guarded;
#[path = "memory.rs"]
mod memory;
#[path = "messages.rs"]
mod messages;
#[path = "pressure.rs"]
mod pressure;
#[path = "../support/provider_process.rs"]
mod provider_process;
#[path = "routing.rs"]
mod routing;
use std::{error::Error, future::Future, io, sync::Arc, time::Duration};
use tempfile::TempDir;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::{mpsc, oneshot},
    task::{JoinHandle, JoinSet},
};
use tokio_util::sync::CancellationToken;

type TestError = Box<dyn Error + Send + Sync>;
type TestResult = Result<(), TestError>;

async fn bounded(future: impl Future<Output = TestResult>) -> TestResult {
    tokio::time::timeout(Duration::from_secs(15), future).await?
}

// JoinHandle normally detaches on drop, including when an outer test times out.
struct Task<T>(Option<JoinHandle<T>>);
impl<T> Task<T> {
    async fn join(&mut self) -> Result<T, TestError> {
        let result = self.0.as_mut().ok_or("task already joined")?.await?;
        self.0.take();
        Ok(result)
    }
}
impl<T> Drop for Task<T> {
    fn drop(&mut self) {
        if let Some(task) = &self.0 {
            task.abort();
        }
    }
}

struct ProviderRequest {
    headers: String,
    body: Value,
    reply: oneshot::Sender<Value>,
    sent: oneshot::Receiver<io::Result<()>>,
}
impl ProviderRequest {
    async fn release(self, response: Value) -> Result<io::Result<()>, TestError> {
        self.reply
            .send(response)
            .map_err(|_| "mock response receiver closed")?;
        Ok(self.sent.await?)
    }

    async fn respond(self, response: Value) -> TestResult {
        self.release(response).await??;
        Ok(())
    }
}

async fn capture(stream: &mut TcpStream) -> Result<(String, Value), TestError> {
    let mut bytes = Vec::new();
    let mut buffer = [0; 4096];
    let end = loop {
        let count = stream.read(&mut buffer).await?;
        if count == 0 || bytes.len() + count > 1024 * 1024 {
            return Err("incomplete or oversized mock HTTP headers".into());
        }
        bytes.extend_from_slice(&buffer[..count]);
        if let Some(index) = bytes.windows(4).position(|window| window == b"\r\n\r\n") {
            break index + 4;
        }
    };
    let headers = String::from_utf8(bytes[..end].to_vec())?;
    let length: usize = headers
        .lines()
        .filter_map(|line| line.split_once(':'))
        .find(|(name, _)| name.eq_ignore_ascii_case("content-length"))
        .ok_or("mock HTTP request lacks content-length")?
        .1
        .trim()
        .parse()?;
    if length > 1024 * 1024 - end {
        return Err("oversized mock HTTP body".into());
    }
    while bytes.len() < end + length {
        let count = stream.read(&mut buffer).await?;
        if count == 0 {
            return Err("incomplete mock HTTP body".into());
        }
        bytes.extend_from_slice(&buffer[..count]);
    }
    Ok((headers, serde_json::from_slice(&bytes[end..end + length])?))
}

async fn handle_http(mut stream: TcpStream, requests: mpsc::Sender<ProviderRequest>) -> TestResult {
    let (headers, body) = capture(&mut stream).await?;
    let (reply, response) = oneshot::channel();
    let (sent, written) = oneshot::channel();
    requests
        .send(ProviderRequest {
            headers,
            body,
            reply,
            sent: written,
        })
        .await?;
    let body = serde_json::to_vec(&response.await?)?;
    let headers = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    let result = async {
        stream.write_all(headers.as_bytes()).await?;
        stream.write_all(&body).await?;
        stream.shutdown().await
    }
    .await;
    // A cancelled inference may have already closed its HTTP connection.
    let _ = sent.send(result);
    Ok(())
}

struct Fixture {
    server: ServerProcess,
    directory: TempDir,
    endpoint: String,
    model_endpoint: String,
    shutdown: CancellationToken,
    http: Task<TestResult>,
    requests: mpsc::Receiver<ProviderRequest>,
}
impl Fixture {
    async fn new() -> Result<Self, TestError> {
        Self::with_args(&[]).await
    }

    async fn with_args(args: &[&str]) -> Result<Self, TestError> {
        let directory = tempfile::Builder::new().prefix("moly-").tempdir()?;
        #[cfg(unix)]
        let endpoint = {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(directory.path(), std::fs::Permissions::from_mode(0o700))?;
            directory
                .path()
                .join("s")
                .to_str()
                .ok_or("non-UTF-8 IPC endpoint")?
                .to_owned()
        };
        #[cfg(windows)]
        let endpoint = format!("moly-e2e-{}", moly_protocol::ConnectionId::new());
        let tcp = TcpListener::bind("127.0.0.1:0").await?;
        let model_endpoint = format!("http://{}/v1/chat/completions", tcp.local_addr()?);
        let (requests_tx, requests) = mpsc::channel(16);
        let shutdown = CancellationToken::new();
        let http_shutdown = shutdown.clone();
        let http = Task(Some(tokio::spawn(async move {
            let mut workers = JoinSet::new();
            loop {
                tokio::select! {
                    biased;
                    _ = http_shutdown.cancelled() => return Ok(()),
                    Some(result) = workers.join_next(), if !workers.is_empty() => { result??; },
                    stream = tcp.accept() => {
                        let (stream, _) = stream?;
                        workers.spawn(handle_http(stream, requests_tx.clone()));
                    }
                }
            }
        })));
        let server = ServerProcess::spawn_with_args(&endpoint, args).await?;
        Ok(Self {
            server,
            directory,
            endpoint,
            model_endpoint,
            shutdown,
            http,
            requests,
        })
    }

    async fn client(&self) -> Result<(Client, Events), TestError> {
        let (client, events) = Client::connect(&self.endpoint).await?;
        assert_eq!(client.server_id(), self.server.server_id);
        Ok((client, events))
    }

    fn config(&self) -> Result<ResolvedConfig, TestError> {
        Ok(ResolvedConfig {
            provider: provider_process::provider(
                json!({"model_endpoint":self.model_endpoint, "model":"test-model"}),
            )?,
            workspace: self
                .directory
                .path()
                .to_str()
                .ok_or("non-UTF-8 workspace")?
                .to_owned(),
            secret_ref: None,
        })
    }

    async fn configure(&self, client: &Client) -> TestResult {
        assert_eq!(client.apply_config(0, self.config()?).await?.revision, 1);
        Ok(())
    }

    async fn next_request(&mut self) -> Result<ProviderRequest, TestError> {
        let request = self.requests.recv().await.ok_or("mock provider stopped")?;
        assert!(
            request
                .headers
                .starts_with("POST /v1/chat/completions HTTP/1.1\r\n")
        );
        assert!(
            !request
                .headers
                .to_ascii_lowercase()
                .contains("authorization:")
        );
        assert_eq!(request.body["stream"], false);
        assert_eq!(request.body["n"], 1);
        assert_eq!(request.body["model"], "test-model");
        Ok(request)
    }

    async fn raw(&self) -> Result<(Peer, transport::Inbox), TestError> {
        Ok(Peer::spawn(
            transport::local::connect(&self.endpoint).await?,
        ))
    }

    async fn stop(&mut self) -> TestResult {
        self.shutdown.cancel();
        self.server.stop().await?;
        self.http.join().await??;
        Ok(())
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        self.shutdown.cancel();
    }
}

fn final_response(text: &str) -> Value {
    json!({"object":"chat.completion", "choices":[{
        "index":0, "finish_reason":"stop", "message":{"role":"assistant", "content":text}
    }]})
}

fn tool_response(name: &str, arguments: Value) -> Value {
    tool_batch_response(&[("call-1", name, arguments)])
}

fn tool_batch_response(calls: &[(&str, &str, Value)]) -> Value {
    let calls: Vec<_> = calls
        .iter()
        .map(|(id, name, arguments)| {
            json!({
                "id":id, "type":"function",
                "function":{"name":name, "arguments":arguments.to_string()}
            })
        })
        .collect();
    json!({"object":"chat.completion", "choices":[{
        "index":0, "finish_reason":"tool_calls", "message":{
            "role":"assistant", "content":null, "tool_calls":calls
        }
    }]})
}

fn tool_definition() -> ToolDefinition {
    ToolDefinition {
        name: "client_echo".into(),
        description: "Echo through a Client-hosted tool".into(),
        input_schema: json!({"type":"object", "properties":{"text":{"type":"string"}}, "required":["text"]}),
    }
}

async fn read_events(events: &mut Events, count: usize) -> Result<Vec<SessionEvent>, TestError> {
    let mut result = Vec::new();
    for _ in 0..count {
        result.push(events.recv().await.ok_or("event connection closed")?);
    }
    Ok(result)
}

async fn until_terminal(events: &mut Events, run: RunId) -> Result<Vec<SessionEvent>, TestError> {
    let mut result = Vec::new();
    loop {
        let event = events.recv().await.ok_or("event connection closed")?;
        let terminal = event.kind.terminal_run() == Some(run);
        result.push(event);
        if terminal {
            return Ok(result);
        }
        if result.len() > 64 {
            return Err("unexpectedly many events before terminal transition".into());
        }
    }
}

async fn until_model_call(events: &mut Events, run: RunId) -> Result<Vec<SessionEvent>, TestError> {
    let mut result = Vec::new();
    loop {
        let event = events.recv().await.ok_or("event connection closed")?;
        if event.kind.terminal_run() == Some(run) {
            return Err("run terminated before the next model call".into());
        }
        let started =
            matches!(event.kind, EventKind::ModelCallStarted { run_id, .. } if run_id == run);
        result.push(event);
        if started {
            return Ok(result);
        }
        if result.len() > 64 {
            return Err("unexpectedly many events before model call".into());
        }
    }
}

fn assert_tool_output(message: &Value, call_id: &str, expected: Value) -> TestResult {
    assert!(message["role"] == "tool", "expected tool message");
    assert!(
        message["tool_call_id"] == call_id,
        "unexpected tool call ID"
    );
    let output: Value =
        serde_json::from_str(message["content"].as_str().ok_or("missing tool content")?)?;
    assert!(output == expected, "unexpected tool output");
    Ok(())
}

fn assert_tool_leases(events: &[SessionEvent], count: usize) {
    let started: Vec<_> = events
        .iter()
        .filter_map(|event| match &event.kind {
            EventKind::ToolStarted { lease, .. } => Some(lease),
            _ => None,
        })
        .collect();
    let completed: Vec<_> = events
        .iter()
        .filter_map(|event| match &event.kind {
            EventKind::ToolCompleted { lease, .. } => Some(lease),
            _ => None,
        })
        .collect();
    assert_eq!(started.len(), count);
    assert_eq!(started, completed);
}

fn contiguous(events: &[SessionEvent], session: SessionId, first: u64) {
    let selected: Vec<_> = events
        .iter()
        .filter(|event| event.session_id == session)
        .collect();
    assert!(!selected.is_empty());
    for (index, event) in selected.iter().enumerate() {
        assert_eq!(event.seq, first + index as u64);
    }
}

fn assert_remote<T>(result: Result<T, crate::client::Error>, code: &str) {
    assert!(matches!(result, Err(crate::client::Error::Remote(error)) if error.code == code));
}

fn assert_wire_remote(result: Result<Value, transport::Error>, code: &str) {
    assert!(matches!(result, Err(transport::Error::Remote(error)) if error.code == code));
}

#[tokio::test]
async fn default_server_preserves_client_hosted_discovery_names() -> TestResult {
    bounded(async {
        let mut fixture = Fixture::new().await?;
        let (client, mut events) = fixture.client().await?;
        fixture.configure(&client).await?;
        let session = client.create_session().await?;
        client.subscribe(session, 0).await?;
        let mut definition = tool_definition();
        definition.name = "list_directory".into();
        let tool = Tool::new(definition, |_| async { Ok(json!({"hosted":true})) });
        let executor = client.register_tools(session, vec![tool]).await?;
        let run = client.start_run(session, "hosted".into()).await?;
        fixture.next_request().await?.respond(tool_response("list_directory", json!({"text":"probe"}))).await?;
        let request = fixture.next_request().await?;
        assert_tool_output(&request.body["messages"][2], "call-1", json!({"hosted":true}))?;
        request.respond(final_response("done")).await?;
        let committed = until_terminal(&mut events, run).await?;
        assert_tool_leases(&committed, 1);
        assert!(committed.iter().any(|e| matches!(&e.kind, EventKind::ToolCompleted { lease, .. } if lease.executor_id == executor)));
        assert!(matches!(committed.last().map(|e| &e.kind), Some(EventKind::RunCompleted { .. })));
        fixture.stop().await
    }).await
}

#[tokio::test]
async fn discovery_locates_then_reads_evidence_that_would_overflow_whole() -> TestResult {
    bounded(async {
        let mut fixture = Fixture::with_args(&["--discover"]).await?;
        let (client, mut events) = fixture.client().await?;
        fixture.configure(&client).await?;
        let session = client.create_session().await?;
        client.subscribe(session, 0).await?;
        let mut paths = Vec::new();
        let mut expected = Vec::new();
        for i in 0..16 {
            let path = format!("unit{i:02}.rs");
            let row = format!("//{:125}\n", format!("marker-{i:02}"));
            let filler = format!("//{}\n", "x".repeat(125));
            let content = filler.repeat(256) + &row + &filler.repeat(255);
            assert_eq!(content.len(), 65536);
            tokio::fs::write(fixture.directory.path().join(&path), content).await?;
            paths.push(path);
            expected.push(row);
        }
        let run = client.start_run(session, "inspect".into()).await?;
        let request = fixture.next_request().await?;
        let tools = request.body["tools"].as_array().ok_or("missing tools")?;
        for name in ["read_lines", "search_text"] {
            assert!(
                tools.iter().any(|t| t["function"]["name"] == name),
                "missing {name}"
            );
        }
        request
            .respond(tool_response(
                "search_text",
                json!({"paths":paths,"query":"marker-"}),
            ))
            .await?;
        let request = fixture.next_request().await?;
        let matches: Vec<_> = paths
            .iter()
            .map(|path| json!({"path":path,"lines":[257]}))
            .collect();
        assert_tool_output(
            &request.body["messages"][2],
            "call-1",
            json!({"matches":matches,"truncated":false}),
        )?;
        let calls: Vec<_> = paths
            .iter()
            .map(|p| {
                (
                    p.as_str(),
                    "read_lines",
                    json!({"path":p,"start_line":257,"count":1}),
                )
            })
            .collect();
        request.respond(tool_batch_response(&calls)).await?;
        let request = fixture.next_request().await?;
        for (i, path) in paths.iter().enumerate() {
            assert_tool_output(
                &request.body["messages"][4 + i],
                path,
                json!({"content":expected[i],"start_line":257,"next_line":258}),
            )?;
        }
        request.respond(final_response("done")).await?;
        let committed = until_terminal(&mut events, run).await?;
        assert_tool_leases(&committed, 17);
        assert!(matches!(
            committed.last().map(|e| &e.kind),
            Some(EventKind::RunCompleted { .. })
        ));
        fixture.stop().await
    })
    .await
}

#[tokio::test]
async fn discovery_lists_then_reads_without_exposing_excluded_files() -> TestResult {
    bounded(async {
        let mut fixture = Fixture::with_args(&["--discover"]).await?;
        let root = fixture.directory.path().join("project");
        tokio::fs::create_dir_all(root.join("src")).await?;
        tokio::fs::write(root.join("src/lib.rs"), "fixture").await?;
        tokio::fs::write(root.join("src/.env"), "excluded").await?;
        let (client, mut events) = fixture.client().await?;
        let mut config = fixture.config()?;
        config.workspace = root.to_str().ok_or("invalid test path")?.into();
        client.apply_config(0, config).await?;
        let session = client.create_session().await?;
        let mut definition = tool_definition();
        definition.name = "list_directory".into();
        assert_remote(
            client
                .register_tools(
                    session,
                    vec![Tool::new(definition, |_| async { Ok(Value::Null) })],
                )
                .await,
            "invalid_tool",
        );
        client.subscribe(session, 0).await?;
        let run = client.start_run(session, "find and read".into()).await?;
        let request = fixture.next_request().await?;
        let tools = request.body["tools"].as_array().ok_or("tools missing")?;
        assert!(
            tools
                .iter()
                .any(|t| t["function"]["name"] == "list_directory")
        );
        request
            .respond(tool_batch_response(&[
                ("listing", "list_directory", json!({"path":"src"})),
                ("excluded", "read_file", json!({"path":"src/.env"})),
            ]))
            .await?;
        let request = fixture.next_request().await?;
        let messages = &request.body["messages"];
        assert_tool_output(
            &messages[2],
            "listing",
            json!({
                "entries":[{"kind":"file","path":"src/lib.rs"}], "truncated":false
            }),
        )?;
        assert_tool_output(
            &messages[3],
            "excluded",
            json!({"error":{
                "code":"tool_permission_denied", "message":"Requested file is not accessible"
            }}),
        )?;
        request
            .respond(tool_batch_response(&[(
                "file",
                "read_file",
                json!({"path":"src/lib.rs"}),
            )]))
            .await?;
        let request = fixture.next_request().await?;
        assert_tool_output(
            &request.body["messages"][5],
            "file",
            json!({"content":"fixture"}),
        )?;
        request.respond(final_response("done")).await?;
        let committed = until_terminal(&mut events, run).await?;
        assert_tool_leases(&committed, 3);
        assert!(matches!(
            committed.last().map(|e| &e.kind),
            Some(EventKind::RunCompleted { .. })
        ));
        fixture.stop().await
    })
    .await
}

#[tokio::test]
async fn two_clients_share_config_cas_and_replay_a_local_tool_run() -> TestResult {
    bounded(async {
        let mut fixture = Fixture::new().await?;
        let (first, mut events) = fixture.client().await?;
        let (second, mut replay) = fixture.client().await?;
        assert_eq!(first.server_id(), fixture.server.server_id);
        assert_eq!(second.server_id(), first.server_id());
        assert_eq!(first.config().await?.revision, 0);
        assert!(second.config().await?.config.is_none());
        fixture.configure(&first).await?;
        assert_eq!(second.config().await?.config, Some(fixture.config()?));
        let mut changed = fixture.config()?;
        changed.provider.options["model"] = json!("changed-model");
        assert_remote(second.apply_config(0, changed.clone()).await, "revision_conflict");
        assert_eq!(first.config().await?.revision, 1);

        tokio::fs::write(fixture.directory.path().join("notes.txt"), "hermetic file\n").await?;
        let session = first.create_session().await?;
        assert_eq!(first.subscribe(session, 0).await?, 1);
        let run = first.start_run(session, "Read notes.txt".into()).await?;
        let request = fixture.next_request().await?;
        assert_remote(second.start_run(session, "must not overlap".into()).await, "run_busy");
        assert_remote(second.register_tools(session, vec![]).await, "run_busy");
        assert_eq!(request.body["messages"], json!([{"role":"user", "content":"Read notes.txt"}]));
        assert_eq!(request.body["tools"].as_array().ok_or("missing default tools")?.len(), 1);
        assert_eq!(request.body["tools"][0]["function"]["name"], "read_file");
        // The active run must keep its accepted snapshot across a global update.
        assert_eq!(second.apply_config(1, changed).await?.revision, 2);
        request.respond(tool_response("read_file", json!({"path":"notes.txt"}))).await?;
        let request = fixture.next_request().await?;
        assert_eq!(request.body["messages"][1]["role"], "assistant");
        let tool_message = &request.body["messages"][2];
        assert_eq!(tool_message["role"], "tool");
        assert_eq!(tool_message["tool_call_id"], "call-1");
        assert_eq!(serde_json::from_str::<Value>(tool_message["content"].as_str().ok_or("missing tool content")?)?, json!({"content":"hermetic file\n"}));
        request.respond(final_response("File read successfully")).await?;
        let committed = until_terminal(&mut events, run).await?;
        contiguous(&committed, session, 1);
        assert_eq!(committed.len(), 9);
        assert!(matches!(committed[0].kind, EventKind::SessionCreated));
        assert!(matches!(committed[1].kind, EventKind::MessageAccepted { .. }));
        assert!(matches!(committed[2].kind, EventKind::RunStarted { run_id, config_revision: 1 } if run_id == run));
        let (first_call, second_call) = match (&committed[3].kind, &committed[6].kind) {
            (EventKind::ModelCallStarted { model_call_id: first, .. }, EventKind::ModelCallStarted { model_call_id: second, .. }) => (first, second),
            _ => return Err("missing model transitions".into()),
        };
        assert_ne!(first_call, second_call);
        match (&committed[4].kind, &committed[5].kind) {
            (EventKind::ToolStarted { lease, name, .. }, EventKind::ToolCompleted { lease: completed, .. }) => {
                assert_eq!(name, "read_file");
                assert_eq!(lease, completed);
                assert_eq!(lease.generation, 1);
            }
            _ => return Err("missing tool transitions".into()),
        }
        assert!(matches!(&committed[7].kind, EventKind::AssistantMessage { run_id, text } if *run_id == run && text == "File read successfully"));
        assert!(matches!(committed[8].kind, EventKind::RunCompleted { run_id } if run_id == run));
        assert_eq!(second.subscribe(session, 4).await?, 9);
        let suffix = read_events(&mut replay, 5).await?;
        contiguous(&suffix, session, 5);
        assert_eq!(serde_json::to_value(&suffix)?, serde_json::to_value(&committed[4..])?);
        assert_remote(second.subscribe(session, 10).await, "invalid_seq");
        first.close();
        second.close();
        fixture.stop().await
    }).await
}

#[tokio::test]
async fn recoverable_file_error_is_correlated_and_model_can_correct_its_request() -> TestResult {
    bounded(async {
        let mut fixture = Fixture::new().await?;
        tokio::fs::write(fixture.directory.path().join("README.md"), "hermetic project\n").await?;
        let (client, mut events) = fixture.client().await?;
        fixture.configure(&client).await?;
        let session = client.create_session().await?;
        client.subscribe(session, 0).await?;
        let run = client.start_run(session, "What is this project?".into()).await?;
        let mut committed = until_model_call(&mut events, run).await?;
        fixture.next_request().await?.respond(tool_batch_response(&[
            ("missing", "read_file", json!({"path":"missing-private-file"})),
        ])).await?;
        committed.extend(until_model_call(&mut events, run).await?);
        let request = fixture.next_request().await?;
        assert_tool_output(&request.body["messages"][2], "missing", json!({"error":{
            "code":"tool_file_not_found", "message":"Requested file was not found",
        }}))?;
        request.respond(tool_batch_response(&[
            ("corrected", "read_file", json!({"path":"README.md"})),
        ])).await?;
        committed.extend(until_model_call(&mut events, run).await?);
        let request = fixture.next_request().await?;
        assert_eq!(request.body["messages"].as_array().ok_or("missing messages")?.len(), 5);
        assert_eq!(request.body["messages"][2]["tool_call_id"], "missing");
        assert_tool_output(&request.body["messages"][4], "corrected", json!({"content":"hermetic project\n"}))?;
        request.respond(final_response("Project explained after correcting the filename")).await?;
        committed.extend(until_terminal(&mut events, run).await?);
        contiguous(&committed, session, 1);
        assert_tool_leases(&committed, 2);
        assert!(matches!(committed.last().ok_or("missing terminal")?.kind, EventKind::RunCompleted { run_id } if run_id == run));
        assert!(!committed.iter().any(|event| matches!(event.kind, EventKind::RunFailed { .. })));

        // Once the run succeeds, its failed attempt is part of later model context too.
        let next = client.start_run(session, "Thanks".into()).await?;
        let request = fixture.next_request().await?;
        assert_tool_output(&request.body["messages"][2], "missing", json!({"error":{
            "code":"tool_file_not_found", "message":"Requested file was not found",
        }}))?;
        request.respond(final_response("You're welcome")).await?;
        until_terminal(&mut events, next).await?;
        client.close();
        fixture.stop().await
    }).await
}

#[tokio::test]
async fn recoverable_tool_batch_returns_all_results_before_resuming_inference() -> TestResult {
    bounded(async {
        let mut fixture = Fixture::new().await?;
        tokio::fs::write(fixture.directory.path().join("notes.txt"), "available").await?;
        let (client, mut events) = fixture.client().await?;
        fixture.configure(&client).await?;
        let session = client.create_session().await?;
        client.subscribe(session, 0).await?;
        let run = client.start_run(session, "Read some files".into()).await?;
        let mut committed = until_model_call(&mut events, run).await?;
        fixture.next_request().await?.respond(tool_batch_response(&[
            ("missing", "read_file", json!({"path":"missing-private-file"})),
            ("available", "read_file", json!({"path":"notes.txt"})),
            ("invalid", "read_file", json!({"path":1})),
        ])).await?;
        committed.extend(until_model_call(&mut events, run).await?);
        let request = fixture.next_request().await?;
        let messages = request.body["messages"].as_array().ok_or("missing messages")?;
        assert_eq!(messages.len(), 5);
        assert_tool_output(&messages[2], "missing", json!({"error":{
            "code":"tool_file_not_found", "message":"Requested file was not found",
        }}))?;
        assert_tool_output(&messages[3], "available", json!({"content":"available"}))?;
        assert_tool_output(&messages[4], "invalid", json!({"error":{
            "code":"invalid_params", "message":"read_file requires exactly one nonempty string path",
        }}))?;
        request.respond(final_response("Batch handled")).await?;
        committed.extend(until_terminal(&mut events, run).await?);
        contiguous(&committed, session, 1);
        assert_tool_leases(&committed, 3);
        assert_eq!(committed.iter().filter(|event| matches!(event.kind, EventKind::ModelCallStarted { .. })).count(), 2);
        assert!(matches!(committed.last().ok_or("missing terminal")?.kind, EventKind::RunCompleted { run_id } if run_id == run));
        client.close();
        fixture.stop().await
    }).await
}

#[tokio::test]
async fn recoverable_file_errors_remain_bounded_by_the_model_step_limit() -> TestResult {
    bounded(async {
        let mut fixture = Fixture::new().await?;
        let (client, mut events) = fixture.client().await?;
        fixture.configure(&client).await?;
        let session = client.create_session().await?;
        client.subscribe(session, 0).await?;
        let run = client.start_run(session, "Keep requesting a missing file".into()).await?;
        let mut committed = Vec::new();
        // The public Server contract permits at most 16 model steps per run.
        for step in 0..16 {
            committed.extend(until_model_call(&mut events, run).await?);
            let request = fixture.next_request().await?;
            if step > 0 {
                assert_tool_output(request.body["messages"].as_array().ok_or("missing messages")?.last().ok_or("missing tool result")?, "call-1", json!({"error":{
                    "code":"tool_file_not_found", "message":"Requested file was not found",
                }}))?;
            }
            request.respond(tool_response("read_file", json!({"path":"missing-private-file"}))).await?;
        }
        committed.extend(until_terminal(&mut events, run).await?);
        contiguous(&committed, session, 1);
        assert_tool_leases(&committed, 16);
        assert_eq!(committed.iter().filter(|event| matches!(event.kind, EventKind::ModelCallStarted { .. })).count(), 16);
        assert!(matches!(&committed.last().ok_or("missing terminal")?.kind, EventKind::RunFailed { error, .. } if error.code == "step_limit"));
        assert!(matches!(fixture.requests.try_recv(), Err(mpsc::error::TryRecvError::Empty)));
        client.close();
        fixture.stop().await
    }).await
}

#[tokio::test]
async fn hosted_tool_approval_is_per_call_and_denial_is_a_correlated_result() -> TestResult {
    bounded(async {
        let mut fixture = Fixture::new().await?;
        let (client, mut events) = fixture.client().await?;
        fixture.configure(&client).await?;
        let session = client.create_session().await?;
        client.subscribe(session, 0).await?;
        let (executed, mut observed) = mpsc::unbounded_channel();
        let tool = Tool::new(tool_definition(), move |arguments| {
            executed.send(arguments.clone()).expect("observer open");
            async move { Ok(arguments) }
        });
        let (review, mut reviews) = mpsc::unbounded_channel();
        let executor = client
            .register_tools_with_approval(session, vec![tool], move |call| {
                let (tx, rx) = oneshot::channel();
                review.send((call, tx)).expect("reviewer open");
                async move {
                    rx.await.map_err(|_| {
                        moly_protocol::ProtocolError::new("unavailable", "Review failed")
                    })
                }
            })
            .await?;

        let run = client.start_run(session, "Use client_echo".into()).await?;
        fixture
            .next_request()
            .await?
            .respond(tool_batch_response(&[
                ("first", "client_echo", json!({"text":"private"})),
                ("second", "client_echo", json!({"text":"public"})),
            ]))
            .await?;
        for (text, decision) in [
            ("private", ToolApproval::Deny),
            ("public", ToolApproval::Allow),
        ] {
            let (mut call, reply) = reviews.recv().await.ok_or("missing approval request")?;
            assert_eq!(call.session_id, session);
            assert_eq!(call.lease.executor_id, executor);
            assert_eq!(call.name, "client_echo");
            assert_eq!(call.arguments, json!({"text":text}));
            assert!(observed.try_recv().is_err());
            call.arguments["text"] = json!("changed copy");
            reply.send(decision).map_err(|_| "approval dropped")?;
        }
        let request = fixture.next_request().await?;
        assert_eq!(observed.try_recv()?, json!({"text":"public"}));
        assert!(observed.try_recv().is_err());
        assert_tool_output(
            &request.body["messages"][2],
            "first",
            json!({"error":{
                "code":"tool_permission_denied", "message":"Tool execution denied"
            }}),
        )?;
        assert_tool_output(
            &request.body["messages"][3],
            "second",
            json!({"text":"public"}),
        )?;
        request.respond(final_response("done")).await?;
        let committed = until_terminal(&mut events, run).await?;
        assert_tool_leases(&committed, 2);
        assert!(matches!(
            committed.last().map(|e| &e.kind),
            Some(EventKind::RunCompleted { .. })
        ));

        let run = client
            .start_run(session, "Reviewer unavailable".into())
            .await?;
        fixture
            .next_request()
            .await?
            .respond(tool_response("client_echo", json!({"text":"never"})))
            .await?;
        let (_, reply) = reviews.recv().await.ok_or("missing approval request")?;
        drop(reply);
        let terminal = until_terminal(&mut events, run).await?;
        assert!(matches!(&terminal.last().ok_or("missing terminal")?.kind,
            EventKind::RunFailed { error, .. } if error.code == "executor_lost"));
        assert!(observed.try_recv().is_err());
        client.close();
        fixture.stop().await
    })
    .await
}

#[tokio::test]
async fn hosted_tool_error_output_is_recoverable_but_callback_error_is_fatal() -> TestResult {
    bounded(async {
        let mut fixture = Fixture::new().await?;
        let (client, mut events) = fixture.client().await?;
        fixture.configure(&client).await?;
        let session = client.create_session().await?;
        client.subscribe(session, 0).await?;
        let output = json!({"error":{"code":"not_available", "message":"Requested item is unavailable"}});
        let callback_output = output.clone();
        client.register_tools(session, vec![Tool::new(tool_definition(), move |arguments| {
            let output = callback_output.clone();
            async move {
                if arguments["fatal"] == true {
                    return Err(moly_protocol::ProtocolError::new("tool_error", "Callback could not complete reliably"));
                }
                Ok(output)
            }
        })]).await?;
        let recovered = client.start_run(session, "Use client_echo".into()).await?;
        let mut committed = until_model_call(&mut events, recovered).await?;
        fixture.next_request().await?.respond(tool_response("client_echo", json!({"fatal":false}))).await?;
        committed.extend(until_model_call(&mut events, recovered).await?);
        let request = fixture.next_request().await?;
        assert_tool_output(&request.body["messages"][2], "call-1", output)?;
        request.respond(final_response("Recoverable error received")).await?;
        committed.extend(until_terminal(&mut events, recovered).await?);
        assert_tool_leases(&committed, 1);
        assert!(matches!(committed.last().ok_or("missing terminal")?.kind, EventKind::RunCompleted { run_id } if run_id == recovered));

        let failed = client.start_run(session, "Use the failing callback".into()).await?;
        fixture.next_request().await?.respond(tool_response("client_echo", json!({"fatal":true}))).await?;
        let terminal = until_terminal(&mut events, failed).await?;
        assert!(matches!(&terminal.last().ok_or("missing terminal")?.kind, EventKind::RunFailed { error, .. } if error.code == "executor_lost" && error.message == "executor request failed"));
        assert!(!terminal.iter().any(|event| matches!(event.kind, EventKind::ToolCompleted { .. })));
        assert!(matches!(fixture.requests.try_recv(), Err(mpsc::error::TryRecvError::Empty)));
        client.close();
        fixture.stop().await
    }).await
}

#[tokio::test]
async fn invalid_workspace_still_fails_the_run_instead_of_returning_a_tool_result() -> TestResult {
    bounded(async {
        let mut fixture = Fixture::new().await?;
        let (client, mut events) = fixture.client().await?;
        let mut config = fixture.config()?;
        config.workspace = fixture.directory.path().join("missing-workspace").to_string_lossy().into_owned();
        client.apply_config(0, config).await?;
        let session = client.create_session().await?;
        client.subscribe(session, 0).await?;
        let run = client.start_run(session, "Read a file in an unavailable workspace".into()).await?;
        fixture.next_request().await?.respond(tool_response("read_file", json!({"path":"README.md"}))).await?;
        let committed = until_terminal(&mut events, run).await?;
        assert!(matches!(&committed.last().ok_or("missing terminal")?.kind, EventKind::RunFailed { error, .. } if error.code == "invalid_config"));
        assert!(!committed.iter().any(|event| matches!(event.kind, EventKind::ToolCompleted { .. })));
        assert_eq!(committed.iter().filter(|event| matches!(event.kind, EventKind::ModelCallStarted { .. })).count(), 1);
        client.close();
        fixture.stop().await
    }).await
}

#[tokio::test]
async fn cancellation_after_a_recoverable_tool_result_discards_partial_context() -> TestResult {
    bounded(async {
        let mut fixture = Fixture::new().await?;
        let (client, mut events) = fixture.client().await?;
        fixture.configure(&client).await?;
        let session = client.create_session().await?;
        client.subscribe(session, 0).await?;
        let cancelled = client.start_run(session, "Cancel after the missing file".into()).await?;
        let mut committed = until_model_call(&mut events, cancelled).await?;
        fixture.next_request().await?.respond(tool_response("read_file", json!({"path":"missing-private-file"}))).await?;
        committed.extend(until_model_call(&mut events, cancelled).await?);
        let late = fixture.next_request().await?;
        assert_tool_output(&late.body["messages"][2], "call-1", json!({"error":{
            "code":"tool_file_not_found", "message":"Requested file was not found",
        }}))?;
        client.cancel_run(session, cancelled).await?;
        committed.extend(until_terminal(&mut events, cancelled).await?);
        assert_tool_leases(&committed, 1);
        assert!(matches!(committed.last().ok_or("missing terminal")?.kind, EventKind::RunCancelled { run_id } if run_id == cancelled));
        let replacement = client.start_run(session, "Replace it".into()).await?;
        let fresh = fixture.next_request().await?;
        assert_eq!(fresh.body["messages"], json!([
            {"role":"user", "content":"Cancel after the missing file"},
            {"role":"user", "content":"Replace it"},
        ]));
        let _ = late.release(final_response("obsolete result must never commit")).await?;
        fresh.respond(final_response("replacement completed")).await?;
        committed.extend(until_terminal(&mut events, replacement).await?);
        contiguous(&committed, session, 1);
        assert_eq!(committed.iter().filter(|event| event.kind.terminal_run() == Some(cancelled)).count(), 1);
        assert!(matches!(committed.last().ok_or("missing terminal")?.kind, EventKind::RunCompleted { run_id } if run_id == replacement));
        client.close();
        fixture.stop().await
    }).await
}

#[tokio::test]
async fn disconnect_during_gated_model_call_does_not_cancel_the_run() -> TestResult {
    bounded(async {
        let mut fixture = Fixture::new().await?;
        let (client, mut events) = fixture.client().await?;
        fixture.configure(&client).await?;
        let server_id = client.server_id();
        let session = client.create_session().await?;
        client.subscribe(session, 0).await?;
        let run = client.start_run(session, "Finish after disconnect".into()).await?;
        let pending = fixture.next_request().await?;
        let before = read_events(&mut events, 4).await?;
        contiguous(&before, session, 1);
        client.close();
        assert!(events.recv().await.is_none());
        drop(client);
        pending.respond(final_response("Still completed")).await?;
        let (resumed, mut replay) = fixture.client().await?;
        assert_eq!(resumed.server_id(), server_id);
        let head = resumed.subscribe(session, 4).await?;
        assert!((4..=6).contains(&head));
        let suffix = until_terminal(&mut replay, run).await?;
        contiguous(&suffix, session, 5);
        assert_eq!(suffix.len(), 2);
        assert!(matches!(&suffix[0].kind, EventKind::AssistantMessage { text, .. } if text == "Still completed"));
        assert!(matches!(suffix[1].kind, EventKind::RunCompleted { run_id } if run_id == run));
        resumed.close();
        fixture.stop().await
    }).await
}

#[tokio::test]
async fn cancellation_fences_a_late_model_result_from_the_replacement_run() -> TestResult {
    bounded(async {
        let mut fixture = Fixture::new().await?;
        let (client, mut events) = fixture.client().await?;
        fixture.configure(&client).await?;
        let session = client.create_session().await?;
        client.subscribe(session, 0).await?;
        let cancelled = client.start_run(session, "Cancel this".into()).await?;
        let late = fixture.next_request().await?;
        client.cancel_run(session, cancelled).await?;
        let mut committed = until_terminal(&mut events, cancelled).await?;
        assert_eq!(committed.len(), 5);
        assert!(matches!(committed[4].kind, EventKind::RunCancelled { run_id } if run_id == cancelled));
        let replacement = client.start_run(session, "Replace it".into()).await?;
        assert_ne!(cancelled, replacement);
        let fresh = fixture.next_request().await?;
        assert_eq!(fresh.body["messages"], json!([
            {"role":"user", "content":"Cancel this"}, {"role":"user", "content":"Replace it"}
        ]));
        // Await the attempted late write, even if cancellation closed its socket.
        let _ = late.release(final_response("obsolete result must never commit")).await?;
        fresh.respond(final_response("fresh result")).await?;
        committed.extend(until_terminal(&mut events, replacement).await?);
        contiguous(&committed, session, 1);
        assert_eq!(committed.len(), 10);
        assert_eq!(committed.iter().filter(|event| event.kind.terminal_run() == Some(cancelled)).count(), 1);
        assert!(matches!(&committed[8].kind, EventKind::AssistantMessage { run_id, text } if *run_id == replacement && text == "fresh result"));
        assert!(matches!(committed[9].kind, EventKind::RunCompleted { run_id } if run_id == replacement));
        let (observer, mut replay) = fixture.client().await?;
        assert_eq!(observer.subscribe(session, 4).await?, 10);
        assert_eq!(serde_json::to_value(read_events(&mut replay, 6).await?)?, serde_json::to_value(&committed[4..])?);
        assert_remote(client.cancel_run(session, cancelled).await, "not_active");
        observer.close();
        client.close();
        fixture.stop().await
    }).await
}

#[tokio::test]
async fn a_gated_session_does_not_block_another_session() -> TestResult {
    bounded(async {
        let mut fixture = Fixture::new().await?;
        let (client, mut events) = fixture.client().await?;
        fixture.configure(&client).await?;
        let slow_session = client.create_session().await?;
        let fast_session = client.create_session().await?;
        client.subscribe(slow_session, 0).await?;
        client.subscribe(fast_session, 0).await?;
        let slow_run = client.start_run(slow_session, "slow".into()).await?;
        let slow = fixture.next_request().await?;
        let fast_run = client.start_run(fast_session, "fast".into()).await?;
        let fast = fixture.next_request().await?;
        assert_eq!(fast.body["messages"][0]["content"], "fast");
        fast.respond(final_response("fast finished first")).await?;
        let mut committed = until_terminal(&mut events, fast_run).await?;
        assert!(matches!(committed.last().ok_or("missing fast terminal")?.kind, EventKind::RunCompleted { run_id } if run_id == fast_run));
        assert!(!committed.iter().any(|event| event.kind.terminal_run() == Some(slow_run)));
        assert_eq!(client.config().await?.revision, 1);
        slow.respond(final_response("slow finished second")).await?;
        committed.extend(until_terminal(&mut events, slow_run).await?);
        contiguous(&committed, slow_session, 1);
        contiguous(&committed, fast_session, 1);
        assert_eq!(committed.iter().filter(|event| event.session_id == slow_session).count(), 6);
        assert_eq!(committed.iter().filter(|event| event.session_id == fast_session).count(), 6);
        client.close();
        fixture.stop().await
    }).await
}

#[tokio::test]
async fn hosted_tool_can_make_a_nested_ordinary_request_on_the_same_client() -> TestResult {
    bounded(async {
        let mut fixture = Fixture::new().await?;
        let (client, mut events) = fixture.client().await?;
        let client = Arc::new(client);
        fixture.configure(&client).await?;
        let session = client.create_session().await?;
        client.subscribe(session, 0).await?;
        // A weak capture avoids a Client -> handler -> Client ownership cycle.
        let weak = Arc::downgrade(&client);
        let (executed, mut observed) = mpsc::channel(1);
        let tool = Tool::new(tool_definition(), move |arguments| {
            let weak = weak.clone();
            let executed = executed.clone();
            async move {
                let client = weak.upgrade().ok_or_else(|| {
                    moly_protocol::ProtocolError::new("test_closed", "test Client dropped")
                })?;
                let snapshot = client.config().await.map_err(|_| {
                    moly_protocol::ProtocolError::new("test_nested", "nested request failed")
                })?;
                let output = json!({"revision":snapshot.revision, "echo":arguments});
                executed.send(output.clone()).await.map_err(|_| {
                    moly_protocol::ProtocolError::new("test_closed", "test observer dropped")
                })?;
                Ok(output)
            }
        });
        let previous = client
            .register_tools(
                session,
                vec![Tool::new(tool_definition(), |_| async { Ok(Value::Null) })],
            )
            .await?;
        let executor = client.register_tools(session, vec![tool]).await?;
        assert_ne!(
            previous, executor,
            "replacing callbacks must retire prior execution authority"
        );
        let run = client.start_run(session, "Use client_echo".into()).await?;
        let request = fixture.next_request().await?;
        assert_eq!(request.body["tools"][1]["function"]["name"], "client_echo");
        request
            .respond(tool_response("client_echo", json!({"text":"duplex"})))
            .await?;
        let output = observed
            .recv()
            .await
            .ok_or("tool callback did not execute")?;
        assert_eq!(output, json!({"revision":1, "echo":{"text":"duplex"}}));
        let request = fixture.next_request().await?;
        assert_eq!(
            serde_json::from_str::<Value>(
                request.body["messages"][2]["content"]
                    .as_str()
                    .ok_or("missing remote tool output")?
            )?,
            output
        );
        request.respond(final_response("duplex completed")).await?;
        let committed = until_terminal(&mut events, run).await?;
        contiguous(&committed, session, 1);
        assert_eq!(committed.len(), 9);
        match (&committed[4].kind, &committed[5].kind) {
            (
                EventKind::ToolStarted { lease, .. },
                EventKind::ToolCompleted {
                    lease: completed, ..
                },
            ) => {
                assert_eq!(lease.executor_id, executor);
                assert_eq!(lease, completed);
            }
            _ => return Err("remote tool did not commit a matching result".into()),
        }
        assert!(matches!(committed[8].kind, EventKind::RunCompleted { run_id } if run_id == run));
        client.close();
        fixture.stop().await
    })
    .await
}

#[tokio::test]
async fn losing_the_assigned_executor_fails_work_but_preserves_the_session() -> TestResult {
    bounded(async {
        let mut fixture = Fixture::new().await?;
        let (client, mut events) = fixture.client().await?;
        fixture.configure(&client).await?;
        let session = client.create_session().await?;
        client.subscribe(session, 0).await?;
        let (executor, mut inbox) = fixture.raw().await?;
        executor.request("initialize", json!({"protocol_version":VERSION})).await?;
        executor.request("tools.register", serde_json::to_value(ToolsRegister { session_id:session, tools:vec![tool_definition()] })?).await?;
        let lost = client.start_run(session, "Use the disconnecting executor".into()).await?;
        fixture.next_request().await?.respond(tool_response("client_echo", json!({"text":"lost"}))).await?;
        assert!(matches!(inbox.recv().await, Some(Incoming::Request { method, .. }) if method == "tool.execute"));
        executor.close();
        let failed = until_terminal(&mut events, lost).await?;
        contiguous(&failed, session, 1);
        assert!(matches!(&failed.last().ok_or("missing terminal event")?.kind, EventKind::RunFailed { error, .. } if error.code == "executor_lost"));
        let next = client.start_run(session, "The session still exists".into()).await?;
        fixture.next_request().await?.respond(final_response("still alive")).await?;
        let recovered = until_terminal(&mut events, next).await?;
        contiguous(&recovered, session, failed.len() as u64 + 1);
        assert!(matches!(recovered.last().ok_or("missing terminal event")?.kind, EventKind::RunCompleted { run_id } if run_id == next));
        client.close();
        fixture.stop().await
    }).await
}

#[tokio::test]
async fn a_raw_executor_cannot_commit_a_mismatched_lease() -> TestResult {
    bounded(async {
        let mut fixture = Fixture::new().await?;
        let (client, mut events) = fixture.client().await?;
        fixture.configure(&client).await?;
        let session = client.create_session().await?;
        client.subscribe(session, 0).await?;
        let (raw, mut inbox) = fixture.raw().await?;
        raw.request("initialize", json!({"protocol_version":VERSION})).await?;
        let registered = raw.request("tools.register", serde_json::to_value(ToolsRegister { session_id: session, tools: vec![tool_definition()] })?).await?;
        let executor: ExecutorId = serde_json::from_value(registered["executor_id"].clone())?;
        let mut next_seq = 1;
        for output in [
            json!("must not commit"),
            json!({"error":{"code":"not_available", "message":"must not commit"}}),
        ] {
            let run = client.start_run(session, "Reject wrong authority".into()).await?;
            fixture.next_request().await?.respond(tool_response("client_echo", json!({"text":"wrong lease"}))).await?;
            let (id, request) = match inbox.recv().await.ok_or("raw executor disconnected")? {
                Incoming::Request { id, method, params } => {
                    assert_eq!(method, "tool.execute");
                    (id, serde_json::from_value::<ToolExecute>(params)?)
                }
                _ => return Err("expected reverse tool request".into()),
            };
            assert_eq!(request.session_id, session);
            assert_eq!(request.lease.executor_id, executor);
            assert_eq!(request.arguments, json!({"text":"wrong lease"}));
            let mut wrong = request.lease;
            wrong.generation += 1;
            raw.respond(id, Ok(serde_json::to_value(ToolResult { lease: wrong, output })?)).await?;
            let committed = until_terminal(&mut events, run).await?;
            contiguous(&committed, session, next_seq);
            assert_eq!(committed.len(), if next_seq == 1 { 6 } else { 5 });
            next_seq += committed.len() as u64;
            assert!(matches!(&committed.last().ok_or("missing terminal")?.kind, EventKind::RunFailed { run_id, error } if *run_id == run && error.code == "stale_tool_result"));
            assert!(!committed.iter().any(|event| matches!(event.kind, EventKind::ToolCompleted { .. } | EventKind::AssistantMessage { .. })));
        }
        raw.close();
        client.close();
        fixture.stop().await
    }).await
}

#[tokio::test]
async fn initialization_gates_commands_and_unknown_methods_are_correlated_errors() -> TestResult {
    bounded(async {
        let mut fixture = Fixture::new().await?;
        let (peer, _inbox) = fixture.raw().await?;
        assert_wire_remote(
            peer.request("config.get", Value::Null).await,
            "not_initialized",
        );
        assert_wire_remote(
            peer.request("unknown.method", Value::Null).await,
            "not_initialized",
        );
        assert_wire_remote(
            peer.request("initialize", json!({"protocol_version":VERSION + 1}))
                .await,
            "incompatible_version",
        );
        let initialized: Initialized = serde_json::from_value(
            peer.request("initialize", json!({"protocol_version":VERSION}))
                .await?,
        )?;
        let identity: ServerId = initialized.server_id;
        assert_eq!(identity, fixture.server.server_id);
        assert_eq!(initialized.role, "server");
        assert_eq!(initialized.protocol_version, VERSION);
        assert_wire_remote(
            peer.request("initialize", json!({"protocol_version":VERSION}))
                .await,
            "already_initialized",
        );
        assert_wire_remote(
            peer.request("unknown.method", Value::Null).await,
            "unknown_method",
        );
        let config: ConfigSnapshot =
            serde_json::from_value(peer.request("config.get", Value::Null).await?)?;
        assert_eq!(config.revision, 0);
        assert!(config.config.is_none());
        peer.close();
        fixture.stop().await
    })
    .await
}

#[path = "proposal.rs"]
mod proposal;
#[path = "virtual_read.rs"]
mod virtual_read;
