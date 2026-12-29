//! The owning Client selects the workspace. An unavailable buffer is never a disk read.
use super::*;
use crate::GuardedTool;
use moly_protocol::{ToolEffect, ToolRegistration, workspace};

fn buffer(text: &'static str) -> GuardedTool {
    virtual_file(text.as_bytes().to_owned())
}

fn virtual_file(contents: Vec<u8>) -> GuardedTool {
    GuardedTool::new(
        ToolRegistration {
            definition: workspace::read_file(),
            effect: ToolEffect::ReadOnly,
            max_output_bytes: workspace::MAX_READ_OUTPUT_BYTES,
        },
        move |args| {
            let output = match workspace::path_argument(&args) {
                None => failure("invalid_params"),
                Some("notes.txt") if contents.len() as u64 > workspace::MAX_FILE_BYTES => {
                    failure("tool_result_too_large")
                }
                Some("notes.txt") => match str::from_utf8(&contents) {
                    Ok(text) => json!({"content":text}),
                    Err(_) => failure("tool_invalid_utf8"),
                },
                Some(_) => failure("tool_file_not_found"),
            };
            std::future::ready(Ok(output))
        },
    )
}

fn failure(code: &str) -> Value {
    json!({"error":{"code":code,"message":"Cannot read file"}})
}

// The adapter supplies bytes, not expected results. Both routes receive the
// same calls through Provider -> Server -> Executor -> Provider.
#[tokio::test]
async fn whole_file_contract_matches_bundled_and_hosted_readers() -> TestResult {
    bounded(async {
        const LIMIT: usize = 64 * 1024;
        for hosted in [false, true] {
            let mut fixture =
                Fixture::with_args(if hosted { &["--tools", "none"] } else { &[] }).await?;
            let (client, mut events) = fixture.client().await?;
            fixture.configure(&client).await?;
            for (contents, error) in [
                ("🌱\r\nlast".as_bytes().to_vec(), None),
                (vec![], None),
                (vec![0; LIMIT], None),
                (vec![b'a'; LIMIT + 1], Some("tool_result_too_large")),
                (vec![0xff], Some("tool_invalid_utf8")),
            ] {
                let session = client.create_session().await?;
                client.subscribe(session, 0).await?;
                if hosted {
                    client
                        .register_guarded_tools(session, vec![virtual_file(contents.clone())])
                        .await?;
                } else {
                    tokio::fs::write(fixture.directory.path().join("notes.txt"), &contents).await?;
                }
                let run = client.start_run(session, "read".into()).await?;
                let request = fixture.next_request().await?;
                let read = &request.body["tools"][0]["function"];
                let expected = workspace::read_file();
                assert_eq!(read["name"], expected.name);
                assert_eq!(read["parameters"], expected.input_schema);
                let cases = [
                    (
                        "missing",
                        json!({"path":"missing.txt"}),
                        Some("tool_file_not_found"),
                    ),
                    (
                        "extra",
                        json!({"path":"notes.txt","other":true}),
                        Some("invalid_params"),
                    ),
                    ("null", json!({"path":null}), Some("invalid_params")),
                    ("nul", json!({"path":"notes.txt\0"}), Some("invalid_params")),
                    ("empty", json!({"path":""}), Some("invalid_params")),
                    ("read", json!({"path":"notes.txt"}), error),
                ];
                let calls: Vec<_> = cases
                    .iter()
                    .map(|(id, args, _)| (*id, "read_file", args.clone()))
                    .collect();
                request.respond(tool_batch_response(&calls)).await?;
                let next = fixture.next_request().await?;
                let messages = next.body["messages"].as_array().ok_or("no continuation")?;
                assert_eq!(messages.len(), 2 + cases.len());
                for ((id, _, error), message) in cases.iter().zip(&messages[2..]) {
                    assert_eq!(message["role"], "tool");
                    assert_eq!(message["tool_call_id"], *id);
                    let raw = message["content"].as_str().ok_or("no result")?;
                    assert!(raw.len() as u64 <= workspace::MAX_READ_OUTPUT_BYTES);
                    let result: Value = serde_json::from_str(raw)?;
                    if let Some(code) = error {
                        assert_eq!(result["error"]["code"], *code);
                        assert!(
                            result["error"]["message"]
                                .as_str()
                                .is_some_and(|s| !s.is_empty())
                        );
                        assert!(result.get("content").is_none());
                    } else {
                        assert!(result == json!({"content":str::from_utf8(&contents)?}));
                        if contents.len() == LIMIT {
                            assert_eq!(raw.len() as u64, workspace::MAX_READ_OUTPUT_BYTES);
                        }
                    }
                }
                next.respond(final_response("done")).await?;
                let ended = until_terminal(&mut events, run).await?;
                assert_tool_leases(&ended, cases.len());
                assert!(matches!(
                    ended.last().map(|e| &e.kind),
                    Some(EventKind::RunCompleted { .. })
                ));
            }
            fixture.stop().await?;
        }
        Ok(())
    })
    .await
}

#[tokio::test]
async fn read_file_can_follow_session_buffers_without_falling_back_to_disk() -> TestResult {
    bounded(async {
        let mut fixture = Fixture::with_args(&["--tools", "none"]).await?;
        let path = fixture.directory.path().join("notes.txt");
        tokio::fs::write(&path, "on disk").await?;
        let (driver, mut events) = fixture.client().await?;
        let (editor, _events) = fixture.client().await?;
        fixture.configure(&driver).await?;
        let first = driver.create_session().await?;
        let second = driver.create_session().await?;
        let a = editor.register_guarded_tools(first, vec![buffer("first buffer")]).await?;
        let b = editor.register_guarded_tools(second, vec![buffer("second buffer")]).await?;
        assert_remote(driver.register_guarded_tools(first, vec![buffer("other")]).await, "invalid_tool");

        for (session, owner, text) in [(second, b, "second buffer"), (first, a, "first buffer")] {
            driver.subscribe(session, 0).await?;
            let run = driver.start_run(session, "read".into()).await?;
            let request = fixture.next_request().await?;
            let tools = request.body["tools"].as_array().ok_or("missing tools")?;
            assert_eq!(tools.len(), 1);
            assert_eq!(tools[0]["function"]["name"], "read_file");
            request.respond(tool_response("read_file", json!({"path":"notes.txt"}))).await?;
            let request = fixture.next_request().await?;
            assert_tool_output(&request.body["messages"][2], "call-1", json!({"content":text}))?;
            request.respond(final_response("done")).await?;
            let ended = until_terminal(&mut events, run).await?;
            assert_tool_leases(&ended, 1);
            assert!(ended.iter().any(|e| matches!(&e.kind, EventKind::ToolStarted { lease, .. } if lease.executor_id == owner)));
            assert!(matches!(ended.last().map(|e| &e.kind), Some(EventKind::RunCompleted { .. })));
        }

        // The registration is still advertised when the owner disappears.
        // Disconnect after callback entry, so the observation is deterministic.
        let (entered, mut observed) = mpsc::channel(1);
        let blocked = Tool::new(workspace::read_file(), move |_| {
            entered.try_send(()).expect("one assignment");
            std::future::pending()
        });
        let replaced = editor.register_tools(first, vec![blocked]).await?;
        assert_ne!(replaced, a);
        let run = driver.start_run(first, "again".into()).await?;
        fixture.next_request().await?.respond(tool_response("read_file", json!({"path":"notes.txt"}))).await?;
        observed.recv().await.ok_or("no assignment")?;
        editor.close();
        let ended = until_terminal(&mut events, run).await?;
        assert!(matches!(ended.last().map(|e| &e.kind), Some(EventKind::RunFailed { error, .. }) if error.code == "executor_lost"));
        assert!(!ended.iter().any(|e| matches!(e.kind, EventKind::ToolCompleted { .. })));
        assert!(fixture.requests.is_empty());
        assert!(tokio::fs::read(path).await? == b"on disk");
        fixture.stop().await
    }).await
}
