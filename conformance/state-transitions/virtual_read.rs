//! The owning Client selects the workspace. An unavailable buffer is never a disk read.
use super::*;
use crate::GuardedTool;
use moly_protocol::{ToolEffect, ToolRegistration, workspace};

fn buffer(text: &'static str) -> GuardedTool {
    GuardedTool::new(
        ToolRegistration {
            definition: workspace::read_file(),
            effect: ToolEffect::ReadOnly,
            max_output_bytes: 128,
        },
        move |args| async move {
            Ok(if args == json!({"path":"notes.txt"}) {
                json!({"content":text})
            } else {
                json!({"error":{"code":"tool_file_not_found","message":"Requested file was not found"}})
            })
        },
    )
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
