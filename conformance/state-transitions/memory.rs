//! Actual SDK workspace, scripted model. Inspect the buffer independently of model claims.
use super::*;
use crate::MemoryWorkspace;

const PATH: &str = "notes.txt";
const BEFORE: &str = "ééé 🌱\r\nlast";
const AFTER: &str = "ééé 🌳\r\nend";

fn edits() -> Value {
    json!({"path":PATH,"edits":[
        {"oldText":"last","newText":"end"},
        {"oldText":"🌱","newText":"🌳"}
    ]})
}

#[tokio::test]
async fn delayed_approval_cannot_apply_after_identical_edit_and_undo() -> TestResult {
    bounded(async {
        let mut fixture = Fixture::with_args(&["--tools", "none"]).await?;
        let (reviewed, mut events) = fixture.client().await?;
        let (other, mut updates) = fixture.client().await?;
        fixture.configure(&reviewed).await?;
        let workspace = MemoryWorkspace::new(PATH, BEFORE)?;
        let a = reviewed.create_session().await?;
        reviewed.subscribe(a, 0).await?;
        let (pending, mut decisions) = mpsc::channel(1);
        let executor = reviewed
            .register_guarded_tools_with_approval(a, workspace.tools(), move |request, preview| {
                let (send, receive) = oneshot::channel();
                pending
                    .try_send((request, preview, send))
                    .expect("one review");
                async move { Ok(receive.await.expect("reviewer")) }
            })
            .await?;
        let b = other.create_session().await?;
        other.subscribe(b, 0).await?;
        other.register_guarded_tools(b, workspace.tools()).await?;
        let first = reviewed.start_run(a, "delayed".into()).await?;
        fixture
            .next_request()
            .await?
            .respond(tool_response("edit_file", edits()))
            .await?;
        let (call, preview, approve) = decisions.recv().await.ok_or("no review")?;
        assert_eq!(call.lease.executor_id, executor);
        assert!(call.arguments == edits());
        assert!(preview == Some(json!({"path":PATH,"version":1,"before":BEFORE,"after":AFTER})));

        // Neither the workspace lock nor the Server's other sessions are
        // held by approval. The bytes return to the original value (ABA).
        let second = other.start_run(b, "other".into()).await?;
        fixture
            .next_request()
            .await?
            .respond(tool_batch_response(&[
                ("same", "edit_file", edits()),
                (
                    "undo",
                    "edit_file",
                    json!({"path":PATH,"edits":[{"oldText":AFTER,"newText":BEFORE}]}),
                ),
            ]))
            .await?;
        let next = fixture.next_request().await?;
        for (i, id) in ["same", "undo"].into_iter().enumerate() {
            assert_tool_output(
                &next.body["messages"][2 + i],
                id,
                json!({"applied":true,"version":2+i}),
            )?;
        }
        next.respond(final_response("done")).await?;
        assert_tool_leases(&until_terminal(&mut updates, second).await?, 2);
        let restored = workspace.snapshot().await;
        assert!(restored.version == 3 && restored.content == BEFORE);
        approve
            .send(ToolApproval::Allow)
            .map_err(|_| "lost approval")?;
        let next = fixture.next_request().await?;
        assert_tool_output(
            &next.body["messages"][2],
            "call-1",
            json!({"error":{
                "code":"stale_snapshot", "message":"Document changed; reread before editing"
            }}),
        )?;
        next.respond(final_response("done")).await?;
        let ended = until_terminal(&mut events, first).await?;
        assert_tool_leases(&ended, 1);
        assert!(ended.iter().any(
            |e| matches!(&e.kind, EventKind::ToolCompleted { lease, .. } if *lease == call.lease)
        ));
        assert!(matches!(
            ended.last().map(|e| &e.kind),
            Some(EventKind::RunCompleted { .. })
        ));
        assert!(workspace.snapshot().await == restored && decisions.is_empty());
        fixture.stop().await
    })
    .await
}

#[tokio::test]
async fn corrects_a_conflict_edits_and_reads_back_only_the_buffer() -> TestResult {
    bounded(async {
        let mut fixture = Fixture::with_args(&["--tools", "none"]).await?;
        let (client, mut events) = fixture.client().await?;
        fixture.configure(&client).await?;
        let session = client.create_session().await?;
        client.subscribe(session, 0).await?;
        let workspace = MemoryWorkspace::new(PATH, BEFORE)?;
        let owner = client.register_guarded_tools(session, workspace.tools()).await?;
        let run = client.start_run(session, "repair".into()).await?;
        let request = fixture.next_request().await?;
        let tools = request.body["tools"].as_array().ok_or("no tools")?;
        assert_eq!(tools.len(), 2);
        for tool in tools {
            assert!(tool["function"]["description"].as_str()
                .is_some_and(|description| description.contains("in-memory")));
        }
        let mut conflict = edits();
        conflict["edits"][1]["oldText"] = json!("éé");
        request.respond(tool_batch_response(&[
            ("before", "read_file", json!({"path":PATH})),
            ("conflict", "edit_file", conflict),
        ])).await?;
        let next = fixture.next_request().await?;
        assert_tool_output(&next.body["messages"][2], "before", json!({"content":BEFORE}))?;
        assert_tool_output(&next.body["messages"][3], "conflict", json!({"error":{
            "code":"ambiguous_match","message":"Match is not unique; include more context"
        }}))?;
        let original = workspace.snapshot().await;
        assert!(original.version == 1 && original.content == BEFORE);
        next.respond(tool_batch_response(&[
            ("corrected", "edit_file", edits()),
            ("after", "read_file", json!({"path":PATH})),
        ])).await?;
        let next = fixture.next_request().await?;
        assert_tool_output(&next.body["messages"][5], "corrected", json!({"applied":true,"version":2}))?;
        assert_tool_output(&next.body["messages"][6], "after", json!({"content":AFTER}))?;
        next.respond(final_response("done")).await?;
        let ended = until_terminal(&mut events, run).await?;
        assert_tool_leases(&ended, 4);
        assert!(ended.iter().all(|event| !matches!(&event.kind, EventKind::ToolStarted { lease, .. } if lease.executor_id != owner)));
        assert!(matches!(ended.last().map(|e| &e.kind), Some(EventKind::RunCompleted { .. })));
        let current = workspace.snapshot().await;
        assert!(current.path == PATH && current.version == 2 && current.content == AFTER);
        assert!(!fixture.directory.path().join(PATH).try_exists()?);
        fixture.stop().await
    }).await
}
