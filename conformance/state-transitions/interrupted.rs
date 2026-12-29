//! An assigned tool can act without a result ever reaching the model.
use super::*;
use moly_client::{
    Tool,
    protocol::{EventKind, ToolDefinition},
};
use std::sync::Arc;
use tokio::sync::{Notify, mpsc};

#[derive(Clone, Copy)]
enum Interruption {
    Cancel,
    LoseReply,
    FailContinuation,
}

async fn interrupted(how: Interruption) -> Result<(), TestError> {
    tokio::time::timeout(Duration::from_secs(15), exercise(how)).await?
}

async fn exercise(how: Interruption) -> Result<(), TestError> {
    let (directory, endpoint, mut server, listener, executor) = fixture(true).await?;
    let mut cli = Cli::spawn(&endpoint, directory.path())?;
    cli.prompt().await?;
    cli.send("begin\n").await?;
    let (_, stream) = request(&listener).await?;
    let session = cli.session(&server).await?;
    respond(stream, 200, "ready").await?;
    assert_eq!(cli.prompt().await?, "ready\nmoly> ");
    let (observer, mut events) = Client::connect(&endpoint).await?;
    observer.subscribe(session, 0).await?;

    let definition = ToolDefinition {
        name: "private_marker".into(),
        description: "fixture".into(),
        input_schema: json!({"type":"object"}),
    };
    let release = Arc::new(Notify::new());
    let gate = release.clone();
    let (entered, mut entries) = mpsc::channel(2);
    let (effect, mut effects) = mpsc::channel(2);
    let tool = Tool::new(definition, move |_| {
        let gate = gate.clone();
        let effect = effect.clone();
        entered.try_send(()).expect("entry receiver");
        async move {
            gate.notified().await;
            // Harmless stand-in for an effect that cancelling the run cannot undo.
            effect.try_send(()).expect("effect receiver");
            if matches!(how, Interruption::LoseReply) {
                std::future::pending::<()>().await;
            }
            Ok(json!("private-result"))
        }
    });
    executor.register_tools(session, vec![tool]).await?;
    cli.send("private-task\n").await?;
    let (_, stream) = request(&listener).await?;
    respond_body(
        stream,
        200,
        json!({"choices":[{"finish_reason":"tool_calls", "message":{
            "role":"assistant", "tool_calls":[{"id":"one", "type":"function", "function":{
                "name":"private_marker", "arguments":"{}"
            }}]
        }}]}),
    )
    .await?;
    entries.recv().await.ok_or("callback was not entered")?;
    let run = loop {
        if let EventKind::ToolStarted { run_id, .. } =
            events.recv().await.ok_or("missing assignment")?.kind
        {
            break run_id;
        }
    };
    if matches!(how, Interruption::Cancel) {
        observer.cancel_run(session, run).await?;
        assert!(
            matches!(events.recv().await.ok_or("missing cancellation")?.kind,
                EventKind::RunCancelled { run_id } if run_id == run)
        );
    }
    release.notify_one();
    effects.recv().await.ok_or("callback did not act")?;
    let expected = match how {
        Interruption::Cancel => "run cancelled",
        Interruption::LoseReply => {
            executor.close();
            "run failed: executor_lost:"
        }
        Interruption::FailContinuation => {
            let (body, stream) = request(&listener).await?;
            assert!(body["messages"][4]["role"] == "tool");
            respond(stream, 500, "private-body").await?;
            "run failed: provider_error:"
        }
    };
    assert_eq!(cli.prompt().await?, "moly> ");
    let diagnostic = cli.diagnostic().await?;
    assert!(diagnostic.starts_with(expected));
    assert!(!diagnostic.contains("private"));

    // Only the next user turn may resume inference. The warning must not stick.
    cli.send("next\n").await?;
    let (body, stream) = request(&listener).await?;
    assert!(
        body["messages"]
            == json!([
                {"role":"user", "content":"begin"}, {"role":"assistant", "content":"ready"},
                {"role":"user", "content":"private-task"}, {"role":"user", "content":"next"}
            ])
    );
    respond(stream, 500, "private-body").await?;
    let (stdout, stderr) = cli.finish().await?;
    assert_eq!(stdout, "moly> ");
    assert!(stderr.starts_with("run failed: provider_error:") && stderr.lines().count() == 1);
    assert!(!stderr.contains("private") && !stderr.contains("before repeating"));
    // Observe through the following terminal event, not just until cancellation.
    let mut completions = 0;
    loop {
        let kind = events
            .recv()
            .await
            .ok_or("missing follow-up terminal")?
            .kind;
        match kind {
            EventKind::ToolStarted { .. } => return Err("unexpected tool retry".into()),
            EventKind::ToolCompleted { run_id, .. } if run_id == run => completions += 1,
            EventKind::RunFailed { run_id, .. } if run_id != run => break,
            _ => {}
        }
    }
    assert_eq!(
        completions,
        usize::from(matches!(how, Interruption::FailContinuation))
    );
    assert!(entries.is_empty() && effects.is_empty());
    executor.close();
    observer.close();
    server.stop().await?;
    assert!(diagnostic.contains("Check for tool effects before repeating the action"));
    Ok(())
}

#[tokio::test]
async fn cancelled_run_can_still_have_a_late_effect() -> Result<(), TestError> {
    interrupted(Interruption::Cancel).await
}

#[tokio::test]
async fn executor_loss_does_not_prove_the_tool_did_nothing() -> Result<(), TestError> {
    interrupted(Interruption::LoseReply).await
}

#[tokio::test]
async fn failed_continuation_does_not_undo_a_completed_tool() -> Result<(), TestError> {
    interrupted(Interruption::FailContinuation).await
}
