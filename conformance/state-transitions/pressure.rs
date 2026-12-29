//! Characterize when harmless callbacks run, not when a mutation would be safe.

use super::*;
use std::sync::atomic::{AtomicUsize, Ordering};

// Each fits its own IPC frame. Together they fill MPP even before the envelope:
// JSON escapes each backslash in the 64 KiB user message as two bytes.
fn large_input() -> String {
    "\\".repeat(64 * 1024)
}

fn large_result() -> Value {
    Value::String("x".repeat(896 * 1024))
}

fn check_large_result(request: &ProviderRequest) -> TestResult {
    let result = &request.body["messages"][2];
    assert!(result["role"] == "tool" && result["tool_call_id"] == "call-1");
    // The HTTP provider encodes the JSON output as a string, unlike MPP.
    let expected = serde_json::to_string(&large_result())?;
    assert!(result["content"] == expected, "hosted result changed");
    Ok(())
}

async fn counted_session(
    client: &Client,
    first_result: Value,
) -> Result<(SessionId, Arc<AtomicUsize>), TestError> {
    let session = client.create_session().await?;
    client.subscribe(session, 0).await?;
    let count = Arc::new(AtomicUsize::new(0));
    let entries = count.clone();
    let tool = Tool::new(tool_definition(), move |arguments| {
        let ordinal = entries.fetch_add(1, Ordering::SeqCst) + 1;
        let output = if ordinal == 1 {
            first_result.clone()
        } else {
            json!(ordinal)
        };
        async move {
            let requested = arguments["text"].as_str().and_then(|s| s.parse().ok());
            if requested != Some(ordinal) {
                return Err(moly_protocol::ProtocolError::new(
                    "unexpected_call",
                    "out of order",
                ));
            }
            Ok(output)
        }
    });
    client.register_tools(session, vec![tool]).await?;
    Ok((session, count))
}

async fn expect_failure(
    fixture: &mut Fixture,
    events: &mut Events,
    run: RunId,
    code: &str,
    steps: usize,
    calls: usize,
) -> Result<Vec<SessionEvent>, TestError> {
    let committed = tokio::select! {
        result = until_terminal(events, run) => result?,
        _ = fixture.next_request() => return Err("unexpected HTTP continuation".into()),
    };
    assert!(fixture.requests.is_empty());
    assert_tool_leases(&committed, calls);
    let started = committed.iter().filter(
        |event| matches!(event.kind, EventKind::ModelCallStarted { run_id, .. } if run_id == run),
    );
    assert_eq!(started.count(), steps);
    assert!(
        !committed
            .iter()
            .any(|event| matches!(event.kind, EventKind::AssistantMessage { .. }))
    );
    assert!(matches!(&committed.last().ok_or("missing terminal")?.kind,
        EventKind::RunFailed { run_id, error } if *run_id == run && error.code == code));
    Ok(committed)
}

async fn complete(request: ProviderRequest, events: &mut Events, run: RunId) -> TestResult {
    request.respond(final_response("ok")).await?;
    let committed = until_terminal(events, run).await?;
    assert!(matches!(committed.last().ok_or("missing terminal")?.kind,
        EventKind::RunCompleted { run_id } if run_id == run));
    Ok(())
}

async fn check_follow_up(
    client: &Client,
    session: SessionId,
    fixture: &mut Fixture,
    events: &mut Events,
    original: &str,
) -> TestResult {
    let next = client.start_run(session, "next".into()).await?;
    let request = fixture.next_request().await?;
    let expected = json!([
        {"role":"user", "content":original},
        {"role":"user", "content":"next"},
    ]);
    assert!(
        request.body["messages"] == expected,
        "unexpected history after failure"
    );
    complete(request, events, next).await
}

#[tokio::test]
async fn oversized_continuation_does_not_retry_or_promote_the_hosted_batch() -> TestResult {
    bounded(async {
        let mut fixture = Fixture::new().await?;
        let (client, mut events) = fixture.client().await?;
        fixture.configure(&client).await?;
        let (session, count) = counted_session(&client, large_result()).await?;
        let run = client.start_run(session, large_input()).await?;
        let request = fixture.next_request().await?;
        assert!(request.body["messages"][0]["content"] == large_input());
        // The first result alone exhausts the remaining space. Observe whether
        // the second assignment still enters the callback before the next step.
        request
            .respond(tool_batch_response(&[
                ("bulk", "client_echo", json!({"text":"1"})),
                ("tail", "client_echo", json!({"text":"2"})),
            ]))
            .await?;
        let events_before_failure = expect_failure(
            &mut fixture,
            &mut events,
            run,
            "provider_request_too_large",
            2,
            2,
        )
        .await?;
        let order: Vec<_> = events_before_failure
            .iter()
            .filter_map(|e| match e.kind {
                EventKind::ModelCallStarted { run_id, .. } if run_id == run => Some("model"),
                EventKind::ToolCompleted { run_id, .. } if run_id == run => Some("result"),
                _ => None,
            })
            .collect();
        assert_eq!(order, ["model", "result", "result", "model"]);
        assert_eq!(count.load(Ordering::SeqCst), 2);

        check_follow_up(&client, session, &mut fixture, &mut events, &large_input()).await?;
        assert_eq!(count.load(Ordering::SeqCst), 2);
        client.close();
        fixture.stop().await
    })
    .await
}

#[tokio::test]
async fn accepted_input_can_exhaust_promoted_context_but_fits_a_fresh_session() -> TestResult {
    bounded(async {
        let mut fixture = Fixture::new().await?;
        let (client, mut events) = fixture.client().await?;
        fixture.configure(&client).await?;
        let (session, count) = counted_session(&client, large_result()).await?;
        let run = client.start_run(session, "start".into()).await?;
        let request = fixture.next_request().await?;
        request
            .respond(tool_response("client_echo", json!({"text":"1"})))
            .await?;
        let request = fixture.next_request().await?;
        check_large_result(&request)?;
        complete(request, &mut events, run).await?;

        // Control: a short message fits alongside the entire promoted result.
        let short = client.start_run(session, "ok".into()).await?;
        let request = fixture.next_request().await?;
        check_large_result(&request)?;
        assert!(request.body["messages"][4]["content"] == "ok");
        complete(request, &mut events, short).await?;
        assert_eq!(count.load(Ordering::SeqCst), 1);

        // The second submission would fit if the first failed run lost its input.
        for input in [large_input(), "ok".into()] {
            let run = client.start_run(session, input.clone()).await?;
            let committed = expect_failure(
                &mut fixture,
                &mut events,
                run,
                "provider_request_too_large",
                1,
                0,
            )
            .await?;
            assert!(matches!(
                &committed[0].kind, EventKind::MessageAccepted { message } if message == &input
            ));
            assert_eq!(count.load(Ordering::SeqCst), 1);
        }
        let fresh = client.create_session().await?;
        client.subscribe(fresh, 0).await?;
        let run = client.start_run(fresh, large_input()).await?;
        let request = fixture.next_request().await?;
        assert!(request.body["messages"] == json!([{"role":"user", "content":large_input()}]));
        complete(request, &mut events, run).await?;
        assert_eq!(count.load(Ordering::SeqCst), 1);
        client.close();
        fixture.stop().await
    })
    .await
}

#[tokio::test]
async fn step_sixteen_runs_the_callback_once_without_a_continuation() -> TestResult {
    bounded(async {
        let mut fixture = Fixture::new().await?;
        let (client, mut events) = fixture.client().await?;
        fixture.configure(&client).await?;
        let (session, count) = counted_session(&client, json!(1)).await?;
        let run = client.start_run(session, "start".into()).await?;
        for step in 1..=16 {
            let request = fixture.next_request().await?;
            assert_eq!(count.load(Ordering::SeqCst), step - 1);
            request
                .respond(tool_response(
                    "client_echo",
                    json!({"text":step.to_string()}),
                ))
                .await?;
        }
        expect_failure(&mut fixture, &mut events, run, "step_limit", 16, 16).await?;
        assert_eq!(count.load(Ordering::SeqCst), 16);
        check_follow_up(&client, session, &mut fixture, &mut events, "start").await?;
        assert_eq!(count.load(Ordering::SeqCst), 16);
        client.close();
        fixture.stop().await
    })
    .await
}
