//! Guarded registrations through Agent Server and the scripted HTTP provider.
//! Even the declared mutations only record callback entry.

use super::*;
use crate::GuardedTool;
use moly_protocol::{ToolEffect, ToolRegistration};

fn marker(
    name: &'static str,
    effect: ToolEffect,
    max_output_bytes: u64,
    output: Value,
    calls: &mpsc::UnboundedSender<&'static str>,
) -> GuardedTool {
    let registration = ToolRegistration {
        definition: ToolDefinition {
            name: name.into(),
            ..tool_definition()
        },
        effect,
        max_output_bytes,
    };
    let calls = calls.clone();
    GuardedTool::new(registration, move |_| {
        let _ = calls.send(name);
        std::future::ready(Ok(output.clone()))
    })
}

async fn finish_batch(
    request: ProviderRequest,
    events: &mut Events,
    run: RunId,
    count: usize,
) -> Result<Vec<SessionEvent>, TestError> {
    request.respond(final_response("done")).await?;
    let committed = until_terminal(events, run).await?;
    assert_tool_leases(&committed, count);
    assert!(matches!(
        committed.last().map(|event| &event.kind),
        Some(EventKind::RunCompleted { .. })
    ));
    Ok(committed)
}

// Return exactly the transitions between the first inference and the failure.
async fn failed_batch(
    fixture: &mut Fixture,
    events: &mut Events,
    run: RunId,
    calls: &[(&str, &str, Value)],
    code: &str,
) -> Result<Vec<SessionEvent>, TestError> {
    until_model_call(events, run).await?;
    fixture
        .next_request()
        .await?
        .respond(tool_batch_response(calls))
        .await?;
    let mut committed = tokio::select! {
        result = until_terminal(events, run) => result?,
        _ = fixture.next_request() => return Err("unexpected HTTP continuation".into()),
    };
    assert!(fixture.requests.is_empty());
    assert!(matches!(committed.pop().ok_or("missing terminal")?.kind,
        EventKind::RunFailed { run_id, error } if run_id == run && error.code == code));
    Ok(committed)
}

#[tokio::test]
async fn guarded_batch_correlates_exact_bound_results_across_clients() -> TestResult {
    bounded(async {
        let mut fixture = Fixture::new().await?;
        let (reader, mut events) = fixture.client().await?;
        let (writer, _events) = fixture.client().await?;
        fixture.configure(&reader).await?;
        let session = reader.create_session().await?;
        reader.subscribe(session, 0).await?;
        let (calls, mut entries) = mpsc::unbounded_channel();
        let failure = json!({"error":{"code":"unavailable", "message":"not\navailable"}});
        let success = json!("é\\");
        let read = marker(
            "lookup", ToolEffect::ReadOnly, failure.to_string().len() as u64, failure.clone(), &calls,
        );
        let write = marker(
            "record", ToolEffect::Mutation, success.to_string().len() as u64, success.clone(), &calls,
        );
        let first = reader.register_guarded_tools(session, vec![read]).await?;
        let second = writer.register_guarded_tools(session, vec![write]).await?;
        assert_ne!(first, second);
        let invalid = marker("record", ToolEffect::ReadOnly, 0, json!(0), &calls);
        assert!(matches!(writer.register_guarded_tools(session, vec![invalid]).await,
            Err(crate::Error::Remote(err)) if err.code == "invalid_tool"));

        let run = reader.start_run(session, "mixed".into()).await?;
        let request = fixture.next_request().await?;
        // Neither a busy unregister nor a rejected replacement changes authority.
        assert!(matches!(writer.register_guarded_tools(session, vec![]).await,
            Err(crate::Error::Remote(err)) if err.code == "run_busy"));
        let tools = request.body["tools"].as_array().ok_or("missing tools")?;
        let definition = tool_definition();
        for name in ["lookup", "record"] {
            assert!(tools.contains(&json!({"type":"function", "function":{
                "name":name, "description":definition.description, "parameters":definition.input_schema
            }})));
        }
        request.respond(tool_batch_response(&[
            ("a", "lookup", json!({"text":"one"})),
            ("b", "record", json!({"text":"two"})),
        ])).await?;
        let request = fixture.next_request().await?;
        let messages = request.body["messages"].as_array().ok_or("missing messages")?;
        assert_eq!(messages.len(), 4);
        for (message, id, expected) in [(&messages[2], "a", failure), (&messages[3], "b", success)] {
            assert_tool_output(message, id, expected)?;
        }
        let committed = finish_batch(request, &mut events, run, 2).await?;
        let assignments: Vec<_> = committed.iter().filter_map(|event| match &event.kind {
            EventKind::ToolStarted { run_id, name, lease } if *run_id == run => Some((name.as_str(), lease.executor_id)),
            _ => None,
        }).collect();
        assert_eq!(assignments, [("lookup", first), ("record", second)]);
        assert_eq!(entries.try_recv()?, "lookup");
        assert_eq!(entries.try_recv()?, "record");
        assert!(entries.is_empty());
        fixture.stop().await
    }).await
}

#[tokio::test]
async fn mutation_refuses_unbounded_peers_before_either_order_starts() -> TestResult {
    bounded(async {
        let mut fixture = Fixture::new().await?;
        let (client, mut events) = fixture.client().await?;
        let (peer, _events) = fixture.client().await?;
        fixture.configure(&client).await?;
        let session = client.create_session().await?;
        client.subscribe(session, 0).await?;
        let (calls, mut entries) = mpsc::unbounded_channel();
        let mutation = marker("record", ToolEffect::Mutation, 1, json!(0), &calls);
        let original = client
            .register_guarded_tools(session, vec![mutation])
            .await?;
        // An ordinary replacement must not inherit the old bound for this name.
        let bounded_read = marker("client_echo", ToolEffect::ReadOnly, 1, json!(0), &calls);
        let old = peer
            .register_guarded_tools(session, vec![bounded_read])
            .await?;
        let observed = calls.clone();
        let ordinary = Tool::new(tool_definition(), move |_| {
            let _ = observed.send("ordinary");
            std::future::ready(Ok(json!(0)))
        });
        assert_ne!(old, peer.register_tools(session, vec![ordinary]).await?);

        let record = ("a", "record", json!({"text":"one"}));
        let hosted = ("b", "client_echo", json!({"text":"two"}));
        let local = ("c", "read_file", json!({"path":"missing.txt"}));
        for other in [hosted.clone(), local.clone()] {
            for batch in [[record.clone(), other.clone()], [other, record.clone()]] {
                let run = client.start_run(session, "mixed".into()).await?;
                let transitions =
                    failed_batch(&mut fixture, &mut events, run, &batch, "unbounded_result")
                        .await?;
                assert!(transitions.is_empty());
                assert!(entries.is_empty());
            }
        }

        // Same names, now without a mutation: both unbounded calls are allowed.
        let read = marker("record", ToolEffect::ReadOnly, 1, json!(0), &calls);
        assert_ne!(
            original,
            client.register_guarded_tools(session, vec![read]).await?
        );
        let run = client.start_run(session, "reads".into()).await?;
        fixture
            .next_request()
            .await?
            .respond(tool_batch_response(&[record, hosted, local]))
            .await?;
        finish_batch(fixture.next_request().await?, &mut events, run, 3).await?;
        assert_eq!(entries.try_recv()?, "record");
        assert_eq!(entries.try_recv()?, "ordinary");
        assert!(entries.is_empty());
        fixture.stop().await
    })
    .await
}

#[tokio::test]
async fn guarded_overflow_stops_before_commit_retry_or_later_calls() -> TestResult {
    bounded(async {
        let mut fixture = Fixture::new().await?;
        let (client, mut events) = fixture.client().await?;
        fixture.configure(&client).await?;
        for (effect, output) in [
            (ToolEffect::Mutation, json!("é\0")),
            (ToolEffect::ReadOnly, json!({"error":{"code":"missing", "message":"é\n"}})),
        ] {
            let session = client.create_session().await?;
            client.subscribe(session, 0).await?;
            let (calls, mut entries) = mpsc::unbounded_channel();
            let probe = marker("probe", ToolEffect::ReadOnly, 1, json!(0), &calls);
            let limit = output.to_string().len() as u64 - 1;
            let overflow = marker("overflow", effect, limit, output, &calls);
            let executor = client.register_guarded_tools(session, vec![probe, overflow]).await?;
            let run = client.start_run(session, "first".into()).await?;
            let batch = [
                ("a", "probe", json!({"text":"before"})),
                ("b", "overflow", json!({"text":"limit"})),
                ("c", "probe", json!({"text":"after"})),
            ];
            let transitions = failed_batch(&mut fixture, &mut events, run, &batch, "result_contract").await?;
            assert_eq!(transitions.len(), 3);
            assert_tool_leases(&transitions[..2], 1);
            assert!(matches!(&transitions[0].kind, EventKind::ToolStarted { name, .. } if name == "probe"));
            assert!(matches!(&transitions[2].kind, EventKind::ToolStarted { name, lease, .. }
                if name == "overflow" && lease.executor_id == executor));
            assert_eq!(entries.try_recv()?, "probe");
            assert_eq!(entries.try_recv()?, "overflow");
            assert!(entries.is_empty());

            let next = client.start_run(session, "next".into()).await?;
            let request = fixture.next_request().await?;
            assert!(request.body["messages"] == json!([
                {"role":"user", "content":"first"}, {"role":"user", "content":"next"}
            ]), "partial batch entered history");
            request.respond(tool_response("probe", json!({"text":"again"}))).await?;
            finish_batch(fixture.next_request().await?, &mut events, next, 1).await?;
            assert_eq!(entries.try_recv()?, "probe");
            assert!(entries.is_empty());
        }
        fixture.stop().await
    }).await
}
