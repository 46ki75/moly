//! Session-owned inputs through two SDK connections and gated, local inference.
use super::*;
use crate::Update;
use moly_protocol::{
    MessageId, MessageMode,
    MessageMode::{FollowUp, Steer},
    MessageReceipt, MessageSend,
    MessageState::{self, Canceled, Delivered, Held, Queued, TargetEnded},
};

fn input(
    session_id: SessionId,
    mode: MessageMode,
    text: &str,
    expected_run_id: Option<RunId>,
) -> MessageSend {
    MessageSend {
        session_id,
        mode,
        message: text.into(),
        expected_run_id,
    }
}

async fn queue(client: &Client, request: MessageSend) -> Result<MessageId, TestError> {
    let session = request.session_id;
    let receipt = client.send_message(request).await?;
    assert_eq!(receipt.session_id, session);
    assert_eq!(receipt.state, Queued);
    Ok(receipt.message_id)
}

fn transitions(receipts: &[MessageReceipt], session: SessionId) -> Vec<(MessageId, MessageState)> {
    receipts
        .iter()
        .enumerate()
        .map(|(index, receipt)| {
            assert_eq!(receipt.session_id, session);
            assert_eq!(receipt.revision, index as u64 + 1);
            (receipt.message_id, receipt.state)
        })
        .collect()
}

fn user(text: &str) -> Value {
    json!({"role":"user", "content":text})
}

fn assistant(text: &str) -> Value {
    json!({"role":"assistant", "content":text})
}

async fn model(fixture: &mut Fixture, expected: &[Value]) -> Result<ProviderRequest, TestError> {
    let request = fixture.next_request().await?;
    let messages = request.body["messages"]
        .as_array()
        .ok_or("missing messages")?;
    // Don't include prompts, tool results or the HTTP body in assertion failures.
    assert!(messages == expected, "unexpected model history");
    Ok(request)
}

fn accepted(events: &[SessionEvent], expected: &[&str]) {
    let messages = events.iter().filter_map(|event| match &event.kind {
        EventKind::MessageAccepted { message } => Some(message.as_str()),
        _ => None,
    });
    assert!(
        messages.eq(expected.iter().copied()),
        "unexpected accepted inputs"
    );
}

async fn echo_session(client: &Client) -> Result<SessionId, TestError> {
    let session = client.create_session().await?;
    client.subscribe(session, 0).await?;
    let echo = Tool::new(tool_definition(), |args| async move { Ok(args) });
    client.register_tools(session, vec![echo]).await?;
    Ok(session)
}

async fn echo_batch(
    request: ProviderRequest,
    history: &mut Vec<Value>,
    ids: &[&str],
) -> TestResult {
    let calls: Vec<_> = ids
        .iter()
        .map(|&id| (id, "client_echo", json!({"text":id})))
        .collect();
    let response = tool_batch_response(&calls);
    history.push(response["choices"][0]["message"].clone());
    for (id, _, args) in calls {
        history.push(
            json!({"role":"tool", "tool_call_id":id, "content":serde_json::to_string(&args)?}),
        );
    }
    request.respond(response).await
}

#[tokio::test]
async fn one_steer_per_complete_batch_then_separate_runs_in_priority_order() -> TestResult {
    bounded(async {
        let mut fixture = Fixture::with_args(&["--tools", "none"]).await?;
        let (client, mut events) = fixture.client().await?;
        let (other, _updates) = fixture.client().await?;
        fixture.configure(&client).await?;
        let session = echo_session(&client).await?;
        let run = client.start_run(session, "initial".into()).await?;
        let mut history = vec![user("initial")];
        let mut request = model(&mut fixture, &history).await?;
        let mut committed = until_model_call(&mut events, run).await?;
        let mut second_config = fixture.config()?;
        second_config.provider.options["model"] = json!("queued-model");
        other.apply_config(1, second_config).await?;
        let a = queue(&other, input(session, FollowUp, "later A", None)).await?;
        let first = queue(&client, input(session, Steer, "first", Some(run))).await?;
        let b = queue(&client, input(session, FollowUp, "later B", None)).await?;
        let second = queue(&other, input(session, Steer, "second", None)).await?;
        let third = queue(&other, input(session, Steer, "third", None)).await?;
        let last = queue(&other, input(session, Steer, "never redirect", Some(run))).await?;
        // Queued runs must not be redirected by another Client's config update.
        let mut changed = fixture.config()?;
        changed.provider.options["model"] = json!("other");
        other.apply_config(2, changed).await?;
        other.close();

        let mut expected = vec![
            (a, Queued),
            (first, Queued),
            (b, Queued),
            (second, Queued),
            (third, Queued),
            (last, Queued),
        ];
        for (id, text, calls) in [(first, "first", ["a", "b"]), (second, "second", ["c", "d"])] {
            echo_batch(request, &mut history, &calls).await?;
            history.push(user(text));
            request = model(&mut fixture, &history).await?;
            let mut batch = read_events(&mut events, 5).await?;
            let Some(Update::Message(receipt)) = events.recv_update().await else {
                return Err("expected steering receipt before continuation".into());
            };
            assert_eq!(receipt.message_id, id);
            assert_eq!(receipt.state, Delivered { run_id: run });
            let Some(Update::Session(step)) = events.recv_update().await else {
                return Err("expected continuation after steering".into());
            };
            assert!(matches!(step.kind, EventKind::ModelCallStarted {run_id,..} if run_id==run));
            batch.push(step);
            assert_tool_leases(&batch, 2);
            accepted(&batch, &[text]);
            assert_eq!(batch.len(), 6);
            assert!(matches!(batch[4].kind, EventKind::MessageAccepted { .. }));
            committed.extend(batch);
            expected.push((id, Delivered { run_id: run }));
            let snapshot = client.list_pending(session).await?;
            assert_eq!(snapshot.active_run_id, Some(run));
            assert_eq!(transitions(&snapshot.recent, session), expected);
        }
        request.respond(final_response("done")).await?;
        committed.extend(until_terminal(&mut events, run).await?);
        expected.push((last, TargetEnded { run_id: run }));
        let mut runs = vec![run];
        for (id, text) in [(third, "third"), (a, "later A"), (b, "later B")] {
            history.extend([assistant("done"), user(text)]);
            let request = fixture
                .requests
                .recv()
                .await
                .ok_or("missing queued model step")?;
            assert_eq!(request.body["model"], "queued-model");
            assert!(request.body["messages"].as_array() == Some(&history));
            let snapshot = client.list_pending(session).await?;
            let run_id = snapshot.active_run_id.ok_or("missing automatic run")?;
            assert!(!runs.contains(&run_id));
            runs.push(run_id);
            expected.push((id, Delivered { run_id }));
            assert_eq!(transitions(&snapshot.recent, session), expected);
            request.respond(final_response("done")).await?;
            let next = until_terminal(&mut events, run_id).await?;
            accepted(&next, &[text]);
            assert_eq!(next.len(), 5);
            assert!(matches!(next[1].kind,
                EventKind::RunStarted { run_id: started, config_revision:2 } if started == run_id));
            assert!(matches!(next[4].kind, EventKind::RunCompleted { .. }));
            committed.extend(next);
        }
        contiguous(&committed, session, 1);
        let snapshot = client.list_pending(session).await?;
        assert!(snapshot.active_run_id.is_none());
        assert_eq!(snapshot.pending.len(), 1);
        assert!(snapshot.pending[0].held && snapshot.pending[0].message_id == last);
        assert_eq!(snapshot.revision, expected.len() as u64);
        fixture.stop().await
    })
    .await
}

// Give the same relative path a different meaning at each revision.
async fn marker_workspace(fixture: &Fixture, client: &Client, revision: u64) -> TestResult {
    let dir = fixture.directory.path().join(revision.to_string());
    tokio::fs::create_dir(&dir).await?;
    tokio::fs::write(dir.join("marker.txt"), revision.to_string()).await?;
    let mut config = fixture.config()?;
    config.workspace = dir.to_str().ok_or("non-UTF-8 fixture")?.to_owned();
    assert_eq!(
        client.apply_config(revision - 1, config).await?.revision,
        revision
    );
    Ok(())
}

#[tokio::test]
async fn untargeted_steer_uses_the_workspace_of_the_run_that_receives_it() -> TestResult {
    bounded(async {
        let mut fixture = Fixture::new().await?;
        let (client, mut events) = fixture.client().await?;
        let (other, _updates) = fixture.client().await?;
        let session = client.create_session().await?;
        client.subscribe(session, 0).await?;

        marker_workspace(&fixture, &other, 1).await?;
        let initial = client.start_run(session, "initial".into()).await?;
        let first = model(&mut fixture, &[user("initial")]).await?;
        marker_workspace(&fixture, &other, 2).await?;
        let head = queue(&client, input(session, Steer, "next", None)).await?;
        marker_workspace(&fixture, &other, 3).await?;
        let tail = queue(&client, input(session, Steer, "join", None)).await?;
        marker_workspace(&fixture, &other, 4).await?;

        first.respond(final_response("done")).await?;
        let mut committed = until_terminal(&mut events, initial).await?;
        let expected = [user("initial"), assistant("done"), user("next")];
        let mut request = model(&mut fixture, &expected).await?;
        let receiving = client
            .list_pending(session)
            .await?
            .active_run_id
            .ok_or("missing queued run")?;
        assert_ne!(initial, receiving);
        // The first queued steer started a new run. The second joins that
        // run after the first read, without changing its tool root.
        for call in ["before", "after"] {
            let read = (call, "read_file", json!({"path":"marker.txt"}));
            request.respond(tool_batch_response(&[read])).await?;
            request = fixture.next_request().await?;
            let messages = request.body["messages"]
                .as_array()
                .ok_or("missing model history")?;
            let mut last = messages.iter().rev();
            if call == "before" {
                assert!(last.next() == Some(&user("join")));
            }
            let result = last.next().ok_or("missing tool result")?;
            assert_tool_output(result, call, json!({"content":"2"}))?;
        }
        let pending = client.list_pending(session).await?;
        assert!(pending.pending.is_empty());
        assert_eq!(
            transitions(&pending.recent, session),
            [
                (head, Queued),
                (tail, Queued),
                (head, Delivered { run_id: receiving }),
                (tail, Delivered { run_id: receiving }),
            ]
        );
        request.respond(final_response("finished")).await?;
        let second = until_terminal(&mut events, receiving).await?;
        assert!(matches!(second[1].kind,
            EventKind::RunStarted { run_id, config_revision: 2 } if run_id == receiving));
        assert!(matches!(
            second.last().map(|e| &e.kind),
            Some(EventKind::RunCompleted { .. })
        ));
        assert_tool_leases(&second, 2);
        committed.extend(second);
        contiguous(&committed, session, 1);
        accepted(&committed, &["initial", "next", "join"]);
        fixture.stop().await
    })
    .await
}

#[tokio::test]
async fn simultaneous_idle_sends_have_one_winner_and_both_clients_observe_delivery() -> TestResult {
    bounded(async {
        let mut fixture = Fixture::with_args(&["--tools", "none"]).await?;
        let (left, mut updates) = fixture.client().await?;
        let (right, mut events) = fixture.client().await?;
        fixture.configure(&left).await?;
        let session = left.create_session().await?;
        left.subscribe(session, 0).await?;
        right.subscribe(session, 0).await?;
        // Neither run can complete until we release its HTTP request. Either RPC can win.
        let (a, b) = tokio::join!(
            left.send_message(input(session, Steer, "left", None)),
            right.send_message(input(session, Steer, "right", None)),
        );
        let (a, b) = (a?, b?);
        let (winner, first, loser, second, run) = match (a.state, b.state) {
            (Delivered { run_id }, Queued) => (a, "left", b, "right", run_id),
            (Queued, Delivered { run_id }) => (b, "right", a, "left", run_id),
            _ => return Err("expected one idle admission and one queued input".into()),
        };
        assert_ne!(winner.message_id, loser.message_id);
        let request = model(&mut fixture, &[user(first)]).await?;
        let busy = right.list_pending(session).await?;
        assert_eq!(busy.active_run_id, Some(run));
        assert_eq!(busy.pending.len(), 1);
        assert_eq!(busy.pending[0].message_id, loser.message_id);
        assert!(!busy.pending[0].held && busy.pending[0].message == second);
        assert_remote(
            right.cancel_message(session, winner.message_id).await,
            "not_pending",
        );
        assert_remote(left.start_run(session, "overlap".into()).await, "run_busy");
        request.respond(final_response("one")).await?;
        let mut legacy = until_terminal(&mut events, run).await?;
        accepted(&legacy, &[first]);
        let request = model(&mut fixture, &[user(first), assistant("one"), user(second)]).await?;
        let next = left
            .list_pending(session)
            .await?
            .active_run_id
            .ok_or("missing second run")?;
        assert_ne!(run, next);
        assert_remote(
            left.cancel_message(session, loser.message_id).await,
            "not_pending",
        );
        request.respond(final_response("two")).await?;
        legacy.extend(until_terminal(&mut events, next).await?);
        contiguous(&legacy, session, 1);
        accepted(&legacy, &[first, second]);
        assert_eq!(legacy.len(), 11);
        assert!(matches!(legacy[10].kind, EventKind::RunCompleted { .. }));

        let mut live = Vec::new();
        let mut canonical = Vec::new();
        for _ in 0..legacy.len() + 3 {
            match updates.recv_update().await.ok_or("closed update stream")? {
                Update::Session(event) => canonical.push(event),
                Update::Message(receipt) => {
                    if let Delivered { run_id } = receipt.state {
                        assert!(matches!(canonical.last().map(|e| &e.kind),
                            Some(EventKind::RunStarted{run_id:started,..}) if *started==run_id));
                        assert!(matches!(legacy[canonical.len()].kind,
                            EventKind::ModelCallStarted{run_id:started,..} if started==run_id));
                    }
                    live.push(receipt);
                }
            }
        }
        assert!(serde_json::to_value(canonical)? == serde_json::to_value(legacy)?);
        let expected = [
            (winner.message_id, Delivered { run_id: run }),
            (loser.message_id, Queued),
            (loser.message_id, Delivered { run_id: next }),
        ];
        assert_eq!(transitions(&[winner, loser], session), expected[..2]);
        assert_eq!(transitions(&live, session), expected);
        let snapshot = right.list_pending(session).await?;
        assert_eq!(transitions(&snapshot.recent, session), expected);
        assert_eq!(snapshot.revision, 3);
        assert!(snapshot.active_run_id.is_none() && snapshot.pending.is_empty());
        fixture.stop().await
    })
    .await
}

#[tokio::test]
async fn racing_cancels_and_an_expired_target_never_enter_history() -> TestResult {
    bounded(async {
        let mut fixture = Fixture::with_args(&["--tools", "none"]).await?;
        let (client, mut events) = fixture.client().await?;
        let (other, _updates) = fixture.client().await?;
        fixture.configure(&client).await?;
        let session = client.create_session().await?;
        client.subscribe(session, 0).await?;
        let run = client.start_run(session, "original".into()).await?;
        let request = model(&mut fixture, &[user("original")]).await?;
        // Inspect wire receipts before SDK decoding could discard extra fields.
        let (observer, mut inbox) = fixture.raw().await?;
        observer
            .request("initialize", json!({"protocol_version":VERSION}))
            .await?;
        observer
            .request("subscribe", json!({"session_id":session,"after_seq":4}))
            .await?;
        let target = queue(&client, input(session, Steer, "target only", Some(run))).await?;
        let cancel = queue(&other, input(session, FollowUp, "withdrawn", None)).await?;
        let (a, b) = tokio::join!(
            client.cancel_message(session, cancel),
            other.cancel_message(session, cancel),
        );
        match (a, b) {
            (Ok(()), result) | (result, Ok(())) => assert_remote(result, "not_pending"),
            _ => return Err("no cancellation succeeded".into()),
        }
        for (revision, id, state) in [
            (1, target, "queued"),
            (2, cancel, "queued"),
            (3, cancel, "canceled"),
        ] {
            let Some(Incoming::Event { event, params }) = inbox.recv().await else {
                return Err("missing wire receipt".into());
            };
            assert_eq!(event, "message.event");
            assert!(
                params
                    == json!({
                        "session_id":session, "message_id":id, "revision":revision, "state":state
                    })
            );
        }
        observer.close();
        request.respond(final_response("final")).await?;
        let mut committed = until_terminal(&mut events, run).await?;
        let stale = input(session, Steer, "expired", Some(run));
        assert_remote(other.send_message(stale.clone()).await, "stale_run");
        let next = other.start_run(session, "explicit".into()).await?;
        assert_remote(client.send_message(stale).await, "stale_run");
        let invalid = input(session, FollowUp, "invalid", Some(next));
        assert_remote(client.send_message(invalid).await, "invalid_params");
        let history = [user("original"), assistant("final"), user("explicit")];
        let request = model(&mut fixture, &history).await?;
        request.respond(final_response("done")).await?;
        committed.extend(until_terminal(&mut events, next).await?);
        contiguous(&committed, session, 1);
        accepted(&committed, &["original", "explicit"]);
        let snapshot = client.list_pending(session).await?;
        assert!(snapshot.active_run_id.is_none());
        assert_eq!(snapshot.pending.len(), 1);
        assert!(
            snapshot
                .pending
                .iter()
                .all(|entry| entry.held && entry.message_id == target)
        );
        assert_eq!(
            transitions(&snapshot.recent, session),
            [
                (target, Queued),
                (cancel, Queued),
                (cancel, Canceled),
                (target, TargetEnded { run_id: run }),
            ]
        );
        assert_eq!(snapshot.revision, 4);
        fixture.stop().await
    })
    .await
}

#[tokio::test]
async fn null_target_never_authorizes_an_untargeted_send() -> TestResult {
    bounded(async {
        let mut fixture = Fixture::new().await?;
        let (client, _events) = fixture.client().await?;
        fixture.configure(&client).await?;
        let session = client.create_session().await?;
        let send = client
            .request::<Value>(
                "message.send",
                json!({
                    "session_id": session, "mode":"steer", "message":"test", "expected_run_id":null
                }),
            )
            .await;
        let snapshot = client.list_pending(session).await?;
        assert!(
            snapshot.active_run_id.is_none(),
            "null target authorized a run"
        );
        assert_eq!(snapshot.revision, 0);
        assert_remote(send, "invalid_params");
        fixture.stop().await
    })
    .await
}

#[tokio::test]
async fn pending_limits_and_reconciliation_include_held_messages() -> TestResult {
    bounded(async {
        let mut fixture = Fixture::with_args(&["--tools", "none"]).await?;
        let (client, _events) = fixture.client().await?;
        let session = client.create_session().await?;
        let send = |text: &str| client.send_message(input(session, Steer, text, None));
        assert_remote(send("idle").await, "not_configured");
        fixture.configure(&client).await?;
        for bad in ["", &"β".repeat(32769)] {
            assert_remote(send(bad).await, "invalid_params");
        }
        for bad in [json!("interrupt"), json!({"steer":null})] {
            assert_remote(
                client
                    .request::<Value>(
                        "message.send",
                        json!({"session_id":session, "mode":bad, "message":"test"}),
                    )
                    .await,
                "invalid_params",
            );
        }
        let run = client.start_run(session, "first".into()).await?;
        let initial = model(&mut fixture, &[user("first")]).await?;
        let later = input(session, FollowUp, "x", None);
        let mut ids = Vec::new();
        for _ in 0..16 {
            ids.push(queue(&client, later.clone()).await?);
        }
        assert_remote(send("x").await, "queue_full");
        let pending = client.list_pending(session).await?;
        assert_eq!(pending.revision, 16);
        assert!(
            pending
                .pending
                .iter()
                .map(|p| p.message_id)
                .eq(ids.iter().copied())
        );
        for id in ids {
            client.cancel_message(session, id).await?;
        }
        for _ in 0..16 {
            let id = queue(&client, later.clone()).await?;
            client.cancel_message(session, id).await?;
        }
        let worst = "\0".repeat(65536);
        let a = send(&worst).await?;
        let b = send(&worst).await?;
        assert_remote(send("x").await, "queue_full");
        client.cancel_run(session, run).await?;
        let _ = initial.release(final_response("old")).await?;
        let (other, mut events) = fixture.client().await?;
        other.subscribe(session, 0).await?;
        // The subscription replays only session events, never past queue changes.
        let mut replay = Vec::new();
        loop {
            let Some(Update::Session(event)) = events.recv_update().await else {
                return Err("expected canonical replay only".into());
            };
            let done = event.kind.terminal_run() == Some(run);
            replay.push(event);
            if done {
                break;
            }
        }
        accepted(&replay, &["first"]);
        let list = other.list_pending(session).await?;
        assert_eq!(list.revision, 68);
        assert_eq!(list.recent.len(), 64);
        assert!(list.recent.iter().map(|r| r.revision).eq(5..=68));
        assert_eq!(list.pending.len(), 2);
        assert!(list.pending.iter().all(|p| p.held && p.message == worst));
        let run = other.start_run(session, "second".into()).await?;
        let request = model(&mut fixture, &[user("first"), user("second")]).await?;
        assert_remote(send("x").await, "queue_full");
        other.cancel_message(session, a.message_id).await?;
        let c = send("x").await?;
        for id in [b.message_id, c.message_id] {
            other.cancel_message(session, id).await?;
        }
        request.respond(final_response("done")).await?;
        until_terminal(&mut events, run).await?;
        assert!(client.list_pending(session).await?.pending.is_empty());
        fixture.stop().await
    })
    .await
}

async fn held_after_terminal(cancel: bool) -> TestResult {
    let mut fixture = Fixture::with_args(&["--tools", "none"]).await?;
    let (client, mut events) = fixture.client().await?;
    let (other, _updates) = fixture.client().await?;
    fixture.configure(&client).await?;
    let session = echo_session(&client).await?;
    let run = client.start_run(session, "original".into()).await?;
    let mut history = vec![user("original")];
    let request = model(&mut fixture, &history).await?;
    let admitted = queue(&other, input(session, Steer, "admitted", Some(run))).await?;
    echo_batch(request, &mut history, &["echo"]).await?;
    history.push(user("admitted"));
    let request = model(&mut fixture, &history).await?;
    let steer = queue(&other, input(session, Steer, "deferred", None)).await?;
    let target = queue(&client, input(session, Steer, "specific", Some(run))).await?;
    let follow = queue(&other, input(session, FollowUp, "retry", None)).await?;
    if cancel {
        other.cancel_run(session, run).await?;
        let _ = request.release(final_response("obsolete")).await?;
    } else {
        request.respond(json!({"choices":[]})).await?;
    }
    let mut committed = until_terminal(&mut events, run).await?;
    match &committed.last().ok_or("missing terminal")?.kind {
        EventKind::RunCancelled { .. } if cancel => {}
        EventKind::RunFailed { error, .. } if !cancel => {
            assert_eq!(error.code, "provider_response_invalid")
        }
        _ => return Err("unexpected terminal event".into()),
    }
    let snapshot = other.list_pending(session).await?;
    assert!(snapshot.active_run_id.is_none());
    assert_eq!(snapshot.pending.len(), 3);
    let recent = transitions(&snapshot.recent, session);
    assert_eq!(recent.len(), 8);
    assert_eq!(
        recent[..2],
        [(admitted, Queued), (admitted, Delivered { run_id: run })]
    );
    for (id, text, expected_run, state) in [
        (steer, "deferred", None, Held),
        (target, "specific", Some(run), TargetEnded { run_id: run }),
        (follow, "retry", None, Held),
    ] {
        let entry = snapshot
            .pending
            .iter()
            .find(|p| p.message_id == id)
            .ok_or("missing held input")?;
        assert!(entry.held && entry.message == text);
        assert_eq!(entry.expected_run_id, expected_run);
        assert_eq!(matches!(entry.mode, FollowUp), id == follow);
        assert!(recent.contains(&(id, Queued)) && recent.contains(&(id, state)));
    }

    // Only admitted user inputs survive in history, not the partial batch or held work.
    let explicit = client.start_run(session, "explicit".into()).await?;
    let mut history = vec![user("original"), user("admitted"), user("explicit")];
    let request = model(&mut fixture, &history).await?;
    echo_batch(request, &mut history, &["replacement"]).await?;
    model(&mut fixture, &history)
        .await?
        .respond(final_response("done"))
        .await?;
    committed.extend(until_terminal(&mut events, explicit).await?);
    let still = client.list_pending(session).await?;
    assert!(still.active_run_id.is_none());
    assert_eq!(still.revision, snapshot.revision);
    assert_eq!(still.pending.len(), 3);
    assert!(still.pending.iter().all(|p| p.held));
    for id in [steer, target, follow] {
        other.cancel_message(session, id).await?;
    }
    let resent = other
        .send_message(input(session, FollowUp, "retry", None))
        .await?;
    assert_ne!(resent.message_id, follow);
    let Delivered { run_id } = resent.state else {
        return Err("explicit resend did not start an idle run".into());
    };
    history.extend([assistant("done"), user("retry")]);
    model(&mut fixture, &history)
        .await?
        .respond(final_response("finished"))
        .await?;
    committed.extend(until_terminal(&mut events, run_id).await?);
    contiguous(&committed, session, 1);
    accepted(&committed, &["original", "admitted", "explicit", "retry"]);
    assert!(matches!(
        committed.last().map(|e| &e.kind),
        Some(EventKind::RunCompleted { .. })
    ));
    assert!(client.list_pending(session).await?.pending.is_empty());
    fixture.stop().await
}

#[tokio::test]
async fn run_cancellation_holds_pending_inputs_until_explicit_disposition() -> TestResult {
    bounded(held_after_terminal(true)).await
}

#[tokio::test]
async fn provider_failure_holds_pending_inputs_until_explicit_disposition() -> TestResult {
    bounded(held_after_terminal(false)).await
}
