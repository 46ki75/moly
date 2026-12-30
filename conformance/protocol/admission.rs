//! Production guarded admission, exercised with harmless callbacks and a
//! deliberately missing Provider to distinguish frame refusal from launch.
use super::*;
use moly_protocol::model::ProviderMetadata;
type TestResult = Result<(), TestError>;

#[path = "saved_batch.rs"]
mod saved_batch;

fn guarded(name: &str, effect: &str, bound: u64) -> Value {
    json!({
        "definition":{"name":name,"description":"fixture","input_schema":{"type":"object"}},
        "effect":effect,"max_output_bytes":bound
    })
}

#[tokio::test]
async fn duplicate_guarded_contract_fields_are_not_normalized() -> TestResult {
    use crate::transport::read_frame;
    for duplicate in [
        r#""effect":"mutation","eff\u0065ct":"read_only","max_output_bytes":1"#,
        r#""effect":"mutation","max_output_bytes":100,"max_output_bytes":1"#,
    ] {
        let id = SessionId::new();
        let frame = format!(
            r#"{{"version":1,"type":"request","id":1,"method":"tools.register_guarded","params":{{"session_id":"{id}","tools":[{{"definition":{{"name":"alpha","description":"fixture","input_schema":{{}}}},{duplicate}}}]}}}}"#
        );
        let line = format!("{frame}\n");
        assert!(serde_json::from_str::<Value>(&line).is_ok());
        assert!(
            read_frame(&mut line.as_bytes()).await.is_err(),
            "normalized an ambiguous registration"
        );
    }
    Ok(())
}

#[tokio::test]
async fn duplicate_method_cannot_downgrade_guarded_registration() -> TestResult {
    use crate::transport::read_frame;
    let id = SessionId::new();
    let guarded = "tools.register_guarded";
    let ordinary = "tools.register";
    for (first, last) in [(guarded, ordinary), (ordinary, guarded)] {
        let frame = format!(
            r#"{{"version":1,"type":"request","id":1,"method":"{first}","metho\u0064":"{last}","params":{{"session_id":"{id}","tools":[]}}}}"#
        );
        let line = format!("{frame}\n");
        let normalized: Value = serde_json::from_str(&line)?;
        assert_eq!(normalized["method"], last);
        assert!(
            read_frame(&mut line.as_bytes()).await.is_err(),
            "accepted ambiguous method"
        );
    }
    // Ordinary registrations do not acquire semantics from extra constraint fields.
    let legacy = format!(
        r#"{{"version":1,"type":"request","id":1,"method":"tools.register","params":{{"session_id":"{id}","tools":[],"guarded":false,"guarded":true}}}}"#
    );
    assert!(
        read_frame(&mut format!("{legacy}\n").as_bytes())
            .await?
            .is_some()
    );
    Ok(())
}

#[tokio::test]
async fn ambiguous_message_commands_cannot_lose_a_target() -> TestResult {
    use crate::transport::read_frame;
    for fields in [
        r#""method":"message.send","params":{"expected_run_id":"target","expected_run_\u0069d":null}"#,
        r#""method":"message.send","method":"run.start""#,
        r#""method":"run.start","method":"message.cancel""#,
    ] {
        let line = format!(r#"{{"type":"request","version":1,"id":1,{fields}}}"#) + "\n";
        assert!(serde_json::from_str::<Value>(&line).is_ok());
        assert!(read_frame(&mut line.as_bytes()).await.is_err());
    }
    Ok(())
}

#[tokio::test]
async fn guarded_registration_is_atomic_and_requires_named_contracts() -> TestResult {
    let server = Server::new()?;
    let (client, _effects) = Connection::new();
    let session = server
        .request(&client, "session.create", Value::Null)
        .await?["session_id"]
        .clone();
    let first = guarded("alpha", "mutation", 1);
    let valid = json!({"session_id":session,"tools":[first]});
    let register = |params| server.request(&client, "tools.register_guarded", params);
    let accepted = register(valid.clone()).await?;
    assert_eq!(accepted["guarded"], true);
    let _: ExecutorId = decode(accepted["executor_id"].clone())?;
    let mut positional = first.clone();
    positional["definition"] = json!(["beta", "fixture", {}]);
    let mut object_effect = first.clone();
    object_effect["effect"] = json!({"mutation":null});
    for bad in [
        json!([first["definition"], "mutation", 8]),
        positional,
        object_effect,
        json!({"definition":first["definition"],"effect":"mutation"}),
        json!({"definition":first["definition"],"max_output_bytes":8}),
        guarded("beta", "unknown", 1),
        guarded("beta", "mutation", 0),
        guarded("beta", "mutation", MAX_FRAME_BYTES as u64 + 1),
        guarded("beta", "mutation", u64::MAX),
        guarded("gamma", "mutation", 1),
        guarded("read_file", "mutation", 1),
    ] {
        let params = json!({"session_id":session,"tools":[guarded("gamma","read_only",4),bad]});
        let err = register(params).await.expect_err("invalid replacement");
        assert!(matches!(
            err.code.as_str(),
            "invalid_tool" | "invalid_params"
        ));
    }
    // Failed replacements must not vacate alpha or publish gamma.
    let (other, _out) = Connection::new();
    assert_eq!(
        server
            .request(&other, "tools.register_guarded", valid.clone())
            .await
            .expect_err("occupied")
            .code,
        "invalid_tool"
    );
    server
        .request(
            &other,
            "tools.register_guarded",
            json!({"session_id":session,"tools":[guarded("gamma","read_only",4)]}),
        )
        .await?;
    let again = register(valid).await?;
    assert_ne!(accepted["executor_id"], again["executor_id"]);
    let empty = register(json!({"session_id":session,"tools":[]})).await?;
    assert_eq!(empty["guarded"], true);
    assert_ne!(again["executor_id"], empty["executor_id"]);
    server.shutdown();
    Ok(())
}

struct Trial {
    session: Session,
    commands: mpsc::Receiver<Command>,
    effects: mpsc::Receiver<Output>,
    step: ModelStep,
    _dir: tempfile::TempDir,
}

impl Trial {
    async fn new(
        steps: usize,
        scoped: bool,
        effects_by_name: [&str; 2],
        bounds: [u64; 2],
    ) -> Result<Self, TestError> {
        let (mut session, mut commands) = session_fixture();
        let (client, effects) = Connection::new();
        let names = ["alpha", "beta"];
        let tools = names
            .iter()
            .zip(effects_by_name)
            .zip(bounds)
            .map(|((name, effect), bound)| guarded(name, effect, bound))
            .collect::<Vec<_>>();
        session.handle(
            client.clone(),
            "tools.register_guarded",
            json!({"session_id":session.id,"tools":tools}),
            config()?,
        )?;
        let dir = tempfile::tempdir()?;
        let mut snapshot = config()?;
        let config = snapshot.config.as_mut().ok_or("fixture config")?;
        config.provider.command.executable = dir
            .path()
            .join("intentionally-missing")
            .to_str()
            .ok_or("test directory")?
            .into();
        config.provider.options = json!({"model":"test\\\""});
        if scoped {
            session
                .secrets
                .insert("gate".into(), "initial".into())
                .await;
        } else {
            config.secret_ref = None;
        }
        session.handle(
            client,
            "run.start",
            json!({"session_id":session.id,"message":"fixture"}),
            snapshot,
        )?;
        // Substitute a scripted first model reply, retaining the real run snapshot.
        assert!(matches!(
            commands.recv().await,
            Some(Command::ModelDone(_, Err(err))) if err.code == "provider_unavailable"
        ));
        session.active.as_mut().ok_or("missing active run")?.steps = steps;
        let step = ModelStep::AwaitHostTools {
            text: Some("call".into()),
            metadata: Some(ProviderMetadata {
                format: "fixture".into(),
                value: json!({"opaque":"β\n\\"}),
            }),
            calls: names
                .map(|name| HostToolCall {
                    id: format!("{name}\"\\"),
                    name: name.into(),
                    arguments: json!({"effect":"read_only","max_output_bytes":1}),
                })
                .into(),
        };
        Ok(Self {
            session,
            commands,
            effects,
            step,
            _dir: dir,
        })
    }

    // Independently size the real message using actual outputs (not the placeholders).
    fn fill_frame(&mut self, extra: usize, output: fn(&str) -> Value) -> TestResult {
        let active = self.session.active.as_ref().ok_or("no run")?;
        let ModelStep::AwaitHostTools {
            text,
            metadata,
            calls,
        } = &self.step
        else {
            return Err("no batch".into());
        };
        let mut messages = active.messages.clone();
        messages.push(ModelMessage::Assistant {
            text: text.clone(),
            metadata: metadata.clone(),
            tool_calls: calls.clone(),
        });
        for call in calls {
            messages.push(ModelMessage::ToolResult {
                call_id: call.id.clone(),
                output: output(&call.name),
            });
        }
        let expected = json!({"version":VERSION,"type":"request","method":"provider.step","id":2,"params":{
            "options":active.config.provider.options,
            "credential":active.config.secret_ref.as_ref().map(|_|"\0".repeat(MAX_CREDENTIAL_BYTES)),
            "tools": active.tools,"messages":messages,
            "context":InferenceContext {session_id:self.session.id,run_id:active.id,model_call_id:ModelCallId::new(),call_kind:CallKind::Primary}
        }});
        let padding = MAX_FRAME_BYTES - serde_json::to_vec(&expected)?.len() + extra;
        let ModelStep::AwaitHostTools {
            metadata: Some(metadata),
            ..
        } = &mut self.step
        else {
            return Err("no replay".into());
        };
        metadata.value["opaque"] = json!(format!("β\n\\{}", "x".repeat(padding)));
        Ok(())
    }

    async fn run(mut self, output: impl Fn(&str) -> Value) -> Result<(usize, String), TestError> {
        self.session.model_done(Ok(self.step));
        let mut callbacks = 0;
        while self.session.active.is_some() {
            tokio::select! {
                Some(Output::Tool {request,reply,..})=self.effects.recv() => {
                    callbacks += 1;
                    self.session.secrets.insert("gate".into(), "\0".repeat(MAX_CREDENTIAL_BYTES)).await;
                    let result = ToolResult { lease: request.lease, output: output(&request.name) };
                    reply.send(Ok(result)).map_err(|_| "dropped reply")?;
                }
                Some(command)=self.commands.recv()=>match command {
                    Command::ToolDone(_,lease,result)=>self.session.tool_done(lease,result),
                    Command::ModelDone(_,result)=>self.session.model_done(result),
                    _=>return Err("unexpected command".into()),
                }
            }
        }
        assert!(self.effects.is_empty());
        let started = self
            .session
            .events
            .iter()
            .filter(|e| matches!(e.kind, EventKind::ToolStarted { .. }))
            .count();
        assert_eq!(started, callbacks);
        let EventKind::RunFailed { error, .. } =
            &self.session.events.back().ok_or("no terminal")?.kind
        else {
            return Err("unexpected terminal".into());
        };
        Ok((callbacks, error.code.clone()))
    }
}

#[tokio::test]
async fn steering_does_not_spend_an_admitted_mutation_continuation() -> TestResult {
    tokio::time::timeout(Duration::from_secs(12), async {
        for scoped in [false, true] {
            for over in [false, true] {
                steering_at_limit(scoped, over).await?;
            }
        }
        Ok(())
    })
    .await?
}

async fn steering_at_limit(scoped: bool, over: bool) -> TestResult {
    // Independently compute the JSON delta of appending one user turn.
    let text = "β\n\0\\";
    let delta = 1 + serde_json::to_vec(&ModelMessage::User { text: text.into() })?.len();
    let mut trial = Trial::new(
        MAX_MODEL_STEPS - 1,
        scoped,
        ["mutation", "read_only"],
        [1, 1],
    )
    .await?;
    trial.fill_frame(0, |_| json!(0))?;
    let ModelStep::AwaitHostTools {
        metadata: Some(meta),
        ..
    } = &mut trial.step
    else {
        return Err("no metadata".into());
    };
    let opaque = meta.value["opaque"].as_str().ok_or("missing padding")?;
    meta.value["opaque"] = json!(&opaque[..opaque.len() - delta + usize::from(over)]);
    let (client, _output) = Connection::new();
    let s = &mut trial.session;
    let run = s.active.as_ref().ok_or("no active run")?.id;
    s.model_done(Ok(trial.step));
    // The first lease has already been issued. Rotate the real
    // credential to the worst case only after message admission.
    for n in 0..2 {
        let Some(Output::Tool { request, reply, .. }) = trial.effects.recv().await else {
            return Err("missing tool".into());
        };
        if n == 0 {
            let receipt: MessageReceipt = decode(s.handle(
                client.clone(),
                "message.send",
                json!({"session_id":s.id,"mode":"steer","message":text,"expected_run_id":run}),
                config()?,
            )?)?;
            assert_eq!(receipt.state, MessageState::Queued);
            if scoped {
                s.secrets
                    .insert("gate".into(), "\0".repeat(MAX_CREDENTIAL_BYTES))
                    .await;
            }
        }
        assert_eq!(s.messages.len(), 1);
        reply
            .send(Ok(ToolResult {
                lease: request.lease,
                output: json!(0),
            }))
            .map_err(|_| "lost reply")?;
        let Some(Command::ToolDone(_, lease, result)) = trial.commands.recv().await else {
            return Err("missing tool result".into());
        };
        s.tool_done(lease, result);
    }
    let active = s.active.as_ref().ok_or("missing continuation")?;
    assert_eq!(active.steps, MAX_MODEL_STEPS);
    assert_eq!(active.messages.len(), if over { 4 } else { 5 });
    assert!(matches!(
        active.messages[2..4],
        [
            ModelMessage::ToolResult { .. },
            ModelMessage::ToolResult { .. }
        ]
    ));
    let pending: PendingMessages = decode(s.handle(
        client,
        "message.list_pending",
        json!({"session_id":s.id}),
        config()?,
    )?)?;
    if over {
        assert_eq!(pending.pending.len(), 1);
        assert_eq!(pending.recent.len(), 1);
    } else {
        assert!(
            matches!(s.active.as_ref().and_then(|a| a.messages.last()), Some(ModelMessage::User{text:t}) if t == text)
        );
        assert!(pending.pending.is_empty());
        assert_eq!(
            pending.recent[1].state,
            MessageState::Delivered { run_id: run }
        );
    }
    let result = trial.commands.recv().await;
    assert!(matches!(result, Some(Command::ModelDone(_,Err(e))) if e.code=="provider_unavailable"));
    Ok(())
}

#[tokio::test]
async fn only_bounded_mutations_with_a_step_and_frame_reach_the_executor() -> TestResult {
    tokio::time::timeout(Duration::from_secs(12), async {
        let mixed = ["mutation", "read_only"];
        for effects in [mixed, ["read_only", "mutation"], ["read_only", "read_only"]] {
            let trial = Trial::new(MAX_MODEL_STEPS, false, effects, [8; 2]).await?;
            let allowed = if effects.contains(&"mutation") { 0 } else { 2 };
            assert_eq!(
                trial.run(|_| Value::Null).await?,
                (allowed, "step_limit".into())
            );
        }
        // A small mutation cannot supply the bound of a larger read sibling.
        fn at_limit(name: &str) -> Value {
            if name == "alpha" {
                json!(0)
            } else {
                json!("\0")
            }
        }
        for scoped in [false, true] {
            for extra in [0, 1] {
                let mut trial = Trial::new(MAX_MODEL_STEPS - 1, scoped, mixed, [1, 8]).await?;
                // Repeated calls require independent result slots and correlations.
                let ModelStep::AwaitHostTools { calls, .. } = &mut trial.step else {
                    return Err("no batch".into());
                };
                calls.push(HostToolCall {
                    id: "again".into(),
                    ..calls[0].clone()
                });
                trial.fill_frame(extra, at_limit)?;
                // A missing executable proves the real step fit and reached launch.
                let expected = if extra == 0 {
                    (3, "provider_unavailable".into())
                } else {
                    (0, "provider_request_too_large".into())
                };
                assert_eq!(trial.run(at_limit).await?, expected);
            }
        }
        let tiny = Trial::new(1, false, mixed, [1; 2]).await?;
        assert_eq!(
            tiny.run(|_| json!(0)).await?,
            (2, "provider_unavailable".into())
        );
        let huge = Trial::new(1, false, mixed, [MAX_FRAME_BYTES as u64; 2]).await?;
        assert_eq!(
            huge.run(|_| json!(0)).await?,
            (0, "provider_request_too_large".into())
        );
        // The four-byte wire number expands when re-encoded by the Server.
        let too_big = Trial::new(1, false, mixed, [4; 2]).await?;
        let number: Value = serde_json::from_str("1e15")?;
        assert_eq!(
            too_big.run(|_| number.clone()).await?,
            (1, "result_contract".into())
        );
        Ok::<_, TestError>(())
    })
    .await?
}

#[tokio::test]
async fn advertising_an_unused_mutation_does_not_gate_reads() -> TestResult {
    tokio::time::timeout(Duration::from_secs(5), async {
        for steps in [1, MAX_MODEL_STEPS] {
            let mut trial = Trial::new(
                steps,
                false,
                ["read_only", "mutation"],
                [MAX_FRAME_BYTES as u64, 1],
            )
            .await?;
            let ModelStep::AwaitHostTools { calls, .. } = &mut trial.step else {
                return Err("no batch".into());
            };
            calls.truncate(1);
            // The declared bound alone cannot fit, but this read returns only one byte.
            let expected = if steps == MAX_MODEL_STEPS {
                "step_limit"
            } else {
                "provider_unavailable"
            };
            assert_eq!(trial.run(|_| json!(0)).await?, (1, expected.into()));
        }
        Ok::<_, TestError>(())
    })
    .await?
}

#[tokio::test]
async fn disconnected_or_stale_mutation_cannot_become_a_read_only_batch() -> TestResult {
    tokio::time::timeout(Duration::from_secs(5), async {
        for cause in ["disconnected", "closed", "replaced"] {
            let mut trial = Trial::new(1, false, ["read_only", "mutation"], [8; 2]).await?;
            let registrations = &mut trial.session.registry.entries;
            match cause {
                "disconnected" => {
                    registrations.remove("beta");
                }
                "closed" => {
                    let registry::Route::Client(connection) = &registrations["beta"].route else {
                        return Err("expected Client route".into());
                    };
                    connection.close();
                }
                _ => {
                    registrations
                        .get_mut("beta")
                        .ok_or("missing beta")?
                        .authority
                        .executor_id = ExecutorId::new()
                }
            }
            assert_eq!(
                trial.run(|_| Value::Null).await?,
                (0, "executor_lost".into())
            );
        }
        Ok::<_, TestError>(())
    })
    .await?
}
