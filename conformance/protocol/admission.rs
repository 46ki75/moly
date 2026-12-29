//! Server-side policy experiment, not a v3 registration feature. Only this fixture
//! knows which synthetic capabilities simulate mutations and their result bounds.
use super::*;
type TestResult = Result<(), TestError>;
use moly_protocol::model::ProviderMetadata;
use moly_provider_client::ProviderClient;

struct Contract {
    executor: ExecutorId,
    capability: &'static str,
    mutation: bool,
    // Entire compact ToolResult.output, including JSON escaping and errors.
    bound: Option<usize>,
}

// Explore whole-batch refusal. Unlike a prediction about model tokens, this
// checks the actual host frame format including correlation, tools and replay.
fn admit(session: &Session, step: &ModelStep, contracts: &[Contract]) -> Result<(), ProtocolError> {
    let active = session.active.as_ref().expect("fixture has an active run");
    let ModelStep::AwaitHostTools {
        text,
        calls,
        metadata,
    } = step
    else {
        return Ok(());
    };
    let specs = calls
        .iter()
        .map(|call| {
            let tool = session.registered.get(&call.name)?;
            contracts
                .iter()
                .find(|s| s.executor == tool.executor_id && s.capability == call.name)
        })
        .collect::<Option<Vec<_>>>()
        .ok_or_else(|| error("unclassified", "No fixture contract"))?;
    if !specs.iter().any(|s| s.mutation) {
        return Ok(());
    }
    if active.steps >= MAX_MODEL_STEPS {
        return Err(error("step_limit", "No continuation step"));
    }
    let mut messages = active.messages.clone();
    messages.push(ModelMessage::Assistant {
        text: text.clone(),
        tool_calls: calls.clone(),
        metadata: metadata.clone(),
    });
    let mut remaining = MAX_FRAME_BYTES;
    for (call, spec) in calls.iter().zip(specs) {
        let max = spec
            .bound
            .filter(|cap| *cap > 0 && *cap <= remaining)
            .ok_or_else(|| error("unbounded_result", "Cannot reserve remaining results"))?;
        remaining -= max;
        // A JSON string includes two quotes. A single digit fills a one-byte bound.
        let output = if max == 1 {
            json!(0)
        } else {
            Value::String("x".repeat(max - 2))
        };
        messages.push(ModelMessage::ToolResult {
            call_id: call.id.clone(),
            output,
        });
    }
    let request = ModelRequest {
        context: InferenceContext {
            session_id: session.id,
            run_id: active.id,
            model_call_id: ModelCallId::new(),
            call_kind: CallKind::Primary,
        },
        options: Value::Null,
        credential: None,
        messages,
        tools: active.tools.clone(),
    };
    // A nested callback can rotate the slot. Never hold it across a dispatch.
    // Each UTF-8 byte can cost up to six JSON bytes (e.g. NUL -> \u0000).
    let worst = active
        .config
        .secret_ref
        .as_ref()
        .map(|_| "\0".repeat(MAX_CREDENTIAL_BYTES));
    ProviderClient.check_step(&active.config.provider, request, worst.as_deref())
}

struct Trial {
    session: Session,
    commands: mpsc::Receiver<Command>,
    effects: mpsc::Receiver<Output>,
    contracts: [Contract; 2],
    step: ModelStep,
    _dir: tempfile::TempDir,
}

impl Trial {
    fn new(steps: usize, scoped: bool) -> Result<Self, TestError> {
        let (mut session, commands) = session_fixture();
        let (client, effects) = Connection::new();
        let names = ["alpha", "beta"];
        let tools: Vec<_> = names
            .iter()
            .map(|name| ToolDefinition {
                name: (*name).into(),
                description: "fixture".into(),
                input_schema: json!({"type":"object"}),
            })
            .collect();
        let outcome = session.handle(
            client,
            "tools.register",
            json!({"session_id":session.id,"tools":tools}),
            config()?,
        )?;
        let executor = decode(outcome["executor_id"].clone())?;
        let dir = tempfile::tempdir()?;
        let mut config = config()?.config.ok_or("fixture config")?;
        config.provider.command.executable = dir
            .path()
            .join("intentionally-missing")
            .to_str()
            .ok_or("test directory")?
            .into();
        config.provider.options = json!({"model":"test\\\""});
        if !scoped {
            config.secret_ref = None;
        }
        let active = Active {
            id: RunId::new(),
            config,
            messages: vec![ModelMessage::User {
                text: "fixture".into(),
            }],
            tools,
            pending_tools: VecDeque::new(),
            expected: None,
            steps,
            cancel: CancellationToken::new(),
        };
        session.active = Some(active);
        let contracts = names.map(|capability| Contract {
            executor,
            capability,
            mutation: capability == "alpha",
            bound: Some(8),
        });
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
                    arguments: json!({"mutation":false}),
                })
                .into(),
        };
        Ok(Self {
            session,
            commands,
            effects,
            contracts,
            step,
            _dir: dir,
        })
    }

    // Independently size the real message using actual outputs (not the placeholders).
    fn fill_frame(&mut self, extra: usize) -> TestResult {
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
                output: json!("\0"),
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

    async fn run(mut self, output: Value) -> Result<(usize, String), TestError> {
        let decision = admit(&self.session, &self.step, &self.contracts);
        // Feed the decision through the actual actor transition. The test-only
        // adapter is intentionally not active for existing v3 registrations.
        self.session.model_done(decision.map(|()| self.step));
        let mut callbacks = 0;
        while self.session.active.is_some() {
            tokio::select! {
                Some(Output::Tool {request,reply,..})=self.effects.recv() => {
                    callbacks+=1;
                    let spec=self.contracts.iter().find(|s|s.executor==request.lease.executor_id && s.capability==request.name).ok_or("unbound callback")?;
                    self.session.secrets.insert("gate".into(),"\0".repeat(MAX_CREDENTIAL_BYTES)).await;
                    let result=if spec.bound.is_some_and(|cap|output.to_string().len()>cap) {
                        Err(error("result_contract","Uncertain outcome; no retry"))
                    } else {Ok(ToolResult {lease:request.lease,output:output.clone()})};
                    reply.send(result).map_err(|_|"dropped reply")?;
                }
                Some(command)=self.commands.recv()=>match command {
                    Command::ToolDone(_,lease,result)=>self.session.tool_done(lease,result),
                    Command::ModelDone(_,result)=>self.session.model_done(result),
                    _=>return Err("unexpected command".into()),
                }
            }
        }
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
async fn only_bounded_mutations_with_a_step_and_frame_reach_the_executor() -> TestResult {
    tokio::time::timeout(Duration::from_secs(12), async {
        let mut read = Trial::new(MAX_MODEL_STEPS, false)?;
        read.contracts[0].mutation = false;
        read.contracts[1].bound = None;
        assert_eq!(read.run(Value::Null).await?, (2, "step_limit".into()));
        let last = Trial::new(MAX_MODEL_STEPS, false)?;
        assert_eq!(last.run(Value::Null).await?, (0, "step_limit".into()));
        let mut late_mutation = Trial::new(MAX_MODEL_STEPS, false)?;
        late_mutation.contracts[0].mutation = false;
        late_mutation.contracts[1].mutation = true;
        assert_eq!(
            late_mutation.run(Value::Null).await?,
            (0, "step_limit".into())
        );
        let mut unknown = Trial::new(1, false)?;
        unknown.contracts[1].bound = None;
        assert_eq!(
            unknown.run(Value::Null).await?,
            (0, "unbounded_result".into())
        );
        let mut stale = Trial::new(1, false)?;
        stale.contracts[0].executor = ExecutorId::new();
        assert_eq!(stale.run(Value::Null).await?, (0, "unclassified".into()));
        let too_big = Trial::new(1, false)?;
        assert_eq!(
            too_big.run(json!("1234567")).await?,
            (1, "result_contract".into())
        );
        for scoped in [false, true] {
            for extra in [0, 1] {
                let mut trial = Trial::new(MAX_MODEL_STEPS - 1, scoped)?;
                trial.fill_frame(extra)?;
                // A missing executable establishes that the real step fit and
                // reached launch, not that inference would have succeeded.
                let expected = if extra == 0 {
                    (2, "provider_unavailable".into())
                } else {
                    (0, "provider_request_too_large".into())
                };
                assert_eq!(trial.run(json!("\0")).await?, expected);
            }
        }
        Ok::<_, TestError>(())
    })
    .await?
}
