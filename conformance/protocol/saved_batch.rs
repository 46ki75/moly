//! Offline preflight only. Never dispatch a tool, write history or continue the run.
use super::*;

fn preflight(session: &Session) -> Result<Vec<u32>, ProtocolError> {
    let active = session.active.as_ref().expect("active fixture");
    let seq = session.seq;
    let assigned = active.expected.is_some();
    let result = active.saved_batch(session.id, &session.registry, &session.provider);
    assert_eq!(session.seq, seq);
    assert_eq!(active.expected.is_some(), assigned);
    assert!(
        !session
            .events
            .iter()
            .any(|e| matches!(e.kind, EventKind::ToolStarted { .. }))
    );
    result
}

fn propose(active: &mut Active, calls: Vec<HostToolCall>, metadata: Option<ProviderMetadata>) {
    active.pending_tools = calls.clone().into();
    active.messages.push(ModelMessage::Assistant {
        text: Some("call".into()),
        tool_calls: calls,
        metadata,
    });
}

#[tokio::test]
async fn reads_also_require_a_next_step_and_the_entire_continuation_frame() -> TestResult {
    // The v3 read-only path does not require a continuation before dispatch.
    for scoped in [false, true] {
        for extra in [0, 1] {
            let mut trial =
                Trial::new(MAX_MODEL_STEPS - 1, scoped, ["read_only"; 2], [1, 8]).await?;
            let ModelStep::AwaitHostTools { calls, .. } = &mut trial.step else {
                return Err("no calls".into());
            };
            calls.push(HostToolCall {
                id: "again".into(),
                ..calls[0].clone()
            });
            trial.fill_frame(extra, |name| {
                if name == "alpha" {
                    json!(0)
                } else {
                    json!("\0")
                }
            })?;
            let ModelStep::AwaitHostTools {
                calls, metadata, ..
            } = trial.step
            else {
                return Err("no calls".into());
            };
            let session = &mut trial.session;
            propose(session.active.as_mut().ok_or("no run")?, calls, metadata);
            let result = preflight(session);
            if extra == 0 {
                assert_eq!(result?, [1, 8, 1]);
            } else {
                assert_eq!(
                    result.expect_err("oversized continuation").code,
                    "provider_request_too_large"
                );
            }
            session.active.as_mut().ok_or("no run")?.steps = MAX_MODEL_STEPS;
            assert_eq!(
                preflight(session).expect_err("no next step").code,
                "step_limit"
            );
            assert!(trial.commands.is_empty() && trial.effects.is_empty());
        }
    }
    Ok(())
}

// Use real registrations and the run snapshot, without starting any workers.
fn fixture() -> Result<(Session, Connection, mpsc::Receiver<Output>), TestError> {
    let (mut session, _commands) = session_fixture();
    session.registry = Registry::new(Some(&Arc::new(LocalExecutor::with_discovery())));
    let (client, effects) = Connection::new();
    let (ordinary, _rx) = Connection::new();
    let mut params = registration(session.id);
    params["tools"][0]["max_output_bytes"] = json!(1);
    session.handle(ordinary, "tools.register", params, config()?)?;
    let tools = [
        guarded("small", "read_only", 17),
        guarded("mutate", "mutation", 8),
        guarded("large", "read_only", history::v2::MAX_OUTPUT_BYTES as u64),
        guarded(
            "oversize",
            "read_only",
            history::v2::MAX_OUTPUT_BYTES as u64 + 1,
        ),
    ];
    session.handle(
        client.clone(),
        "tools.register_guarded",
        json!({"session_id":session.id, "tools":tools}),
        config()?,
    )?;
    let mut config = config()?.config.ok_or("no config")?;
    config.provider.command.executable = std::env::current_exe()?
        .join("intentionally-missing")
        .to_str()
        .ok_or("test path")?
        .into();
    config.secret_ref = None;
    session.begin_run("test".into(), 1, config);
    session.active.as_mut().ok_or("no run")?.steps = 1;
    Ok((session, client, effects))
}

fn calls(names: &[&str]) -> Vec<HostToolCall> {
    names
        .iter()
        .enumerate()
        .map(|(id, name)| HostToolCall {
            id: id.to_string(),
            name: (*name).into(),
            arguments: json!({"effect":"read_only", "max_output_bytes":1}),
        })
        .collect()
}

fn plan(session: &mut Session, names: &[&str]) -> Result<Vec<u32>, ProtocolError> {
    let active = session.active.as_mut().expect("fixture run");
    active.messages.truncate(1);
    propose(active, calls(names), None);
    preflight(session)
}

#[test]
fn ordered_saved_bounds_require_every_sibling_without_weakening_mutation_rules() -> TestResult {
    let (mut s, _client, effects) = fixture()?;
    let observation = workspace::MAX_OBSERVATION_BYTES as u32;
    assert_eq!(
        plan(
            &mut s,
            &[
                "list_directory",
                "small",
                "read_file",
                "search_text",
                "read_lines",
                "small"
            ]
        )?,
        [
            observation,
            17,
            workspace::MAX_READ_OUTPUT_BYTES as u32,
            observation,
            observation,
            17
        ]
    );
    assert_eq!(plan(&mut s, &["mutate", "small", "mutate"])?, [8, 17, 8]);
    assert_eq!(plan(&mut s, &["small"; 32])?, [17; 32]);
    for sibling in ["small", "read_lines", "mutate"] {
        for unbounded in ["probe", "unknown"] {
            for names in [[sibling, unbounded], [unbounded, sibling]] {
                assert_eq!(
                    plan(&mut s, &names).expect_err("unbounded").code,
                    "unbounded_result"
                );
            }
        }
    }
    for names in [["mutate", "read_file"], ["read_file", "mutate"]] {
        assert_eq!(
            plan(&mut s, &names).expect_err("not all guarded").code,
            "unbounded_result"
        );
    }
    assert!(effects.is_empty());
    Ok(())
}

#[test]
fn a_preflighted_bounded_proposal_can_still_lack_recording_capacity() -> TestResult {
    use crate::core::recording::{Recording, Refusal};
    use history::EntryId;
    use store::{Availability, Claim, Grant, OperationId, Revision, Summary};

    let (mut session, _client, effects) = fixture()?;
    let bounds = plan(&mut session, &["small", "read_file"])?;
    let active = session.active.as_ref().ok_or("fixture run")?;
    let assistant = active.messages.last().ok_or("proposal")?;
    let start = EntryId::new();
    let proposal = EntryId::new();
    let admission = EntryId::new();
    let entries = [
        json!({"type":"entry","id":start,"parent_id":null,"sequence":1,"timestamp_ms":0,
            "data":{"kind":"start","text":"test"}})
        .to_string(),
        json!({"type":"entry","id":proposal,"parent_id":start,"sequence":2,"timestamp_ms":0,
            "data":assistant})
        .to_string(),
    ];
    let mut grant = Grant {
        summary: Summary {
            session_id: session.id,
            revision: Revision(2),
            head: Some(proposal),
            count: 2,
            availability: Availability::InUse,
        },
        claim: Claim(EntryId::new().0),
        header: json!({"type":"session","session_id":session.id,"format_version":2,
            "created_at_ms":0,"scope":"full_tree"})
        .to_string(),
        guaranteed_commits: 6,
    };
    let commit =
        store::Command::Commit {
            claim: grant.claim,
            session_id: session.id,
            base_revision: Revision(2),
            revision: Revision(3),
            head: Some(admission),
            operation_id: OperationId(EntryId::new().0),
            entries: vec![json!({
            "type":"entry","id":admission,"parent_id":proposal,"sequence":3,"timestamp_ms":0,
            "data":{"kind":"admit","assistant_id":proposal,"max_output_bytes":bounds}
        }).to_string()],
        };
    for expected in [Err(Refusal::Capacity), Ok(())] {
        let mut view = Recording::load(&grant, &entries).expect("valid proposal");
        assert_eq!(view.check(&commit), expected);
        grant.guaranteed_commits += 1;
    }
    assert!(active.expected.is_none() && effects.is_empty());
    Ok(())
}

#[test]
fn preflight_requires_the_complete_unassigned_proposal() -> TestResult {
    let (mut s, _client, effects) = fixture()?;
    for names in [&[][..], &["small"; 33][..]] {
        assert_eq!(
            plan(&mut s, names).expect_err("invalid count").code,
            "invalid_batch"
        );
    }
    assert_eq!(plan(&mut s, &["small", "small"])?, [17, 17]);
    s.active.as_mut().ok_or("no run")?.pending_tools.swap(0, 1);
    assert_eq!(
        preflight(&s).expect_err("different order").code,
        "invalid_batch"
    );
    s.active.as_mut().ok_or("no run")?.pending_tools.pop_front();
    assert_eq!(
        preflight(&s).expect_err("remaining suffix").code,
        "invalid_batch"
    );
    assert_eq!(plan(&mut s, &["small"])?, [17]);
    let active = s.active.as_mut().ok_or("no run")?;
    let tool = active.authorities["small"];
    active.expected = Some(Assignment {
        lease: ToolLease {
            tool_run_id: ToolRunId::new(),
            executor_id: tool.executor_id,
            generation: 1,
        },
        call_id: "0".into(),
        output: tool.output,
    });
    assert_eq!(
        preflight(&s).expect_err("already assigned").code,
        "invalid_batch"
    );
    assert!(effects.is_empty());
    Ok(())
}

#[test]
fn lost_read_authority_does_not_yield_bounds() -> TestResult {
    for cause in ["closed", "removed", "replaced"] {
        let (mut s, client, effects) = fixture()?;
        match cause {
            "closed" => client.close(),
            "removed" => s.registry.remove_client(client.id),
            _ => {
                // Simulate a different executor now owning the advertised name.
                s.registry
                    .entries
                    .get_mut("small")
                    .ok_or("no route")?
                    .authority
                    .executor_id = ExecutorId::new();
            }
        }
        assert_eq!(
            plan(&mut s, &["read_lines", "small"])
                .expect_err("lost read")
                .code,
            "executor_lost"
        );
        assert!(effects.is_empty());
    }
    Ok(())
}

#[test]
fn separate_history_reverse_request_and_model_limits() -> TestResult {
    let (mut s, _client, effects) = fixture()?;
    assert_eq!(
        plan(&mut s, &["small", "oversize"])
            .expect_err("over history")
            .code,
        "result_limit"
    );
    assert_eq!(
        plan(&mut s, &["large"]).expect_err("too much context").code,
        "provider_request_too_large"
    );
    assert_eq!(
        plan(&mut s, &["read_file"; 3])
            .expect_err("too many results")
            .code,
        "provider_request_too_large"
    );

    // Size the full reverse frame independently with the transport encoder.
    let lease = ToolLease {
        tool_run_id: ToolRunId::new(),
        executor_id: ExecutorId::new(),
        generation: u64::MAX,
    };
    let request = |padding| {
        Message::new(Body::Request {
            id: u64::MAX,
            method: "tool.execute".into(),
            params: json!({"session_id":s.id,"lease":lease,"name":"small","arguments":{"data":"x".repeat(padding)}}),
        })
    };
    let available = MAX_FRAME_BYTES + 1 - crate::transport::encode_frame(&request(0))?.len();
    for extra in [0, 1] {
        let padding = available + extra;
        assert_eq!(
            crate::transport::encode_frame(&request(padding)).is_ok(),
            extra == 0
        );
        let mut requested = calls(&["small"]);
        requested[0].arguments = json!({"data":"x".repeat(padding)});
        let active = s.active.as_mut().ok_or("no run")?;
        active.messages.truncate(1);
        propose(active, requested, None);
        let code = preflight(&s).expect_err("oversized exchange").code;
        assert_eq!(
            code,
            if extra == 0 {
                "provider_request_too_large"
            } else {
                "tool_frame_limit"
            }
        );
    }
    assert!(effects.is_empty());
    Ok(())
}
