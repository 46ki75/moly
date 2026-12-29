//! Characterize the model-visible namespace and the actual owners of mixed batches.
use super::*;
use crate::GuardedTool;
use moly_protocol::{ToolEffect, ToolRegistration};

fn definition(name: &str) -> ToolDefinition {
    ToolDefinition {
        name: name.into(),
        ..tool_definition()
    }
}

fn hosted(name: &str) -> Tool {
    Tool::new(definition(name), |_| async { Ok(json!("ordinary")) })
}

fn guarded(name: &str) -> GuardedTool {
    GuardedTool::new(
        ToolRegistration {
            definition: definition(name),
            effect: ToolEffect::ReadOnly,
            max_output_bytes: 9,
        },
        |_| async { Ok(json!("guarded")) },
    )
}

#[tokio::test]
async fn mixed_routes_share_one_namespace_and_keep_their_owners() -> TestResult {
    bounded(async {
        for discover in [false, true] {
            let mut fixture =
                Fixture::with_args(if discover { &["--discover"] } else { &[] }).await?;
            let (first, mut events) = fixture.client().await?;
            let (second, _events) = fixture.client().await?;
            fixture.configure(&first).await?;
            let session = first.create_session().await?;
            first.subscribe(session, 0).await?;
            let z = first.register_tools(session, vec![hosted("z")]).await?;
            let a = second
                .register_guarded_tools(session, vec![guarded("a")])
                .await?;
            assert_ne!(a, z);

            let mut names = vec!["read_file"];
            if discover {
                names.extend(["list_directory", "read_lines", "search_text"]);
            }
            // A late conflict must not install the first entry or retire the old set.
            for &name in &names {
                assert_remote(
                    first
                        .register_tools(session, vec![hosted("partial"), hosted(name)])
                        .await,
                    "invalid_tool",
                );
                assert_remote(
                    second
                        .register_guarded_tools(session, vec![guarded("partial"), guarded(name)])
                        .await,
                    "invalid_tool",
                );
            }
            assert_remote(
                first
                    .register_tools(session, vec![hosted("left"), hosted("a")])
                    .await,
                "invalid_tool",
            );
            assert_remote(
                second
                    .register_guarded_tools(session, vec![guarded("right"), guarded("z")])
                    .await,
                "invalid_tool",
            );

            let run = first.start_run(session, "mixed".into()).await?;
            let request = fixture.next_request().await?;
            names.extend(["a", "z"]);
            let tools = request.body["tools"].as_array().ok_or("tools missing")?;
            assert_eq!(
                tools
                    .iter()
                    .filter_map(|t| t["function"]["name"].as_str())
                    .collect::<Vec<_>>(),
                names
            );
            assert_eq!(tools.len(), names.len());
            request
                .respond(tool_batch_response(&[
                    ("one", "z", json!({"text":"one"})),
                    ("two", "read_file", json!({"path":"absent.txt"})),
                    ("three", "a", json!({"text":"three"})),
                ]))
                .await?;
            let request = fixture.next_request().await?;
            let messages = &request.body["messages"];
            assert_tool_output(&messages[2], "one", json!("ordinary"))?;
            assert_tool_output(
                &messages[3],
                "two",
                json!({"error":{
                    "code":"tool_file_not_found", "message":"Requested file was not found"
                }}),
            )?;
            assert_tool_output(&messages[4], "three", json!("guarded"))?;
            request.respond(final_response("done")).await?;
            let ended = until_terminal(&mut events, run).await?;
            assert_tool_leases(&ended, 3);
            let owners: Vec<_> = ended
                .iter()
                .filter_map(|event| match &event.kind {
                    EventKind::ToolStarted { name, lease, .. } => {
                        Some((name.as_str(), lease.executor_id))
                    }
                    _ => None,
                })
                .collect();
            assert_eq!(owners[0], ("z", z));
            assert_eq!(owners[1].0, "read_file");
            assert!(![a, z].contains(&owners[1].1));
            assert_eq!(owners[2], ("a", a));
            assert!(matches!(
                ended.last().map(|e| &e.kind),
                Some(EventKind::RunCompleted { .. })
            ));
            fixture.stop().await?;
        }
        Ok(())
    })
    .await
}
