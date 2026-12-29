//! Exercise the public workspace over an independent duplex Agent Server peer.
use super::*;
use crate::{MemoryWorkspace, WorkspaceError, protocol::workspace};
use std::time::Duration;

const PATH: &str = "notes.txt";
const LIMIT: usize = 64 * 1024;

fn edit(old: &str, new: &str) -> Value {
    json!({"oldText":old,"newText":new})
}

fn batch(changes: &[Value]) -> Value {
    json!({"path":PATH,"edits":changes})
}

fn records() -> [ToolRegistration; 2] {
    let mut expected = [
        ToolRegistration {
            definition: workspace::read_file(),
            effect: ToolEffect::ReadOnly,
            max_output_bytes: 393230,
        },
        ToolRegistration {
            definition: workspace::edit_file(),
            effect: ToolEffect::Mutation,
            max_output_bytes: 256,
        },
    ];
    for record in &mut expected {
        record
            .definition
            .description
            .push_str(" Only the selected in-memory buffer is available. No disk access.");
    }
    expected
}

#[tokio::test]
async fn disconnect_during_review_and_lost_reply_have_distinct_memory_outcomes()
-> Result<(), TestError> {
    tokio::time::timeout(Duration::from_secs(5), async {
        for disconnect in [true, false] {
            let document = MemoryWorkspace::new(PATH, "original")?;
            let (client, _events, peer, mut inbox) = connected().await?;
            let session = SessionId::new();
            let owner = ExecutorId::new();
            let (entered, mut waiting) = tokio::sync::mpsc::channel(1);
            let registration = client.register_guarded_tools_with_approval(
                session,
                document.tools(),
                move |_, _| {
                    let (tx, rx) = tokio::sync::oneshot::channel();
                    entered.try_send(tx).expect("one review");
                    async move { Ok(rx.await.expect("decision")) }
                },
            );
            let expected = records();
            let (result, ack) = tokio::join!(
                registration,
                prepared::accept_guarded(&peer, &mut inbox, session, owner, &expected)
            );
            ack?;
            assert_eq!(result?, owner);
            let mut request = call(session, owner);
            request["name"] = json!("edit_file");
            request["arguments"] = batch(&[edit("original", "changed")]);
            if disconnect {
                let reverse = peer.request("tool.execute", request);
                tokio::pin!(reverse);
                let mut decision = tokio::select! {
                    review = waiting.recv() => review.ok_or("missing review")?,
                    _ = &mut reverse => return Err("finished before review".into()),
                };
                client.close();
                decision.closed().await;
                assert!(reverse.await.is_err());
                let state = document.snapshot().await;
                assert!(state.version == 1 && state.content == "original");
            } else {
                // Complete the actual dispatcher but discard the reply before
                // transport. Closing the Client cannot undo an applied edit.
                let work =
                    super::super::execute(&client.0.peer, &client.0.tools, "tool.execute", request);
                let allow = async {
                    waiting
                        .recv()
                        .await
                        .expect("review")
                        .send(ToolApproval::Allow)
                        .expect("decision");
                };
                let (reply, ()) = tokio::join!(work, allow);
                drop(reply?);
                client.close();
                let state = document.snapshot().await;
                assert!(state.version == 2 && state.content == "changed");
            }
        }
        Ok::<_, TestError>(())
    })
    .await?
}

#[tokio::test]
async fn memory_tools_enforce_the_selected_path_and_reject_conflicts_before_approval()
-> Result<(), TestError> {
    tokio::time::timeout(Duration::from_secs(5), async {
        let long = "é".repeat(513);
        for path in ["", "a\0b", &long] {
            assert!(matches!(
                MemoryWorkspace::new(path, ""),
                Err(WorkspaceError::InvalidPath)
            ));
        }
        assert!(matches!(
            MemoryWorkspace::new(PATH, "é".repeat(LIMIT / 2 + 1)),
            Err(WorkspaceError::TooLarge)
        ));
        let _exact = MemoryWorkspace::new("é".repeat(512), "é".repeat(LIMIT / 2))?;
        let document = MemoryWorkspace::new(PATH, "abc aaa")?;
        let initial = document.snapshot().await;
        let (client, _events, peer, mut inbox) = connected().await?;
        let session = SessionId::new();
        let owner = ExecutorId::new();
        let reviews = Arc::<AtomicUsize>::default();
        let counter = reviews.clone();
        let register = client.register_guarded_tools_with_approval(
            session,
            document.tools(),
            move |_, preview| {
                let decision = if preview.is_none() {
                    Ok(ToolApproval::Allow)
                } else {
                    match counter.fetch_add(1, Ordering::SeqCst) {
                        0 => Ok(ToolApproval::Deny),
                        1 => Err(moly_protocol::ProtocolError::new(
                            "unavailable",
                            "No decision",
                        )),
                        _ => Ok(ToolApproval::Allow),
                    }
                };
                std::future::ready(decision)
            },
        );
        let records = records();
        let (result, ack) = tokio::join!(
            register,
            prepared::accept_guarded(&peer, &mut inbox, session, owner, &records)
        );
        ack?;
        assert_eq!(result?, owner);
        let invoke = async |name: &str, args: Value| -> Result<Value, TestError> {
            let mut request = call(session, owner);
            request["name"] = json!(name);
            request["arguments"] = args;
            let lease = request["lease"].clone();
            let response = peer.request("tool.execute", request).await?;
            assert_eq!(response["lease"], lease);
            let output = response["output"].clone();
            assert!(output.to_string().len() <= if name == "edit_file" { 256 } else { 393230 });
            Ok(output)
        };
        for (args, code) in [
            (json!({}), "invalid_params"),
            (json!({"path":PATH,"version":1}), "invalid_params"),
            (json!({"path":"./notes.txt"}), "tool_file_not_found"),
        ] {
            let result = invoke("read_file", args).await?;
            assert_eq!(result["error"]["code"], code);
            assert!(result.get("content").is_none());
        }
        let valid = edit("bc", "x");
        for (args, code) in [
            (
                json!({"path":"./notes.txt", "edits":[valid]}),
                "tool_file_not_found",
            ),
            (
                json!({"path":PATH,"edits":[valid],"approved":true}),
                "invalid_params",
            ),
            (json!([PATH, [valid]]), "invalid_params"),
            (batch(&[]), "invalid_params"),
            (batch(&vec![valid.clone(); 17]), "invalid_params"),
            (batch(&[json!(["bc", "x"])]), "invalid_params"),
            (
                batch(&[json!({"oldText":"abc","newText":"x","at":0})]),
                "invalid_params",
            ),
            (batch(&[edit("", "x")]), "invalid_params"),
            (batch(&[edit("abc", "abc")]), "no_change"),
            (batch(&[valid.clone(), edit("x", "b")]), "missing_match"),
            (batch(&[valid.clone(), edit("aa", "z")]), "ambiguous_match"),
            (
                batch(&[valid.clone(), valid.clone()]),
                "overlapping_matches",
            ),
            (
                batch(&[valid.clone(), edit("ab", "x")]),
                "overlapping_matches",
            ),
            (
                batch(&[edit("abc", &"é".repeat(LIMIT / 2))]),
                "tool_result_too_large",
            ),
        ] {
            let result = invoke("edit_file", args).await?;
            assert_eq!(result["error"]["code"], code);
            assert!(result.as_object().is_some_and(|fields| fields.len() == 1));
        }
        assert_eq!(reviews.load(Ordering::SeqCst), 0);
        let args = batch(&[valid]);
        let denied = invoke("edit_file", args.clone()).await?;
        assert_eq!(denied["error"]["code"], "tool_permission_denied");
        let fault = invoke("edit_file", args.clone())
            .await
            .expect_err("review failed");
        assert!(matches!(fault.downcast_ref::<crate::transport::Error>(),
            Some(crate::transport::Error::Remote(error)) if error.code == "unavailable"));
        assert_eq!(reviews.load(Ordering::SeqCst), 2);
        assert!(document.snapshot().await == initial);
        // A change before preparation is not a conflict if the old target
        // still matches. Keep the unrelated edit; do not restore the old text.
        let read = invoke("read_file", json!({"path":PATH})).await?;
        assert!(read == json!({"content":"abc aaa"}));
        let unrelated = invoke("edit_file", batch(&[edit(" aaa", " 🌱")])).await?;
        assert_eq!(unrelated, json!({"applied":true,"version":2}));
        let corrected = invoke("edit_file", args).await?;
        assert_eq!(corrected, json!({"applied":true,"version":3}));
        assert!(document.snapshot().await.content == "ax 🌱");

        // Exercise both the maximum resulting document and its worst-case
        // JSON expansion. The two adjacent targets are in reverse order.
        let text = "\0".repeat(LIMIT);
        let result = invoke("edit_file", batch(&[edit(" 🌱", ""), edit("ax", &text)])).await?;
        assert_eq!(result, json!({"applied":true,"version":4}));
        let read = invoke("read_file", json!({"path":PATH})).await?;
        assert!(read == json!({"content":text}));
        assert_eq!(read.to_string().len(), 393230);
        let snapshot = document.snapshot().await;
        assert!(snapshot.version == 4 && snapshot.content == text);
        client.close();
        Ok::<_, TestError>(())
    })
    .await?
}
