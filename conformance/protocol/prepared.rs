//! Guarded approval bounds and prepared operation lifetime across registration changes.
use super::*;
use crate::Preparation;
use moly_protocol::{ProtocolError, ToolLease};
use std::{sync::Mutex, time::Duration};
use tokio::sync::oneshot;

fn registration(name: &str, max_output_bytes: u64) -> ToolRegistration {
    ToolRegistration {
        definition: ToolDefinition {
            name: name.into(),
            description: "probe".into(),
            input_schema: json!({"type":"object"}),
        },
        effect: ToolEffect::Mutation,
        max_output_bytes,
    }
}

pub(super) async fn accept_guarded(
    peer: &Peer,
    inbox: &mut Inbox,
    session: SessionId,
    executor: ExecutorId,
    tools: &[ToolRegistration],
) -> Result<(), TestError> {
    let Some(Incoming::Request { id, method, params }) = inbox.recv().await else {
        return Err("expected guarded registration".into());
    };
    assert_eq!(method, "tools.register_guarded");
    assert_eq!(params, json!({"session_id":session,"tools":tools}));
    peer.respond(id, Ok(json!({"executor_id":executor,"guarded":true})))
        .await?;
    Ok(())
}

#[tokio::test]
async fn guarded_approval_requires_room_for_denial_on_every_tool() -> Result<(), TestError> {
    tokio::time::timeout(Duration::from_secs(5), async {
        let (client, _events, peer, mut inbox) = connected().await?;
        let session = SessionId::new();
        let old = register(&client, &peer, &mut inbox, session, "original").await?;
        let denial = json!({"error":{
            "code":"tool_permission_denied", "message":"Tool execution denied"
        }});
        let bound = u64::try_from(serde_json::to_vec(&denial)?.len())?;
        let entries = Arc::<AtomicUsize>::default();
        let tools = |direct, prepared| {
            let callback = entries.clone();
            vec![
                GuardedTool::new(registration("probe", direct), move |arguments| {
                    callback.fetch_add(1, Ordering::SeqCst);
                    async move { Ok(arguments) }
                }),
                GuardedTool::prepared(
                    registration("other", prepared),
                    |request| async move { Ok(request.arguments) },
                    Value::clone,
                    |value, _| async move { Ok(value) },
                ),
            ]
        };
        for invalid in [tools(bound - 1, bound), tools(bound, bound - 1)] {
            let registration = client.register_guarded_tools_with_approval(
                session, invalid, |_, _| async { Ok(ToolApproval::Allow) },
            );
            tokio::select! {
                result = registration => assert!(matches!(result, Err(crate::Error::DenialTooLarge))),
                _ = inbox.recv() => return Err("undersized registration reached peer".into()),
            }
            assert_eq!(dispatch(&client, session, old).await?["output"], "original");
        }

        let executor = ExecutorId::new();
        let requests = ["deny", "allow"].map(|text| {
            let mut request = call(session, executor);
            request["arguments"] = json!({"text":text});
            request
        });
        let expected = requests.clone();
        let reviews = Arc::<AtomicUsize>::default();
        let reviewed = reviews.clone();
        let registering = client.register_guarded_tools_with_approval(
            session,
            tools(bound, bound),
            move |mut request, preview| {
                let index = reviewed.fetch_add(1, Ordering::SeqCst);
                assert_eq!(json!(request), expected[index]);
                assert_eq!(preview, None);
                request.arguments = Value::Null;
                request.lease.generation += 1;
                assert_ne!(json!(request), expected[index]);
                let decision = [ToolApproval::Deny, ToolApproval::Allow][index];
                async move { Ok(decision) }
            },
        );
        let records = [registration("probe", bound), registration("other", bound)];
        let (registered, ack) = tokio::join!(
            registering,
            accept_guarded(&peer, &mut inbox, session, executor, &records)
        );
        ack?;
        assert_eq!(registered?, executor);
        let [deny, allow] = requests;
        assert_eq!(
            peer.request("tool.execute", deny.clone()).await?,
            json!({"lease":deny["lease"],"output":denial})
        );
        assert_eq!(entries.load(Ordering::SeqCst), 0);
        assert_eq!(
            peer.request("tool.execute", allow.clone()).await?,
            json!({"lease":allow["lease"],"output":allow["arguments"]})
        );
        assert_eq!(entries.load(Ordering::SeqCst), 1);
        assert_eq!(reviews.load(Ordering::SeqCst), 2);
        client.close();
        Ok::<_, TestError>(())
    })
    .await?
}

struct Operation {
    lease: ToolLease,
    _held: oneshot::Receiver<()>,
}

struct Probe {
    executor: ExecutorId,
    finish_preparing: oneshot::Sender<()>,
    review: oneshot::Receiver<oneshot::Sender<()>>,
    lifetime: oneshot::Sender<()>,
    entries: Arc<AtomicUsize>,
}

#[derive(Clone, Copy)]
enum Pause {
    NoHook,
    BeforeRejection,
    BeforeReview,
    InReview,
}

async fn install(
    client: &Client,
    peer: &Peer,
    inbox: &mut Inbox,
    session: SessionId,
    pause: Pause,
) -> Result<Probe, TestError> {
    let with_approval = !matches!(pause, Pause::NoHook);
    let executor = ExecutorId::new();
    let (finish_preparing, ready) = oneshot::channel();
    let (lifetime, held) = oneshot::channel();
    let inputs = Mutex::new(Some((ready, held)));
    let entries = Arc::<AtomicUsize>::default();
    let callback = entries.clone();
    let record = registration("probe", if with_approval { 128 } else { 16 });
    let tool = GuardedTool::try_prepared(
        record.clone(),
        move |request| {
            let (ready, held) = inputs.lock().expect("inputs").take().expect("prepare once");
            async move {
                ready.await.expect("preparation released");
                if matches!(pause, Pause::BeforeRejection) {
                    return Ok(Preparation::Rejected(json!("rejected")));
                }
                Ok(Preparation::Ready(Operation {
                    lease: request.lease,
                    _held: held,
                }))
            }
        },
        move |op| {
            assert!(with_approval, "preview without a reviewer");
            json!(op.lease)
        },
        move |op, lease| {
            callback.fetch_add(1, Ordering::SeqCst);
            assert_eq!(op.lease, lease);
            async { Ok(json!("prepared")) }
        },
    );
    let (entered, review) = oneshot::channel();
    let entered = Mutex::new(Some(entered));
    let registering = async {
        if with_approval {
            client
                .register_guarded_tools_with_approval(
                    session,
                    vec![tool],
                    move |request, preview| {
                        assert_eq!(preview, Some(json!(request.lease)));
                        let (allow, decision) = oneshot::channel();
                        entered
                            .lock()
                            .expect("review")
                            .take()
                            .expect("review once")
                            .send(allow)
                            .expect("reviewer open");
                        async move {
                            decision.await.expect("approval released");
                            Ok(ToolApproval::Allow)
                        }
                    },
                )
                .await
        } else {
            client.register_guarded_tools(session, vec![tool]).await
        }
    };
    let records = [record];
    let (registered, ack) = tokio::join!(
        registering,
        accept_guarded(peer, inbox, session, executor, &records)
    );
    ack?;
    assert_eq!(registered?, executor);
    Ok(Probe {
        executor,
        finish_preparing,
        review,
        lifetime,
        entries,
    })
}

#[tokio::test]
async fn prepared_execution_waits_for_replacement_after_prepare_or_approval()
-> Result<(), TestError> {
    tokio::time::timeout(Duration::from_secs(5), async {
        for (pause, accepted) in [
            (Pause::NoHook, false),
            (Pause::NoHook, true),
            (Pause::BeforeRejection, false),
            (Pause::BeforeRejection, true),
            (Pause::BeforeReview, true),
            (Pause::InReview, false),
            (Pause::InReview, true),
        ] {
            let (client, _events, peer, mut inbox) = connected().await?;
            let session = SessionId::new();
            let reject = matches!(pause, Pause::BeforeRejection);
            let mut probe = install(&client, &peer, &mut inbox, session, pause).await?;
            let execution = dispatch(&client, session, probe.executor);
            tokio::pin!(execution);
            let preparing = poll_waiting(execution.as_mut());
            let (release, waiting) = if matches!(pause, Pause::InReview) {
                probe.finish_preparing.send(()).expect("preparing");
                let reviewing = poll_waiting(execution.as_mut());
                (probe.review.try_recv()?, reviewing)
            } else {
                (probe.finish_preparing, preparing)
            };

            // Finish preparation or approval while the old authority is uncertain.
            let next = counted_probe("replacement", probe.entries.clone());
            let replacement = client.register_tools(session, vec![next]);
            tokio::pin!(replacement);
            poll_waiting(replacement.as_mut());
            let id = request_id(&mut inbox).await?;
            release.send(()).expect("operation pending");
            assert!(waiting.0.load(Ordering::SeqCst));
            let wake = poll_waiting(execution.as_mut());
            if matches!(pause, Pause::BeforeReview | Pause::BeforeRejection) {
                assert!(matches!(probe.review.try_recv(), Err(oneshot::error::TryRecvError::Empty)));
            }
            assert_eq!(probe.lifetime.is_closed(), reject);
            assert_eq!(probe.entries.load(Ordering::SeqCst), 0);
            if accepted {
                let new = ExecutorId::new();
                peer.respond(id, Ok(json!({"executor_id":new}))).await?;
                assert_eq!(replacement.await?, new);
            } else {
                peer.respond(id, Err(ProtocolError::new("run_busy", "active"))).await?;
                assert!(matches!(replacement.await, Err(crate::Error::Remote(e)) if e.code == "run_busy"));
            }
            assert!(wake.0.load(Ordering::SeqCst));
            if accepted {
                assert!(matches!(execution.await, Err(e) if e.code == "stale_lease"));
            } else if reject {
                assert_eq!(execution.await?["output"], "rejected");
            } else {
                assert_eq!(execution.await?["output"], "prepared");
            }
            assert_eq!(probe.entries.load(Ordering::SeqCst), usize::from(!accepted && !reject));
            assert!(probe.lifetime.is_closed());
            client.close();
        }
        Ok::<_, TestError>(())
    })
    .await?
}

#[tokio::test]
async fn stalled_preparation_releases_retired_policy_without_prompting() -> Result<(), TestError> {
    tokio::time::timeout(Duration::from_secs(5), async {
        let (client, _events, peer, mut inbox) = connected().await?;
        let session = SessionId::new();
        let mut probe = install(&client, &peer, &mut inbox, session, Pause::BeforeReview).await?;
        let execution = dispatch(&client, session, probe.executor);
        tokio::pin!(execution);
        poll_waiting(execution.as_mut());

        // Only the hook owns the review sender. Retirement must release it
        // even if preparation never completes.
        register(&client, &peer, &mut inbox, session, "replacement").await?;
        assert!(matches!(
            probe.review.try_recv(),
            Err(oneshot::error::TryRecvError::Closed)
        ));
        probe.finish_preparing.send(()).expect("still preparing");
        assert!(matches!(execution.await, Err(e) if e.code == "stale_lease"));
        assert!(probe.lifetime.is_closed());
        assert_eq!(probe.entries.load(Ordering::SeqCst), 0);
        client.close();
        Ok::<_, TestError>(())
    })
    .await?
}

#[tokio::test]
async fn disconnect_or_abandonment_drops_the_operation_during_review() -> Result<(), TestError> {
    tokio::time::timeout(Duration::from_secs(5), async {
        for disconnect in [false, true] {
            let (client, _events, peer, mut inbox) = connected().await?;
            let session = SessionId::new();
            let mut probe = install(&client, &peer, &mut inbox, session, Pause::InReview).await?;
            probe.finish_preparing.send(()).expect("preparation open");
            if disconnect {
                let reverse = peer.request("tool.execute", call(session, probe.executor));
                tokio::pin!(reverse);
                let mut decision = tokio::select! {
                    review = probe.review => review?,
                    _ = &mut reverse => return Err("execution ended before approval".into()),
                };
                assert!(!probe.lifetime.is_closed());
                peer.close();
                assert!(reverse.await.is_err());
                decision.closed().await;
                probe.lifetime.closed().await;
            } else {
                let mut execution = Box::pin(dispatch(&client, session, probe.executor));
                poll_waiting(execution.as_mut());
                let decision = probe.review.try_recv()?;
                assert!(!probe.lifetime.is_closed());
                drop(execution);
                assert!(decision.is_closed());
                assert!(probe.lifetime.is_closed());
            }
            assert_eq!(probe.entries.load(Ordering::SeqCst), 0);
            client.close();
        }
        Ok::<_, TestError>(())
    })
    .await?
}
