//! Unix CLI races requiring control of the exact RPC acknowledgment boundary.
use super::*;
use moly_client::protocol::{MessageId, RunId, SessionId};

async fn subscribing() -> Result<(tempfile::TempDir, Cli, Fake, SessionId, u64), TestError> {
    let (directory, cli, mut peer, _) = fixture("first\n").await?;
    let session = SessionId::new();
    let (id, _) = peer.request("session.create").await?;
    peer.respond(id, json!({"session_id":session})).await?;
    let (id, _) = peer.request("subscribe").await?;
    Ok((directory, cli, peer, session, id))
}

async fn start(peer: &mut Fake, id: u64) -> Result<RunId, TestError> {
    peer.respond(id, json!({"live_head":0})).await?;
    let run = RunId::new();
    let (id, _) = peer.request("run.start").await?;
    peer.respond(id, json!({"run_id":run})).await?;
    Ok(run)
}

async fn interrupt(cli: &Cli) -> Result<(), TestError> {
    let pid = cli.child.id().ok_or("CLI exited")?;
    assert!(
        Command::new("kill")
            .args(["-INT", &pid.to_string()])
            .status()
            .await?
            .success()
    );
    Ok(())
}

#[tokio::test]
async fn interrupted_subscribe_closes_instead_of_reusing_partial_setup() -> Result<(), TestError> {
    tokio::time::timeout(Duration::from_secs(5), async {
        let (_directory, mut cli, mut peer, _, _) = subscribing().await?;
        cli.send("second\n").await?;
        interrupt(&cli).await?;
        let mut bytes = Vec::new();
        assert_eq!(
            peer.input.read_until(b'\n', &mut bytes).await?,
            0,
            "reused a partially subscribed connection"
        );
        assert_eq!(cli.child.wait().await?.code(), Some(1));
        Ok::<_, TestError>(())
    })
    .await?
}

#[tokio::test]
async fn ctrl_c_overtakes_an_unanswered_queue_rpc() -> Result<(), TestError> {
    tokio::time::timeout(Duration::from_secs(5), async {
        let (_directory, mut cli, mut peer, session, id) = subscribing().await?;
        let run = start(&mut peer, id).await?;
        cli.send("/pending\n").await?;
        let (pending, _) = peer.request("message.list_pending").await?;
        interrupt(&cli).await?;
        let (cancel, params) = peer.request("run.cancel").await?;
        assert!(params == json!({"session_id":session,"run_id":run}));
        peer.respond(cancel, Value::Null).await?;
        peer.send(json!({"version":1,"type":"event","event":"session.event",
            "params":{"session_id":session,"seq":1,"kind":"run_cancelled","run_id":run}}))
            .await?;
        peer.respond(
            pending,
            json!({"active_run_id":run,"pending":[],"recent":[],"revision":0}),
        )
        .await?;
        assert_eq!(cli.prompt().await?, "moly> ");
        let diagnostic = cli.finish(true).await?;
        assert!(diagnostic.contains("Pending messages: 0") && diagnostic.contains("run cancelled"));
        Ok::<_, TestError>(())
    })
    .await?
}

#[tokio::test]
async fn unanswered_cancellation_does_not_suspend_command_progress() -> Result<(), TestError> {
    tokio::time::timeout(Duration::from_secs(5), async {
        let (_directory, mut cli, mut peer, _, id) = subscribing().await?;
        start(&mut peer, id).await?;
        cli.send("/pending\n").await?;
        let (pending, _) = peer.request("message.list_pending").await?;
        interrupt(&cli).await?;
        peer.request("run.cancel").await?;
        // Deterministic failure instead of waiting out either RPC's deadline.
        // A command that is no longer polled won't observe it.
        peer.respond(pending, Value::Null).await?;
        assert_eq!(cli.child.wait().await?.code(), Some(1));
        Ok::<_, TestError>(())
    })
    .await?
}

#[tokio::test]
async fn legacy_rejection_never_resubmits_or_abandons_the_original() -> Result<(), TestError> {
    tokio::time::timeout(Duration::from_secs(5), async {
        let (_directory, mut cli, mut peer, session, id) = subscribing().await?;
        let run = start(&mut peer, id).await?;
        cli.send("/followup private\n/pending\n").await?;
        for method in ["message.send", "message.list_pending"] {
            let (id, _) = peer.request(method).await?;
            peer.send(json!({"version":1,"type":"error","id":id,
                "error":{"code":"unknown_method","message":"unsupported"}}))
                .await?;
        }
        for (i, kind) in ["assistant_message", "run_completed"]
            .into_iter()
            .enumerate()
        {
            peer.send(json!({"version":1,"type":"event","event":"session.event",
                "params":{"session_id":session,"seq":i+1,"kind":kind,"text":"first","run_id":run}}))
                .await?;
        }
        assert_eq!(cli.prompt().await?, "first\nmoly> ");
        cli.send("fresh\n").await?;
        let (next, params) = peer.request("run.start").await?;
        assert!(params["message"] == "fresh");
        peer.send(json!({"version":1,"type":"error","id":next,
            "error":{"code":"run_busy","message":"busy"}}))
            .await?;
        cli.prompt().await?;
        let stderr = cli.finish(true).await?;
        assert_eq!(stderr.matches("unknown_method").count(), 2);
        assert!(!stderr.contains("private"));
        Ok::<_, TestError>(())
    })
    .await?
}

#[tokio::test]
async fn new_delivery_after_previous_terminal_can_precede_its_acknowledgment()
-> Result<(), TestError> {
    tokio::time::timeout(Duration::from_secs(5), async {
        let (_directory, mut cli, mut peer, session, id) = subscribing().await?;
        let run = start(&mut peer, id).await?;
        cli.send("/followup next\n").await?;
        let (send, _) = peer.request("message.send").await?;
        let next = RunId::new();
        let receipt = json!({"session_id":session,"message_id":MessageId::new(),
            "revision":1,"state":"delivered","run_id":next});
        for (i, mut event) in [
            json!({"kind":"assistant_message","run_id":run,"text":"one"}),
            json!({"kind":"run_completed","run_id":run}),
            json!({"kind":"message_accepted","message":"next"}),
            json!({"kind":"run_started","config_revision":1,"run_id":next}),
            json!({"kind":"assistant_message","run_id":next,"text":"two"}),
            json!({"kind":"run_completed","run_id":next}),
        ]
        .into_iter()
        .enumerate()
        {
            if i == 4 {
                peer.send(
                    json!({"version":1,"type":"event","event":"message.event","params":receipt}),
                )
                .await?;
            }
            event["seq"] = json!(i + 1);
            event["session_id"] = json!(session);
            peer.send(json!({"version":1,"type":"event","event":"session.event","params":event}))
                .await?;
        }
        peer.respond(send, receipt).await?;
        assert_eq!(cli.prompt().await?, "one\ntwo\nmoly> ");
        let diagnostic = cli.finish(true).await?;
        assert_eq!(diagnostic.matches("Delivered message").count(), 1);
        Ok::<_, TestError>(())
    })
    .await?
}
