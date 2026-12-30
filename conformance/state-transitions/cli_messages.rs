//! Keep HTTP turns open until the CLI acknowledges each live queue operation.
use super::*;
use moly_client::protocol::{MessageMode, MessageSend};

#[tokio::test]
async fn live_commands_target_the_displayed_run_and_render_only_our_followup()
-> Result<(), TestError> {
    tokio::time::timeout(Duration::from_secs(15), async {
        let (directory, endpoint, mut server, listener, observer) = fixture(true).await?;
        let mut cli = Cli::spawn(&endpoint, directory.path())?;
        cli.prompt().await?;
        cli.send("first\n").await?;
        let (_, first) = request(&listener).await?;
        let session = cli.session(&server).await?;
        let active = observer
            .list_pending(session)
            .await?
            .active_run_id
            .ok_or("no active run")?;

        cli.send("/steer private-guide\n/followup private-drop\n/pending\n")
            .await?;
        for _ in 0..2 {
            let ack = cli.diagnostic().await?;
            assert!(ack.starts_with("Queued message ") && !ack.contains("private"));
        }
        assert_eq!(cli.diagnostic().await?, "Pending messages: 2\n");
        let pending = observer.list_pending(session).await?.pending;
        let steer = pending
            .iter()
            .find(|item| item.message == "private-guide")
            .ok_or("missing steer")?;
        assert!(matches!(steer.mode, MessageMode::Steer));
        assert_eq!(steer.expected_run_id, Some(active));
        let discard = pending
            .iter()
            .find(|item| item.message == "private-drop")
            .ok_or("missing follow-up")?
            .message_id;
        let listing = cli.diagnostic().await? + &cli.diagnostic().await?;
        assert!(listing.contains(&format!("{discard} followup queued")));
        assert!(!listing.contains("private"));
        // Empty lines cannot postpone a discard past its delivery boundary.
        cli.send(&format!(" \t\n/discard {discard}\n")).await?;
        assert_eq!(
            cli.diagnostic().await?,
            format!("Discarded message {discard}.\n")
        );
        assert_eq!(
            observer.list_pending(session).await?.active_run_id,
            Some(active)
        );

        observer
            .send_message(MessageSend {
                session_id: session,
                message: "other client".into(),
                mode: MessageMode::FollowUp,
                expected_run_id: None,
            })
            .await?;
        cli.send(
            "/followup private-keep\n//steer literal\n/new\n/followup private-no-session\n/quit\n",
        )
        .await?;
        assert!(cli.diagnostic().await?.starts_with("Queued message "));
        respond(first, 200, "one").await?;
        for (expected, reply) in [
            ("other client", "private-other"),
            ("private-keep", "two"),
            ("/steer literal", "three"),
        ] {
            let (body, stream) = request(&listener).await?;
            let last = body["messages"]
                .as_array()
                .and_then(|items| items.last())
                .ok_or("missing message")?;
            assert!(last["content"] == expected);
            respond(stream, 200, reply).await?;
        }
        let (stdout, stderr) = cli.finish().await?;
        assert_eq!(
            stdout,
            "one\ntwo\nmoly> three\nmoly> New conversation on the next message.\nmoly> moly> "
        );
        assert!(
            stderr.contains("target run ended")
                && stderr.contains("existing Agent Server conversation")
        );
        assert!(!stderr.contains("private") && !stderr.contains("; session "));
        observer.close();
        server.stop().await?;
        Ok::<_, TestError>(())
    })
    .await?
}

#[cfg(unix)]
#[tokio::test]
async fn waiting_for_our_followup_never_grants_control_over_another_run() -> Result<(), TestError> {
    tokio::time::timeout(Duration::from_secs(15), async {
        let (directory, endpoint, mut server, listener, observer) = fixture(true).await?;
        let mut cli = Cli::spawn(&endpoint, directory.path())?;
        cli.prompt().await?;
        cli.send("first\n").await?;
        let (_, first) = request(&listener).await?;
        let session = cli.session(&server).await?;
        respond(first, 200, "ready").await?;
        cli.prompt().await?;
        let foreign = observer.start_run(session, "other".into()).await?;
        let (_, blocked) = request(&listener).await?;
        cli.send("/followup later\n/steer never\n").await?;
        assert!(cli.diagnostic().await?.starts_with("Queued message "));
        assert!(cli.diagnostic().await?.contains("requires an active run"));
        let pid = cli.child.id().ok_or("missing CLI")?;
        assert!(
            Command::new("kill")
                .args(["-INT", &pid.to_string()])
                .status()
                .await?
                .success()
        );
        assert!(
            cli.diagnostic()
                .await?
                .contains("No active run from this CLI")
        );
        let snapshot = observer.list_pending(session).await?;
        assert_eq!(snapshot.active_run_id, Some(foreign));
        assert_eq!(snapshot.revision, 1);
        assert_eq!(snapshot.pending.len(), 1);
        cli.send(&format!("/discard {}\n", snapshot.pending[0].message_id))
            .await?;
        assert_eq!(cli.prompt().await?, "moly> ");
        assert_eq!(
            observer.list_pending(session).await?.active_run_id,
            Some(foreign)
        );
        respond(blocked, 200, "other").await?;
        assert!(cli.finish().await?.0.is_empty());
        observer.close();
        server.stop().await?;
        Ok::<_, TestError>(())
    })
    .await?
}

#[tokio::test]
async fn oversized_steer_does_not_abandon_an_active_run() -> Result<(), TestError> {
    tokio::time::timeout(Duration::from_secs(15), async {
        let (directory, endpoint, mut server, listener, observer) = fixture(true).await?;
        let mut cli = Cli::spawn(&endpoint, directory.path())?;
        cli.prompt().await?;
        cli.send("first\n").await?;
        let (_, first) = request(&listener).await?;
        let session = cli.session(&server).await?;
        let large = "x".repeat(moly_client::protocol::MAX_FRAME_BYTES);
        cli.send(&format!("/steer {large}\n")).await?;
        assert!(
            cli.diagnostic().await?.contains("invalid_params"),
            "oversize steer not rejected locally"
        );
        assert_eq!(observer.list_pending(session).await?.revision, 0);
        respond(first, 200, "done").await?;
        assert_eq!(cli.prompt().await?, "done\nmoly> ");
        cli.finish().await?;
        observer.close();
        server.stop().await?;
        Ok::<_, TestError>(())
    })
    .await?
}

#[tokio::test]
async fn idle_followup_is_rendered_and_cancellation_leaves_held_messages_inspectable()
-> Result<(), TestError> {
    tokio::time::timeout(Duration::from_secs(15), async {
        let (directory, endpoint, mut server, listener, observer) = fixture(true).await?;
        let mut cli = Cli::spawn(&endpoint, directory.path())?;
        cli.prompt().await?;
        cli.send("first\n").await?;
        let (_, first) = request(&listener).await?;
        let session = cli.session(&server).await?;
        respond(first, 200, "ready").await?;
        assert_eq!(cli.prompt().await?, "ready\nmoly> ");

        cli.send("/followup private-now\n").await?;
        let (_, blocked) = request(&listener).await?;
        let run = observer
            .list_pending(session)
            .await?
            .active_run_id
            .ok_or("no follow-up run")?;
        assert!(
            cli.diagnostic()
                .await?
                .ends_with(&format!("to run {run}.\n"))
        );
        cli.send("/followup private-held\n").await?;
        assert!(cli.diagnostic().await?.starts_with("Queued message "));
        observer.cancel_run(session, run).await?;
        drop(blocked);
        assert_eq!(cli.prompt().await?, "moly> ");
        let pending = observer.list_pending(session).await?.pending;
        assert_eq!(pending.len(), 1);
        assert!(pending[0].held);
        let held = pending[0].message_id;
        cli.send(&format!("/pending\n/discard {held}\n/quit\n"))
            .await?;
        let (stdout, stderr) = cli.finish().await?;
        assert_eq!(stdout, "moly> moly> ");
        assert!(stderr.contains("run cancelled") && stderr.contains("resend explicitly"));
        assert!(stderr.contains(&format!("{held} followup held")));
        assert!(!stderr.contains("private"));
        assert!(observer.list_pending(session).await?.pending.is_empty());
        observer.close();
        server.stop().await?;
        Ok::<_, TestError>(())
    })
    .await?
}
