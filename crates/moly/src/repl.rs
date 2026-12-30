//! Shared line-oriented UI and the Agent Server-backed event loop.
mod messages;

use crate::{
    Error, ServerTarget,
    backend::{Backend, rpc, spawn_server},
};
use moly_client::{
    Interaction, Update,
    protocol::{AuthAttemptId, EventKind, ProtocolError, RunId, SessionId, auth::*},
};
use std::io::{self, BufRead, Write};
use tokio::sync::mpsc;

pub(crate) const HELP: &str = "Enter a message to run it in the current conversation.
/help       Show this help (no backend needed)
/new        Start a fresh conversation on the next message
/login      Sign in using the configured Provider (lazy backend setup)
/auth       Show local auth status (/auth status also works)
/logout     Clear credentials and attempt revocation
/quit       Exit the CLI; any Agent Server stays running (/exit also works)
//text      Send a message starting with / instead of a command
Ctrl-C cancels an active run or login; at an idle prompt it exits. EOF exits.
Agent Server only, after the first message:
/steer TEXT     Guide this CLI's active run at its next tool continuation, if any
/followup TEXT  Request a separate run in this conversation, queuing if busy
/pending        List pending and held message IDs without showing their text
/discard ID     Remove a pending message, not a running task
These commands work during runs. Other input waits in order, blocking later commands
until this CLI's runs and queued follow-ups finish. Held messages need explicit resending.
During auth, EOF or /quit cancels and exits; other input is ignored.
OAuth pilot: MOLY_PROVIDER=openai-codex requires MOLY_MODEL and MOLY_AUTH_STATE_FILE.
URLs are presented for you to open; no browser is launched.
The Agent Server manages the agentic loop (executable: moly-server).
Tokens stay in host memory: Agent Server by default, CLI with --direct.
--profile <name> selects a named configuration instead of MOLY_PROFILE.
    A configured Agent Server still wins. Profile selection does not grant tools.
--discover spawns an Agent Server with bounded read-only discovery in a trusted workspace.
--edit <relative-path> lets the model read and edit one existing file under the current
    directory without prompting (Linux only). Cancellation does not undo writes.
--direct explicitly hosts MPP without an Agent Server: no tools, replay, or shared sessions.";

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Input<'a> {
    Empty,
    Help,
    New,
    Auth(AuthOperation),
    Server(messages::Command<'a>),
    Quit,
    Unknown,
    Message(&'a str),
}

pub(crate) fn parse(line: &str) -> Input<'_> {
    let trimmed = line.trim();
    match trimmed {
        "" => Input::Empty,
        "/help" => Input::Help,
        "/new" => Input::New,
        "/login" => Input::Auth(AuthOperation::Login),
        "/auth" | "/auth status" => Input::Auth(AuthOperation::Status),
        "/logout" => Input::Auth(AuthOperation::Logout),
        "/quit" | "/exit" => Input::Quit,
        _ if trimmed.starts_with("//") => Input::Message(&trimmed[1..]),
        _ if trimmed.starts_with('/') => Input::Unknown,
        _ => Input::Message(line.trim_end()),
    }
}

// Before the first message and in direct mode, only shared commands apply.
fn parse_server(line: &str) -> Input<'_> {
    match parse(line) {
        Input::Unknown => messages::parse(line.trim()).map_or(Input::Unknown, Input::Server),
        input => input,
    }
}

pub(crate) fn prompt() -> io::Result<()> {
    print!("moly> ");
    io::stdout().flush()
}

pub(crate) fn local(input: Input<'_>) {
    match input {
        Input::Help => println!("{HELP}"),
        Input::New => println!("New conversation on the next message."),
        Input::Server(_) => {
            eprintln!("This command requires an existing Agent Server conversation.")
        }
        Input::Unknown => eprintln!("Unknown command. Use /help, or // to send a literal slash."),
        _ => {}
    }
}

pub(crate) enum First {
    Message(String),
    Auth(AuthOperation),
}
pub(crate) fn first_message() -> io::Result<Option<First>> {
    let stdin = io::stdin();
    let mut stdin = stdin.lock();
    loop {
        // Local commands, blank lines, and EOF need no runtime or config discovery.
        prompt()?;
        let mut line = String::new();
        if stdin.read_line(&mut line)? == 0 {
            return Ok(None);
        }
        match parse(&line) {
            Input::Quit => return Ok(None),
            Input::Message(message) => return Ok(Some(First::Message(message.into()))),
            Input::Auth(operation) => return Ok(Some(First::Auth(operation))),
            input => local(input),
        }
    }
}

pub(crate) fn input_lines() -> io::Result<mpsc::Receiver<io::Result<String>>> {
    let (sender, receiver) = mpsc::channel(1);
    // Tokio stdin uses an uncancelable blocking task that can hold runtime shutdown
    // until another keystroke. A detached OS thread lets idle disconnect/Ctrl-C exit
    // while stdin is still open. Two decoded lines can wait ahead of the UI,
    // which may also hold one lookahead line during an Agent Server run.
    std::thread::Builder::new()
        .name("moly-stdin".into())
        .spawn(move || {
            let stdin = io::stdin();
            for line in stdin.lock().lines() {
                let failed = line.is_err();
                if sender.blocking_send(line).is_err() || failed {
                    break;
                }
            }
        })?;
    Ok(receiver)
}

#[derive(Default)]
struct Conversation {
    workspace: Option<moly_client::FileWorkspace>,
    buffered: Option<io::Result<String>>,
}

pub(crate) async fn run(mut target: ServerTarget, first: First) -> Result<(), Error> {
    let mut lines = input_lines()?;
    let editing = target.profile.edit_path().is_some();
    let mut conversation = Conversation::default();
    let mut backend: Option<Backend> = None;
    let (mut line, operation) = match first {
        First::Message(message) => (message, None),
        First::Auth(operation) => (String::new(), Some(operation)),
    };
    // Never reparse the first message: //help must remain literal /help.
    let mut input = operation.map(Input::Auth).unwrap_or(Input::Message(&line));
    loop {
        let result = match input {
            Input::Quit => break,
            Input::New => {
                let result = match backend.as_mut() {
                    // A rejection can leave the old tools active; a later
                    // unsubscribe failure can leave them retired. In either
                    // case close instead of reusing a partially reset session.
                    Some(backend) if editing => tokio::select! {
                        biased;
                        signal = tokio::signal::ctrl_c() => {
                            signal?;
                            return Err(Error::SetupInterrupted);
                        }
                        result = backend.new_session() => Ok(result?),
                    },
                    Some(backend) => backend.new_session().await,
                    None => Ok(()),
                };
                if result.is_ok() {
                    local(Input::New);
                }
                result
            }
            Input::Message(_) | Input::Server(_) => {
                submit(
                    &mut target,
                    &mut backend,
                    &mut conversation,
                    input,
                    &mut lines,
                )
                .await
            }
            Input::Auth(operation) => {
                match authenticate(&mut target, &mut backend, operation, &mut lines).await {
                    Ok(true) => break,
                    Ok(false) => Ok(()),
                    Err(error) => Err(error),
                }
            }
            input => {
                local(input);
                Ok(())
            }
        };
        match result {
            // A timed-out command may already have committed. Never resubmit it.
            Err(error @ (Error::Timeout(_) | Error::Disconnected)) => return Err(error),
            Err(Error::Client(moly_client::Error::Closed)) if editing => {
                return Err(Error::Disconnected);
            }
            Err(
                error @ (Error::Workspace(_)
                | Error::EditProvider
                | Error::GuardedTools(_)
                | Error::SetupInterrupted),
            ) => return Err(error),
            Err(error) => eprintln!("error: {error}"),
            Ok(()) => {}
        }
        prompt()?;
        line = loop {
            if let Some(next) = conversation.buffered.take() {
                break next?;
            }
            tokio::select! {
                signal = tokio::signal::ctrl_c() => {
                    signal?;
                    println!();
                    return Ok(());
                }
                event = async {
                    match backend.as_mut() {
                        Some(backend) => backend.events.recv().await,
                        None => std::future::pending().await,
                    }
                } => {
                    // Drain events from old runs while idle; only the submitted run
                    // is rendered below. Closure must be noticed without more input.
                    if event.is_none() { return Err(Error::Disconnected); }
                }
                next = lines.recv() => {
                    let Some(next) = next else { return Ok(()); };
                    break next?;
                }
            }
        };
        input = parse_server(&line);
    }
    Ok(())
}

async fn connect_backend<'a>(
    target: &mut ServerTarget,
    backend: &'a mut Option<Backend>,
) -> Result<&'a mut Backend, Error> {
    if let Some(backend) = backend {
        return Ok(backend);
    }
    // Cache the address even if connection fails: retrying setup must not
    // spawn a second unmanaged Server or change the selected profile.
    let address = match &target.endpoint {
        Some(address) => address,
        None => target.endpoint.insert(spawn_server(&target.profile).await?),
    };
    Ok(backend.insert(Backend::connect(address, target.named.clone()).await?))
}

async fn authenticate(
    target: &mut ServerTarget,
    backend: &mut Option<Backend>,
    operation: AuthOperation,
    lines: &mut mpsc::Receiver<io::Result<String>>,
) -> Result<bool, Error> {
    let editing = target.profile.edit_path().is_some();
    let interrupt = tokio::signal::ctrl_c();
    tokio::pin!(interrupt);
    let (backend, snapshot) = tokio::select! {
        biased;
        signal = &mut interrupt, if editing => {
            signal?;
            return Err(Error::SetupInterrupted);
        }
        setup = async {
            let backend = connect_backend(target, backend).await?;
            let snapshot = backend.ensure_config().await?;
            Ok::<_, Error>((backend, snapshot))
        } => setup?,
    };
    let owned = backend.owns_auth_state(&snapshot)?;
    let attempt_id = AuthAttemptId::new();
    let interaction = (operation == AuthOperation::Login)
        .then(|| Interaction::new(|request| async move { present_auth_url(&request.url) }));
    let client = backend.client.clone();
    let auth = client.authenticate(
        AuthCommand {
            attempt_id,
            operation,
            config_revision: snapshot.revision,
        },
        interaction,
    );
    tokio::pin!(auth);
    let mut cancelling = false;
    let mut exiting = false;
    let mut input_error = None;
    let result = loop {
        tokio::select! {
            biased;
            // Poll/send auth first: already-buffered EOF or Ctrl-C must not send
            // auth.cancel before the original command exists on this connection.
            // Human login uses the Server's auth deadline, NOT the 10-second RPC
            // helper. Cancellation leaves this future alive until its terminal reply.
            result = &mut auth => break result,
            signal = &mut interrupt, if !cancelling => {
                signal?;
                request_auth_cancel(&client, attempt_id).await?;
                cancelling = true;
            }
            next = lines.recv(), if !exiting => {
                match next {
                    None => exiting = true,
                    Some(Err(error)) => { input_error = Some(error); exiting = true; }
                    Some(Ok(line)) if parse(&line) == Input::Quit => exiting = true,
                    Some(Ok(_)) => eprintln!("Authentication active; use Ctrl-C to cancel. Other input ignored."),
                }
                if exiting && !cancelling {
                    request_auth_cancel(&client, attempt_id).await?;
                    cancelling = true;
                }
            }
            event = backend.events.recv() => {
                if event.is_none() { return Err(Error::Disconnected); }
            }
        }
    };
    if let Some(error) = input_error {
        return Err(error.into());
    }
    let completion = match result {
        Ok(mut status) => {
            let saved = backend
                .persist_registration(&snapshot, status.registration.take(), owned)
                .await;
            if saved.is_ok() {
                show_auth_status(operation, &status);
            }
            saved
        }
        Err(moly_client::Error::Remote(error)) if cancelling && error.code == "auth_cancelled" => {
            eprintln!("Authentication cancelled.");
            Ok(())
        }
        Err(error) => Err(error.into()),
    };
    if exiting {
        // EOF/quit remains an exit intention even when completion won the cancel
        // race with an error, or saving the nonsecret registration failed.
        if let Err(error) = completion {
            eprintln!("error: {error}");
        }
        return Ok(true);
    }
    completion?;
    Ok(false)
}
async fn request_auth_cancel(
    client: &moly_client::Client,
    attempt_id: AuthAttemptId,
) -> Result<(), Error> {
    match rpc(client.cancel_auth(attempt_id)).await {
        Ok(()) => Ok(()),
        // The auth terminal response still resolves the completion/cancel race.
        Err(Error::Client(moly_client::Error::Remote(error))) if error.code == "not_active" => {
            Ok(())
        }
        Err(error) => Err(error),
    }
}

pub(crate) fn show_auth_status(operation: AuthOperation, status: &AuthStatus) {
    println!(
        "Authentication: {}",
        if status.authenticated {
            "signed in"
        } else {
            "signed out"
        }
    );
    if operation == AuthOperation::Logout && status.revocation_confirmed == Some(false) {
        println!("Upstream revocation was not confirmed.");
    }
}

pub(crate) fn present_auth_url(url: &str) -> Result<InteractionOutcome, ProtocolError> {
    if !safe_auth_url(url) {
        return Err(ProtocolError::new(
            "interaction_unavailable",
            "unsafe auth URL",
        ));
    }
    // Explicit UI only: never tracing, shell evaluation, or an automatic browser.
    println!("Open this HTTPS URL in your browser:\n{url}");
    io::stdout()
        .flush()
        .map_err(|_| ProtocolError::new("interaction_unavailable", "cannot present auth URL"))?;
    Ok(InteractionOutcome::Opened)
}

fn safe_auth_url(url: &str) -> bool {
    if url.len() > 8192
        || !url.is_ascii()
        || url.chars().any(|ch| ch.is_control() || ch.is_whitespace())
        || url.contains('\\')
    {
        return false;
    }
    let Some(rest) = url.strip_prefix("https://") else {
        return false;
    };
    if rest.contains('#') {
        return false;
    }
    let authority = rest.split(['/', '?']).next().unwrap_or_default();
    let (host, port) = authority
        .split_once(':')
        .map_or((authority, None), |(host, port)| (host, Some(port)));
    if host.is_empty()
        || !host.split('.').all(|label| {
            !label.is_empty()
                && !label.starts_with('-')
                && !label.ends_with('-')
                && label
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
        })
    {
        return false;
    }
    if port.is_some_and(|port| {
        !port.bytes().all(|byte| byte.is_ascii_digit())
            || port.parse::<u16>().map_or(true, |port| port == 0)
    }) {
        return false;
    }
    if let Some((_, query)) = rest.split_once('?') {
        for part in query.split('&') {
            let key = part
                .split('=')
                .next()
                .unwrap_or_default()
                .to_ascii_lowercase();
            // Encoded parameter names and token/hint-bearing URLs are not needed
            // by this pilot; reject rather than accidentally presenting credentials.
            if key.contains('%')
                || ["token", "secret", "password", "credential"]
                    .iter()
                    .any(|part| key.contains(part))
                || key == "code"
            {
                return false;
            }
        }
    }
    true
}

async fn cancel(
    client: &moly_client::Client,
    session: SessionId,
    active: Option<RunId>,
) -> Result<bool, Error> {
    let Some(run) = active else {
        eprintln!("No active run from this CLI. Use /pending and /discard ID.");
        return Ok(false);
    };
    match rpc(client.cancel_run(session, run)).await {
        Ok(()) => Ok(true),
        // Completion may have won the race. Drain its terminal event normally.
        Err(Error::Client(moly_client::Error::Remote(error))) if error.code == "not_active" => {
            Ok(true)
        }
        Err(Error::Client(moly_client::Error::Remote(error))) => {
            eprintln!("Cancellation rejected: {}", error.code);
            Ok(false)
        }
        Err(error @ Error::Timeout(_)) => Err(error),
        Err(_) => Err(Error::Disconnected),
    }
}

async fn submit(
    target: &mut ServerTarget,
    backend: &mut Option<Backend>,
    conversation: &mut Conversation,
    input: Input<'_>,
    lines: &mut mpsc::Receiver<io::Result<String>>,
) -> Result<(), Error> {
    let current = backend.as_ref().and_then(Backend::current_session);
    if matches!(input, Input::Server(_)) && current.is_none() {
        local(input);
        return Ok(());
    }
    // Keep listening through run.start so a Ctrl-C while waiting for the
    // run ID can still cancel that run once the Server acknowledges it.
    let interrupt = tokio::signal::ctrl_c();
    tokio::pin!(interrupt);
    let workspace = &mut conversation.workspace;
    let setup = async {
        if let Input::Server(ref command) = input {
            let session = current.ok_or(Error::Disconnected)?;
            let backend = backend.as_mut().ok_or(Error::Disconnected)?;
            if !command
                .preflight(&backend.client, target.profile.edit_path())
                .await?
            {
                return Ok(None);
            }
            return Ok(Some((backend, session)));
        }
        // Pin once, before the first model turn. /new replaces the grant
        // but must never grant access to a different inode at the same path.
        if let Some(path) = target.profile.edit_path()
            && workspace.is_none()
        {
            *workspace =
                Some(moly_client::FileWorkspace::open(&std::env::current_dir()?, path).await?);
        }
        let backend = connect_backend(target, backend).await?;
        let session = backend
            .session(workspace.as_ref().zip(target.profile.edit_path()))
            .await?;
        Ok::<_, Error>(Some((backend, session)))
    };
    let ready = tokio::select! {
        biased;
        signal = &mut interrupt => {
            signal?;
            // A subscription or registration may already have committed.
            // Never return to the prompt with a partially attached session.
            return Err(Error::SetupInterrupted);
        }
        result = setup => result?,
    };
    let Some((backend, session)) = ready else {
        return Ok(());
    };
    let mut runs = messages::Runs::new(session);
    match input {
        Input::Message(message) => {
            runs.active = Some(rpc(backend.client.start_run(session, message.into())).await?);
        }
        Input::Server(command) => runs.command(&backend.client, command).await?,
        _ => unreachable!("only model messages and Server commands reach submit"),
    }
    // A lease proves assignment, not execution. Even a completed tool can
    // leave effects behind if a later model step fails.
    let mut caution = "";
    let mut cancel_requested = false;
    // Stay subscribed in this loop through delivery and all our terminal events.
    // Idle and auth code may discard updates only once no work of ours remains.
    while runs.outstanding() {
        tokio::select! {
            biased;
            signal = &mut interrupt, if !cancel_requested => {
                signal?;
                interrupt.set(tokio::signal::ctrl_c());
                cancel_requested = cancel(&backend.client,session,runs.active).await?;
            }
            update = backend.events.recv_update() => {
                let event = match update.ok_or(Error::Disconnected)? {
                    Update::Message(receipt) => {
                        runs.receipt(receipt)?;
                        continue;
                    }
                    Update::Session(event) => event,
                };
                let Some(run) = runs.active else { continue; };
                if event.session_id != session { continue; }
                match &event.kind {
                    EventKind::ToolStarted { run_id, .. } if *run_id == run => {
                        caution = " Check for tool effects before repeating the action; a tool may still be running.";
                    }
                    EventKind::AssistantMessage { run_id, text } if *run_id == run => println!("{text}"),
                    EventKind::RunFailed { run_id, error } if *run_id == run => {
                        if error.code == "provider_request_too_large" {
                            eprintln!(
                                "run failed: {}: Request too large. Your message was accepted. \
                                 Earlier actions may already have taken effect.{caution} \
                                 Use /new to start a fresh session.",
                                error.code
                            );
                        } else {
                            eprintln!("run failed: {error}{caution}");
                        }
                    }
                    EventKind::RunCancelled { run_id } if *run_id == run => eprintln!("run cancelled{caution}"),
                    _ => {},
                }
                if event.kind.terminal_run() == Some(run) {
                    runs.active = None;
                    caution = "";
                    cancel_requested = false;
                }
            }
            Some(next) = lines.recv(), if conversation.buffered.is_none() && !cancel_requested => {
                let command = match next.as_deref().map(parse_server) {
                    Ok(Input::Empty) => continue,
                    Ok(Input::Server(command)) => command,
                    _ => {
                        // Backpressure stdin rather than letting a later command
                        // overtake ordinary text, /new, or /quit.
                        conversation.buffered = Some(next);
                        continue;
                    }
                };
                // Abandon unsent work on Ctrl-C. No message RPC has started.
                tokio::select! {
                    biased;
                    signal = &mut interrupt => {
                        signal?;
                        interrupt.set(tokio::signal::ctrl_c());
                        cancel_requested = cancel(&backend.client, session, runs.active).await?;
                        continue;
                    }
                    result = command.preflight(&backend.client, target.profile.edit_path()) => {
                        if !result? { continue; }
                    }
                }
                // After dispatch, keep polling both RPCs and their deadlines.
                // Never lose a send's ID or consume its live events too early.
                let active = runs.active;
                let operation = runs.command(&backend.client, command);
                tokio::pin!(operation);
                tokio::select! {
                    biased;
                    result = &mut operation => result?,
                    signal = &mut interrupt => {
                        signal?;
                        interrupt.set(tokio::signal::ctrl_c());
                        (cancel_requested, ()) = tokio::try_join!(
                            cancel(&backend.client, session, active), operation
                        )?;
                    }
                }
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn commands_and_literal_slashes_are_unambiguous() {
        for (text, operation) in [
            ("/login", AuthOperation::Login),
            ("/auth", AuthOperation::Status),
            (" /auth status\n", AuthOperation::Status),
            ("/logout", AuthOperation::Logout),
        ] {
            assert_eq!(parse(text), Input::Auth(operation));
        }
        for text in [
            "//login",
            "//help",
            "//auth",
            "//logout",
            "//new",
            "//steer hi",
            "//followup hi",
            "//pending",
            "//discard id",
        ] {
            assert_eq!(parse_server(text), Input::Message(&text[1..]));
        }
        use messages::Command;
        assert_eq!(parse("/followup hi"), Input::Unknown);
        assert_eq!(
            parse_server(" /steer  change course \n"),
            Input::Server(Command::Steer("change course"))
        );
        assert_eq!(
            parse_server("/followup /new"),
            Input::Server(Command::FollowUp("/new"))
        );
        for text in ["/steer", "/followup  ", "/pending extra", "/discard bogus"] {
            assert_eq!(parse_server(text), Input::Server(Command::Invalid));
        }
        assert_eq!(parse_server("/steering"), Input::Unknown);
        assert_eq!(parse("/auth login"), Input::Unknown);
        assert_eq!(parse("/help"), Input::Help);
        assert_eq!(parse(" /new "), Input::New);
        assert_eq!(parse(" \n"), Input::Empty);
        assert_eq!(parse("/exit"), Input::Quit);
    }
    #[test]
    fn only_safe_https_authorization_urls_can_be_presented() {
        assert!(safe_auth_url(
            "https://auth.openai.com/authorize?response_type=code&state=opaque&code_challenge=pkce&redirect_uri=http%3A%2F%2F127.0.0.1%3A1234%2Fauth%2Fcallback"
        ));
        assert!(safe_auth_url("https://example.test:443/authorize"));
        for url in [
            "http://example.test",
            "javascript:alert(1)",
            "https://",
            "https://user@example.test",
            "https://example.test\\@evil.test",
            "https://example.test\n",
            "https://example.test/\u{1b}[2J",
            "https://example.test/#fragment",
            "https://example.test/?id_token_hint=private",
            "https://example.test/?access_token=private",
            "https://example.test/?%69d_token_hint=private",
            "https://example.test:0/",
            "https://example.test:abc/",
            "https://example.test:+443/",
            "https://example.test/\u{202e}hidden",
            "https://-bad.test/",
        ] {
            assert!(!safe_auth_url(url), "unsafe URL accepted");
        }
        assert!(!safe_auth_url(&format!(
            "https://example.test/{}",
            "x".repeat(8192)
        )));
    }
}
