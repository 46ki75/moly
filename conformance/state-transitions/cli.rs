//! REPL startup and local commands must not depend on a backend.

use std::{error::Error, process::Stdio, time::Duration};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

type TestError = Box<dyn Error + Send + Sync>;

async fn script(args: &[&str], input: &[u8]) -> Result<std::process::Output, TestError> {
    tokio::time::timeout(Duration::from_secs(10), async {
        let directory = tempfile::tempdir()?;
        // These cases never require an unmanaged Server. Even if that
        // regresses, do not leave one running or holding the stderr pipe.
        let cli = std::path::Path::new(env!("CARGO_BIN_EXE_moly"));
        let mut command = if args.first() == Some(&"--edit") && cfg!(target_os = "linux") {
            let executable = directory.path().join("moly");
            std::fs::copy(cli, &executable)?;
            tokio::process::Command::new(executable)
        } else {
            tokio::process::Command::new(cli)
        };
        command
            .args(args)
            .env_clear()
            .env("MOLY_PROVIDER", "unknown-private-profile")
            .env("MOLY_MODEL_ENDPOINT", "not a URL")
            .env("MOLY_MODEL", "")
            .env("MOLY_API_KEY", "invalid\ncredential")
            .current_dir(directory.path())
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        #[cfg(windows)]
        if let Some(root) = std::env::var_os("SystemRoot") {
            command.env("SystemRoot", root);
        }
        let mut child = command.spawn()?;
        let mut stdin = child.stdin.take().ok_or("missing CLI stdin")?;
        stdin.write_all(input).await?;
        drop(stdin);
        Ok(child.wait_with_output().await?)
    })
    .await?
}

#[cfg(unix)]
#[tokio::test]
async fn unmanaged_server_does_not_inherit_the_cli_api_key() -> Result<(), TestError> {
    use std::{fs, os::unix::fs::PermissionsExt};

    let directory = tempfile::tempdir()?;
    let binary = directory.path().join("moly");
    fs::copy(env!("CARGO_BIN_EXE_moly"), &binary)?;
    let server = directory.path().join("moly-server");
    // Report presence only and exit before readiness; the CLI should recover.
    fs::write(
        &server,
        "#!/bin/sh\nif [ \"${MOLY_API_KEY+x}${MOLY_PROFILE_KEY_TEAM+x}${MOLY_PROFILE_BINDINGS+x}${MOLY_PROFILES+x}${MOLY_PROFILE+x}\" ]; then echo inherited; else echo clean; fi > marker\n",
    )?;
    fs::set_permissions(&server, fs::Permissions::from_mode(0o700))?;
    let mut child = tokio::process::Command::new(binary)
        .env_clear()
        .env("TMPDIR", directory.path())
        .env("MOLY_PROVIDER", "openai-x-api-key")
        .env("MOLY_API_KEY", "synthetic-key")
        .env("MOLY_PROFILE", "test")
        .env("MOLY_PROFILE_KEY_TEAM", "synthetic-other")
        .env("MOLY_PROFILE_BINDINGS", "{}")
        .env("MOLY_PROFILES", "{}")
        .current_dir(directory.path())
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()?;
    let mut stdin = child.stdin.take().ok_or("missing CLI stdin")?;
    stdin.write_all(b"hello\n/quit\n").await?;
    drop(stdin);
    assert!(
        tokio::time::timeout(Duration::from_secs(12), child.wait())
            .await??
            .success()
    );
    assert_eq!(
        fs::read_to_string(directory.path().join("marker"))?,
        "clean\n"
    );
    Ok(())
}

#[tokio::test]
async fn named_selection_does_not_resolve_on_local_commands() -> Result<(), TestError> {
    for args in [
        &["--profile", "missing"][..],
        &["--direct", "--profile", "missing"],
        &["--profile", "missing", "--connect", "absent"],
    ] {
        let output = script(args, b"/help\n/new\n/quit\n").await?;
        assert!(output.status.success() && output.stderr.is_empty());
        assert!(String::from_utf8(output.stdout)?.contains("--profile"));
    }
    Ok(())
}

#[tokio::test]
async fn discovery_is_a_lazy_standalone_option_only() -> Result<(), TestError> {
    let output = script(&["--discover"], b"/help\n/quit\n").await?;
    assert!(output.status.success());
    assert!(String::from_utf8(output.stdout)?.contains("--discover"));
    assert!(output.stderr.is_empty());
    for args in [
        &["--discover", "--direct"][..],
        &["--connect", "ignored", "--discover"],
    ] {
        assert_eq!(script(args, b"").await?.status.code(), Some(2));
    }
    Ok(())
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn invalid_edit_selection_fails_before_spawning() -> Result<(), TestError> {
    let output = script(&["--edit", "missing-private-sentinel"], b"hello\n/quit\n").await?;
    assert_eq!(output.status.code(), Some(1));
    let diagnostic = String::from_utf8(output.stderr)?;
    assert!(diagnostic.contains("could not select the file"));
    assert!(!diagnostic.contains("Spawned") && !diagnostic.contains("missing-private-sentinel"));
    Ok(())
}

#[tokio::test]
async fn edit_is_lazy_and_does_not_echo_the_selection() -> Result<(), TestError> {
    let path = "missing-private-sentinel";
    let input: &[u8] = if cfg!(target_os = "linux") {
        b"/help\n/new\n/quit\n"
    } else {
        b""
    };
    let output = script(&["--edit", path], input).await?;
    let stdout = String::from_utf8(output.stdout)?;
    let stderr = String::from_utf8(output.stderr)?;
    assert!(!stdout.contains(path) && !stderr.contains(path));
    if cfg!(target_os = "linux") {
        assert!(output.status.success());
        assert!(stdout.contains("--edit <relative-path>"));
        assert_eq!(stdout.matches("moly> ").count(), 3);
        assert!(stderr.contains("without prompting") && stderr.contains("cancellation"));
        assert!(!stderr.contains("Server") && !stderr.contains("error:"));
    } else {
        assert_eq!(output.status.code(), Some(2));
        assert!(stdout.is_empty());
        assert!(stderr.contains("only on Linux"));
    }
    Ok(())
}

#[tokio::test]
async fn help_and_local_commands_stay_lazy() -> Result<(), TestError> {
    let output = script(
        &["--connect", "missing-repl-server"],
        b"\n/help\n/new\n/unknown\n/exit\n",
    )
    .await?;
    assert!(output.status.success(), "{:?}", output.stderr);
    let stdout = String::from_utf8(output.stdout)?;
    assert!(stdout.contains("/help"));
    assert!(stdout.contains("/new"));
    assert!(stdout.contains("/quit"));
    assert_eq!(stdout.matches("moly> ").count(), 5);
    let stderr = String::from_utf8(output.stderr)?;
    assert!(stderr.contains("Unknown command"));
    assert!(!stderr.contains("Server"));
    assert!(!stderr.contains("credential"));
    Ok(())
}

#[tokio::test]
async fn connection_error_returns_to_prompt_without_losing_buffered_input() -> Result<(), TestError>
{
    let output = script(
        &["--connect", "missing-repl-server"],
        b"//literal\n/help\n/quit\n",
    )
    .await?;
    assert!(output.status.success(), "{:?}", output.stderr);
    let stdout = String::from_utf8(output.stdout)?;
    assert!(stdout.contains("/help"));
    assert_eq!(stdout.matches("moly> ").count(), 3);
    assert!(String::from_utf8(output.stderr)?.contains("error:"));
    Ok(())
}

#[tokio::test]
async fn help_flag_and_invalid_arguments_have_conventional_exit_statuses() -> Result<(), TestError>
{
    let output = script(&["--help"], b"").await?;
    assert!(output.status.success());
    assert!(String::from_utf8(output.stdout)?.contains("/help"));
    assert!(output.stderr.is_empty());
    let output = script(&["--not-an-option"], b"").await?;
    assert_eq!(output.status.code(), Some(2));
    assert!(output.stdout.is_empty());
    assert!(String::from_utf8(output.stderr)?.contains("usage:"));
    Ok(())
}

#[tokio::test]
async fn eof_after_local_commands_exits_without_a_backend() -> Result<(), TestError> {
    let output = script(&["--connect", "missing-repl-server"], b"/help\n\n").await?;
    assert!(output.status.success(), "{:?}", output.stderr);
    assert_eq!(
        String::from_utf8(output.stdout)?.matches("moly> ").count(),
        3
    );
    assert!(output.stderr.is_empty());
    Ok(())
}

#[tokio::test]
async fn first_prompt_and_quit_do_not_connect_or_resolve_invalid_environment()
-> Result<(), Box<dyn Error + Send + Sync>> {
    tokio::time::timeout(Duration::from_secs(10), async {
        let directory = tempfile::tempdir()?;
        let missing = directory.path().join("missing-server.sock");
        let mut command = tokio::process::Command::new(env!("CARGO_BIN_EXE_moly"));
        command
            .env_clear()
            .env("MOLY_PROVIDER", "unknown-private-profile")
            .env("MOLY_MODEL_ENDPOINT", "not a URL")
            .env("MOLY_MODEL", "")
            .env("MOLY_API_KEY", "invalid\ncredential")
            .current_dir(directory.path())
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        #[cfg(windows)]
        if let Some(root) = std::env::var_os("SystemRoot") {
            command.env("SystemRoot", root);
        }
        // A regression can fail to connect, but cannot spawn an unmanaged Server.
        command.arg("--connect").arg(&missing);
        let mut child = command.spawn()?;
        let mut stdin = child.stdin.take().ok_or("missing CLI stdin")?;
        let mut stdout = child.stdout.take().ok_or("missing CLI stdout")?;
        let mut prompt = [0; 6];
        // Keep stdin open: EOF must not be what permits this first flush.
        stdout.read_exact(&mut prompt).await?;
        assert_eq!(&prompt, b"moly> ");
        assert!(child.try_wait()?.is_none());
        stdin.write_all(b"/quit\n").await?;
        stdin.flush().await?;
        child.stdout = Some(stdout);
        let output = child.wait_with_output().await?;
        assert!(output.status.success(), "CLI failed: {:?}", output.stderr);
        assert!(output.stdout.is_empty(), "unexpected post-quit output");
        assert!(
            output.stderr.is_empty(),
            "backend was consulted: {:?}",
            output.stderr
        );
        drop(stdin);
        Ok::<_, Box<dyn Error + Send + Sync>>(())
    })
    .await?
}
