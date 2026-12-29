//! Standalone Server: private Core, provider, executor, and transport modules.
mod core;
mod executors;
mod model_provider;
mod secrets;
#[cfg(test)]
use moly_protocol as protocol;
#[cfg(test)]
mod tests;
mod transport;

use executors::LocalExecutor;
use std::io::Write;

const USAGE: &str = "usage: moly-server --endpoint <local endpoint in a private directory> [--tools <default|read-only|none> | --discover]";

fn parse_args(args: &[String]) -> Result<(&str, Option<LocalExecutor>), &'static str> {
    let [flag, endpoint, options @ ..] = args else {
        return Err(USAGE);
    };
    if flag != "--endpoint" {
        return Err(USAGE);
    }
    let profile = match options {
        [] => "default",
        [flag] if flag == "--discover" => "read-only",
        [flag, profile] if flag == "--tools" => profile.as_str(),
        _ => return Err(USAGE),
    };
    let executor = match profile {
        "default" => Some(LocalExecutor::new()),
        "read-only" => Some(LocalExecutor::with_discovery()),
        "none" => None,
        _ => return Err(USAGE),
    };
    Ok((endpoint, executor))
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();
    let args: Vec<_> = std::env::args().skip(1).collect();
    let (endpoint, executor) = parse_args(&args)?;
    let server = core::Server::with_local_executor(executor)?;
    let listener = transport::local::Listener::bind(endpoint)?;
    // One readiness record, not a second agent-state protocol or STDIO RPC mode.
    println!(
        "{}",
        serde_json::json!({"ready":true,"server_id":server.id(),"endpoint":endpoint})
    );
    std::io::stdout().flush()?;
    let shutdown = tokio_util::sync::CancellationToken::new();
    let signal = shutdown.clone();
    tokio::spawn(async move {
        let _ = tokio::signal::ctrl_c().await;
        signal.cancel();
    });
    transport::serve(server, listener, shutdown).await?;
    Ok(())
}

#[test]
fn endpoint_names_are_not_profile_flags() {
    let args = ["--endpoint".into(), "--private-pipe".into()];
    assert!(matches!(parse_args(&args), Ok(("--private-pipe", Some(_)))));
}

#[test]
fn rejects_invalid_or_conflicting_tool_profiles() {
    for options in [
        &["--tools"][..],
        &["--tools", "unknown"],
        &["--tools", "none", "--tools", "default"],
        &["--discover", "--tools", "none"],
        &["--tools", "read-only", "--discover"],
    ] {
        let mut args = vec!["--endpoint".to_owned(), "test".to_owned()];
        args.extend(options.iter().map(|s| s.to_string()));
        assert!(matches!(parse_args(&args), Err(USAGE)), "{options:?}");
    }
}
