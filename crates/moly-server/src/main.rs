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
use std::io::{Read, Write};

const USAGE: &str = "usage: moly-server --endpoint <local endpoint in a private directory> [--tools <default|read-only|none> | --discover] [--saved-discovery-stdin]";

fn parse_args(args: &[String]) -> Result<(&str, Option<LocalExecutor>, bool), &'static str> {
    let [flag, endpoint, options @ ..] = args else {
        return Err(USAGE);
    };
    if flag != "--endpoint" {
        return Err(USAGE);
    }
    let (options, discovery) = match options {
        [tools @ .., flag] if flag == "--saved-discovery-stdin" => (tools, true),
        _ => (options, false),
    };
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
    Ok((endpoint, executor, discovery))
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();
    let args: Vec<_> = std::env::args().skip(1).collect();
    let (endpoint, executor, discovery) = parse_args(&args)?;
    // One trusted operator document through EOF, not a Client transport.
    // Never put the binding on the command line or in the readiness record.
    let mut input = Vec::new();
    if discovery {
        std::io::stdin()
            .lock()
            .take(moly_protocol::MAX_FRAME_BYTES as u64 + 1)
            .read_to_end(&mut input)
            .map_err(|_| "cannot read discovery binding")?;
    }
    let server = core::Server::with_components(executor, discovery.then_some(input.as_slice()))?;
    drop(input);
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
    assert!(matches!(
        parse_args(&args),
        Ok(("--private-pipe", Some(_), false))
    ));
}

#[test]
fn saved_discovery_requires_an_independent_explicit_opt_in() -> Result<(), &'static str> {
    for tools in [
        &[][..],
        &["--discover"],
        &["--tools", "read-only"],
        &["--tools", "none"],
        &["--tools", "default"],
    ] {
        let mut args = vec!["--endpoint".into(), "--saved-discovery-stdin".into()];
        args.extend(tools.iter().map(|s| s.to_string()));
        let (_, executor, enabled) = parse_args(&args)?;
        assert!(!enabled);
        args.push("--saved-discovery-stdin".into());
        let (_, other, enabled) = parse_args(&args)?;
        assert!(enabled);
        assert_eq!(executor.is_some(), other.is_some());
    }
    Ok(())
}

#[test]
fn rejects_invalid_or_conflicting_tool_profiles() {
    for options in [
        &["--tools"][..],
        &["--tools", "unknown"],
        &["--tools", "none", "--tools", "default"],
        &["--discover", "--tools", "none"],
        &["--tools", "read-only", "--discover"],
        &["--saved-discovery-stdin", "--saved-discovery-stdin"],
        &["--saved-discovery-stdin", "--tools", "none"],
        &["--tools", "--saved-discovery-stdin"],
    ] {
        let mut args = vec!["--endpoint".to_owned(), "test".to_owned()];
        args.extend(options.iter().map(|s| s.to_string()));
        assert!(matches!(parse_args(&args), Err(USAGE)), "{options:?}");
    }
}
