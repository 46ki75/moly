//! Lazy REPL client: local input and commands precede runtime/backend creation.
mod auth_state;
mod backend;
mod direct;
mod repl;
#[cfg(test)]
mod saving;

use std::process::ExitCode;

#[derive(Debug, thiserror::Error)]
enum Error {
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    Client(#[from] moly_client::Error),
    #[error(transparent)]
    Provider(#[from] moly_provider_client::protocol::ProtocolError),
    #[error("could not select the file for --edit: {0}")]
    Workspace(#[from] moly_client::FileWorkspaceError),
    #[error("could not update guarded file tools; closing the connection")]
    GuardedTools(#[source] moly_client::Error),
    #[error("cannot verify that the selected file is distinct from the Provider executable")]
    EditProvider,
    #[error("session setup interrupted; closing the connection")]
    SetupInterrupted,
    #[error("Agent Server request timed out; outcome is unknown; no automatic retry")]
    Timeout(#[from] tokio::time::error::Elapsed),
    #[error("could not start moly-server; build/install both binaries or use --connect")]
    Spawn(#[source] std::io::Error),
    #[error("Agent Server failed to report readiness")]
    Readiness,
    #[error(
        "invalid_config: MOLY_PROVIDER must be openai, openai-x-api-key, opencode-go, or openai-codex"
    )]
    ProviderProfile,
    #[error("invalid_config: {0}")]
    Profile(#[from] moly_client::profile::Error),
    #[error("invalid_secret: named credential missing or invalid")]
    NamedCredential,
    #[error(
        "invalid_secret: openai-x-api-key requires a nonempty MOLY_API_KEY of visible ASCII characters without spaces"
    )]
    InvalidGatewayKey,
    #[error("invalid_config: {0}")]
    InvalidConfig(&'static str),
    #[error("auth_state: {0}")]
    AuthState(&'static str),
    #[error("invalid_config: {0} must contain valid Unicode")]
    InvalidEnvironment(&'static str),
    #[error("Agent Server disconnected; run outcome may be unknown; reconnect explicitly")]
    Disconnected,
}

struct ServerTarget {
    endpoint: Option<String>,
    named: Option<String>,
    profile: ServerProfile,
}

enum ServerProfile {
    Default,
    Discover,
    Edit(String),
}

impl ServerProfile {
    fn edit_path(&self) -> Option<&str> {
        match self {
            Self::Edit(path) => Some(path),
            Self::Default | Self::Discover => None,
        }
    }

    fn server_args(&self) -> &'static [&'static str] {
        match self {
            Self::Default => &[],
            Self::Discover => &["--discover"],
            Self::Edit(_) => &["--tools", "none"],
        }
    }
}

enum Mode {
    Server(ServerTarget),
    Direct(Option<String>),
}

const USAGE: &str = "usage: moly [--profile <name>] [--connect <local endpoint> | --discover | --direct | --edit <relative-path>]";
const UNSUPPORTED_EDIT: &str = "--edit is supported only on Linux";

fn parse_args(args: &[String]) -> Result<Option<Mode>, &'static str> {
    // Preserve the two-argument --connect form even for an endpoint
    // literally called --profile. Do not inspect the catalog at startup.
    let (named, args) = match args {
        [flag, name, rest @ ..] if flag == "--profile" => (Some(name.clone()), rest),
        [rest @ .., flag, name] if !rest.is_empty() && flag == "--profile" => {
            (Some(name.clone()), rest)
        }
        _ => (None, args),
    };
    if named
        .as_ref()
        .is_some_and(|name| name.is_empty() || name.starts_with('-'))
    {
        return Err(USAGE);
    }
    let (endpoint, profile) = match args {
        [] => (None, ServerProfile::Default),
        [flag] if flag == "--discover" => (None, ServerProfile::Discover),
        [flag] if flag == "--direct" => return Ok(Some(Mode::Direct(named))),
        [flag, endpoint] if flag == "--connect" => (Some(endpoint.clone()), ServerProfile::Default),
        [flag, path]
            if flag == "--edit"
                && !path.is_empty()
                && !path.starts_with('-')
                && std::path::Path::new(path).is_relative() =>
        {
            if !cfg!(target_os = "linux") {
                return Err(UNSUPPORTED_EDIT);
            }
            (None, ServerProfile::Edit(path.clone()))
        }
        [flag] if matches!(flag.as_str(), "--help" | "-h") => return Ok(None),
        _ => return Err(USAGE),
    };
    Ok(Some(Mode::Server(ServerTarget {
        endpoint,
        named,
        profile,
    })))
}

fn main() -> ExitCode {
    // Do not let a non-Unicode path panic and print the offending argument.
    let args = std::env::args_os()
        .skip(1)
        .map(|arg| arg.into_string())
        .collect::<Result<Vec<_>, _>>();
    let mode = match args.as_deref().map_err(|_| USAGE).and_then(parse_args) {
        Ok(Some(mode)) => mode,
        Ok(None) => {
            println!("{USAGE}\n\n{}", repl::HELP);
            return ExitCode::SUCCESS;
        }
        Err(message) => {
            eprintln!("{message}\nTry --help for REPL commands.");
            return ExitCode::from(2);
        }
    };
    match start(mode) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("error: {error}");
            ExitCode::FAILURE
        }
    }
}

fn start(mode: Mode) -> Result<(), Error> {
    if let Mode::Server(target) = &mode
        && target.profile.edit_path().is_some()
    {
        eprintln!(
            "Warning: --edit can expose the file path and contents to the model. \
             The file may change without prompting, even after cancellation. \
             Stop other writers and keep a backup."
        );
    }
    let Some(first) = repl::first_message()? else {
        return Ok(());
    };
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?
        .block_on(async move {
            match mode {
                Mode::Server(target) => repl::run(target, first).await,
                Mode::Direct(named) => direct::run(first, named.as_deref()).await,
            }
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(args: &[&str]) -> Result<Option<Mode>, &'static str> {
        parse_args(&args.iter().map(|s| s.to_string()).collect::<Vec<_>>())
    }

    #[test]
    fn edit_requires_one_relative_path_and_no_other_mode() {
        for args in [
            &["--edit"][..],
            &["--edit", ""],
            &["--edit", "--edit"],
            &["--edit", "--direct"],
            &["--edit", "--discover"],
            &["--edit", "--connect"],
            &["--edit", "a", "b"],
            &["--edit", "a", "--edit", "b"],
            &["--edit", "a", "--discover"],
            &["--discover", "--edit", "a"],
            &["--edit", "a", "--direct"],
            &["--direct", "--edit", "a"],
            &["--edit", "a", "--connect", "s"],
            &["--connect", "s", "--edit", "a"],
        ] {
            assert!(matches!(parse(args), Err(USAGE)), "{args:?}");
        }
        #[cfg(unix)]
        assert!(matches!(parse(&["--edit", "/absolute"]), Err(USAGE)));
    }

    #[test]
    fn other_modes_never_select_a_file() {
        for (args, endpoint, options) in [
            (&[][..], None, &[][..]),
            (&["--discover"], None, &["--discover"]),
            (&["--connect", "address"], Some("address"), &[]),
            (&["--connect", "--edit"], Some("--edit"), &[]),
            (&["--connect", "--profile"], Some("--profile"), &[]),
        ] {
            let Ok(Some(Mode::Server(target))) = parse(args) else {
                panic!("expected server mode");
            };
            assert_eq!(target.endpoint.as_deref(), endpoint);
            assert_eq!(target.profile.server_args(), options);
            assert_eq!(target.profile.edit_path(), None);
        }
        assert!(matches!(parse(&["--direct"]), Ok(Some(Mode::Direct(None)))));
        assert!(matches!(parse(&["--help"]), Ok(None)));
    }

    #[test]
    fn selection_neither_confers_nor_removes_tools() {
        for (args, expected) in [
            (&["--profile", "work"][..], &[][..]),
            (&["--discover", "--profile", "work"], &["--discover"]),
            (&["--profile", "work", "--discover"], &["--discover"]),
        ] {
            let Ok(Some(Mode::Server(target))) = parse(args) else {
                panic!("expected server")
            };
            assert_eq!(target.named.as_deref(), Some("work"));
            assert_eq!(target.profile.server_args(), expected);
        }
        let editing = parse(&["--profile", "work", "--edit", "draft"]);
        if cfg!(target_os = "linux") {
            let Ok(Some(Mode::Server(target))) = editing else {
                panic!("expected edit mode")
            };
            assert_eq!(target.named.as_deref(), Some("work"));
            assert_eq!(target.profile.edit_path(), Some("draft"));
            assert_eq!(target.profile.server_args(), ["--tools", "none"]);
        } else {
            assert!(matches!(editing, Err(UNSUPPORTED_EDIT)));
        }
        for args in [
            &["--profile"][..],
            &["--profile", ""],
            &["--profile", "--direct"],
            &["--profile", "a", "--profile", "b"],
            &["--profile", "a", "--connect", "s", "--direct"],
            &["--direct", "--profile", "a", "--discover"],
        ] {
            assert!(matches!(parse(args), Err(USAGE)));
        }
    }

    #[test]
    fn editing_is_linux_only_and_never_passes_the_selection_to_the_server() {
        let path = "folder/ draft λ ";
        let mode = parse(&["--edit", path]);
        if cfg!(target_os = "linux") {
            let Ok(Some(Mode::Server(ServerTarget {
                endpoint: None,
                named: None,
                profile,
            }))) = mode
            else {
                panic!("editing requires a fresh server");
            };
            assert_eq!(profile.server_args(), ["--tools", "none"]);
            assert_eq!(profile.edit_path(), Some(path));
        } else {
            assert!(matches!(mode, Err(UNSUPPORTED_EDIT)));
        }
    }
}
