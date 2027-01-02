//! CLI session storage policy for conformance only. No Store access.
use crate::Mode;
use moly_client::protocol::store::discovery::MAX_WORKSPACE_BYTES;
use std::{ffi::OsString, path::PathBuf};

mod deletion;
mod latest;
mod location;
mod notice;
mod picker;
mod review;

#[path = "../../../conformance/session-store/cli_saving.rs"]
mod tests;

#[derive(Clone, Copy, PartialEq, Eq)]
struct Workspace<'a> {
    directory: &'a str,
    group: &'a str,
}

fn workspace_key(value: Option<&str>) -> Option<&str> {
    value.filter(|s| (1..=MAX_WORKSPACE_BYTES).contains(&s.len()))
}

/// The opt-out belongs to the invocation, not to one conversation.
enum Invocation {
    Direct,
    OptOut,
    Server,
}

/// Effective storage choice, not a profile or a source of launch authority.
enum Preference<T> {
    Automatic,
    Ephemeral,
    Configured(T),
}

/// A destination is only a candidate. It does not establish safety, approval
/// or compatibility with the Server. Do not log paths or configured bindings.
enum Plan<T> {
    Direct,
    Volatile,
    Bundled(String),
    Configured(T),
}

#[derive(Debug, thiserror::Error)]
enum Refusal {
    #[error("host policy requires saving")]
    Required,
    #[error("configured Session Store unavailable")]
    Unavailable,
    #[error("default Session Store unsupported")]
    Unsupported,
    #[error("invalid default Session Store destination")]
    Destination,
}

impl Invocation {
    fn new(mode: &Mode, no_session: bool) -> Self {
        match mode {
            Mode::Direct(_) => Self::Direct,
            Mode::Server(_) if no_session => Self::OptOut,
            Mode::Server(_) => Self::Server,
        }
    }

    /// Called for a fresh conversation only, never to convert a saved one.
    /// Host restrictions are independent of the optional storage lookup.
    fn fresh<T>(
        &self,
        saving_required: bool,
        preference: impl FnOnce() -> Result<Preference<T>, Refusal>,
        env: impl FnMut(&'static str) -> Option<OsString>,
    ) -> Result<Plan<T>, Refusal> {
        let choice = match self {
            Self::Direct => return Ok(Plan::Direct),
            Self::OptOut => Preference::Ephemeral,
            Self::Server => preference()?,
        };
        match choice {
            Preference::Ephemeral if saving_required => Err(Refusal::Required),
            Preference::Ephemeral => Ok(Plan::Volatile),
            Preference::Configured(binding) => Ok(Plan::Configured(binding)),
            Preference::Automatic => bundled_root(env).map(Plan::Bundled),
        }
    }
}

fn bundled_root(mut env: impl FnMut(&'static str) -> Option<OsString>) -> Result<String, Refusal> {
    if !cfg!(target_os = "linux") {
        return Err(Refusal::Unsupported);
    }
    let data = match env("XDG_DATA_HOME") {
        Some(value) if !value.is_empty() => PathBuf::from(value),
        _ => PathBuf::from(env("HOME").ok_or(Refusal::Destination)?).join(".local/share"),
    };
    // The binding must name the exact path. Never substitute a lossy spelling
    // or resolve a relative base against a possibly tool-accessible workspace.
    if !data.is_absolute() {
        return Err(Refusal::Destination);
    }
    let root = data.join("moly/sessions").into_os_string();
    root.into_string()
        .ok()
        .filter(|path| !path.contains('\0'))
        .ok_or(Refusal::Destination)
}
