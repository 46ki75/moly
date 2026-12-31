//! Test-only workspace review for one authorized, immutable proposal.
use super::{Invocation, Workspace, workspace_key};
use moly_client::protocol::SessionId;
use std::io::{self, Write};

#[path = "../../../../conformance/session-store/cli_location.rs"]
mod tests;

enum Intent<'a> {
    Inspect,
    Continue {
        session: SessionId,
        original: Original<'a>,
        proposed: Workspace<'a>,
    },
}

#[derive(Clone, Copy)]
enum Original<'a> {
    Known(Workspace<'a>),
    UnknownDirectory { group: Option<&'a str> },
}

#[derive(Debug, thiserror::Error)]
enum Failure {
    #[error("saved sessions unavailable in this mode")]
    Mode,
    #[error("invalid session or workspace information")]
    Invalid,
    #[error("could not display the proposed workspace")]
    Output,
    #[error("could not read workspace confirmation")]
    Input,
    #[error("workspace change not confirmed")]
    Unconfirmed,
}

impl Invocation {
    /// Checks only the location prompt. Success is not execution authority.
    fn check_location(
        &self,
        intent: Intent<'_>,
        out: &mut impl Write,
        confirm: impl FnOnce() -> io::Result<Option<bool>>,
    ) -> Result<(), Failure> {
        if !matches!(self, Self::Server) {
            return Err(Failure::Mode);
        }
        let Intent::Continue {
            session,
            original,
            proposed,
        } = intent
        else {
            return Ok(());
        };

        // The host supplies exact Server paths, not Client-local paths to resolve.
        let valid = |w: Workspace<'_>| {
            !w.directory.is_empty()
                && !w.directory.contains('\0')
                && workspace_key(Some(w.group)).is_some()
        };
        let valid_original = match original {
            Original::Known(old) => valid(old),
            Original::UnknownDirectory { group } => {
                group.is_none() || workspace_key(group).is_some()
            }
        };
        if session.0.is_nil() || !valid(proposed) || !valid_original {
            return Err(Failure::Invalid);
        }
        if matches!(original, Original::Known(old) if old == proposed) {
            return Ok(());
        }

        prompt(session, original, proposed, out).map_err(|_| Failure::Output)?;
        match confirm().map_err(|_| Failure::Input)? {
            Some(true) => Ok(()),
            Some(false) | None => Err(Failure::Unconfirmed),
        }
    }
}

fn prompt(
    session: SessionId,
    original: Original<'_>,
    proposed: Workspace<'_>,
    out: &mut impl Write,
) -> io::Result<()> {
    write!(out, "Session {session}: original Agent Server directory ")?;
    let group = match original {
        Original::Known(old) => {
            write!(out, "\"{}\"", old.directory.escape_default())?;
            Some(old.group)
        }
        Original::UnknownDirectory { group } => {
            write!(out, "unknown")?;
            group
        }
    };
    match group {
        Some(group) => writeln!(out, " (group \"{}\").", group.escape_default())?,
        None => writeln!(out, " (group unknown).")?,
    }
    writeln!(
        out,
        "Proposed Agent Server directory \"{}\" (group \"{}\"). Confirm this location? [y/N]",
        proposed.directory.escape_default(),
        proposed.group.escape_default(),
    )?;
    out.flush()
}
