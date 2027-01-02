//! Test-only workspace review for one authorized, immutable proposal.
use super::{Workspace, review::Failure, workspace_key};
use moly_client::protocol::SessionId;
use std::io::{self, Write};

#[path = "../../../../conformance/session-store/cli_location.rs"]
mod tests;

pub(super) enum Intent<'a> {
    Inspect,
    Continue {
        session: SessionId,
        original: Original<'a>,
        proposed: Workspace<'a>,
    },
}

#[derive(Clone, Copy)]
pub(super) enum Original<'a> {
    Known(Workspace<'a>),
    UnknownDirectory { group: Option<&'a str> },
}

impl Intent<'_> {
    /// Return whether this proposal required a prompt.
    pub(super) fn write_prompt(&self, out: &mut impl Write) -> Result<bool, Failure> {
        let Intent::Continue {
            session,
            original,
            proposed,
        } = *self
        else {
            return Ok(false);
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
            return Ok(false);
        }

        prompt(session, original, proposed, out).map_err(|_| Failure::Output)?;
        Ok(true)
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
    )
}
