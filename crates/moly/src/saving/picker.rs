//! Picker display only, using synthetic, already authorized metadata.
use super::{
    Invocation,
    latest::{Recency, Session, valid_sessions},
    workspace_key,
};
use moly_client::protocol::{
    SessionId,
    store::{MAX_ITEMS, discovery::Scope},
};
use std::io::{self, Write};

#[path = "../../../../conformance/session-store/cli_picker.rs"]
mod tests;

#[derive(Clone, Copy)]
struct Row<'a> {
    session: Session,
    // Verified association from the same observation as the title.
    group: Option<&'a str>,
    title: Option<&'a str>,
}

/// One immutable batch in one binding. Never carry a reveal across redraws.
struct Picker<'a> {
    current: Option<&'a str>,
    rows: &'a [Row<'a>],
}

#[derive(Debug, thiserror::Error)]
enum Failure {
    #[error("session picker unavailable in this mode")]
    Mode,
    #[error("inconsistent session listing")]
    Invalid,
    #[error("session not in this listing")]
    Unknown,
    #[error("could not display session information")]
    Output,
}

impl From<io::Error> for Failure {
    fn from(_: io::Error) -> Self {
        Self::Output
    }
}

impl Invocation {
    fn picker<'a>(
        &self,
        scope: &Scope,
        current: Option<&'a str>,
        rows: &'a [Row<'a>],
    ) -> Result<Picker<'a>, Failure> {
        if !matches!(self, Self::Server) {
            return Err(Failure::Mode);
        }
        if rows.len() > MAX_ITEMS || !valid_sessions(rows.iter().map(|row| row.session)) {
            return Err(Failure::Invalid);
        }
        let current = workspace_key(current);
        if let Scope::Workspace { workspace } = scope
            && (current != Some(workspace.as_str()) || rows.iter().any(|row| row.group != current))
        {
            return Err(Failure::Invalid);
        }
        Ok(Picker { current, rows })
    }
}

impl Picker<'_> {
    fn show(&self, out: &mut impl Write) -> Result<(), Failure> {
        let (mut accepted, mut uncertain, mut empty) = (Vec::new(), Vec::new(), Vec::new());
        for row in self.rows {
            match row.session.input {
                Recency::Accepted { .. } => accepted.push(row),
                Recency::Possible { .. } => uncertain.push(row),
                Recency::Empty => empty.push(row),
            }
        }
        for (label, rows) in [
            ("Accepted input", accepted),
            ("Acceptance uncertain", uncertain),
            ("No accepted input", empty),
        ] {
            if rows.is_empty() {
                continue;
            }
            writeln!(out, "{label}:")?;
            for row in rows {
                row.write(self.current.is_some() && self.current == row.group, out)?;
            }
        }
        out.flush()?;
        Ok(())
    }

    fn reveal(&self, id: SessionId, out: &mut impl Write) -> Result<(), Failure> {
        let row = self
            .rows
            .iter()
            .find(|r| r.session.id == id)
            .ok_or(Failure::Unknown)?;
        row.write(true, out)?;
        out.flush()?;
        Ok(())
    }
}

impl Row<'_> {
    fn write(&self, visible: bool, out: &mut impl Write) -> io::Result<()> {
        write!(out, "  {} ", self.session.id)?;
        if !visible {
            write!(out, "[hidden]")?;
        } else if let Some(title) = self.title {
            // Bound even a legacy name. Cut before escaping, never inside an escape.
            let (text, suffix) = match title.char_indices().nth(80) {
                Some((end, _)) => (&title[..end], "..."),
                None => (title, ""),
            };
            write!(out, "\"{}\"{suffix}", text.escape_default())?;
        } else {
            write!(out, "[untitled]")?;
        }
        if let Some((blocker, _)) = self.session.blocked {
            write!(out, " ({blocker})")?;
        }
        writeln!(out)
    }
}
