//! Test-only confirmation for one authorized deletion proposal. No Store access.
use super::review::Failure;
use moly_client::protocol::{SessionId, store::Revision};
use std::io::Write;

#[path = "../../../../conformance/session-store/cli_deletion.rs"]
mod tests;

/// One immutable observation. The trusted host supplies a nonsecret label
/// distinguishing the destination, never a binding, title or workspace hint.
pub(super) struct Target<'a> {
    pub(super) session: SessionId,
    pub(super) revision: Revision,
    pub(super) destination: &'a str,
}

impl Target<'_> {
    pub(super) fn write_prompt(&self, out: &mut impl Write) -> Result<(), Failure> {
        if self.session.0.is_nil() || self.destination.trim().is_empty() {
            return Err(Failure::Invalid);
        }
        writeln!(
            out,
            "Saved session {} (revision {}) in \"{}\".\n\
             Copies of shared history may remain in forks.\n\
             Delete only this session? [y/N]",
            self.session,
            self.revision.0,
            self.destination.escape_default(),
        )
        .map_err(|_| Failure::Output)
    }
}
