//! Test-only confirmation for one authorized deletion proposal. No Store access.
use super::Invocation;
use moly_client::protocol::{SessionId, store::Revision};
use std::{
    io::{self, Write},
    rc::Rc,
};

#[path = "../../../../conformance/session-store/cli_deletion.rs"]
mod tests;

/// One immutable observation. The trusted host supplies a nonsecret label
/// distinguishing the destination, never a binding, title or workspace hint.
struct Target<'a> {
    session: SessionId,
    revision: Revision,
    destination: &'a str,
}

/// One per UI. Withdraw on invalidation, even without a replacement prompt.
#[derive(Default)]
struct Review<'a> {
    pending: Option<(Rc<()>, &'a Target<'a>)>,
}

/// Move into the interaction for this display only. A buffered REPL line
/// does not identify a prompt and must not be converted into a decision.
struct Prompt(Rc<()>);

enum Decision {
    Confirm,
    Decline,
}

#[derive(Debug, thiserror::Error)]
enum Failure {
    #[error("saved sessions unavailable in this mode")]
    Mode,
    #[error("invalid session or destination")]
    Invalid,
    #[error("could not display deletion confirmation")]
    Output,
    #[error("could not read deletion confirmation")]
    Input,
    #[error("deletion prompt no longer current")]
    Stale,
    #[error("deletion not confirmed")]
    Unconfirmed,
}

impl<'a> Review<'a> {
    fn withdraw(&mut self) {
        self.pending = None;
    }

    fn show(
        &mut self,
        cli: &Invocation,
        target: &'a Target<'a>,
        out: &mut impl Write,
    ) -> Result<Prompt, Failure> {
        self.withdraw();
        if !matches!(cli, Invocation::Server) {
            return Err(Failure::Mode);
        }
        if target.session.0.is_nil() || target.destination.trim().is_empty() {
            return Err(Failure::Invalid);
        }
        writeln!(
            out,
            "Saved session {} (revision {}) in \"{}\".\n\
             Copies of shared history may remain in forks.\n\
             Delete only this session? [y/N]",
            target.session,
            target.revision.0,
            target.destination.escape_default(),
        )
        .and_then(|()| out.flush())
        .map_err(|_| Failure::Output)?;

        // Even identical display facts can refer to a different observation.
        let id = Rc::new(());
        self.pending = Some((id.clone(), target));
        Ok(Prompt(id))
    }

    /// Correlate a UI answer, not permission to mutate storage.
    fn finish(
        &mut self,
        prompt: Prompt,
        answer: io::Result<Option<Decision>>,
    ) -> Result<&'a Target<'a>, Failure> {
        let Some((id, target)) = &self.pending else {
            return Err(Failure::Stale);
        };
        if !Rc::ptr_eq(id, &prompt.0) {
            return Err(Failure::Stale);
        }
        let target = *target;
        self.withdraw();
        match answer.map_err(|_| Failure::Input)? {
            Some(Decision::Confirm) => Ok(target),
            Some(Decision::Decline) | None => Err(Failure::Unconfirmed),
        }
    }
}
