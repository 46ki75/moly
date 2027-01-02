//! Test-only correlation for one CLI interaction at a time.
use super::{Invocation, deletion::Target, location::Intent};
use std::{
    io::{self, Write},
    rc::Rc,
};

/// One per UI, shared across actions. Withdraw on invalidation even if
/// the replacement needs no prompt.
#[derive(Default)]
pub(super) struct Review {
    pending: Option<Rc<()>>,
}

/// Move into the interaction for this display only. A buffered REPL line
/// does not identify a prompt and must not be converted into a decision.
#[must_use]
pub(super) struct Prompt<'a, T> {
    id: Rc<()>,
    target: &'a T,
}

#[must_use]
pub(super) enum Check<'a> {
    NoPrompt,
    Ask(Prompt<'a, Intent<'a>>),
}

pub(super) enum Decision {
    Confirm,
    Decline,
}

#[derive(Debug, thiserror::Error)]
pub(super) enum Failure {
    #[error("saved sessions unavailable in this mode")]
    Mode,
    #[error("invalid confirmation target")]
    Invalid,
    #[error("could not display confirmation prompt")]
    Output,
    #[error("could not read confirmation")]
    Input,
    #[error("confirmation prompt no longer current")]
    Stale,
    #[error("action not confirmed")]
    Unconfirmed,
}

impl Review {
    pub(super) fn withdraw(&mut self) {
        self.pending = None;
    }

    pub(super) fn is_pending(&self) -> bool {
        self.pending.is_some()
    }

    pub(super) fn show_deletion<'a>(
        &mut self,
        cli: &Invocation,
        target: &'a Target<'a>,
        out: &mut impl Write,
    ) -> Result<Prompt<'a, Target<'a>>, Failure> {
        self.begin(cli)?;
        target.write_prompt(out)?;
        self.flush_prompt(target, out)
    }

    /// Checks only the location prompt. Success is not execution authority.
    pub(super) fn check_location<'a>(
        &mut self,
        cli: &Invocation,
        intent: &'a Intent<'a>,
        out: &mut impl Write,
    ) -> Result<Check<'a>, Failure> {
        self.begin(cli)?;
        if !intent.write_prompt(out)? {
            return Ok(Check::NoPrompt);
        }
        self.flush_prompt(intent, out).map(Check::Ask)
    }

    fn begin(&mut self, cli: &Invocation) -> Result<(), Failure> {
        self.withdraw();
        if !matches!(cli, Invocation::Server) {
            return Err(Failure::Mode);
        }
        Ok(())
    }

    fn flush_prompt<'a, T>(
        &mut self,
        target: &'a T,
        out: &mut impl Write,
    ) -> Result<Prompt<'a, T>, Failure> {
        out.flush().map_err(|_| Failure::Output)?;
        // Even redisplaying the same observation requires a fresh decision.
        let id = Rc::new(());
        self.pending = Some(id.clone());
        Ok(Prompt { id, target })
    }

    /// Return the exact observation, not permission to act on it.
    pub(super) fn finish<'a, T>(
        &mut self,
        prompt: Prompt<'a, T>,
        answer: io::Result<Option<Decision>>,
    ) -> Result<&'a T, Failure> {
        let Some(id) = &self.pending else {
            return Err(Failure::Stale);
        };
        if !Rc::ptr_eq(id, &prompt.id) {
            return Err(Failure::Stale);
        }
        self.withdraw();
        match answer.map_err(|_| Failure::Input)? {
            Some(Decision::Confirm) => Ok(prompt.target),
            Some(Decision::Decline) | None => Err(Failure::Unconfirmed),
        }
    }
}
