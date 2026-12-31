//! Decision only. Current discovery pages cannot supply this observation.
use super::{Invocation, workspace_key};
use moly_client::protocol::{SessionId, store::discovery::Scope};
use std::collections::HashSet;

#[path = "../../../../conformance/session-store/cli_latest.rs"]
mod tests;

/// Synthetic inclusive bounds on the order of the last accepted user input,
/// comparable across sessions. Never timestamps, revisions or commit ranks.
#[derive(Clone, Copy, Debug)]
pub(super) enum Recency {
    Empty,
    /// Even the existence of accepted input is uncertain.
    Possible {
        upper: u64,
    },
    /// At least one acceptance is certain. Include any possible later one.
    Accepted {
        lower: u64,
        upper: u64,
    },
}

impl Recency {
    fn upper(self) -> Option<u64> {
        match self {
            Self::Empty => None,
            Self::Possible { upper } | Self::Accepted { upper, .. } => Some(upper),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub(super) enum Blocker {
    #[error("another Agent Server holds this session")]
    HeldElsewhere,
    #[error("the saved session is damaged")]
    Damaged,
    #[error("session availability is unknown")]
    UnknownAvailability,
}

#[derive(Clone, Copy)]
pub(super) struct Session {
    pub(super) id: SessionId,
    pub(super) input: Recency,
    // The Agent Server supplies the blocker and whether to offer inspection.
    pub(super) blocked: Option<(Blocker, bool)>,
}

/// One trusted binding. Complete means a single consistent observation with
/// all matching sessions and no gaps, not just a finished page traversal.
enum Observation<'a> {
    Incomplete,
    Complete {
        scope: Scope,
        sessions: &'a [Session],
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
enum Reason {
    #[error("continuation requires an Agent Server without session opt-out")]
    Mode,
    #[error("cannot establish the current workspace")]
    Workspace,
    #[error("discovery is incomplete for the current workspace")]
    Incomplete,
    #[error("inconsistent session evidence")]
    Invalid,
    #[error("no session in this workspace has accepted user input")]
    Empty,
    #[error("insufficient evidence to identify the latest accepted input")]
    Uncertain,
    #[error("multiple sessions tie for the latest accepted input")]
    Tie,
}

#[derive(Debug, PartialEq, Eq)]
enum Choice {
    Selected(SessionId),
    /// Offer an explicit alternative, and inspection only if indicated.
    Blocked {
        session: SessionId,
        reason: Blocker,
        inspect: bool,
    },
    WorkspacePicker(Reason),
    Error(Reason),
}

impl Invocation {
    fn latest<'a>(
        &self,
        interactive: bool,
        current: impl FnOnce() -> Option<&'a str>,
        observe: impl FnOnce(&str) -> Observation<'a>,
    ) -> Choice {
        if !matches!(self, Self::Server) {
            return Choice::Error(Reason::Mode);
        }
        let Some(key) = workspace_key(current()) else {
            return Choice::Error(Reason::Workspace);
        };
        let result = match observe(key) {
            Observation::Complete {
                scope: Scope::Workspace { workspace },
                sessions,
            } if workspace == key => winner(sessions),
            _ => Err(Reason::Incomplete),
        };
        match result {
            Err(reason) if interactive => Choice::WorkspacePicker(reason),
            Err(reason) => Choice::Error(reason),
            Ok(session) => match session.blocked {
                None => Choice::Selected(session.id),
                Some((reason, inspect)) => Choice::Blocked {
                    session: session.id,
                    reason,
                    inspect,
                },
            },
        }
    }
}

pub(super) fn valid_sessions(sessions: impl Iterator<Item = Session>) -> bool {
    let mut ids = HashSet::new();
    for session in sessions {
        if session.id.0.is_nil()
            || !ids.insert(session.id)
            || matches!(session.input, Recency::Accepted { lower, upper } if lower > upper)
        {
            return false;
        }
    }
    true
}

fn winner(sessions: &[Session]) -> Result<&Session, Reason> {
    if !valid_sessions(sessions.iter().copied()) {
        return Err(Reason::Invalid);
    }

    // Only a session with the greatest possible rank can win. It must
    // still be strictly ahead of every rival at its *lowest* possible rank.
    let (top, candidate) = sessions
        .iter()
        .filter_map(|s| Some((s.input.upper()?, s)))
        .max_by_key(|(upper, _)| *upper)
        .ok_or(Reason::Empty)?;
    if let Recency::Accepted { lower, .. } = candidate.input
        && sessions
            .iter()
            .all(|s| s.id == candidate.id || s.input.upper().is_none_or(|rank| rank < lower))
    {
        return Ok(candidate);
    }
    let tied = sessions
        .iter()
        .filter(|s| matches!(s.input, Recency::Accepted { lower, .. } if lower == top))
        .count();
    Err(if tied >= 2 {
        Reason::Tie
    } else {
        Reason::Uncertain
    })
}
