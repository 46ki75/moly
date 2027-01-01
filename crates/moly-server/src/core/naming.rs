//! Private, nonpublishing title decision. Neither history nor discovery
//! supplies the synthetic acceptance evidence or the current rename state.
use moly_protocol::history::{
    EntryId, HistoryError,
    v2::{ConversationHistory, EntryData, HistoryEntry},
};
use std::collections::HashMap;

#[path = "../../../../conformance/history/naming.rs"]
mod tests;

/// Inclusive relative ranks, not timestamps, revisions or sequence numbers.
/// Possible does not establish acceptance, even with an exact write receipt.
#[derive(Clone, Copy)]
enum Acceptance {
    Possible { earliest: u64 },
    Confirmed { earliest: u64, latest: u64 },
}

impl Acceptance {
    fn earliest(self) -> u64 {
        match self {
            Self::Possible { earliest } | Self::Confirmed { earliest, .. } => earliest,
        }
    }
}

/// One authorized observation of one fresh conversation, including every
/// branch. Only a start can be first: delivering a steer already requires
/// an accepted start. A queued start is itself a start.
enum Observation<'a> {
    Incomplete,
    Renamed(&'a str),
    NoRename(&'a [(&'a HistoryEntry, Acceptance)]),
}

// Sensitive display metadata. No Debug, logging, persistence or model input.
enum Preview<'a> {
    Existing(&'a str),
    Automatic { source: EntryId, text: String },
    Empty,
    Uncertain,
}

#[derive(Debug, PartialEq, Eq, thiserror::Error)]
enum Failure {
    #[error("invalid saved history")]
    History(#[from] HistoryError),
    #[error("inconsistent acceptance evidence")]
    Evidence,
    #[error("fork naming not supported")]
    Fork,
}

/// Evaluate at one observation only. A prior preview cannot authorize a
/// later update: a rename can intervene without changing the history.
fn preview<'a>(
    history: &'a ConversationHistory,
    observation: Observation<'a>,
) -> Result<Preview<'a>, Failure> {
    history.validate()?;
    let facts = match observation {
        Observation::Incomplete => return Ok(Preview::Uncertain),
        Observation::Renamed(name) => return Ok(Preview::Existing(name)),
        Observation::NoRename(facts) => facts,
    };
    if let Some(name) = &history.header.name {
        return Ok(Preview::Existing(name));
    }
    if history.header.forked_from.is_some() {
        return Err(Failure::Fork);
    }

    // Reject even a matching ID borrowed from another observation. The
    // host, not this identity check, must establish the facts themselves.
    let mut starts: HashMap<_, _> = history
        .entries
        .iter()
        .filter(|entry| matches!(entry.data, EntryData::Start { .. }))
        .map(|entry| (entry.id, entry))
        .collect();
    if facts.len() != starts.len() {
        return Err(Failure::Evidence);
    }
    for &(entry, acceptance) in facts {
        if !starts
            .remove(&entry.id)
            .is_some_and(|e| std::ptr::eq(e, entry))
            || matches!(acceptance, Acceptance::Confirmed { earliest, latest } if earliest > latest)
        {
            return Err(Failure::Evidence);
        }
    }

    let Some(&(first, acceptance)) = facts.iter().min_by_key(|(_, a)| a.earliest()) else {
        return Ok(Preview::Empty);
    };
    // Even the latest possible acceptance of this start must precede
    // the earliest possible acceptance of every other start.
    if let Acceptance::Confirmed { latest, .. } = acceptance
        && facts
            .iter()
            .all(|(e, a)| e.id == first.id || latest < a.earliest())
        && let EntryData::Start { text } = &first.data
    {
        return Ok(Preview::Automatic {
            source: first.id,
            text: short(text),
        });
    }
    Ok(Preview::Uncertain)
}

// Do not fill a short or blank line with later, possibly sensitive text.
// This produces metadata, not terminal output. The picker escapes it.
fn short(text: &str) -> String {
    let first = text
        .split(['\r', '\n', '\x0b', '\x0c', '\u{85}', '\u{2028}', '\u{2029}'])
        .next()
        .unwrap_or_default();
    let space = |c: char| c.is_control() || c.is_whitespace();
    let line = first.trim_matches(space);
    if line.is_empty() {
        return "[blank first line]".into();
    }
    let mut chars = line.chars().map(|c| if space(c) { ' ' } else { c });
    let mut title: String = chars.by_ref().take(80).collect();
    if chars.next().is_some() {
        title.pop();
        title.push('…');
    }
    title
}
