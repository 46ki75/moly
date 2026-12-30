//! A single pass in session sequence order, never one pass per branch.
use super::*;
use HistoryError::{InvalidData, InvalidReference, LimitExceeded};

#[derive(Default)]
pub(super) enum State<'a> {
    #[default]
    Idle,
    // Cancellation or failure closed the run, not its outstanding attempt.
    AwaitingAcknowledgment(EntryId),
    Open {
        start: EntryId,
        tip: EntryId,
        phase: Phase<'a>,
    },
}

pub(super) enum Phase<'a> {
    Model,
    Proposed(usize),
    Ready(Batch<'a>),
    Dispatched(Batch<'a>),
    AfterBatch,
    Answer,
    Acknowledged,
}

#[derive(Clone, Copy)]
pub(super) struct Batch<'a> {
    assistant: EntryId,
    bounds: &'a [u32],
    index: usize,
}

impl HistoryEntry {
    // Also used by the Store codec when adjacent entries are on other pages.
    // Only full-tree validation can supply a tighter negotiated output bound.
    pub(super) fn check_fields(&self, output_limit: usize) -> Result<(), HistoryError> {
        if self.parent_id == Some(self.id)
            || self.parent_id.is_none() && !matches!(self.data, EntryData::Start { .. })
        {
            return Err(InvalidReference);
        }
        match &self.data {
            EntryData::Start { text } | EntryData::Steer { text } => {
                if !(1..=65_536).contains(&text.len()) {
                    return Err(InvalidData);
                }
            }
            EntryData::Assistant {
                text,
                tool_calls,
                metadata,
                attribution,
            } => {
                if tool_calls.len() > 32 {
                    return Err(LimitExceeded);
                }
                validation::assistant(text, tool_calls, metadata, attribution)?;
            }
            EntryData::Admit {
                assistant_id,
                max_output_bytes,
            } => {
                if self.parent_id != Some(*assistant_id)
                    || !(1..=32).contains(&max_output_bytes.len())
                {
                    return Err(InvalidReference);
                }
                if max_output_bytes
                    .iter()
                    .any(|&bound| !(1..=MAX_OUTPUT_BYTES).contains(&(bound as usize)))
                {
                    return Err(InvalidData);
                }
            }
            EntryData::Dispatch {
                assistant_id,
                call_index,
            } => {
                if *assistant_id == self.id
                    || Some(*assistant_id) == self.parent_id
                    || *call_index >= 32
                {
                    return Err(InvalidReference);
                }
            }
            EntryData::ToolResult {
                dispatch_id,
                output,
            } => {
                if Some(*dispatch_id) != self.parent_id {
                    return Err(InvalidReference);
                }
                validation::value_depth(output)?;
                if codec::compact_size(output)? > output_limit {
                    return Err(LimitExceeded);
                }
            }
            EntryData::End {
                run_id,
                disposition,
            } => {
                if *run_id == self.id
                    || (*disposition == Disposition::Completed && Some(*run_id) == self.parent_id)
                {
                    return Err(InvalidReference);
                }
            }
            EntryData::Acknowledge { dispatch_id } => {
                if Some(*dispatch_id) != self.parent_id {
                    return Err(InvalidReference);
                }
            }
        }
        Ok(())
    }
}

impl<'a> State<'a> {
    pub(super) fn open_run(&self) -> Option<EntryId> {
        match self {
            Self::Open { start, .. } => Some(*start),
            _ => None,
        }
    }

    pub(super) fn unacknowledged(&self) -> Option<EntryId> {
        match self {
            Self::Open {
                tip,
                phase: Phase::Dispatched(_),
                ..
            }
            | Self::AwaitingAcknowledgment(tip) => Some(*tip),
            _ => None,
        }
    }

    pub(super) fn advance(
        &mut self,
        entry: &'a HistoryEntry,
        parent: Option<&HistoryEntry>,
    ) -> Result<(), HistoryError> {
        // Only the current dispatch's direct result inherits its bound.
        // An unrelated parent is a correlation error, not a capacity error.
        let output_limit = match self {
            Self::Open {
                phase: Phase::Dispatched(batch),
                tip,
                ..
            } if entry.parent_id == Some(*tip) => batch.bounds[batch.index] as usize,
            _ => MAX_OUTPUT_BYTES,
        };
        entry.check_fields(output_limit)?;
        match &entry.data {
            EntryData::Start { .. } => {
                if !matches!(self, Self::Idle)
                    || parent.is_some_and(|p| !matches!(p.data, EntryData::End { .. }))
                {
                    return Err(InvalidReference);
                }
                *self = Self::Open {
                    start: entry.id,
                    tip: entry.id,
                    phase: Phase::Model,
                };
            }
            EntryData::Acknowledge { dispatch_id } => {
                if self.unacknowledged() != Some(*dispatch_id) {
                    return Err(InvalidReference);
                }
                // This administrative leaf never becomes the execution tip.
                if let Self::Open { phase, .. } = self {
                    *phase = Phase::Acknowledged;
                } else {
                    *self = Self::Idle;
                }
            }
            data => {
                let Self::Open { start, tip, phase } = self else {
                    return Err(InvalidReference);
                };
                if entry.parent_id != Some(*tip) {
                    return Err(InvalidReference);
                }
                if let EntryData::End {
                    run_id,
                    disposition,
                } = data
                {
                    if run_id != start {
                        return Err(InvalidReference);
                    }
                    *self = phase.close(*tip, *disposition)?;
                } else {
                    *phase = phase.step(*tip, data)?;
                    *tip = entry.id;
                }
            }
        }
        Ok(())
    }
}

impl<'a> Phase<'a> {
    fn close(&self, tip: EntryId, disposition: Disposition) -> Result<State<'a>, HistoryError> {
        use Disposition::*;
        match (self, disposition) {
            (Self::Answer, Completed) => Ok(State::Idle),
            (Self::Dispatched(_), Failed | Cancelled) => Ok(State::AwaitingAcknowledgment(tip)),
            (_, Completed)
            | (Self::Dispatched(_), Interrupted)
            | (Self::Acknowledged, Failed | Cancelled) => Err(InvalidData),
            _ => Ok(State::Idle),
        }
    }

    fn step(&self, tip: EntryId, data: &'a EntryData) -> Result<Self, HistoryError> {
        match (self, data) {
            (Self::AfterBatch, EntryData::Steer { .. }) => Ok(Self::Model),
            (Self::Model | Self::AfterBatch, EntryData::Assistant { tool_calls, .. }) => {
                if tool_calls.is_empty() {
                    Ok(Self::Answer)
                } else {
                    Ok(Self::Proposed(tool_calls.len()))
                }
            }
            (
                Self::Proposed(count),
                EntryData::Admit {
                    max_output_bytes, ..
                },
            ) => {
                if max_output_bytes.len() != *count {
                    return Err(InvalidReference);
                }
                Ok(Self::Ready(Batch {
                    assistant: tip,
                    bounds: max_output_bytes,
                    index: 0,
                }))
            }
            (
                Self::Ready(batch),
                EntryData::Dispatch {
                    assistant_id,
                    call_index,
                },
            ) if batch.assistant == *assistant_id && batch.index == *call_index as usize => {
                Ok(Self::Dispatched(*batch))
            }
            (Self::Dispatched(batch), EntryData::ToolResult { .. }) => {
                let index = batch.index + 1;
                if index == batch.bounds.len() {
                    Ok(Self::AfterBatch)
                } else {
                    Ok(Self::Ready(Batch { index, ..*batch }))
                }
            }
            _ => Err(InvalidReference),
        }
    }
}
