//! Pure, nonactivating history v2 projection. No Provider, Store or live session.
use moly_protocol::{
    SessionId,
    history::{
        Attribution, EntryId, HistoryError,
        v2::{ConversationHistory, Disposition, EntryData, HistoryEntry},
    },
    model::{HostToolCall, ModelMessage, ProviderMetadata},
};

/// Normalized content, NOT verified for replay against a live Provider.
/// Keep the historical provenance outside model-visible messages.
pub(super) struct Candidate<'a> {
    pub(super) session_id: SessionId,
    pub(super) head: Option<EntryId>,
    pub(super) revision: u64,
    pub(super) messages: Vec<ModelMessage>,
    pub(super) users: Vec<UserSource<'a>>,
    pub(super) assistants: Vec<Source<'a>>,
}

/// Position in the normalized messages and exact entry in this snapshot.
/// Neither presence in the tree nor inclusion here proves acceptance.
pub(super) struct UserSource<'a> {
    pub(super) position: usize,
    pub(super) entry: &'a HistoryEntry,
}

pub(super) struct Source<'a> {
    pub(super) position: usize,
    pub(super) entry_id: EntryId,
    pub(super) attribution: Option<&'a Attribution>,
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum Blocked {
    Invalid(HistoryError),
    Unsettled {
        open_run: Option<EntryId>,
        unacknowledged: Option<EntryId>,
    },
    NotBoundary,
}

pub(super) fn project(history: &ConversationHistory) -> Result<Candidate<'_>, Blocked> {
    // Never accept a caller-constructed inspection or just the selected path:
    // another branch can still have an open run or an outstanding attempt.
    let evidence = history.inspect().map_err(Blocked::Invalid)?;
    if evidence.open_run.is_some() || evidence.unacknowledged.is_some() {
        return Err(Blocked::Unsettled {
            open_run: evidence.open_run,
            unacknowledged: evidence.unacknowledged,
        });
    }
    if !evidence.at_boundary {
        return Err(Blocked::NotBoundary);
    }

    let mut candidate = Candidate {
        session_id: history.header.session_id,
        head: history.selection.head,
        revision: history.selection.revision,
        messages: Vec::new(),
        users: Vec::new(),
        assistants: Vec::new(),
    };
    for run in evidence
        .selected
        .split_inclusive(|entry| matches!(entry.data, EntryData::End { .. }))
    {
        candidate.append_run(run)?;
    }
    Ok(candidate)
}

impl<'a> Candidate<'a> {
    fn append_run(&mut self, run: &[&'a HistoryEntry]) -> Result<(), Blocked> {
        let Some((end, entries)) = run.split_last() else {
            return Err(Blocked::NotBoundary);
        };
        let EntryData::End { disposition, .. } = end.data else {
            return Err(Blocked::NotBoundary);
        };
        // The full-tree validator proves ordered, one-to-one dispatch and
        // result correlation. Read IDs from this batch, not a global ID map.
        let mut calls = [].iter();
        for &entry in entries {
            let message = match &entry.data {
                EntryData::Start { text } | EntryData::Steer { text } => {
                    self.users.push(UserSource {
                        position: self.messages.len(),
                        entry,
                    });
                    ModelMessage::User { text: text.clone() }
                }
                _ if disposition != Disposition::Completed => continue,
                EntryData::Assistant {
                    text,
                    tool_calls,
                    metadata,
                    attribution,
                } => {
                    calls = tool_calls.iter();
                    self.assistants.push(Source {
                        position: self.messages.len(),
                        entry_id: entry.id,
                        attribution: attribution.as_ref(),
                    });
                    ModelMessage::Assistant {
                        text: text.clone(),
                        tool_calls: tool_calls
                            .iter()
                            .map(|call| HostToolCall {
                                id: call.id.clone(),
                                name: call.name.clone(),
                                arguments: call.arguments.clone(),
                            })
                            .collect(),
                        metadata: metadata.as_ref().map(|data| ProviderMetadata {
                            format: data.format.clone(),
                            value: data.value.clone(),
                        }),
                    }
                }
                EntryData::ToolResult { output, .. } => {
                    let call = calls
                        .next()
                        .ok_or(Blocked::Invalid(HistoryError::InvalidReference))?;
                    ModelMessage::ToolResult {
                        call_id: call.id.clone(),
                        output: output.clone(),
                    }
                }
                EntryData::Admit { .. } | EntryData::Dispatch { .. } => continue,
                EntryData::End { .. } | EntryData::Acknowledge { .. } => {
                    return Err(Blocked::NotBoundary);
                }
            };
            self.messages.push(message);
        }
        Ok(())
    }
}
