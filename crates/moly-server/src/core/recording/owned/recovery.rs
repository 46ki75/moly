//! Translate an explicit decision on a reconciled view into recovery evidence.
//! The caller must independently establish interruption (no live work), Client
//! authority, activation and user inspection. None follows from stored history.
use super::{Failure, Writer, probe, worker};
use Failure::{Fenced, Inconsistent, InvalidRecovery, Refused, StaleInspection};
use moly_protocol::history::{
    EntryId, ToolCall,
    v2::{ConversationHistory, Disposition, EntryData, HistoryEntry, HistoryRecord},
};
use std::{sync::Arc, task::Waker};
use tokio::task::JoinHandle;

#[path = "../../../../../../conformance/session-store/recovery.rs"]
mod tests;

/// Correlates one immutable installed view, not a claim or permission.
/// Keeping a pin alive does not retain the sensitive history or the writer.
pub(in crate::core) struct Pin(Arc<()>);

pub(in crate::core) struct Review<'a> {
    pub(in crate::core) history: &'a ConversationHistory,
    pub(in crate::core) open_run: Option<EntryId>,
    pub(in crate::core) attempt: Option<Attempt<'a>>,
    pub(in crate::core) pin: Pin,
}

pub(in crate::core) struct Attempt<'a> {
    pub(in crate::core) dispatch_id: EntryId,
    pub(in crate::core) call: &'a ToolCall,
}

pub(in crate::core) enum Selection {
    Preserve,
    SelectEnd,
}

pub(in crate::core) enum Decision {
    AcknowledgeAfterInspection {
        dispatch_id: EntryId,
    },
    CloseInterrupted {
        run_id: EntryId,
        // A combined decision requires both explicit targets. None never
        // authorizes acknowledgment, even if closure would otherwise fail.
        acknowledge_after_inspection: Option<EntryId>,
        selection: Selection,
    },
}

/// The host retains this owner outside Client tasks until synchronous
/// handoff. Dropping a wait must not abandon either the exchange or its result.
#[must_use]
pub(in crate::core) struct Recovery(Phase);

enum Phase {
    Pending(JoinHandle<Completion>),
    Complete(Slot),
}

type Slot = Option<Result<Completion, Failure>>;

#[must_use]
pub(in crate::core) struct Completion {
    // A confirmed write can outlive the claim. Conversely, local refusal
    // can return a usable writer. Neither fact determines the other.
    pub(in crate::core) writer: Box<Writer>,
    pub(in crate::core) outcome: Result<(), Failure>,
}

impl Recovery {
    pub(in crate::core) fn begin(
        writer: Box<Writer>,
        pin: Pin,
        decision: Decision,
        timestamp_ms: u64,
    ) -> Self {
        Self::begin_with(writer, pin, decision, timestamp_ms, Waker::noop().clone())
    }

    fn begin_with(
        mut writer: Box<Writer>,
        pin: Pin,
        decision: Decision,
        timestamp_ms: u64,
        handoff: Waker,
    ) -> Self {
        Self(Phase::Pending(worker(move || async move {
            let outcome = writer.recover(pin, decision, timestamp_ms).await;
            // Arm even on local refusal, before the completion can sit queued.
            probe(&mut writer, &handoff);
            Completion { writer, outcome }
        })))
    }

    /// Only readiness is borrowed. A cancelled join may discard even a
    /// completed wait without consuming the result or releasing the writer.
    pub(in crate::core) async fn wait(&mut self) -> Ready<'_> {
        if let Phase::Pending(job) = &mut self.0 {
            let result = job.await.map_err(|_| Failure::WorkerLost).map(|mut done| {
                probe(&mut done.writer, Waker::noop());
                done
            });
            self.0 = Phase::Complete(Some(result));
        }
        let Phase::Complete(slot) = &mut self.0 else {
            unreachable!("worker joined")
        };
        Ready(slot)
    }
}

#[must_use]
pub(in crate::core) struct Ready<'a>(&'a mut Slot);

impl Ready<'_> {
    /// Transfer once, directly into host ownership. As with a drained
    /// mailbox, further attempts are fenced.
    pub(in crate::core) fn take(self) -> Result<Completion, Failure> {
        let mut done = self.0.take().ok_or(Fenced)??;
        probe(&mut done.writer, Waker::noop());
        Ok(done)
    }
}

fn attempt(history: &ConversationHistory, dispatch_id: EntryId) -> Result<Attempt<'_>, Failure> {
    // A failed/cancelled end can follow the attempt, and the selected
    // ancestry may not contain it at all. Provider IDs can repeat.
    let mut entries = history.entries.iter().rev();
    let dispatch = entries.find(|e| e.id == dispatch_id).ok_or(Inconsistent)?;
    let EntryData::Dispatch {
        assistant_id,
        call_index,
    } = dispatch.data
    else {
        return Err(Inconsistent);
    };
    let assistant = entries.find(|e| e.id == assistant_id).ok_or(Inconsistent)?;
    let EntryData::Assistant { tool_calls, .. } = &assistant.data else {
        return Err(Inconsistent);
    };
    Ok(Attempt {
        dispatch_id,
        call: tool_calls.get(call_index as usize).ok_or(Inconsistent)?,
    })
}

impl Writer {
    pub(in crate::core) fn inspect_recovery(&self) -> Result<Option<Review<'_>>, Failure> {
        if self.is_fenced() {
            return Err(Fenced);
        }
        let history = &self.view.recording.history;
        let evidence = history.inspect().map_err(|_| Inconsistent)?;
        if evidence.open_run.is_none() && evidence.unacknowledged.is_none() {
            return Ok(None);
        }
        Ok(Some(Review {
            history,
            open_run: evidence.open_run,
            attempt: evidence
                .unacknowledged
                .map(|id| attempt(history, id))
                .transpose()?,
            pin: Pin(self.view.identity.clone()),
        }))
    }

    // Low-level worker operation, also exercised directly by writer tests.
    pub(super) async fn recover(
        &mut self,
        pin: Pin,
        decision: Decision,
        timestamp_ms: u64,
    ) -> Result<(), Failure> {
        if self.is_fenced() {
            return Err(Fenced);
        }
        if !Arc::ptr_eq(&pin.0, &self.view.identity) {
            return Err(StaleInspection);
        }
        let review = self.inspect_recovery()?.ok_or(InvalidRecovery)?;
        let outstanding = review.attempt.map(|a| a.dispatch_id);
        let (ack, close) = match decision {
            Decision::AcknowledgeAfterInspection { dispatch_id }
                if outstanding == Some(dispatch_id) =>
            {
                (Some(dispatch_id), None)
            }
            Decision::CloseInterrupted {
                run_id,
                acknowledge_after_inspection,
                selection,
            } if review.open_run == Some(run_id) && outstanding == acknowledge_after_inspection => {
                (acknowledge_after_inspection, Some((run_id, selection)))
            }
            _ => return Err(InvalidRecovery),
        };

        self.view.recording.recovery_revision().map_err(Refused)?;
        let mut head = review.history.selection.head;
        let mut sequence = review.history.selection.revision;
        let mut records = Vec::new();
        let mut append = |parent, data| {
            // recovery_revision checked room for every needed sequence.
            sequence += 1;
            let id = EntryId::new();
            let record = HistoryRecord::Entry(HistoryEntry {
                id,
                parent_id: Some(parent),
                sequence,
                timestamp_ms,
                data,
            });
            records.push(serde_json::to_string(&record).map_err(|_| Inconsistent)?);
            Ok::<_, Failure>(id)
        };
        if let Some(dispatch_id) = ack {
            append(dispatch_id, EntryData::Acknowledge { dispatch_id })?;
        }
        if let Some((run_id, selection)) = close {
            // The writer holds ascending entries. An administrative leaf
            // never becomes the run tip, including across a release/reopen.
            let last = review.history.entries.last().ok_or(Inconsistent)?;
            let tip = match last.data {
                EntryData::Acknowledge { dispatch_id } => dispatch_id,
                _ => last.id,
            };
            let end = append(
                tip,
                EntryData::End {
                    run_id,
                    disposition: Disposition::Interrupted,
                },
            )?;
            if matches!(selection, Selection::SelectEnd) {
                head = Some(end);
            }
        }
        self.commit(head, records).await
    }
}
