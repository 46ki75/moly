//! Receipt-gated mailbox transitions for synthetic saved turns. No Client
//! transport, real activation or execution authority.
use super::{Failure, Proposal, Reconciled, Refusal, Writer, probe, worker};
use crate::core::{Connection, Server, messages};
use moly_protocol::{
    ConnectionId, MessageId, MessageState, ModelCallId, ResolvedConfig, RunId,
    history::{
        Attribution, EntryId, ProviderData,
        v2::{Disposition, EntryData, HistoryEntry, HistoryRecord},
    },
    model::ProviderMetadata,
};
use moly_store_client::{Error, StoreClient};
use std::{
    collections::{HashMap, HashSet},
    num::NonZeroU64,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    task::Waker,
};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

mod delivery;
pub(in crate::core) mod tools;

#[path = "../../../../../../conformance/session-store/mailbox.rs"]
pub(super) mod tests;

pub(super) const MAX_SUBMISSIONS: usize = 1024;

// An in-process address for exactly this session incarnation, not a claim.
#[derive(Clone)]
pub(in crate::core) struct Activation(Arc<CancellationToken>);

impl Activation {
    // Local observers learn only that this address is no longer usable.
    // They cannot retire it, and notification is not a release receipt.
    pub(in crate::core) async fn retired(&self) {
        self.0.cancelled().await;
    }
}

// Current host decision for this connection on this activation. Never
// accept it in a cancellation request or infer it from a subscription.
pub(in crate::core) enum Access {
    Detached,
    Attached { can_cancel: bool },
}

#[derive(Clone, Copy)]
pub(in crate::core) struct Submission<'a> {
    pub(in crate::core) activation: &'a Activation,
    pub(in crate::core) connection: &'a Connection,
    pub(in crate::core) id: NonZeroU64,
}

#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub(in crate::core) enum Reject {
    #[error("stale saved-session target")]
    Stale,
    #[error("submission limit reached")]
    Limit,
    #[error("terminal decision already made")]
    TooLate,
    #[error("submission already used")]
    Reused,
    #[error("submission cancelled before reservation")]
    Preempted,
    #[error("saved session busy")]
    Busy,
    #[error("invalid input")]
    Invalid,
    #[error("saved session unavailable")]
    Fenced,
}

#[derive(Debug, PartialEq, Eq)]
pub(in crate::core) enum Cancellation {
    Preempted,
    Stopping,
}

pub(in crate::core) enum Defer {
    Continuation,
    RecordingCapacity,
}

// Internal observations, not wire events. Only Ended may publish an
// answer, promote context or allow another turn. Work is revocable.
// Immediate input transitions identify the exact record within this
// mailbox's bound session. Settlement is a separate observation.
pub(in crate::core) enum Progress {
    Released,
    Selected,
    Accepted {
        entry_id: EntryId,
        run: RunId,
        work: Option<CancellationToken>,
    },
    Delivered {
        entry_id: EntryId,
        message_id: MessageId,
        run: RunId,
        config_revision: u64,
        config: Box<ResolvedConfig>,
        work: Option<CancellationToken>,
    },
    Settled {
        outcome: Reconciled,
        delivery: Option<(MessageId, MessageState)>,
    },
    Proposed,
    Admitted,
    Dispatched(tools::Dispatch),
    SavingResult,
    ToolRecorded,
    CheckingSteer(MessageId),
    SavingSteer(MessageId),
    Deferred {
        message_id: MessageId,
        call: Option<ModelCallId>,
        reason: Defer,
    },
    Steered {
        entry_id: EntryId,
        message_id: MessageId,
        run: RunId,
        call: Option<ModelCallId>,
    },
    // Like Closing, but distinguish an exhausted recording budget.
    RecordingLimited(Refusal),
    Continue(ModelCallId),
    Frozen,
    Closing,
    InvalidAnswer,
    Ended {
        run: RunId,
        disposition: Disposition,
        answer: Option<String>,
    },
}

// Entry identity is scoped to the mailbox's binding and session. Only
// relative order within the same Server incarnation is comparable.
pub(in crate::core) struct AcceptedInput {
    pub(in crate::core) entry_id: EntryId,
    source: Arc<AtomicU64>,
    position: Option<u64>,
}

impl AcceptedInput {
    pub(in crate::core) fn compare(&self, other: &Self) -> Option<std::cmp::Ordering> {
        if !Arc::ptr_eq(&self.source, &other.source) {
            return None;
        }
        Some(self.position?.cmp(&other.position?))
    }
}

enum Used {
    Preempted,
    Submitted,
}

struct Turn {
    // Automatically reserved inputs have no Client submission authority.
    owner: Option<(ConnectionId, NonZeroU64)>,
    run: RunId,
    start: EntryId,
    work: CancellationToken,
    cancelled: Option<u64>,
    tools: Option<Box<tools::Run>>,
}

impl Drop for Turn {
    fn drop(&mut self) {
        self.work.cancel();
    }
}

#[derive(Clone, Copy)]
enum Step {
    Release,
    Select,
    Start,
    Tools(u64),
    Check(u64),
    Answer(u64),
    End(Disposition, u64),
    Resolve,
}

impl Step {
    // A local refusal can also return an idle writer. Never depend on
    // queue contents: discard can race the completion.
    fn monitor_handoff(self, result: &Result<Outcome, Failure>) -> bool {
        match self {
            Self::Start | Self::Select => matches!(result, Ok(_) | Err(Failure::Refused(_))),
            Self::Tools(_) | Self::End(..) | Self::Resolve => result.is_ok(),
            Self::Check(_) | Self::Answer(_) | Self::Release => false,
        }
    }
}

enum Outcome {
    Released,
    Recorded,
    Tool(Box<tools::Finished>),
    Checked(Proposal),
    Resolved(Reconciled),
}

// A task owns the *only* writer. Its join handle is the one outstanding
// completion slot; neither a Client nor a run owns or aborts it.
type Job = JoinHandle<(Box<Writer>, Result<Outcome, Failure>)>;
enum Lane {
    Ready(Box<Writer>),
    Pending(Step, Job),
    Stopped(Option<Box<Writer>>),
}

pub(in crate::core) struct Mailbox {
    activation: Activation,
    input_order: Arc<AtomicU64>,
    accepted: Vec<AcceptedInput>,
    controllers: HashSet<ConnectionId>,
    seen: HashMap<ConnectionId, HashMap<NonZeroU64, Used>>,
    turn: Option<Turn>,
    queue: messages::saved::Deliveries,
    lane: Lane,
    // Independent of the writer: a transition can already have launched
    // the following worker while the host has yet to take this report.
    report: Option<Result<Progress, Failure>>,
    // Conformance observer for readiness during a writer handoff.
    // Waking alone is never treated as evidence of loss.
    handoff: Waker,
}

// A join may buffer this borrow and then disappear. Only a synchronous
// take can transfer the report, including any one-use work assignment.
#[must_use]
pub(in crate::core) struct Report<'a>(&'a mut Mailbox);

impl Report<'_> {
    pub(in crate::core) fn take(self) -> Result<Progress, Failure> {
        let mailbox = self.0;
        let Some(result) = mailbox.report.take() else {
            // A stopped mailbox remains immediately pollable after draining.
            return Err(Failure::Fenced);
        };
        // Selection and settlement retire the address but may retain
        // a live writer. Never stop twice or disturb a successor job.
        match &mut mailbox.lane {
            Lane::Ready(writer) => {
                probe(writer, Waker::noop());
                if writer.is_fenced() {
                    mailbox.stop(Failure::Fenced);
                }
            }
            Lane::Stopped(Some(writer)) => probe(writer, Waker::noop()),
            Lane::Pending(..) | Lane::Stopped(None) => {}
        }
        let mut progress = result?;
        // Cancellation may already be writing the end. Preserve input
        // and deferral evidence, but never issue work after revocation.
        if !matches!(mailbox.lane, Lane::Ready(_)) {
            match &mut progress {
                Progress::Accepted { work, .. } | Progress::Delivered { work, .. } => *work = None,
                Progress::Steered { call, .. } | Progress::Deferred { call, .. } => *call = None,
                Progress::Dispatched(_) | Progress::Continue(_) => {
                    return if mailbox.fenced() {
                        Err(Failure::Fenced)
                    } else {
                        Ok(Progress::Closing)
                    };
                }
                _ => {}
            }
        } else if let Progress::Dispatched(dispatch) = &progress
            && dispatch.route.is_closed()
        {
            mailbox.end(Disposition::Failed, dispatch.time);
            return Ok(Progress::Closing);
        }
        Ok(progress)
    }
}

impl Drop for Mailbox {
    fn drop(&mut self) {
        self.activation.0.cancel();
    }
}

// Failed activation must not drop a claim, inspection or uncertain command.
#[derive(thiserror::Error)]
#[error("{reason}")]
pub(in crate::core) struct Unavailable {
    reason: Failure,
    pub(in crate::core) writer: Box<Writer>,
}

impl std::fmt::Debug for Unavailable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Debug::fmt(&self.reason, f)
    }
}

impl Mailbox {
    // Only for a newly reconciled, idle writer. Never use stored messages
    // as submissions or continue an open run from history.
    pub(in crate::core) fn on_server(
        server: &Server,
        mut writer: Writer,
    ) -> Result<Self, Unavailable> {
        let refusal = writer.settled_selection().err();
        // The claim can be lost after extraction or during inspection.
        // Fence even a writer returned for a separate history refusal.
        probe(&mut writer, Waker::noop());
        if let Some(reason) = refusal.or(writer.is_fenced().then_some(Failure::Fenced)) {
            return Err(Unavailable {
                reason,
                writer: Box::new(writer),
            });
        }
        Ok(Self {
            activation: Activation(Arc::default()),
            input_order: server.0.input_order.clone(),
            accepted: Vec::new(),
            controllers: HashSet::new(),
            seen: HashMap::new(),
            turn: None,
            queue: Default::default(),
            lane: Lane::Ready(Box::new(writer)),
            report: None,
            handoff: Waker::noop().clone(),
        })
    }

    // This activation only, never populated from history or reconciliation.
    pub(in crate::core) fn accepted_inputs(&self) -> &[AcceptedInput] {
        &self.accepted
    }

    pub(in crate::core) fn activation(&self) -> Activation {
        self.activation.clone()
    }

    pub(in crate::core) fn disconnect(&mut self, connection: &Connection) {
        if connection.closed.is_cancelled() {
            self.controllers.remove(&connection.id());
            self.seen.remove(&connection.id());
        }
    }

    fn fenced(&self) -> bool {
        matches!(
            self.lane,
            Lane::Stopped(_) | Lane::Pending(Step::Resolve | Step::Release, _)
        )
    }

    fn check_live(&self, activation: &Activation, connection: &Connection) -> Result<(), Reject> {
        if self.fenced() {
            return Err(Reject::Fenced);
        }
        if !Arc::ptr_eq(&self.activation.0, &activation.0) || connection.closed.is_cancelled() {
            return Err(Reject::Stale);
        }
        Ok(())
    }

    // Trusted host updates are serialized with cancellation. Only store
    // the intersection. Detachment must not recycle submission identities.
    pub(in crate::core) fn set_access(
        &mut self,
        activation: &Activation,
        connection: &Connection,
        access: Access,
    ) -> Result<(), Reject> {
        self.check_live(activation, connection)?;
        match access {
            Access::Attached { can_cancel: true } => self.controllers.insert(connection.id()),
            Access::Attached { can_cancel: false } | Access::Detached => {
                self.controllers.remove(&connection.id())
            }
        };
        Ok(())
    }

    fn check_cancel(&self, activation: &Activation, connection: &Connection) -> Result<(), Reject> {
        self.check_live(activation, connection)?;
        if !self.controllers.contains(&connection.id()) {
            return Err(Reject::Stale);
        }
        Ok(())
    }

    fn submission_ids(
        &mut self,
        target: Submission<'_>,
    ) -> Result<&mut HashMap<NonZeroU64, Used>, Reject> {
        let ids = self.seen.entry(target.connection.id()).or_default();
        if ids.len() == MAX_SUBMISSIONS && !ids.contains_key(&target.id) {
            return Err(Reject::Limit);
        }
        Ok(ids)
    }

    // The host supplies an authorized, explicit request. Cancellation
    // rights do not authorize closing the session or moving its head.
    fn idle_writer(
        &self,
        activation: &Activation,
        connection: &Connection,
        revision: u64,
    ) -> Result<&Writer, Reject> {
        self.check_live(activation, connection)?;
        let Lane::Ready(writer) = &self.lane else {
            return Err(Reject::Busy);
        };
        if self.report.is_some() || self.turn.is_some() || self.pending().next().is_some() {
            return Err(Reject::Busy);
        }
        if writer.view.grant.summary.revision.0 != revision {
            return Err(Reject::Stale);
        }
        Ok(writer)
    }

    pub(in crate::core) fn close_idle(
        &mut self,
        activation: &Activation,
        connection: &Connection,
        revision: u64,
    ) -> Result<(), Reject> {
        self.close_idle_with(activation, connection, revision, StoreClient::close)
    }

    // Only the cleanup operation varies for fault injection. Exercise
    // the same release request and receipt validation in every case.
    fn close_idle_with(
        &mut self,
        activation: &Activation,
        connection: &Connection,
        revision: u64,
        cleanup: impl AsyncFnOnce(StoreClient) -> Result<(), Error> + Send + 'static,
    ) -> Result<(), Reject> {
        self.idle_writer(activation, connection, revision)?;
        // A successor can acquire even before we consume the reply.
        // Fence this address and signal local observers before dispatch.
        self.activation.0.cancel();
        self.launch(Step::Release, move |mut writer| async move {
            let result = writer
                .release_with(cleanup)
                .await
                .map(|()| Outcome::Released);
            (writer, result)
        });
        Ok(())
    }

    // A change, not a browsing position. Leave whole-tree validation
    // and the commit to the worker.
    pub(in crate::core) fn select_head(
        &mut self,
        activation: &Activation,
        connection: &Connection,
        revision: u64,
        head: Option<EntryId>,
    ) -> Result<(), Reject> {
        let writer = self.idle_writer(activation, connection, revision)?;
        if writer.view.grant.summary.head == head {
            return Err(Reject::Invalid);
        }

        self.launch(Step::Select, move |mut writer| async move {
            let result = async {
                let entries = &writer.view.recording.history.entries;
                if let Some(id) = head
                    && !entries
                        .iter()
                        .any(|e| e.id == id && matches!(e.data, EntryData::End { .. }))
                {
                    return Err(Failure::Refused(Refusal::Invalid));
                }
                writer.commit(head, Vec::new()).await?;
                Ok(Outcome::Recorded)
            }
            .await;
            (writer, result)
        });
        Ok(())
    }

    // Success reserves the input, not acceptance. Even a local rejection
    // consumes its identity so a delayed duplicate cannot start later.
    pub(in crate::core) fn start(
        &mut self,
        target: Submission<'_>,
        text: String,
        time: u64,
    ) -> Result<(), Reject> {
        self.check_live(target.activation, target.connection)?;
        let ids = self.submission_ids(target)?;
        match ids.get(&target.id) {
            Some(Used::Preempted) => return Err(Reject::Preempted),
            Some(Used::Submitted) => return Err(Reject::Reused),
            None => ids.insert(target.id, Used::Submitted),
        };
        if self.report.is_some() || self.turn.is_some() || !matches!(self.lane, Lane::Ready(_)) {
            return Err(Reject::Busy);
        }
        messages::validate(&text).map_err(|_| Reject::Invalid)?;
        self.begin(
            Some((target.connection.id(), target.id)),
            RunId::new(),
            text,
            time,
        );
        Ok(())
    }

    fn begin(
        &mut self,
        owner: Option<(ConnectionId, NonZeroU64)>,
        run: RunId,
        text: String,
        time: u64,
    ) {
        let start = EntryId::new();
        self.turn = Some(Turn {
            owner,
            run,
            start,
            work: CancellationToken::new(),
            cancelled: None,
            tools: None,
        });
        self.record(Step::Start, start, EntryData::Start { text }, time);
    }

    pub(in crate::core) fn cancel(
        &mut self,
        target: Submission<'_>,
        time: u64,
    ) -> Result<Cancellation, Reject> {
        self.check_cancel(target.activation, target.connection)?;
        let ids = self.submission_ids(target)?;
        if !matches!(ids.get(&target.id), Some(Used::Submitted)) {
            ids.insert(target.id, Used::Preempted);
            return Ok(Cancellation::Preempted);
        }
        let turn = self
            .turn
            .as_ref()
            .filter(|t| t.owner == Some((target.connection.id(), target.id)))
            .ok_or(Reject::TooLate)?;
        self.cancel_run(turn.run, time)
    }

    pub(in crate::core) fn cancel_accepted(
        &mut self,
        activation: &Activation,
        connection: &Connection,
        run: RunId,
        time: u64,
    ) -> Result<Cancellation, Reject> {
        self.check_cancel(activation, connection)?;
        // Both direct and queued starts allocate a run at reservation.
        // Only consuming the start receipt accepts it, not worker readiness.
        if matches!(self.lane, Lane::Pending(Step::Start, _)) {
            return Err(Reject::Stale);
        }
        self.cancel_run(run, time)
    }

    // Exact trusted internal control, not a Client cancellation address.
    pub(in crate::core::recording::owned) fn cancel_run(
        &mut self,
        run: RunId,
        time: u64,
    ) -> Result<Cancellation, Reject> {
        if self.fenced() {
            return Err(Reject::Fenced);
        }
        let turn = self.turn.as_mut().ok_or(Reject::TooLate)?;
        if turn.run != run
            || turn.cancelled.is_some()
            || matches!(self.lane, Lane::Pending(Step::Answer(_) | Step::End(..), _))
        {
            return Err(Reject::TooLate);
        }
        turn.cancelled = Some(time);
        turn.work.cancel();
        if matches!(self.lane, Lane::Ready(_)) {
            self.end(Disposition::Cancelled, time);
        }
        Ok(Cancellation::Stopping)
    }

    fn check_work(&self) -> Result<(), Reject> {
        if self.fenced() {
            return Err(Reject::Fenced);
        }
        if self.report.is_some() {
            return Err(Reject::Busy);
        }
        Ok(())
    }

    // Trusted host notification, not a Client request. There is no
    // answer to validate or record. Decide failure now, report it only
    // after the end receipt. Never accept Provider error details here.
    pub(in crate::core) fn model_failed(
        &mut self,
        run: RunId,
        call: Option<ModelCallId>,
        time: u64,
    ) -> Result<(), Reject> {
        self.current_model(run, call)?.take();
        self.end(Disposition::Failed, time);
        Ok(())
    }

    // A trusted host supplies an MPP-decoded (frame/depth bounded)
    // final model result and its provenance.
    // Submission for validation is NOT the completion decision.
    pub(in crate::core) fn answer(
        &mut self,
        run: RunId,
        text: String,
        metadata: Option<ProviderMetadata>,
        attribution: Attribution,
        time: u64,
    ) -> Result<(), Reject> {
        self.current_model(run, None)?;
        let data = EntryData::Assistant {
            text: Some(text),
            tool_calls: Vec::new(),
            metadata: metadata.map(|m| ProviderData {
                format: m.format,
                value: m.value,
            }),
            attribution: Some(attribution),
        };
        self.record(Step::Check(time), EntryId::new(), data, time);
        Ok(())
    }

    fn launch<F, Fut>(&mut self, step: Step, job: F)
    where
        F: FnOnce(Box<Writer>) -> Fut + Send + 'static,
        Fut: Future<Output = (Box<Writer>, Result<Outcome, Failure>)>,
    {
        if matches!(step, Step::Release) {
            assert!(
                self.activation.0.is_cancelled(),
                "release before retirement"
            );
        }
        let writer = match std::mem::replace(&mut self.lane, Lane::Stopped(None)) {
            Lane::Ready(writer) => writer,
            Lane::Stopped(Some(writer)) if matches!(step, Step::Resolve) => writer,
            _ => unreachable!("mailbox serializes writes"),
        };
        let handoff = self.handoff.clone();
        let task = worker(move || async move {
            let (mut writer, result) = job(writer).await;
            // A cold Windows pipe read can require a blocking task.
            // Arm it before the completion sits in the slot.
            if step.monitor_handoff(&result) {
                probe(&mut writer, &handoff);
            }
            (writer, result)
        });
        self.lane = Lane::Pending(step, task);
    }

    fn entry(
        writer: &mut Writer,
        id: EntryId,
        data: EntryData,
        time: u64,
    ) -> Result<Proposal, Failure> {
        let base = &writer.view.grant.summary;
        let sequence = base
            .revision
            .0
            .checked_add(1)
            .ok_or(Failure::Refused(Refusal::Capacity))?;
        let entry = HistoryRecord::Entry(HistoryEntry {
            id,
            parent_id: base.head,
            sequence,
            timestamp_ms: time,
            data,
        });
        let raw = serde_json::to_string(&entry).map_err(|_| Failure::Inconsistent)?;
        writer.proposal(Some(id), vec![raw])
    }

    fn record(&mut self, step: Step, id: EntryId, data: EntryData, time: u64) {
        let preview = matches!(step, Step::Check(_));
        let start = matches!(step, Step::Start);
        self.launch(step, move |mut writer| async move {
            let result = async {
                let command = Self::entry(&mut writer, id, data, time)?;
                if preview {
                    return Ok(Outcome::Checked(command));
                }
                writer.publish(command).await?;
                if start {
                    writer
                        .view
                        .recording
                        .check_model()
                        .map_err(|_| Failure::Inconsistent)?;
                }
                Ok(Outcome::Recorded)
            }
            .await;
            (writer, result)
        });
    }

    fn end(&mut self, disposition: Disposition, time: u64) {
        let turn = self.turn.as_ref().expect("terminal run");
        turn.work.cancel();
        let data = EntryData::End {
            run_id: turn.start,
            disposition,
        };
        self.record(Step::End(disposition, time), EntryId::new(), data, time);
    }

    fn stop(&mut self, error: Failure) -> Failure {
        self.activation.0.cancel();
        self.turn = None;
        if self.reserved().is_some() {
            self.queue.hold_unreserved();
        } else {
            self.queue.hold_all();
        }
        if let Lane::Ready(writer) = std::mem::replace(&mut self.lane, Lane::Stopped(None)) {
            self.lane = Lane::Stopped(Some(writer));
        }
        error
    }

    // Poll alongside mailbox requests. Install the transition and its
    // report without yielding after consuming the join. Never let a
    // subsequent completion overtake an uncollected report.
    pub(in crate::core) async fn next(&mut self) -> Report<'_> {
        if self.report.is_none() {
            let result = match &mut self.lane {
                Lane::Pending(step, job) => {
                    let step = *step;
                    match job.await {
                        Ok((mut writer, result)) => {
                            if step.monitor_handoff(&result) {
                                probe(&mut writer, Waker::noop());
                            }
                            self.lane = Lane::Ready(writer);
                            self.advance(step, result)
                        }
                        Err(_) => Err(self.stop(Failure::WorkerLost)),
                    }
                }
                Lane::Ready(writer) => {
                    let error = writer.wait_for_loss().await;
                    Err(self.stop(error))
                }
                Lane::Stopped(_) => return Report(self),
            };
            self.report = Some(result);
        }
        Report(self)
    }

    // A confirmed start or steer is delivered even if cancellation or
    // observed Store loss at handoff prevents any subsequent work.
    fn accept_input(&mut self, entry_id: EntryId) -> Option<&mut Turn> {
        // Order the acceptance here, before returning work or retiring the
        // activation. Only the counter's modification order is shared;
        // the mailbox owns the observations. Never wrap on exhaustion.
        let position = self
            .input_order
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_add(1))
            .ok();
        self.accepted.push(AcceptedInput {
            entry_id,
            source: self.input_order.clone(),
            position,
        });
        if matches!(&self.lane, Lane::Ready(writer) if writer.is_fenced()) {
            self.stop(Failure::Fenced);
            None
        } else if let Some(time) = self.turn.as_ref().expect("active turn").cancelled {
            self.end(Disposition::Cancelled, time);
            None
        } else {
            self.turn.as_mut()
        }
    }

    fn advance(
        &mut self,
        step: Step,
        result: Result<Outcome, Failure>,
    ) -> Result<Progress, Failure> {
        if matches!(step, Step::Resolve) {
            return self.settle(result);
        }
        if matches!(step, Step::Release) {
            self.stop(Failure::Fenced);
            return match result? {
                Outcome::Released => Ok(Progress::Released),
                _ => Err(Failure::Inconsistent),
            };
        }
        if matches!(step, Step::Start | Step::Select)
            && let Err(error @ Failure::Refused(_)) = result
        {
            // No write was sent. Release any start reservation even if
            // the lost claim also requires retiring this activation.
            self.turn = None;
            self.queue.hold_all();
            if matches!(&self.lane, Lane::Ready(w) if w.is_fenced()) {
                return Err(self.stop(error));
            }
            return Err(error);
        }
        if matches!(step, Step::Select) {
            // A confirmed change retires the activation: never redirect a
            // delayed submission to the new branch, even after an ABA move.
            return match result {
                Ok(Outcome::Recorded) => {
                    self.stop(Failure::Fenced);
                    Ok(Progress::Selected)
                }
                Err(error) => Err(self.stop(error)),
                _ => Err(self.stop(Failure::Inconsistent)),
            };
        }
        // StoreClient can rule out dispatch even though the channel is
        // lost. This settles either kind of reserved input as held.
        if matches!(&result, Err(Failure::Store(_)))
            && matches!(&self.lane, Lane::Ready(w) if w.pending.is_none())
        {
            self.queue.hold_all();
        }
        if let Step::Tools(time) = step {
            return self.advance_tool(time, result);
        }
        let turn = self.turn.as_ref().expect("pending run");
        let run = turn.run;
        match (step, result) {
            (Step::Start, Ok(Outcome::Recorded)) => {
                let entry_id = turn.start;
                let delivered = self.reserved().map(|_| self.queue.deliver());
                let work = self
                    .accept_input(entry_id)
                    .map(|turn| turn.work.child_token());
                if let Some((input, config_revision, config)) = delivered {
                    Ok(Progress::Delivered {
                        entry_id,
                        message_id: input.message_id,
                        run,
                        config_revision,
                        config: Box::new(config),
                        work,
                    })
                } else {
                    Ok(Progress::Accepted {
                        entry_id,
                        run,
                        work,
                    })
                }
            }
            (Step::Check(_), Ok(Outcome::Checked(_)) | Err(Failure::Refused(_)))
                if turn.cancelled.is_some() =>
            {
                self.end(Disposition::Cancelled, turn.cancelled.expect("cancelled"));
                Ok(Progress::Closing)
            }
            (Step::Check(time), Ok(Outcome::Checked(command))) => {
                // The mailbox accepts the checked answer here. No later
                // cancellation can win, even before its first write.
                turn.work.cancel();
                self.launch(Step::Answer(time), move |mut writer| async move {
                    let result = writer.publish(command).await.map(|()| Outcome::Recorded);
                    (writer, result)
                });
                Ok(Progress::Frozen)
            }
            (Step::Check(time), Err(Failure::Refused(_))) => {
                self.end(Disposition::Failed, time);
                Ok(Progress::InvalidAnswer)
            }
            (Step::Answer(time), Ok(Outcome::Recorded)) => {
                self.end(Disposition::Completed, time);
                Ok(Progress::Closing)
            }
            (Step::End(disposition, time), Ok(Outcome::Recorded)) => {
                self.turn = None;
                let Lane::Ready(writer) = &self.lane else {
                    unreachable!()
                };
                let entries = &writer.view.recording.history.entries;
                let previous = entries.iter().rev().nth(1).map(|entry| &entry.data);
                let answer = if disposition == Disposition::Completed {
                    match previous {
                        Some(EntryData::Assistant {
                            text: Some(text), ..
                        }) => Some(text.clone()),
                        _ => return Err(self.stop(Failure::Inconsistent)),
                    }
                } else {
                    None
                };
                // An unanswered dispatch can only be followed by the failed
                // or cancelled end here. Never admit a new turn past it.
                let unanswered = matches!(previous, Some(EntryData::Dispatch { .. }));
                if unanswered || writer.is_fenced() {
                    self.stop(Failure::Fenced);
                } else if disposition != Disposition::Completed {
                    self.queue.hold_all();
                } else if let Some((next, text)) = self.queue.next_start() {
                    // No competing start or discard between selection and reservation.
                    self.begin(None, next, text, time);
                }
                Ok(Progress::Ended {
                    run,
                    disposition,
                    answer,
                })
            }
            (_, Err(error)) => Err(self.stop(error)),
            _ => Err(self.stop(Failure::Inconsistent)),
        }
    }

    // Retire this incarnation. Reconcile a lost claim explicitly; a
    // retired writer cannot be reused, even after an uncertain release.
    pub(in crate::core) fn take_writer(&mut self) -> Result<Box<Writer>, Reject> {
        // Explicit reconciliation has no live turn. All held input may
        // be discarded before its join is consumed; the worker still owns
        // the only writer until the mailbox handles that completion.
        if self.report.is_some()
            || self.turn.is_some()
            || self.pending().next().is_some()
            || matches!(self.lane, Lane::Pending(..))
        {
            return Err(Reject::Busy);
        }
        match std::mem::replace(&mut self.lane, Lane::Stopped(None)) {
            Lane::Ready(mut w) | Lane::Stopped(Some(mut w)) => {
                self.activation.0.cancel();
                // Loss may have become observable since settlement,
                // e.g. while waiting for held input to be discarded.
                probe(&mut w, Waker::noop());
                Ok(w)
            }
            _ => Err(Reject::Fenced),
        }
    }
}
