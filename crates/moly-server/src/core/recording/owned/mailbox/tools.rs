//! Synthetic tool turns. A dispatch receipt permits observing an assignment,
//! never a call to an Executor. No Client can submit a Returned value.
use super::*;
use crate::core::{Active, Assignment, ModelProvider, Registry, registry::Route};
use moly_protocol::{
    MessageMode, ProtocolError, SessionId, ToolLease, ToolResult, ToolRunId,
    history::ToolCall,
    model::{ModelMessage, ModelStep},
};

#[derive(Clone, Copy, PartialEq, Eq)]
struct Attempt {
    assistant: EntryId,
    index: u32,
    dispatch: EntryId,
}

enum Awaiting {
    Model(ModelCallId),
    Reply(Attempt),
}

pub(super) struct Run {
    session: SessionId,
    active: Active,
    registry: Registry,
    awaiting: Awaiting,
}

// The route and attempt come from the Server, not the echoed lease.
// The synthetic host returns this slot once, including on RPC failure.
pub(in crate::core) struct Dispatch {
    run: RunId,
    attempt: Attempt,
    pub(super) route: Route,
    pub(super) time: u64,
    pub(in crate::core) lease: ToolLease,
}

pub(in crate::core) struct Returned {
    run: RunId,
    attempt: Attempt,
    lease: ToolLease,
    result: Option<ToolResult>,
}

impl Dispatch {
    // This is the route's return point, NOT receipt by the session mailbox.
    // Disconnect can win here, but cannot retroactively revoke this reply.
    pub(in crate::core) fn returned(self, result: Result<ToolResult, ProtocolError>) -> Returned {
        Returned {
            run: self.run,
            attempt: self.attempt,
            lease: self.lease,
            result: if self.route.is_closed() {
                None
            } else {
                result.ok()
            },
        }
    }
}

// The worker returns both the private working context and its transition.
// Neither is visible to another run. Only a receipt can advance the batch.
pub(super) struct Finished {
    run: Box<Run>,
    change: Change,
}

enum Change {
    Proposed(EntryId),
    Admitted(EntryId),
    Intent(Attempt),
    Checked(Attempt, Proposal),
    Result(Attempt),
    Continue(ModelCallId),
    Preview {
        message_id: MessageId,
        call: ModelCallId,
        checked: Result<(EntryId, Proposal), Defer>,
    },
    Steered(EntryId, ModelCallId),
}

fn invalid(_: ProtocolError) -> Failure {
    Failure::Refused(Refusal::Invalid)
}

impl Run {
    fn route(&self) -> Option<&Route> {
        let call = self.active.pending_tools.front()?;
        let executor = self.active.authorities.get(&call.name)?.executor_id;
        self.registry
            .route(&call.name, executor)
            .filter(|r| !r.is_closed())
    }

    fn assign(&mut self, attempt: Attempt, time: u64) -> Option<Dispatch> {
        let route = self.route()?.clone();
        let call = self.active.pending_tools.pop_front()?;
        let authority = self.active.authorities[&call.name];
        let lease = ToolLease {
            tool_run_id: ToolRunId::new(),
            executor_id: authority.executor_id,
            generation: 1,
        };
        self.active.expected = Some(Assignment {
            lease: lease.clone(),
            call_id: call.id,
            output: authority.output,
        });
        self.awaiting = Awaiting::Reply(attempt);
        Some(Dispatch {
            run: self.active.id,
            attempt,
            route,
            time,
            lease,
        })
    }

    fn recorded(&mut self, writer: &Writer, attempt: Attempt) -> Result<Change, Failure> {
        let recording = &writer.view.recording;
        let Some(EntryData::ToolResult {
            dispatch_id,
            output,
        }) = recording.history.entries.last().map(|e| &e.data)
        else {
            return Err(Failure::Inconsistent);
        };
        if *dispatch_id != attempt.dispatch {
            return Err(Failure::Inconsistent);
        }
        let assigned = self.active.expected.take().ok_or(Failure::Inconsistent)?;
        self.active.messages.push(ModelMessage::ToolResult {
            call_id: assigned.call_id,
            output: output.clone(),
        });
        if !self.active.pending_tools.is_empty() {
            return Ok(Change::Result(attempt));
        }
        // Admission already budgeted this continuation. Check the actual
        // request too, off the mailbox, before exposing a fresh step ID.
        recording.check_model().map_err(|_| Failure::Inconsistent)?;
        let request = self.active.model_request(self.session);
        let call = request.context.model_call_id;
        self.active
            .check_continuation(request, &ModelProvider)
            .map_err(invalid)?;
        self.active.steps += 1;
        self.awaiting = Awaiting::Model(call);
        Ok(Change::Continue(call))
    }
}

impl Mailbox {
    // The host supplies a trusted configuration and registry before the
    // first synthetic step. Limit this proof to a fresh direct conversation:
    // neither the stored tree nor a queued input supplies live authority.
    pub(in crate::core) fn enable_tools(
        &mut self,
        run: RunId,
        mut registry: Registry,
        config: ResolvedConfig,
    ) -> Result<ModelCallId, Reject> {
        self.check_work()?;
        if self.pending().any(|p| p.mode == MessageMode::Steer) {
            return Err(Reject::Busy);
        }
        let (Lane::Ready(writer), Some(turn)) = (&mut self.lane, &mut self.turn) else {
            return Err(Reject::Stale);
        };
        if turn.run != run || turn.owner.is_none() || turn.tools.is_some() {
            return Err(Reject::Stale);
        }
        let [
            HistoryEntry {
                id,
                data: EntryData::Start { text },
                ..
            },
        ] = writer.view.recording.history.entries.as_slice()
        else {
            return Err(Reject::Invalid);
        };
        if *id != turn.start {
            return Err(Reject::Stale);
        }
        let (tools, authorities) = registry.snapshot();
        let active = Active {
            id: run,
            config,
            messages: vec![ModelMessage::User { text: text.clone() }],
            tools,
            authorities,
            pending_tools: Default::default(),
            expected: None,
            steps: 1,
            cancel: turn.work.child_token(),
        };
        let session = writer.view.grant.summary.session_id;
        let request = active.model_request(session);
        let call = request.context.model_call_id;
        active
            .check_continuation(request, &ModelProvider)
            .map_err(|_| Reject::Invalid)?;
        // The input handoff can precede this first model handoff. Check
        // again after offline request sizing, just as for later steps.
        probe(writer, Waker::noop());
        if writer.is_fenced() {
            self.stop(Failure::Fenced);
            return Err(Reject::Fenced);
        }
        turn.tools = Some(Box::new(Run {
            session,
            active,
            registry,
            awaiting: Awaiting::Model(call),
        }));
        Ok(call)
    }

    fn tool_job(
        &mut self,
        time: u64,
        mut run: Box<Run>,
        task: impl AsyncFnOnce(&mut Run, &mut Writer) -> Result<Change, Failure> + Send + 'static,
    ) {
        self.launch(Step::Tools(time), move |mut writer| async move {
            let result = task(&mut run, &mut writer)
                .await
                .map(|change| Outcome::Tool(Box::new(Finished { run, change })));
            (writer, result)
        });
    }

    fn current_tools(&mut self, run: RunId) -> Result<&mut Option<Box<Run>>, Reject> {
        self.check_work()?;
        let (Lane::Ready(_), Some(turn)) = (&self.lane, &mut self.turn) else {
            return Err(Reject::Stale);
        };
        if turn.run != run {
            return Err(Reject::Stale);
        }
        Ok(&mut turn.tools)
    }

    // Plain turns have one model step addressed by run alone. Once tools
    // are enabled, only the exact outstanding model call can finish it.
    pub(super) fn current_model(
        &mut self,
        run: RunId,
        call: Option<ModelCallId>,
    ) -> Result<&mut Option<Box<Run>>, Reject> {
        let slot = self.current_tools(run)?;
        match (slot.as_ref().map(|r| &r.awaiting), call) {
            (None, None) => Ok(slot),
            (Some(Awaiting::Model(id)), Some(call)) if *id == call => Ok(slot),
            _ => Err(Reject::Stale),
        }
    }

    // Inspect the working context for one current synthetic inference.
    // This is not a projection, a publication or a Client-visible snapshot.
    pub(in crate::core) fn working_messages(&self, call: ModelCallId) -> Option<&[ModelMessage]> {
        self.check_work().ok()?;
        let run = self.turn.as_ref()?.tools.as_ref()?;
        (matches!(self.lane, Lane::Ready(_))
            && matches!(run.awaiting, Awaiting::Model(id) if id == call))
        .then_some(run.active.messages.as_slice())
    }

    // As with answer(), input is a trusted host's MPP-decoded response.
    pub(in crate::core) fn model_done(
        &mut self,
        run: RunId,
        call: ModelCallId,
        step: ModelStep,
        attribution: Attribution,
        time: u64,
    ) -> Result<(), Reject> {
        let state = self
            .current_model(run, Some(call))?
            .take()
            .expect("matched step");
        match step {
            ModelStep::Completed { text, metadata } => {
                self.answer(run, text, metadata, attribution, time)
            }
            ModelStep::AwaitHostTools {
                text,
                calls,
                metadata,
            } => {
                self.tool_job(time, state, async move |run, writer| {
                    if !(1..=32).contains(&calls.len()) {
                        return Err(Failure::Refused(Refusal::Invalid));
                    }
                    let assistant = EntryId::new();
                    let data = EntryData::Assistant {
                        text: text.clone(),
                        tool_calls: calls
                            .iter()
                            .map(|c| ToolCall {
                                id: c.id.clone(),
                                name: c.name.clone(),
                                arguments: c.arguments.clone(),
                            })
                            .collect(),
                        metadata: metadata.clone().map(|m| ProviderData {
                            format: m.format,
                            value: m.value,
                        }),
                        attribution: Some(attribution),
                    };
                    let proposal = Self::entry(writer, assistant, data, time)?;
                    writer.publish(proposal).await?;
                    run.active.pending_tools = calls.clone().into();
                    run.active.messages.push(ModelMessage::Assistant {
                        text,
                        tool_calls: calls,
                        metadata,
                    });
                    Ok(Change::Proposed(assistant))
                });
                Ok(())
            }
        }
    }

    pub(in crate::core) fn tool_done(
        &mut self,
        returned: Returned,
        time: u64,
    ) -> Result<(), Reject> {
        let slot = self.current_tools(returned.run)?;
        let attempt = returned.attempt;
        if !matches!(slot.as_ref().map(|r| &r.awaiting), Some(Awaiting::Reply(a)) if *a == attempt)
        {
            return Err(Reject::Stale);
        }
        // Intake wins against later cancellation for evidence only. Keep
        // the assignment until the exact result's receipt, never re-route.
        let run = slot.take().expect("matched attempt");
        self.tool_job(time, run, async move |run, writer| {
            let expected = run.active.expected.as_ref().ok_or(Failure::Inconsistent)?;
            let result = returned.result.ok_or(Failure::Refused(Refusal::Invalid))?;
            if returned.lease != expected.lease || result.lease != expected.lease {
                return Err(Failure::Refused(Refusal::Invalid));
            }
            expected.output.check(&result.output).map_err(invalid)?;
            let data = EntryData::ToolResult {
                dispatch_id: attempt.dispatch,
                output: result.output,
            };
            let command = Self::entry(writer, EntryId::new(), data, time)?;
            Ok(Change::Checked(attempt, command))
        });
        Ok(())
    }

    fn intent(&mut self, run: Box<Run>, assistant: EntryId, index: u32, time: u64) {
        self.tool_job(time, run, async move |run, writer| {
            if run.route().is_none() {
                return Err(Failure::Refused(Refusal::Invalid));
            }
            let dispatch = EntryId::new();
            let data = EntryData::Dispatch {
                assistant_id: assistant,
                call_index: index,
            };
            let proposal = Self::entry(writer, dispatch, data, time)?;
            writer.publish(proposal).await?;
            Ok(Change::Intent(Attempt {
                assistant,
                index,
                dispatch,
            }))
        });
    }

    // The mandatory, unsteered continuation already fits and owns this
    // model step. A preview consumes only the batch's selection opportunity.
    fn preview_steer(&mut self, time: u64, run: Box<Run>, call: ModelCallId) -> Progress {
        let Some(input) = self.queue.steer(run.active.id) else {
            self.turn.as_mut().expect("active turn").tools = Some(run);
            return Progress::Continue(call);
        };
        let message_id = input.message_id;
        let text = input.message.clone();
        self.tool_job(time, run, async move |run, writer| {
            let mut request = run.active.model_request(run.session);
            request.context.model_call_id = call;
            request
                .messages
                .push(ModelMessage::User { text: text.clone() });
            let checked = match run.active.check_continuation(request, &ModelProvider) {
                Ok(()) => {
                    let data = EntryData::Steer { text };
                    let entry_id = EntryId::new();
                    match Self::entry(writer, entry_id, data, time) {
                        Ok(command) => Ok((entry_id, command)),
                        Err(Failure::Refused(Refusal::Capacity)) => Err(Defer::RecordingCapacity),
                        Err(error) => return Err(error),
                    }
                }
                Err(error) if error.code == "provider_request_too_large" => {
                    Err(Defer::Continuation)
                }
                Err(error) => return Err(invalid(error)),
            };
            Ok(Change::Preview {
                message_id,
                call,
                checked,
            })
        });
        Progress::CheckingSteer(message_id)
    }

    fn finish_preview(
        &mut self,
        time: u64,
        run: Box<Run>,
        call: ModelCallId,
        message_id: MessageId,
        checked: Result<(EntryId, Proposal), Defer>,
    ) -> Progress {
        let id = run.active.id;
        let progress = match checked {
            Ok((entry_id, command)) if self.queue.reserve_steer(id, message_id) => {
                self.tool_job(time, run, async move |_, writer| {
                    writer.publish(command).await?;
                    Ok(Change::Steered(entry_id, call))
                });
                return Progress::SavingSteer(message_id);
            }
            Err(reason)
                if self
                    .queue
                    .steer(id)
                    .is_some_and(|p| p.message_id == message_id) =>
            {
                Progress::Deferred {
                    message_id,
                    call: Some(call),
                    reason,
                }
            }
            // Discard won during preview. Never substitute the new head.
            _ => Progress::Continue(call),
        };
        self.turn.as_mut().expect("active turn").tools = Some(run);
        progress
    }

    pub(super) fn advance_tool(
        &mut self,
        time: u64,
        result: Result<Outcome, Failure>,
    ) -> Result<Progress, Failure> {
        let cancelled = self.turn.as_ref().expect("active turn").cancelled;
        let Finished { mut run, change } = match result {
            Ok(Outcome::Tool(finished)) => *finished,
            Err(Failure::Refused(reason)) => {
                if let Some(at) = cancelled {
                    self.end(Disposition::Cancelled, at);
                } else {
                    self.end(Disposition::Failed, time);
                }
                return Ok(match reason {
                    Refusal::Invalid => Progress::Closing,
                    Refusal::Capacity | Refusal::RecoveryCapacity => {
                        Progress::RecordingLimited(reason)
                    }
                });
            }
            Err(error) => return Err(self.stop(error)),
            _ => return Err(self.stop(Failure::Inconsistent)),
        };
        match change {
            Change::Steered(entry_id, call) => {
                // Never install the send-time configuration in this run.
                let (input, _, _) = self.queue.deliver();
                let id = run.active.id;
                let call = self.accept_input(entry_id).map(|turn| {
                    run.active.messages.push(ModelMessage::User {
                        text: input.message,
                    });
                    turn.tools = Some(run);
                    call
                });
                Ok(Progress::Steered {
                    entry_id,
                    message_id: input.message_id,
                    run: id,
                    call,
                })
            }
            _ if matches!(&self.lane, Lane::Ready(w) if w.is_fenced()) => {
                Err(self.stop(Failure::Fenced))
            }
            // A cancellation during validation cannot discard a good reply.
            Change::Checked(attempt, command) => {
                self.tool_job(time, run, async move |run, writer| {
                    writer.publish(command).await?;
                    run.recorded(writer, attempt)
                });
                Ok(Progress::SavingResult)
            }
            _ if cancelled.is_some() => {
                self.end(Disposition::Cancelled, cancelled.expect("cancelled"));
                Ok(Progress::Closing)
            }
            Change::Proposed(assistant_id) => {
                self.tool_job(time, run, async move |run, writer| {
                    let max_output_bytes = run
                        .active
                        .saved_batch(run.session, &run.registry, &ModelProvider)
                        .map_err(invalid)?;
                    let data = EntryData::Admit {
                        assistant_id,
                        max_output_bytes,
                    };
                    let proposal = Self::entry(writer, EntryId::new(), data, time)?;
                    writer.publish(proposal).await?;
                    Ok(Change::Admitted(assistant_id))
                });
                Ok(Progress::Proposed)
            }
            Change::Admitted(assistant) => {
                self.intent(run, assistant, 0, time);
                Ok(Progress::Admitted)
            }
            Change::Intent(attempt) => {
                let Some(dispatch) = run.assign(attempt, time) else {
                    self.end(Disposition::Failed, time);
                    return Ok(Progress::Closing);
                };
                self.turn.as_mut().expect("active turn").tools = Some(run);
                Ok(Progress::Dispatched(dispatch))
            }
            Change::Result(previous) => {
                self.intent(run, previous.assistant, previous.index + 1, time);
                Ok(Progress::ToolRecorded)
            }
            Change::Continue(call) => Ok(self.preview_steer(time, run, call)),
            Change::Preview {
                message_id,
                call,
                checked,
            } => Ok(self.finish_preview(time, run, call, message_id, checked)),
        }
    }
}
