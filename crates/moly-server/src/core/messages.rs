//! Session mailbox only: no timers, delivery tasks, or Client-owned scheduling.
use super::*;

#[cfg(test)]
pub(super) mod saved;

const MAX_PENDING: usize = 16;
const MAX_PENDING_BYTES: usize = 128 * 1024;

pub(super) fn validate(message: &str) -> Result<(), ProtocolError> {
    if message.is_empty() || message.len() > 64 * 1024 {
        return Err(error(
            "invalid_params",
            "message must contain 1..65536 bytes",
        ));
    }
    Ok(())
}

pub(super) fn not_configured() -> ProtocolError {
    error("not_configured", "apply resolved configuration first")
}

// Pin the send-time configuration for a possible new run. An in-run steer
// instead uses that run's existing snapshot. Held inputs retain no authority.
struct Waiting {
    input: PendingMessage,
    config_revision: u64,
    config: ResolvedConfig,
}

impl Waiting {
    fn new(
        request: MessageSend,
        snapshot: ConfigSnapshot,
        active: Option<RunId>,
    ) -> Result<Self, ProtocolError> {
        validate(&request.message)?;
        if let Some(target) = request.expected_run_id {
            if request.mode != MessageMode::Steer {
                return Err(error("invalid_params", "only steering can target a run"));
            }
            if active != Some(target) {
                return Err(error("stale_run", "target run is not active"));
            }
        }
        let message_id = MessageId::new();
        Ok(Self {
            input: PendingMessage {
                message_id,
                mode: request.mode,
                expected_run_id: request.expected_run_id,
                message: request.message,
                held: false,
            },
            config_revision: snapshot.revision,
            config: snapshot.config.ok_or_else(not_configured)?,
        })
    }
}

#[derive(Default)]
pub(super) struct Queue {
    // A single bounded priority list: two FIFO segments, steering first.
    waiting: VecDeque<Waiting>,
    held: Vec<PendingMessage>,
    recent: VecDeque<MessageReceipt>,
    revision: u64,
}

impl Queue {
    fn pending(&self) -> impl Iterator<Item = &PendingMessage> {
        self.waiting.iter().map(|w| &w.input).chain(&self.held)
    }

    fn enqueue(&mut self, item: Waiting) -> Result<(), ProtocolError> {
        if self.waiting.len() + self.held.len() >= MAX_PENDING
            || self.pending().map(|p| p.message.len()).sum::<usize>() + item.input.message.len()
                > MAX_PENDING_BYTES
        {
            return Err(error("queue_full", "pending message limit exceeded"));
        }
        let index = match item.input.mode {
            MessageMode::Steer => self
                .waiting
                .partition_point(|w| w.input.mode == MessageMode::Steer),
            MessageMode::FollowUp => self.waiting.len(),
        };
        self.waiting.insert(index, item);
        Ok(())
    }

    fn discard(&mut self, id: MessageId) -> Result<(), ProtocolError> {
        if let Some(i) = self.waiting.iter().position(|w| w.input.message_id == id) {
            self.waiting.remove(i);
        } else if let Some(i) = self.held.iter().position(|p| p.message_id == id) {
            self.held.remove(i);
        } else {
            return Err(error("not_pending", "message is not pending"));
        }
        Ok(())
    }
}

impl Session {
    fn receipt(&mut self, message_id: MessageId, state: MessageState) -> MessageReceipt {
        let queue = &mut self.queue;
        queue.revision = queue
            .revision
            .checked_add(1)
            .expect("message revision space exhausted");
        let receipt = MessageReceipt {
            session_id: self.id,
            revision: queue.revision,
            message_id,
            state,
        };
        queue.recent.push_back(receipt);
        if queue.recent.len() > RETAINED_MESSAGE_RECEIPTS {
            queue.recent.pop_front();
        }
        self.subscribers
            .retain(|_, connection| connection.emit(Output::Message(receipt)).is_ok());
        receipt
    }

    pub(super) fn message_command(
        &mut self,
        method: &str,
        params: Value,
        snapshot: ConfigSnapshot,
    ) -> Result<Value, ProtocolError> {
        if !params.is_object() {
            return Err(error("invalid_params", "expected message command object"));
        }
        match method {
            "message.list_pending" => value(PendingMessages {
                revision: self.queue.revision,
                active_run_id: self.active.as_ref().map(|a| a.id),
                pending: self.queue.pending().cloned().collect(),
                recent: self.queue.recent.iter().copied().collect(),
            }),
            "message.cancel" => {
                let request: MessageCancel = decode(params)?;
                self.queue.discard(request.message_id)?;
                self.receipt(request.message_id, MessageState::Canceled);
                Ok(Value::Null)
            }
            "message.send" => {
                if !params["mode"].is_string() {
                    return Err(error("invalid_params", "expected message mode"));
                }
                let request: MessageSend = decode(params)?;
                let item = Waiting::new(request, snapshot, self.active.as_ref().map(|a| a.id))?;
                let message_id = item.input.message_id;
                if self.active.is_none() {
                    return value(self.deliver_run(item));
                }
                self.queue.enqueue(item)?;
                value(self.receipt(message_id, MessageState::Queued))
            }
            _ => Err(error("unknown_method", "unknown message operation")),
        }
    }

    fn deliver_run(&mut self, item: Waiting) -> MessageReceipt {
        debug_assert!(item.input.expected_run_id.is_none());
        let run_id = self.begin_run(item.input.message, item.config_revision, item.config);
        let receipt = self.receipt(item.input.message_id, MessageState::Delivered { run_id });
        self.start_model();
        receipt
    }

    /// At most one steering input after the complete batch. Never fail the
    /// underlying continuation or skip the FIFO head to fit a smaller message.
    pub(super) fn steer(&mut self) {
        let Some(item) = self.queue.waiting.front() else {
            return;
        };
        let active = self
            .active
            .as_mut()
            .expect("continuation requires active run");
        if item.input.mode != MessageMode::Steer || active.steps >= MAX_MODEL_STEPS {
            return;
        }
        debug_assert!(
            item.input
                .expected_run_id
                .is_none_or(|target| target == active.id)
        );
        let mut request = active.model_request(self.id);
        let user = ModelMessage::User {
            text: item.input.message.clone(),
        };
        request.messages.push(user.clone());
        if active.check_continuation(request, &self.provider).is_err() {
            return;
        }
        let run_id = active.id;
        // As with run.start, retain accepted user text even if the run later
        // fails and its provisional assistant/tool context is discarded.
        self.messages.push(user.clone());
        active.messages.push(user);
        let input = self
            .queue
            .waiting
            .pop_front()
            .expect("checked steering head")
            .input;
        self.commit(EventKind::MessageAccepted {
            message: input.message,
        });
        self.receipt(input.message_id, MessageState::Delivered { run_id });
    }

    fn hold(&mut self, mut input: PendingMessage) {
        let state = match input.expected_run_id {
            Some(run_id) => MessageState::TargetEnded { run_id },
            None => MessageState::Held,
        };
        input.held = true;
        self.receipt(input.message_id, state);
        self.queue.held.push(input);
    }

    pub(super) fn hold_pending(&mut self) {
        while let Some(item) = self.queue.waiting.pop_front() {
            self.hold(item.input);
        }
    }

    pub(super) fn advance_queue(&mut self) {
        // Expire *all* targets before starting another run, including those
        // behind an untargeted head. No request can interleave here.
        for item in std::mem::take(&mut self.queue.waiting) {
            if item.input.expected_run_id.is_some() {
                self.hold(item.input);
            } else {
                self.queue.waiting.push_back(item);
            }
        }
        if let Some(next) = self.queue.waiting.pop_front() {
            self.deliver_run(next);
        }
    }
}
