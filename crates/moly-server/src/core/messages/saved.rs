//! Private delivery decisions for the saved mailbox. Reuse the v3
//! waiting list and its limits, not its immediate acceptance or events.
use super::*;

#[derive(Default)]
pub(in crate::core) struct Deliveries {
    queue: Queue,
    // Keep the original item in the queue until the receipt: the volatile
    // text must remain inspectable and charged even if the worker is lost.
    reserved: Option<(MessageId, RunId)>,
}

impl Deliveries {
    pub(in crate::core) fn enqueue(
        &mut self,
        active: RunId,
        request: MessageSend,
        snapshot: ConfigSnapshot,
    ) -> Result<MessageId, ProtocolError> {
        let item = Waiting::new(request, snapshot, Some(active))?;
        let id = item.input.message_id;
        self.queue.enqueue(item)?;
        Ok(id)
    }

    pub(in crate::core) fn pending(&self) -> impl Iterator<Item = &PendingMessage> {
        self.queue.pending()
    }

    pub(in crate::core) fn reserved(&self) -> Option<(MessageId, RunId)> {
        self.reserved
    }

    pub(in crate::core) fn discard(&mut self, id: MessageId) -> Result<(), ProtocolError> {
        if self.reserved.is_some_and(|(reserved, _)| id == reserved) {
            return Err(error("delivery_unresolved", "delivery not yet resolved"));
        }
        self.queue.discard(id)
    }

    // Only the waiting head is eligible. Held input, follow-ups, and
    // steers targeted at another run cannot enter this continuation.
    pub(in crate::core) fn steer(&self, run: RunId) -> Option<&PendingMessage> {
        let input = &self.queue.waiting.front()?.input;
        (input.mode == MessageMode::Steer && input.expected_run_id.is_none_or(|id| id == run))
            .then_some(input)
    }

    pub(in crate::core) fn reserve_steer(&mut self, run: RunId, id: MessageId) -> bool {
        debug_assert!(self.reserved.is_none());
        if self.steer(run).is_none_or(|input| input.message_id != id) {
            return false;
        }
        self.reserved = Some((id, run));
        true
    }

    // Only a confirmed completion can select a new start. Expire all
    // targeted items, even those behind an eligible head. Held entries
    // keep the target for inspection but not the send-time configuration.
    pub(in crate::core) fn next_start(&mut self) -> Option<(RunId, String)> {
        debug_assert!(self.reserved.is_none());
        self.hold(|input| input.expected_run_id.is_some());
        let input = &self.queue.waiting.front()?.input;
        let run = RunId::new();
        self.reserved = Some((input.message_id, run));
        Some((run, input.message.clone()))
    }

    pub(in crate::core) fn hold_all(&mut self) {
        self.reserved = None;
        self.hold(|_| true);
    }

    // On retirement only the reserved write may still have taken effect.
    // Keep the pending order across repeated stops, including when a later
    // acquisition rules out publication and the reserved head becomes held.
    pub(in crate::core) fn hold_unreserved(&mut self) {
        let reserved = self.reserved.map(|(id, _)| id);
        let held = std::mem::take(&mut self.queue.held);
        self.hold(|input| Some(input.message_id) != reserved);
        self.queue.held.extend(held);
    }

    pub(in crate::core) fn hold_after_nonpublication(&mut self) {
        self.reserved = None;
        self.hold_unreserved();
    }

    fn hold(&mut self, should_hold: impl Fn(&PendingMessage) -> bool) {
        for mut item in std::mem::take(&mut self.queue.waiting) {
            if should_hold(&item.input) {
                item.input.held = true;
                self.queue.held.push(item.input);
            } else {
                self.queue.waiting.push_back(item);
            }
        }
    }

    pub(in crate::core) fn deliver(&mut self) -> (PendingMessage, u64, ResolvedConfig) {
        let (id, _) = self.reserved.take().expect("reserved input");
        let waiting = &mut self.queue.waiting;
        let index = waiting
            .iter()
            .position(|item| item.input.message_id == id)
            .expect("reservation cannot be discarded");
        let item = waiting.remove(index).expect("reserved item");
        (item.input, item.config_revision, item.config)
    }
}
