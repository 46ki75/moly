//! Queue decisions only. The host authorizes sends separately from cancellation
//! and supplies the original address. There is no public reservation protocol.
use super::*;
use crate::core::error;
use moly_protocol::{ConfigSnapshot, MessageSend, PendingMessage, ProtocolError};

impl Mailbox {
    // This proof only exercises sends during a confirmed running turn.
    pub(in crate::core) fn enqueue(
        &mut self,
        activation: &Activation,
        connection: &Connection,
        request: MessageSend,
        snapshot: ConfigSnapshot,
    ) -> Result<MessageId, ProtocolError> {
        // Check at admission only. Disconnect never retracts queued input.
        self.check_live(activation, connection)
            .map_err(|_| error("stale_target", "stale saved-session target"))?;
        let (Lane::Ready(writer), Some(turn)) = (&self.lane, &self.turn) else {
            return Err(error("not_active", "confirmed running turn required"));
        };
        if writer.view.grant.summary.session_id != request.session_id {
            return Err(error("unknown_session", "session does not match"));
        }
        self.queue.enqueue(turn.run, request, snapshot)
    }

    pub(in crate::core) fn pending(&self) -> impl Iterator<Item = &PendingMessage> {
        self.queue.pending()
    }

    pub(in crate::core) fn reserved(&self) -> Option<MessageId> {
        self.queue.reserved().map(|(id, _)| id)
    }

    pub(in crate::core) fn discard(&mut self, id: MessageId) -> Result<(), ProtocolError> {
        self.queue.discard(id)
    }

    // Use the same retained worker slot during explicit settlement. Only
    // this stopped writer can establish the fate of a reservation. Other
    // writes must also be reconcilable without discarding held text.
    pub(in crate::core) fn reconcile(&mut self, credential: Option<String>) -> Result<(), Reject> {
        if !matches!(&self.lane, Lane::Stopped(Some(w))
            if !w.retired && w.is_fenced() && (self.reserved().is_none() || w.pending.is_some()))
        {
            return Err(Reject::Fenced);
        }
        if self.report.is_some() {
            return Err(Reject::Busy);
        }
        self.launch(Step::Resolve, move |mut writer| async move {
            let result = writer.reconcile(credential).await.map(Outcome::Resolved);
            (writer, result)
        });
        Ok(())
    }

    pub(super) fn settle(&mut self, result: Result<Outcome, Failure>) -> Result<Progress, Failure> {
        // Never revive a stopped activation, even after a verified retry.
        let outcome = match result {
            Ok(Outcome::Resolved(outcome)) => outcome,
            Err(error) => {
                if matches!(&self.lane, Lane::Ready(writer) if writer.ruled_out_publication()) {
                    self.queue.hold_after_nonpublication();
                }
                return Err(self.stop(error));
            }
            _ => return Err(self.stop(Failure::Inconsistent)),
        };
        let delivery = if let Some((id, run_id)) = self.queue.reserved() {
            let state = match outcome {
                Reconciled::Published => {
                    self.queue.deliver();
                    MessageState::Delivered { run_id }
                }
                Reconciled::NotPublished => {
                    self.queue.hold_after_nonpublication();
                    MessageState::Held
                }
                Reconciled::Reloaded => return Err(self.stop(Failure::Inconsistent)),
            };
            Some((id, state))
        } else {
            None
        };
        self.stop(Failure::Fenced);
        Ok(Progress::Settled { outcome, delivery })
    }
}
