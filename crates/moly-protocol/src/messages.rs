//! Session-owned foreground input, distinct from RPC envelopes and history.
use crate::{MessageId, RunId, SessionId};
use serde::{Deserialize, Deserializer, Serialize, de::Error};
use std::num::NonZeroU64;

/// Delivery policy for one user message.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MessageMode {
    /// Prefer the next safe model continuation, ahead of follow-ups.
    Steer,
    /// Start a separate run after foreground work completes normally.
    FollowUp,
}

/// Parameters of `message.send`. Never log message text.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MessageSend {
    /// Session whose mailbox orders this operation.
    pub session_id: SessionId,
    /// Requested delivery policy.
    pub mode: MessageMode,
    /// Nonempty UTF-8 user text, at most 64 KiB.
    pub message: String,
    /// For steering only: refuse unless this run is active and never retarget.
    #[serde(
        default,
        deserialize_with = "present_target",
        skip_serializing_if = "Option::is_none"
    )]
    pub expected_run_id: Option<RunId>,
}

// Only omission opts out. Explicit null must not authorize untargeted work.
fn present_target<'de, D: Deserializer<'de>>(d: D) -> Result<Option<RunId>, D::Error> {
    RunId::deserialize(d).map(Some)
}

/// Parameters of `message.cancel`. This never cancels a run.
#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MessageCancel {
    /// Session owning the pending input.
    pub session_id: SessionId,
    /// Pending message to discard.
    pub message_id: MessageId,
}

/// One transition of an accepted message, not an inference outcome.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum MessageState {
    /// Waiting for an eligible delivery boundary.
    Queued,
    /// Committed to a run's model input, not proof the model responded.
    Delivered {
        /// Existing or newly authorized run.
        run_id: RunId,
    },
    /// A Client explicitly discarded this pending message.
    Canceled,
    /// Delivery suspended after cancellation or failure. Never auto-resumed.
    Held,
    /// The requested target ended without consuming this input.
    TargetEnded {
        /// The original target, never a replacement.
        run_id: RunId,
    },
}

/// Text-free `message.event` notification and `message.send` acknowledgment.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MessageReceipt {
    /// Owning session.
    pub session_id: SessionId,
    /// Positive queue transition number, independent of canonical event replay.
    #[serde(deserialize_with = "transition_number")]
    pub revision: u64,
    /// Correlates acceptance with delivery or other changes.
    pub message_id: MessageId,
    /// Outcome as of this revision.
    #[serde(flatten, deserialize_with = "receipt_state")]
    pub state: MessageState,
}

fn transition_number<'de, D: Deserializer<'de>>(d: D) -> Result<u64, D::Error> {
    NonZeroU64::deserialize(d).map(NonZeroU64::get)
}

fn receipt_state<'de, D: Deserializer<'de>>(d: D) -> Result<MessageState, D::Error> {
    // Internally tagged unit variants normally ignore all additional fields.
    // A known run correlation is not an ignorable protocol extension.
    let fields = serde_json::Value::deserialize(d)?;
    let has_run = fields.get("run_id").is_some();
    let state =
        MessageState::deserialize(fields).map_err(|_| D::Error::custom("invalid message state"))?;
    if has_run
        != matches!(
            state,
            MessageState::Delivered { .. } | MessageState::TargetEnded { .. }
        )
    {
        return Err(D::Error::custom("unexpected run correlation"));
    }
    Ok(state)
}

/// Unconsumed user input. Not conversation history. Treat as sensitive.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PendingMessage {
    /// Use with `message.cancel` to discard.
    pub message_id: MessageId,
    /// Original delivery preference.
    pub mode: MessageMode,
    /// Original text.
    pub message: String,
    /// Original target, if any.
    pub expected_run_id: Option<RunId>,
    /// Retained only for inspection and explicit discard, never auto-delivered.
    pub held: bool,
}

/// Size of the contiguous transition suffix in [`PendingMessages::recent`].
pub const RETAINED_MESSAGE_RECEIPTS: usize = 64;

/// Atomic `message.list_pending` snapshot at the session mailbox.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PendingMessages {
    /// Queue head revision, including all transitions reflected here.
    pub revision: u64,
    /// Run active at the snapshot, if any.
    pub active_run_id: Option<RunId>,
    /// Eligible input in delivery order, followed by held entries.
    pub pending: Vec<PendingMessage>,
    /// Last 64 queue transitions, oldest first; not durable history.
    pub recent: Vec<MessageReceipt>,
}
