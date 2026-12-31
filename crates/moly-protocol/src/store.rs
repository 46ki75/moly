//! Experimental Moly Session Store Protocol (MSSP) v1 and v2, not a storage client.
//!
//! Use [`Request::decode_offer`], [`Protocol::decode`] and
//! [`Request::decode_response`] on complete frames
//! **excluding** LF. Serde alone does not validate protocol or history semantics.
//! Callers enforce channel order, ownership, timeouts and durable reconciliation.
//! No request, reply, credential, history or claim should be logged.
use crate::{SessionId, history::EntryId};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::fmt;
use uuid::Uuid;

mod codec;
pub mod discovery;
pub use codec::{decode_error, encode_error};
mod validation;
pub(crate) use validation::binding;

/// Original MSSP version used by the legacy constructors. See [`Protocol`].
pub const PROTOCOL_VERSION: u16 = 1;
/// Maximum payload size excluding LF. Includes room for quoted history records.
pub const MAX_FRAME_BYTES: usize = 4 * 1024 * 1024;
/// Maximum sessions per list or entries per read or commit.
pub const MAX_ITEMS: usize = 64;

/// Portable history codec selected by the host for the life of one MSSP channel.
/// Versions are independent of MSSP and are never inferred from stored data.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HistoryVersion {
    /// Original portable tree, not run evidence.
    V1,
    /// Full-tree run, admission and tool attempt evidence.
    V2,
}

impl HistoryVersion {
    pub(crate) fn from_number(number: u16) -> Option<Self> {
        [Self::V1, Self::V2]
            .into_iter()
            .find(|h| h.number() == number)
    }

    /// Version offered and confirmed in `initialize`.
    pub const fn number(self) -> u16 {
        match self {
            Self::V1 => crate::history::FORMAT_VERSION,
            Self::V2 => crate::history::v2::FORMAT_VERSION,
        }
    }
}

/// Exact pair offered or pinned for one channel. No implicit downgrade.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Protocol {
    /// Original MSSP; acquisition makes no capacity promise.
    V1(HistoryVersion),
    /// MSSP with a session-scoped commit guarantee on acquisition.
    V2(HistoryVersion),
}

impl Protocol {
    /// MSSP version, independent of the envelope and history versions.
    pub const fn number(self) -> u16 {
        match self {
            Self::V1(_) => PROTOCOL_VERSION,
            Self::V2(_) => 2,
        }
    }

    /// Portable history format for every operation on the channel.
    pub const fn history(self) -> HistoryVersion {
        match self {
            Self::V1(history) | Self::V2(history) => history,
        }
    }
}

/// Full-range commit counter. Encoded as canonical unsigned decimal text.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct Revision(pub u64);

impl TryFrom<String> for Revision {
    type Error = &'static str;
    fn try_from(text: String) -> Result<Self, Self::Error> {
        text.parse::<u64>()
            .ok()
            .filter(|value| value.to_string() == text)
            .map(Self)
            .ok_or("Invalid revision")
    }
}
impl From<Revision> for String {
    fn from(value: Revision) -> Self {
        value.0.to_string()
    }
}

/// Idempotency key, unique within the bound namespace and session across writes.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct OperationId(pub Uuid);

/// Opaque authority for one acquisition. Never included in portable data.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Claim(pub Uuid);

/// Minimum guarantee of the configured instance.
#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Durability {
    /// Instance-local only. Not an alternative when persistence was requested.
    Volatile,
    /// Acknowledged commits survive process exit under stated storage assumptions.
    ProcessCrash,
}

/// Discovery only. None of these states grants ownership.
#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Availability {
    /// No current claim reported.
    Available,
    /// The Store reports a current owner, not necessarily a live process.
    InUse,
    /// Ownership cannot be established.
    Unknown,
}

/// Metadata at one logical history revision.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Summary {
    /// Stable identity in this namespace.
    pub session_id: SessionId,
    /// Snapshot boundary, not a durability receipt.
    pub revision: Revision,
    /// Current execution head or the virtual root.
    pub head: Option<EntryId>,
    /// All entries, including siblings.
    pub count: u32,
    /// Advisory usage status.
    pub availability: Availability,
}

/// The host's request payload. History records are single, unframed JSON texts,
/// so even intermediaries without 64-bit JSON numbers can preserve their bytes.
#[derive(Clone, Serialize, Deserialize)]
#[serde(tag = "method", content = "params", deny_unknown_fields)]
pub enum Command {
    /// Negotiate before disclosing any configuration or history.
    #[serde(rename = "initialize")]
    Initialize {
        /// MSSP version.
        protocol_version: u16,
        /// Portable record version.
        history_version: u16,
    },
    /// Bind this channel once.
    #[serde(rename = "store.configure")]
    Configure {
        /// Logical scope, not an ambient path.
        namespace: String,
        /// Implementation-specific, nonsecret JSON object.
        options: Value,
        /// Separately supplied Store credential, never a Provider slot.
        credential: Option<String>,
    },
    /// Discover in ascending logical identity order.
    #[serde(rename = "store.list")]
    List {
        /// Exclusive lower bound, null for the first page.
        after: Option<SessionId>,
        /// Maximum sessions requested.
        limit: u32,
    },
    /// Install an empty session without acquiring it.
    #[serde(rename = "store.create")]
    Create {
        /// Identity in the header.
        session_id: SessionId,
        /// Stable across lost replies.
        operation_id: OperationId,
        /// Full-tree session header.
        header: String,
    },
    /// Inspect without acquiring.
    #[serde(rename = "store.inspect")]
    Inspect {
        /// Saved session.
        session_id: SessionId,
    },
    /// Claim and inspect atomically.
    #[serde(rename = "store.acquire")]
    Acquire {
        /// Saved session.
        session_id: SessionId,
    },
    /// Retire the exact claim.
    #[serde(rename = "store.release")]
    Release {
        /// Saved session.
        session_id: SessionId,
        /// Current authority.
        claim: Claim,
    },
    /// Read an ordered page pinned to the requested revision.
    #[serde(rename = "store.read")]
    Read {
        /// Saved session.
        session_id: SessionId,
        /// Must still be current.
        revision: Revision,
        /// Number of earlier entries, not a sequence number.
        offset: u32,
        /// Maximum entries requested.
        limit: u32,
    },
    /// Publish a batch and explicit selection together.
    #[serde(rename = "store.commit")]
    Commit {
        /// Saved session.
        session_id: SessionId,
        /// Current authority; independent of idempotency.
        claim: Claim,
        /// Stable across retries and acquisition changes.
        operation_id: OperationId,
        /// Expected current revision for a new write.
        base_revision: Revision,
        /// New strictly greater revision.
        revision: Revision,
        /// Required, including null for the virtual root.
        head: Option<EntryId>,
        /// Ordered entry records. Empty for a selection-only commit.
        entries: Vec<String>,
    },
}

/// A successful result. Decode against the original request, not by shape alone.
#[derive(Serialize, Deserialize)]
#[serde(untagged, deny_unknown_fields)]
pub enum Reply {
    /// Exact role and versions accepted.
    Initialized {
        /// Must be `session_store`.
        role: String,
        /// MSSP semantic version.
        protocol_version: u16,
        /// Portable history version.
        history_version: u16,
    },
    /// Store-specific configuration accepted.
    Configured {
        /// Echoed logical scope.
        namespace: String,
        /// Must satisfy host policy before use.
        durability: Durability,
    },
    /// Session discovery page.
    Listed {
        /// In strictly increasing session ID order.
        sessions: Vec<Summary>,
        /// Last returned ID if more remain.
        next_after: Option<SessionId>,
    },
    /// Original result of an idempotent creation or commit.
    Receipt {
        /// Saved session.
        session_id: SessionId,
        /// Echoed operation.
        operation_id: OperationId,
        /// Original committed revision.
        revision: Revision,
        /// Same revision for process-crash durability, null for volatile.
        durable_through: Option<Revision>,
    },
    /// Session metadata and header.
    Inspected {
        /// State at inspection.
        summary: Summary,
        /// Original session record.
        header: String,
    },
    /// Initial state under exclusive ownership.
    Acquired {
        /// State after acquisition.
        summary: Summary,
        /// Original session record.
        header: String,
        /// Fresh authority for this channel and session.
        claim: Claim,
    },
    /// Successful retirement.
    Released {
        /// Saved session.
        session_id: SessionId,
        /// Always true on success.
        released: bool,
    },
    /// One revision-pinned history page.
    Page {
        /// Saved session.
        session_id: SessionId,
        /// Echoed revision.
        revision: Revision,
        /// Selection at this revision.
        head: Option<EntryId>,
        /// Total entries in the entire tree.
        count: u32,
        /// Echoed starting entry index.
        offset: u32,
        /// Original entry records in ascending sequence.
        entries: Vec<String>,
        /// First unread index or null when complete.
        next_offset: Option<u32>,
    },
}

/// MSSP v2 acquisition. Capacity is separate from ownership and durability.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Grant {
    /// State under the new claim.
    pub summary: Summary,
    /// Exact original session record.
    pub header: String,
    /// Fresh authority for this channel and session.
    pub claim: Claim,
    /// Lower bound on additional distinct commits protected against Store quotas.
    /// Only new commits to this session spend it, even across claim changes.
    /// History and revision limits and physical availability still apply.
    pub guaranteed_commits: u32,
}

/// Checked against the negotiated [`Protocol`] and the original request.
pub enum Response {
    /// Any MSSP v1 success or a non-acquisition MSSP v2 success.
    Standard(Reply),
    /// Only a successful MSSP v2 acquisition.
    Granted(Grant),
}

/// Correlated failure classes. No backend diagnostics cross this boundary.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Code {
    /// Method not supported.
    UnknownMethod,
    /// Handshake required.
    NotInitialized,
    /// Handshake already completed.
    AlreadyInitialized,
    /// Unsupported semantic or history version.
    IncompatibleVersion,
    /// Configuration required.
    NotConfigured,
    /// Configuration already accepted.
    AlreadyConfigured,
    /// Invalid payload or history change.
    InvalidParams,
    /// Identity already in use for another creation.
    AlreadyExists,
    /// Already owned.
    InUse,
    /// Cannot establish availability.
    Unavailable,
    /// Access refused.
    Denied,
    /// Invalid stored data.
    Corrupt,
    /// Unsupported capability or stored version.
    Unsupported,
    /// No such session.
    NotFound,
    /// Read or write targeted an obsolete revision.
    RevisionConflict,
    /// An operation key was reused with a different change.
    OperationConflict,
    /// Invalidated or unknown claim.
    StaleOwner,
    /// Size, count or capacity exceeded.
    LimitExceeded,
    /// Write may have committed. Stop and reconcile.
    Uncertain,
}

/// Redacted frame or operation error. Loss of a valid reply after dispatch
/// is not evidence that a write failed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Error {
    /// Invalid or uncorrelated frame. Retire the channel.
    InvalidFrame,
    /// Payload exceeds the byte limit.
    TooLarge,
    /// A correlated semantic refusal, including explicitly uncertain results.
    Rejected {
        /// Request correlation.
        id: u32,
        /// Static failure category.
        code: Code,
    },
}
impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidFrame => f.write_str("Invalid Session Store frame"),
            Self::TooLarge => f.write_str("Session Store frame too large"),
            Self::Rejected { code, .. } => write!(f, "Session Store request failed: {code:?}"),
        }
    }
}
impl std::error::Error for Error {}

/// Phase before receiving the next request. Advance only after successful
/// initialization or configuration; a rejected call does not advance it.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Phase {
    /// Awaiting a successful handshake.
    New,
    /// Handshake complete; no binding accepted yet.
    Initialized,
    /// Bound to one namespace.
    Configured,
}

/// Single validated call. Channel sequencing remains the transport's job.
pub struct Request {
    protocol: Protocol,
    id: u32,
    command: Command,
}
