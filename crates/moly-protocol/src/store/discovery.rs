//! Experimental read-only discovery v1, negotiated on its own Store channel.
//!
//! Not a writer protocol or an Agent Server API. Use [`Request`] on complete
//! frames excluding LF. Serde alone does not check the contract. Never log
//! configuration, filters, private scan positions or inspected content.
use super::{Availability, Code, Error, HistoryVersion, Phase, Revision, codec, validation};
use crate::{SessionId, history::EntryId};
use serde::{Deserialize, Serialize};
use serde_json::Value;

mod check;

/// Discovery protocol version, independent of MSSP writer and history versions.
pub const DISCOVERY_VERSION: u16 = 1;
/// Maximum UTF-8 bytes in a nonempty, explicitly supplied workspace filter.
pub const MAX_WORKSPACE_BYTES: usize = 16 * 1024;

/// Match only verified metadata. Neither variant grants access.
#[derive(Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Scope {
    /// Explicitly request every accessible session in the bound namespace.
    All,
    /// Exact match without normalization, path lookup or fallback.
    Workspace {
        /// Opaque association, not a tool root.
        workspace: String,
    },
}

/// Evidence at inspection time. Neither state acknowledges durability.
#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Integrity {
    /// Entire history verified.
    Intact,
    /// An incomplete final write follows the verified prefix. Never resume.
    LaterWritesMayBeLost {
        /// Byte offset after the last verified journal LF, not a snapshot offset.
        #[serde(with = "boundary")]
        verified_bytes: u64,
    },
}

// Use the same canonical u64 decimal encoding without treating a byte offset
// as a revision in the public API.
mod boundary {
    use super::*;
    pub(super) fn serialize<S: serde::Serializer>(bytes: &u64, s: S) -> Result<S::Ok, S::Error> {
        Revision(*bytes).serialize(s)
    }
    pub(super) fn deserialize<'de, D: serde::Deserializer<'de>>(d: D) -> Result<u64, D::Error> {
        Ok(Revision::deserialize(d)?.0)
    }
}

/// Repeat the exact inspection boundary, including any warning, on every page.
#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct View {
    /// Logical identity in this namespace.
    pub session_id: SessionId,
    /// Last verified revision.
    pub revision: Revision,
    /// Verified selection, or the virtual root.
    pub head: Option<EntryId>,
    /// Verified entries across all branches.
    pub count: u32,
    /// Mandatory; never treat a prefix as an intact tree.
    pub integrity: Integrity,
}

/// A single catalog observation, not a claim, acceptance receipt or activation.
#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Item {
    /// Verified history or a distinctly warned prefix.
    Verified {
        /// Boundary at the time of listing.
        view: View,
        /// Advisory usage status, independent of integrity.
        availability: Availability,
    },
    /// Local problem with no trusted association. Only in [`Scope::All`].
    Problem {
        /// Identity of the damaged or inaccessible candidate.
        session_id: SessionId,
        /// Static item-local failure, not a namespace error.
        code: Code,
    },
}

/// Closed method set. No credentials, creation, ownership or mutation.
#[derive(Clone, Serialize, Deserialize)]
#[serde(tag = "method", content = "params", deny_unknown_fields)]
pub enum Command {
    /// Offer one exact pair before disclosing configuration.
    #[serde(rename = "store.discovery.negotiate")]
    Negotiate {
        /// Must be [`DISCOVERY_VERSION`].
        discovery_version: u16,
        /// Exact history format requested.
        history_version: u16,
    },
    /// Bind an existing namespace without creating it.
    #[serde(rename = "store.discovery.bind")]
    Bind {
        /// Logical namespace.
        namespace: String,
        /// Implementation-specific nonsecret options.
        options: Value,
    },
    /// Scan one bounded page, not a snapshot across pages.
    #[serde(rename = "store.discovery.list")]
    List {
        /// Explicit filter for this traversal.
        scope: Scope,
        /// Exclusive backend scan position, never a Client cursor.
        after: Option<SessionId>,
        /// Maximum examined candidates, including nonmatches and problems.
        limit: u32,
    },
    /// Open a read-only view independently of earlier listing observations.
    #[serde(rename = "store.discovery.inspect")]
    Inspect {
        /// Authorized identity, not evidence of authorization.
        session_id: SessionId,
    },
    /// Continue the inspection on the same channel.
    #[serde(rename = "store.discovery.read")]
    Read {
        /// Exact view from successful inspection.
        view: View,
        /// Zero-based entry index.
        offset: u32,
        /// Maximum entries.
        limit: u32,
    },
}

/// Match the response to the exact outstanding call with [`Request::decode_reply`].
#[derive(Serialize, Deserialize)]
#[serde(untagged, deny_unknown_fields)]
pub enum Reply {
    /// Explicit read-only channel acknowledgment.
    Negotiated {
        /// Must be `session_store`.
        role: String,
        /// Exact discovery version.
        discovery_version: u16,
        /// Exact history version.
        history_version: u16,
        /// Must be true.
        read_only: bool,
    },
    /// Existing namespace bound.
    Bound {
        /// Exact namespace.
        namespace: String,
        /// Must be true.
        read_only: bool,
    },
    /// One page. Empty does not mean final.
    Listed {
        /// Strictly increasing logical identities.
        items: Vec<Item>,
        /// At least one candidate could not be matched safely in a filtered scan.
        unverified_scope: bool,
        /// Last examined ID if more remain. Can identify a filtered-out session.
        next_after: Option<SessionId>,
    },
    /// Inspection starts at this boundary, not at a prior listing.
    Inspected {
        /// Pin this for every read.
        view: View,
        /// Advisory status when inspected.
        availability: Availability,
        /// Exact original full-tree session record.
        header: String,
    },
    /// Inspectable data only. Validate the complete assembled tree separately.
    Page {
        /// Includes the original integrity status even on the last page.
        view: View,
        /// Echoed starting index.
        offset: u32,
        /// Exact entry records in ascending sequence.
        entries: Vec<String>,
        /// First unread index if more remain.
        next_offset: Option<u32>,
    },
}

/// A validated discovery call. Channel order and view lifetime belong to the host and Store.
pub struct Request {
    history: HistoryVersion,
    id: u32,
    command: Command,
}

impl Request {
    /// Validate a call against the offered or pinned history version.
    pub fn new_for(history: HistoryVersion, id: u32, command: Command) -> Result<Self, Error> {
        if id == 0 {
            return Err(Error::InvalidFrame);
        }
        command
            .validate(history)
            .map_err(|code| Error::Rejected { id, code })?;
        Ok(Self {
            history,
            id,
            command,
        })
    }

    /// Decode an initial offer only. After success pin [`Self::history_version`].
    pub fn decode_offer(bytes: &[u8], previous_id: u32) -> Result<Self, Error> {
        Self::parse(None, bytes, Phase::New, previous_id)
    }

    /// Decode for the pinned version. Track increasing IDs even on semantic refusal.
    pub fn decode_for(
        history: HistoryVersion,
        bytes: &[u8],
        phase: Phase,
        previous_id: u32,
    ) -> Result<Self, Error> {
        Self::parse(Some(history), bytes, phase, previous_id)
    }

    fn parse(
        history: Option<HistoryVersion>,
        bytes: &[u8],
        phase: Phase,
        previous_id: u32,
    ) -> Result<Self, Error> {
        let (id, object) = codec::request_parts(bytes, previous_id)?;
        let reject = |code| Error::Rejected { id, code };
        let method = object["method"].as_str().ok_or(Error::InvalidFrame)?;
        match method {
            "store.discovery.negotiate" => {
                if phase != Phase::New {
                    return Err(reject(Code::AlreadyInitialized));
                }
            }
            "store.discovery.bind" => match phase {
                Phase::New => return Err(reject(Code::NotInitialized)),
                Phase::Configured => return Err(reject(Code::AlreadyConfigured)),
                Phase::Initialized => {}
            },
            "store.discovery.list" | "store.discovery.inspect" | "store.discovery.read" => {
                match phase {
                    Phase::New => return Err(reject(Code::NotInitialized)),
                    Phase::Initialized => return Err(reject(Code::NotConfigured)),
                    Phase::Configured => {}
                }
            }
            _ => return Err(reject(Code::UnknownMethod)),
        }
        let command = crate::json::strict(object).ok_or_else(|| reject(Code::InvalidParams))?;
        let history = match (history, &command) {
            (Some(h), _) => h,
            (
                None,
                Command::Negotiate {
                    history_version, ..
                },
            ) => [HistoryVersion::V1, HistoryVersion::V2]
                .into_iter()
                .find(|h| h.number() == *history_version)
                .ok_or_else(|| reject(Code::IncompatibleVersion))?,
            _ => return Err(reject(Code::NotInitialized)),
        };
        Self::new_for(history, id, command)
    }

    /// Offered or pinned portable history version.
    pub fn history_version(&self) -> HistoryVersion {
        self.history
    }

    /// Channel-local correlation.
    pub fn id(&self) -> u32 {
        self.id
    }

    /// Validated read-only request.
    pub fn command(&self) -> &Command {
        &self.command
    }

    /// Encode the complete request excluding LF, enforcing the MSSP frame limit.
    pub fn encode(&self) -> Result<Vec<u8>, Error> {
        codec::encode_request(self.id, &self.command)
    }

    /// Encode a validated response, excluding LF.
    pub fn encode_reply(&self, reply: &Reply) -> Result<Vec<u8>, Error> {
        self.check(reply)?;
        codec::encode_response(self.id, reply)
    }

    /// Validate correlation, shape, method and local semantics. Not whole-tree validation.
    pub fn decode_reply(&self, bytes: &[u8]) -> Result<Reply, Error> {
        let result = codec::result(self.id, bytes, |code| self.command.accepts(code))?;
        let reply = crate::json::strict(result).ok_or(Error::InvalidFrame)?;
        self.check(&reply)?;
        Ok(reply)
    }
}
