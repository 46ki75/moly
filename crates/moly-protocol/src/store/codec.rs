use super::*;
use crate::{VERSION, history, json::decode_unique_json};
use serde::de::DeserializeOwned;
use serde_json::json;

const MESSAGE: &str = "Session Store request failed";

fn frame(bytes: &[u8]) -> Result<Value, Error> {
    if bytes.len() > MAX_FRAME_BYTES {
        return Err(Error::TooLarge);
    }
    let text = std::str::from_utf8(bytes).map_err(|_| Error::InvalidFrame)?;
    if text.contains(['\r', '\n']) || history::check_integer_tokens(text).is_err() {
        return Err(Error::InvalidFrame);
    }
    // Serde JSON enforces the 127-container nesting ceiling and rejects
    // unpaired surrogates. The cross-language tests pin both boundaries.
    decode_unique_json(text).map_err(|_| Error::InvalidFrame)
}

fn encode(value: &Value) -> Result<Vec<u8>, Error> {
    let bytes = serde_json::to_vec(value).map_err(|_| Error::InvalidFrame)?;
    if bytes.len() > MAX_FRAME_BYTES {
        return Err(Error::TooLarge);
    }
    Ok(bytes)
}

// Serde can supply missing nullable fields, normalize UUID spellings and
// deserialize a struct from a positional array. None is allowed on this wire.
// Compare JSON values, never encodings; history records stay exact strings.
fn strict<T: Serialize + DeserializeOwned>(value: Value) -> Option<T> {
    let typed: T = serde_json::from_value(value.clone()).ok()?;
    (serde_json::to_value(&typed).ok()? == value).then_some(typed)
}

fn envelope(id: u32, kind: &str, payload: Value) -> Value {
    json!({"version":VERSION,"type":kind,"id":id,
        (if kind == "error" { "error" } else { "result" }):payload})
}

/// Encode a correlated rejection with a fixed redacted message.
pub fn encode_error(id: u32, code: Code) -> Result<Vec<u8>, Error> {
    if id == 0 {
        return Err(Error::InvalidFrame);
    }
    encode(&envelope(
        id,
        "error",
        json!({"code":code,"message":MESSAGE}),
    ))
}

/// Validate framing, correlation and shape for a raw or unsupported call.
/// For a typed request use [`Request::decode_reply`] to check applicability too.
pub fn decode_error(id: u32, bytes: &[u8]) -> Result<Code, Error> {
    error_code(id, &frame(bytes)?)
}

fn error_code(id: u32, object: &Value) -> Result<Code, Error> {
    let code = strict(object["error"]["code"].clone()).ok_or(Error::InvalidFrame)?;
    if id == 0 || *object != envelope(id, "error", json!({"code":code,"message":MESSAGE})) {
        return Err(Error::InvalidFrame);
    }
    Ok(code)
}

impl Code {
    // An impossible refusal cannot establish that a write did not commit.
    fn applies(self, command: &Command) -> bool {
        use Command::*;
        match self {
            Self::AlreadyInitialized | Self::IncompatibleVersion => {
                matches!(command, Initialize { .. })
            }
            Self::NotInitialized => !matches!(command, Initialize { .. }),
            Self::AlreadyConfigured => matches!(command, Configure { .. }),
            Self::NotConfigured => !matches!(command, Initialize { .. } | Configure { .. }),
            Self::InUse => matches!(command, Acquire { .. }),
            Self::AlreadyExists => matches!(command, Create { .. }),
            Self::NotFound => matches!(
                command,
                Inspect { .. } | Acquire { .. } | Release { .. } | Read { .. } | Commit { .. }
            ),
            Self::StaleOwner => matches!(command, Release { .. } | Commit { .. }),
            Self::RevisionConflict => matches!(command, Read { .. } | Commit { .. }),
            Self::OperationConflict | Self::Uncertain => {
                matches!(command, Create { .. } | Commit { .. })
            }
            Self::UnknownMethod
            | Self::InvalidParams
            | Self::LimitExceeded
            | Self::Corrupt
            | Self::Unavailable
            | Self::Denied
            | Self::Unsupported => true,
        }
    }
}

impl Request {
    /// Construct a history v1 call. For other versions use [`Self::new_for`].
    pub fn new(id: u32, command: Command) -> Result<Self, Error> {
        Self::new_for(HistoryVersion::V1, id, command)
    }

    /// Construct a call for a specific offer or negotiated history version.
    /// [`Self::encode`] enforces the final wire size.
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

    /// The history version used to validate both this call and its reply.
    pub fn history_version(&self) -> HistoryVersion {
        self.history
    }

    /// Positive correlation on this channel.
    pub fn id(&self) -> u32 {
        self.id
    }

    /// Method with structurally validated parameters. Session-relative
    /// validation still belongs to the Store under the active claim.
    pub fn command(&self) -> &Command {
        &self.command
    }

    /// Parse one history v1 request without its LF or handshake state.
    pub fn decode(bytes: &[u8]) -> Result<Self, Error> {
        Self::parse(bytes, None, 0, Some(HistoryVersion::V1))
    }

    /// History v1 Store-side decoding. Reject reused IDs before dispatch, and check
    /// method availability before parameters. Track the largest ID even on
    /// [`Error::Rejected`]; a malformed frame instead terminates the channel.
    pub fn decode_in(bytes: &[u8], phase: Phase, previous_id: u32) -> Result<Self, Error> {
        Self::decode_for(HistoryVersion::V1, bytes, phase, previous_id)
    }

    /// For a Store supporting both formats, decode only while in [`Phase::New`].
    /// On success pin [`Self::history_version`] for [`Self::decode_for`] on all
    /// subsequent requests. Never negotiate again on an initialized channel.
    pub fn decode_initial(bytes: &[u8], previous_id: u32) -> Result<Self, Error> {
        Self::parse(bytes, Some(Phase::New), previous_id, None)
    }

    /// Store-side decoding as in [`Self::decode_in`], requiring the exact
    /// specified history version, including during initialization.
    pub fn decode_for(
        history: HistoryVersion,
        bytes: &[u8],
        phase: Phase,
        previous_id: u32,
    ) -> Result<Self, Error> {
        Self::parse(bytes, Some(phase), previous_id, Some(history))
    }

    fn parse(
        bytes: &[u8],
        phase: Option<Phase>,
        previous_id: u32,
        history: Option<HistoryVersion>,
    ) -> Result<Self, Error> {
        let Value::Object(mut object) = frame(bytes)? else {
            return Err(Error::InvalidFrame);
        };
        let id = object
            .remove("id")
            .and_then(|n| u32::try_from(n.as_u64()?).ok())
            .filter(|id| *id > previous_id)
            .ok_or(Error::InvalidFrame)?;
        if object.remove("type") != Some(json!("request"))
            || object.remove("version") != Some(json!(VERSION))
            || object.len() != 2
            || !object.get("params").is_some_and(Value::is_object)
        {
            return Err(Error::InvalidFrame);
        }
        let method = object
            .get("method")
            .and_then(Value::as_str)
            .ok_or(Error::InvalidFrame)?;
        let rejection = match method {
            "initialize" => match phase {
                Some(Phase::Initialized | Phase::Configured) => Some(Code::AlreadyInitialized),
                _ => None,
            },
            "store.configure" => match phase {
                Some(Phase::New) => Some(Code::NotInitialized),
                Some(Phase::Configured) => Some(Code::AlreadyConfigured),
                _ => None,
            },
            "store.create" | "store.list" | "store.inspect" | "store.acquire" | "store.release"
            | "store.read" | "store.commit" => match phase {
                Some(Phase::New) => Some(Code::NotInitialized),
                Some(Phase::Initialized) => Some(Code::NotConfigured),
                _ => None,
            },
            _ => Some(Code::UnknownMethod),
        };
        if let Some(code) = rejection {
            return Err(Error::Rejected { id, code });
        }
        let command = strict(Value::Object(object)).ok_or(Error::Rejected {
            id,
            code: Code::InvalidParams,
        })?;
        let version = match (history, &command) {
            (Some(pinned), _) => pinned,
            (
                None,
                Command::Initialize {
                    history_version, ..
                },
            ) => [HistoryVersion::V1, HistoryVersion::V2]
                .into_iter()
                .find(|format| format.number() == *history_version)
                .ok_or(Error::Rejected {
                    id,
                    code: Code::IncompatibleVersion,
                })?,
            (None, _) => {
                return Err(Error::Rejected {
                    id,
                    code: Code::NotInitialized,
                });
            }
        };
        Self::new_for(version, id, command)
    }

    /// Encode exactly one request payload, excluding LF.
    pub fn encode(&self) -> Result<Vec<u8>, Error> {
        let mut value = serde_json::to_value(&self.command).map_err(|_| Error::InvalidFrame)?;
        value["version"] = json!(VERSION);
        value["type"] = json!("request");
        value["id"] = json!(self.id);
        encode(&value)
    }

    /// Verify the response against the exact call. Supply negotiated durability
    /// for write receipts; a missing guarantee cannot acknowledge persistence.
    /// Validate complete paged histories separately before use.
    pub fn decode_reply(
        &self,
        bytes: &[u8],
        durability: Option<Durability>,
    ) -> Result<Reply, Error> {
        let mut object = frame(bytes)?;
        if object["id"] != self.id
            || object["version"] != VERSION
            || object.as_object().is_none_or(|fields| fields.len() != 4)
        {
            return Err(Error::InvalidFrame);
        }
        if object["type"] == "error" {
            let code = error_code(self.id, &object)?;
            if !code.applies(&self.command) {
                return Err(Error::InvalidFrame);
            }
            return Err(Error::Rejected { id: self.id, code });
        }
        if object["type"] != "response" || !object["result"].is_object() {
            return Err(Error::InvalidFrame);
        }
        let reply: Reply = strict(object["result"].take()).ok_or(Error::InvalidFrame)?;
        self.check(&reply, durability)?;
        Ok(reply)
    }

    /// Encode a checked, correlated success payload, excluding LF.
    pub fn encode_reply(
        &self,
        reply: &Reply,
        durability: Option<Durability>,
    ) -> Result<Vec<u8>, Error> {
        self.check(reply, durability)?;
        let result = serde_json::to_value(reply).map_err(|_| Error::InvalidFrame)?;
        encode(&envelope(self.id, "response", result))
    }
}
