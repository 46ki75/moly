//! Additive Agent Server v3 discovery negotiation and first request.
//!
//! Use [crate::decode_agent_json] on bounded Agent frames. These checks
//! neither launch a Store nor authorize one. Only trusted local peers may
//! select trusted, credential-free bindings. Never log these payloads.
use super::{Invalid, VERSION};
use crate::{
    ProtocolError, SessionId,
    json::strict,
    model::ComponentCommand,
    store::{self, HistoryVersion, discovery::Scope},
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use uuid::Uuid;

#[derive(Serialize, Deserialize)]
struct Offer {
    saved_discovery: u16,
    history_version: u16,
}

/// Client parameters for `saved.discovery.negotiate`. Disclose no binding yet.
pub fn offer(history: HistoryVersion) -> Value {
    json!(Offer {
        saved_discovery: VERSION,
        history_version: history.number()
    })
}

/// Explicit trusted Client selection for one observation. No credentials
/// in the environment, arguments, options or namespace.
#[derive(Serialize, Deserialize)]
pub struct Binding {
    /// Absolute local executable, literal arguments and explicit environment.
    pub command: ComponentCommand,
    /// Existing logical namespace. Never create it for discovery.
    pub namespace: String,
    /// Nonsecret Store-specific object.
    pub options: Value,
}

impl Binding {
    /// Decode one standalone UTF-8 binding (at most [crate::MAX_FRAME_BYTES]
    /// including whitespace) with the same checks as a negotiated query.
    /// Does not authorize launch, check platform-specific restrictions or
    /// establish that opaque data is free of credentials.
    pub fn decode(bytes: &[u8]) -> Result<Self, Invalid> {
        if bytes.len() > crate::MAX_FRAME_BYTES {
            return Err(Invalid);
        }
        let text = std::str::from_utf8(bytes).map_err(|_| Invalid)?;
        crate::history::check_integer_tokens(text).map_err(|_| Invalid)?;
        let value = crate::json::decode_unique_json(text).map_err(|_| Invalid)?;
        let binding: Self = strict(value).ok_or(Invalid)?;
        binding.validate()?;
        Ok(binding)
    }

    fn validate(&self) -> Result<(), Invalid> {
        (self.command.is_valid() && store::binding(&self.namespace, &self.options))
            .then_some(())
            .ok_or(Invalid)
    }
}

/// First page or inspection. A listing is never required for inspection.
#[derive(Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Query {
    /// Begin at the first candidate, never a supplied cursor.
    List {
        /// Exact filter or explicit all-accessible scope.
        scope: Scope,
        /// Maximum candidates examined per page, including nonmatches.
        limit: u32,
    },
    /// Inspect one authorized session without acquiring it.
    Inspect {
        /// Logical identity in this binding only.
        session_id: SessionId,
    },
}

#[derive(Serialize, Deserialize)]
struct Initial {
    negotiation_id: Uuid,
    history_version: u16,
    binding: Binding,
    query: Query,
}

impl Initial {
    fn validate(&self) -> Result<(), Invalid> {
        self.binding.validate()?;
        let valid = match &self.query {
            Query::List { scope, limit } => scope.valid(*limit),
            Query::Inspect { session_id } => !session_id.0.is_nil(),
        };
        valid.then_some(()).ok_or(Invalid)
    }
}

/// One-use agreement on the discovery and history versions. Not authorization.
/// The host must retain this on the same connection, bound its lifetime and
/// consume it atomically before processing the matching query.
pub struct Negotiation {
    id: Uuid,
    history: HistoryVersion,
}

impl Negotiation {
    /// Server: check the offer and return the exact acknowledgment plus
    /// connection-local state. This says nothing about Store availability.
    pub fn accept(params: Value) -> Result<(Value, Self), ProtocolError> {
        let Offer {
            saved_discovery,
            history_version,
        } = strict(params)
            .ok_or_else(|| ProtocolError::new("invalid_params", "Invalid discovery offer"))?;
        let history = HistoryVersion::from_number(history_version)
            .filter(|_| saved_discovery == VERSION)
            .ok_or_else(|| {
                ProtocolError::new(
                    "incompatible_version",
                    "Unsupported discovery or history version",
                )
            })?;
        let state = Self {
            id: Uuid::new_v4(),
            history,
        };
        Ok((state.acknowledgment(), state))
    }

    fn acknowledgment(&self) -> Value {
        json!({
            "role":"server", "saved_discovery": VERSION,
            "history_version": self.history.number(), "read_only": true,
            "negotiation_id": self.id,
        })
    }

    /// Client: require a complete affirmative response to the exact offer.
    /// Failure must not disclose configuration, downgrade or trigger fallback.
    pub fn confirm(history: HistoryVersion, result: Value) -> Result<Self, Invalid> {
        let id = result["negotiation_id"]
            .as_str()
            .and_then(|id| Uuid::parse_str(id).ok())
            .filter(|id| !id.is_nil())
            .ok_or(Invalid)?;
        let state = Self { id, history };
        (state.acknowledgment() == result)
            .then_some(state)
            .ok_or(Invalid)
    }

    /// Fresh negotiation identity, scoped to the initialized connection.
    pub fn id(&self) -> Uuid {
        self.id
    }

    /// Exact history format for the observation and all its continuations.
    pub fn history(&self) -> HistoryVersion {
        self.history
    }

    /// Client: produce `saved.discovery.query` parameters after confirmation.
    /// The transport must check the size of the complete encoded envelope.
    pub fn encode(self, binding: Binding, query: Query) -> Result<Value, Invalid> {
        let initial = Initial {
            negotiation_id: self.id,
            history_version: self.history.number(),
            binding,
            query,
        };
        initial.validate()?;
        serde_json::to_value(initial).map_err(|_| Invalid)
    }

    /// Server: validate a first request against this exact negotiation.
    /// Independently authorize the binding and operation before launching.
    pub fn decode(self, params: Value) -> Result<(Binding, Query), Invalid> {
        let initial: Initial = strict(params).ok_or(Invalid)?;
        if initial.negotiation_id != self.id || initial.history_version != self.history.number() {
            return Err(Invalid);
        }
        initial.validate()?;
        Ok((initial.binding, initial.query))
    }
}
