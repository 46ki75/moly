//! Experimental Moly Provider Protocol (MPP) v2, carried by envelope v1.
//! See `docs/model-provider-protocol.md` and `conformance/schemas/model-provider-v2.json`.
use crate::{ModelCallId, RunId, SessionId, ToolDefinition};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;

/// Independently versioned Moly Provider Protocol (MPP) semantics.
pub const PROVIDER_VERSION: u16 = 2;

/// Resolved process launch data. An MPP host never searches PATH or invokes a shell.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ComponentCommand {
    /// Absolute executable path, resolved by the host application.
    pub executable: String,
    /// Literal arguments, without shell expansion.
    #[serde(default)]
    pub args: Vec<String>,
    /// Complete explicitly supplied environment, not inherited host configuration.
    #[serde(default)]
    pub env: BTreeMap<String, String>,
}

impl ComponentCommand {
    /// Check common host launch bounds and syntax without performing I/O.
    /// This neither authorizes a program nor verifies its availability.
    pub fn is_valid(&self) -> bool {
        let valid = |s: &str| s.len() <= 32 * 1024 && !s.contains('\0');
        std::path::Path::new(&self.executable).is_absolute()
            && valid(&self.executable)
            && self.args.len() <= 128
            && self.args.iter().all(|arg| valid(arg))
            && self.env.len() <= 128
            && self.env.iter().all(|(key, value)| {
                !key.is_empty() && key.len() <= 256 && !key.contains(['=', '\0']) && valid(value)
            })
    }
}

/// Explicitly selected implementation and implementation-specific configuration.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProviderConfig {
    /// How the host launches this implementation.
    pub command: ComponentCommand,
    /// Opaque provider options. The selected implementation validates their semantics.
    pub options: Value,
}

/// Handshake result. The host checks both role and semantic version.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProviderInitialized {
    /// Must be `model_provider` for this protocol.
    pub role: String,
    /// Accepted MPP version.
    pub protocol_version: u16,
}

/// Purpose of one host-authorized inference step.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CallKind {
    /// Primary conversation inference.
    Primary,
}

/// Logical identities independent of provider HTTP or process identifiers.
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct InferenceContext {
    /// Owning conversation.
    pub session_id: SessionId,
    /// Owning live run.
    pub run_id: RunId,
    /// Unique host-authorized inference step.
    pub model_call_id: ModelCallId,
    /// Purpose of this step.
    pub call_kind: CallKind,
}

/// Provider-owned replay data, never interpreted by the host's agent logic.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProviderMetadata {
    /// Identifies the representation, not the process that produced it.
    pub format: String,
    /// Opaque data; may contain sensitive model content.
    pub value: Value,
}

/// Model request for a hosted tool, not execution authority.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HostToolCall {
    /// Nonempty provider correlation, unique within the assistant message.
    pub id: String,
    /// Advertised capability name.
    pub name: String,
    /// Parsed JSON object, not a provider-specific serialized string.
    pub arguments: Value,
}

/// Provider-neutral model context. History storage is a separate contract.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ModelMessage {
    /// Accepted user input.
    User {
        /// Text input.
        text: String,
    },
    /// Normalized model output and opaque replay information.
    Assistant {
        /// Optional text accompanying a tool request.
        text: Option<String>,
        /// Requested hosted capabilities.
        tool_calls: Vec<HostToolCall>,
        /// Provider-owned replay data, if needed.
        metadata: Option<ProviderMetadata>,
    },
    /// Known hosted tool outcome, including recoverable execution failures.
    ToolResult {
        /// Correlation from the originating assistant message.
        call_id: String,
        /// Structured result, encoded for the upstream API by the Provider.
        output: Value,
    },
}

/// Exactly one authorized, nonstreaming model step. Never log this structure.
#[derive(Clone, Serialize, Deserialize)]
pub struct ModelRequest {
    /// Provider-specific resolved options, without configuration discovery.
    pub options: Value,
    /// Value resolved from the selected secret reference only; not persisted.
    pub credential: Option<String>,
    /// Host-assigned authority and tracing identities.
    pub context: InferenceContext,
    /// Selected model context, not the entire history tree.
    pub messages: Vec<ModelMessage>,
    /// Hosted capabilities currently authorized by the host.
    pub tools: Vec<ToolDefinition>,
}

/// Semantic outcome, not an event or authorization to execute tools.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub enum ModelStep {
    /// Final assistant text.
    Completed {
        /// Complete text, including an explicitly empty response.
        text: String,
        /// Opaque replay information.
        metadata: Option<ProviderMetadata>,
    },
    /// The host must authorize execution; a Server assigns ToolRun authority.
    AwaitHostTools {
        /// Optional accompanying assistant text.
        text: Option<String>,
        /// Nonempty, validated advertised hosted-tool requests.
        calls: Vec<HostToolCall>,
        /// Opaque replay information.
        metadata: Option<ProviderMetadata>,
    },
}
