//! Trusted registration contracts. Nothing here is inferred from model input.
use super::*;

// No saved-session runtime yet. Exercise its stricter policy in conformance.
#[cfg(test)]
mod saved;

#[derive(Clone, Copy)]
pub(super) struct Contract {
    effect: ToolEffect,
    pub(super) max_output_bytes: usize,
}

type Capability = (ToolDefinition, Option<Contract>);

pub(super) fn registrations(
    params: Value,
    guarded: bool,
) -> Result<Vec<Capability>, ProtocolError> {
    if !guarded {
        let request: ToolsRegister = decode(params)?;
        return Ok(request.tools.into_iter().map(|tool| (tool, None)).collect());
    }
    // Serde can also decode positional structs and map-shaped unit variants.
    // Require the named wire contract before treating a registration as guarded.
    if !params
        .get("tools")
        .and_then(Value::as_array)
        .is_some_and(|tools| {
            tools
                .iter()
                .all(|tool| tool["definition"].is_object() && tool["effect"].is_string())
        })
    {
        return Err(error("invalid_params", "expected guarded tool records"));
    }
    let request: ToolsRegisterGuarded = decode(params)?;
    request
        .tools
        .into_iter()
        .map(|tool| {
            if !(1..=MAX_FRAME_BYTES as u64).contains(&tool.max_output_bytes) {
                return Err(error("invalid_tool", "invalid guarded tool output limit"));
            }
            Ok((
                tool.definition,
                Some(Contract {
                    effect: tool.effect,
                    max_output_bytes: tool.max_output_bytes as usize,
                }),
            ))
        })
        .collect()
}

fn unbounded() -> ProtocolError {
    error(
        "unbounded_result",
        "guarded batch requires all output bounds",
    )
}

impl Authority {
    fn guarded_bound(self) -> Result<usize, ProtocolError> {
        match self.output {
            OutputPolicy::Guarded(contract) => Ok(contract.max_output_bytes),
            _ => Err(unbounded()),
        }
    }
}

impl Active {
    // Use the same context and history construction for preflight and dispatch.
    // The SDK supplies authoritative options and credentials in both cases.
    pub(super) fn model_request(&self, session_id: SessionId) -> ModelRequest {
        ModelRequest {
            context: InferenceContext {
                session_id,
                run_id: self.id,
                model_call_id: ModelCallId::new(),
                call_kind: CallKind::Primary,
            },
            messages: self.messages.clone(),
            tools: self.tools.clone(),
            options: Value::Null,
            credential: None,
        }
    }

    /// Before the first assignment, size every result of a mutating batch.
    /// Registration cannot change during a run, but its connection can close.
    pub(super) fn admit_batch(
        &self,
        session_id: SessionId,
        registry: &Registry,
        provider: &ModelProvider,
    ) -> Result<(), ProtocolError> {
        if !self.has_mutation() {
            return Ok(());
        }
        self.check_batch(session_id, registry, provider, |_, tool| {
            tool.guarded_bound()
        })
    }

    fn has_mutation(&self) -> bool {
        self.pending_tools.iter().any(|call| {
            matches!(
                self.authorities.get(&call.name).map(|tool| tool.output),
                Some(OutputPolicy::Guarded(contract)) if contract.effect == ToolEffect::Mutation
            )
        })
    }

    fn check_batch(
        &self,
        session_id: SessionId,
        registry: &Registry,
        provider: &ModelProvider,
        mut bound: impl FnMut(&HostToolCall, Authority) -> Result<usize, ProtocolError>,
    ) -> Result<(), ProtocolError> {
        if self.steps >= MAX_MODEL_STEPS {
            return Err(error(
                "step_limit",
                "no continuation step for guarded batch",
            ));
        }
        let mut request = self.model_request(session_id);
        let mut remaining = MAX_FRAME_BYTES;
        for call in &self.pending_tools {
            let tool = *self.authorities.get(&call.name).ok_or_else(unbounded)?;
            let size = bound(call, tool)?;
            if registry
                .route(&call.name, tool.executor_id)
                .is_none_or(|route| route.is_closed())
            {
                return Err(error("executor_lost", "guarded executor unavailable"));
            }
            // Bound placeholder allocation even if every call claims a full frame.
            remaining = remaining.checked_sub(size).ok_or_else(|| {
                error(
                    "provider_request_too_large",
                    "guarded results exceed the continuation frame",
                )
            })?;
            // Output is embedded as JSON (not a quoted string of JSON). Account
            // for the two quotes of a string, or use a single digit for one byte.
            let output = if size == 1 {
                json!(0)
            } else {
                Value::String("x".repeat(size - 2))
            };
            request.messages.push(ModelMessage::ToolResult {
                call_id: call.id.clone(),
                output,
            });
        }
        self.check_continuation(request, provider)
    }

    /// Admission and optional steering must use identical credential bounds.
    pub(super) fn check_continuation(
        &self,
        request: ModelRequest,
        provider: &ModelProvider,
    ) -> Result<(), ProtocolError> {
        // A callback can rotate the selected credential via nested RPC. Holding
        // the slot here would deadlock. NUL costs six JSON bytes per input byte.
        let worst = self
            .config
            .secret_ref
            .as_ref()
            .map(|_| "\0".repeat(MAX_CREDENTIAL_BYTES));
        provider.check_step(&self.config.provider, request, worst.as_deref())
    }
}
