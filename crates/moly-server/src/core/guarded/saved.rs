//! Offline checks on a proposed, already validated assistant batch. A bound
//! vector is input to storage planning, not a reservation or dispatch grant.
use super::*;

impl Active {
    pub(in crate::core) fn saved_batch(
        &self,
        session_id: SessionId,
        registry: &Registry,
        provider: &ModelProvider,
    ) -> Result<Vec<u32>, ProtocolError> {
        // Never size a partially dispatched batch or omit its assistant from MPP.
        if self.expected.is_some()
            || !(1..=32).contains(&self.pending_tools.len())
            || !matches!(self.messages.last(), Some(ModelMessage::Assistant { tool_calls, .. })
                if self.pending_tools.iter().eq(tool_calls))
        {
            return Err(error("invalid_batch", "expected a complete tool batch"));
        }
        let mutation = self.has_mutation();
        let mut bounds = Vec::with_capacity(self.pending_tools.len());
        self.check_batch(session_id, registry, provider, |call, tool| {
            // Preserve v3's stricter guarded-only rule for mutating batches.
            let size = match tool.output {
                OutputPolicy::Bundled(limit) if !mutation => limit,
                _ => tool.guarded_bound()?,
            };
            if !(1..=history::v2::MAX_OUTPUT_BYTES).contains(&size) {
                return Err(error("result_limit", "tool bound exceeds history limit"));
            }
            if matches!(tool.output, OutputPolicy::Guarded(_)) {
                check_reverse(session_id, call, tool.executor_id, size)?;
            }
            bounds.push(size as u32);
            Ok(size)
        })?;
        Ok(bounds)
    }
}

// Use the actual wire DTOs, UUID widths and widest counters. Size the
// compact response with a one-byte placeholder; output is embedded JSON.
fn check_reverse(
    session_id: SessionId,
    call: &HostToolCall,
    executor_id: ExecutorId,
    size: usize,
) -> Result<(), ProtocolError> {
    let lease = ToolLease {
        tool_run_id: ToolRunId::new(),
        executor_id,
        generation: u64::MAX,
    };
    let request = ToolExecute {
        session_id,
        lease: lease.clone(),
        name: call.name.clone(),
        arguments: call.arguments.clone(),
    };
    check_frame(
        Body::Request {
            id: u64::MAX,
            method: "tool.execute".into(),
            params: value(request)?,
        },
        0,
    )?;
    check_frame(
        Body::Response {
            id: u64::MAX,
            result: value(ToolResult {
                lease,
                output: json!(0),
            })?,
        },
        size - 1,
    )
}

fn check_frame(body: Body, extra: usize) -> Result<(), ProtocolError> {
    let bytes = serde_json::to_vec(&Message::new(body))
        .map_err(|_| error("internal", "invalid tool frame"))?;
    if bytes.len() + extra > MAX_FRAME_BYTES {
        return Err(error(
            "tool_frame_limit",
            "tool exchange exceeds frame limit",
        ));
    }
    Ok(())
}

// V2's per-output cap already leaves more than enough space for today's
// response envelope. Exercise this check independently of that tighter cap.
#[test]
fn reverse_response_accounts_for_exactly_one_embedded_result()
-> Result<(), Box<dyn std::error::Error>> {
    let session = SessionId::new();
    let executor = ExecutorId::new();
    let call = HostToolCall {
        id: "id".into(),
        name: "test".into(),
        arguments: json!({}),
    };
    let frame = |size| {
        Message::new(Body::Response {
            id: u64::MAX,
            result: json!({"lease":{"generation":u64::MAX,"executor_id":executor,"tool_run_id":ToolRunId::new()},
            "output":"x".repeat(size)}),
        })
    };
    let available = MAX_FRAME_BYTES + 1 - crate::transport::encode_frame(&frame(0))?.len();
    assert_eq!(
        crate::transport::encode_frame(&frame(available))?.len(),
        MAX_FRAME_BYTES + 1
    );
    assert!(crate::transport::encode_frame(&frame(available + 1)).is_err());
    check_reverse(session, &call, executor, available + 2)?;
    assert_eq!(
        check_reverse(session, &call, executor, available + 3)
            .expect_err("too large")
            .code,
        "tool_frame_limit"
    );
    Ok(())
}
