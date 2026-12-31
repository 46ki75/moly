//! Test adapters for Server internals and their protocol contract.
pub(crate) type Test<T = ()> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

#[path = "../../../conformance/session-store/child.rs"]
pub(crate) mod child;
#[path = "../../../conformance/support/provider_gate.rs"]
pub(crate) mod gate;
#[path = "../../../conformance/session-store/interpreter.rs"]
mod interpreter;

#[path = "../../../conformance/state-transitions/config.rs"]
mod config;
#[path = "../../../conformance/protocol/duplex.rs"]
mod duplex;
#[path = "../../../conformance/protocol/framing.rs"]
mod framing;
#[path = "../../../conformance/protocol/local_transport.rs"]
mod local_transport;
pub(crate) use local_transport::Endpoint;
#[path = "../../../conformance/support/provider_process.rs"]
mod provider_process;
#[path = "../../../conformance/state-transitions/slow_consumer.rs"]
mod slow_consumer;
#[path = "../../../conformance/protocol/trace.rs"]
mod trace;
