//! External MPP conformance through only the SDK's public API and schema facade.
#[path = "../../../conformance/mpp/auth.rs"]
mod auth;
#[path = "../../../conformance/mpp/lifetime.rs"]
mod lifetime;
#[path = "../../../conformance/mpp/model.rs"]
mod model;
#[path = "../../../conformance/support/provider_gate.rs"]
mod provider_gate;
#[path = "../../../conformance/mpp/support.rs"]
mod support;
