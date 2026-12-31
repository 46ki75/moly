#![cfg_attr(not(target_family = "wasm"), doc = include_str!("../README.md"))]
#![cfg_attr(
    target_family = "wasm",
    doc = "Portable Client configuration only. No native Agent Server connection."
)]

pub mod profile;

#[cfg(not(target_family = "wasm"))]
mod client;
#[cfg(not(target_family = "wasm"))]
mod edit;
#[cfg(not(target_family = "wasm"))]
mod file;
#[cfg(not(target_family = "wasm"))]
mod memory;
#[cfg(all(test, not(target_family = "wasm")))]
mod tests;
#[cfg(not(target_family = "wasm"))]
mod transport;

#[cfg(not(target_family = "wasm"))]
pub use client::{
    Client, Error, Events, GuardedTool, Interaction, Preparation, SavedContinuation, SavedPage,
    Tool, ToolApproval, Update,
};
#[cfg(not(target_family = "wasm"))]
pub use file::{FileWorkspace, FileWorkspaceError};
#[cfg(not(target_family = "wasm"))]
pub use memory::{MemorySnapshot, MemoryWorkspace, WorkspaceError};
/// Shared identities, configuration, events, and protocol error types.
///
/// Re-exported so consumers need not add a separate schema dependency.
#[cfg(not(target_family = "wasm"))]
pub use moly_protocol as protocol;
