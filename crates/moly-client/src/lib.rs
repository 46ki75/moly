#![doc = include_str!("../README.md")]

mod client;
mod edit;
mod file;
mod memory;
#[cfg(test)]
mod tests;
mod transport;

pub use client::{
    Client, Error, Events, GuardedTool, Interaction, Preparation, Tool, ToolApproval, Update,
};
pub use file::{FileWorkspace, FileWorkspaceError};
pub use memory::{MemorySnapshot, MemoryWorkspace, WorkspaceError};
/// Shared identities, configuration, events, and protocol error types.
///
/// Re-exported so consumers need not add a separate schema dependency.
pub use moly_protocol as protocol;
