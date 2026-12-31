//! Internal Agent Server host for a single explicitly configured MSSP channel.
//!
//! No configuration discovery, persistence policy, agentic loop or automatic
//! restart. The host must reconcile any uncertain operation and fence work on
//! ownership loss. Channel failure invalidates *all* claims held through it.
//! Exchanges check and monitor the direct child even if its pipes survive.
//! This is not a sandbox: a trusted Store must not delegate its channel.
//!
//! # Runtime requirements
//!
//! Enable Tokio I/O and timers. Windows child pipes run on the blocking
//! pool. Reserve two workers per concurrent Store channel in addition to
//! other blocking work: a pending stdout read (even after dropping an idle
//! monitor) can occupy one while stdin needs another to make progress.
//! The host owns runtime sizing. Store children must not let other processes
//! inherit either pipe. Retirement does not cancel an outstanding blocking
//! syscall: leaked handles can strand workers past retirement, stall a new
//! binding and even prevent runtime shutdown. Budget for overlapping cleanup.
//! Dropping a dispatched request retires the child; it does not roll back a write.
use moly_protocol::{
    SessionId,
    model::ComponentCommand,
    store::{Code, Command, Durability, Grant, HistoryVersion, Protocol, Reply, Response},
};
use serde_json::Value;
use std::time::Duration;

pub mod discovery;
mod process;
use process::Process;

const HANDSHAKE: Duration = Duration::from_secs(3);
const OPERATION: Duration = Duration::from_secs(10);

/// Explicitly resolved trusted binding. Never derive it from stored history.
pub struct Config {
    /// Absolute executable, literal arguments and complete explicit environment.
    /// Environment keys must be distinct under the platform's native rules.
    pub command: ComponentCommand,
    /// Logical namespace within this backend.
    pub namespace: String,
    /// Nonsecret, implementation-specific configuration object.
    pub options: Value,
    /// Require an exact acknowledgment; no downgrade or implicit persistence.
    pub durability: Durability,
}

/// Redacted failures. No child output or configuration values are included.
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum Error {
    /// Invalid launch data or malformed configuration, rejected before launch.
    #[error("invalid Session Store configuration")]
    InvalidConfig,
    /// Local validation failed before dispatch.
    #[error("invalid Session Store request")]
    InvalidRequest,
    /// The child could not be started or the channel was lost.
    #[error("Session Store unavailable")]
    Unavailable,
    /// Unrecognized handshake or policy mismatch.
    #[error("incompatible Session Store")]
    Incompatible,
    /// No further work can use this channel.
    #[error("Session Store channel closed")]
    Closed,
    /// A reply failed framing or semantic checks.
    #[error("invalid Session Store reply")]
    Protocol,
    /// The child did not complete a non-write within the deadline.
    #[error("Session Store timed out")]
    Timeout,
    /// Correlated error with a static code only.
    #[error("Session Store rejected request: {0:?}")]
    Rejected(Code),
    /// An error frame lacks an operation ID or claim. Preserve the code
    /// without inferring nonpublication or continued ownership. Reacquire
    /// and reconcile before continuing.
    #[error("unconfirmed Session Store change ({0:?}); reconcile before continuing")]
    Unconfirmed(Code),
    /// Publication or release is possible. Reconcile; never repeat effects.
    #[error("Session Store outcome uncertain; reconcile before continuing")]
    Uncertain,
}

/// One owned Store process. Only one operation may be outstanding at a time.
pub struct StoreClient {
    process: Option<Process>,
    last_id: u32,
    protocol: Protocol,
    durability: Durability,
}

impl StoreClient {
    /// Launch with MSSP v1 and history v1. See [`Self::launch_with_protocol`].
    pub async fn launch(config: Config, credential: Option<String>) -> Result<Self, Error> {
        Self::launch_with_history(config, credential, HistoryVersion::V1).await
    }

    /// Launch with MSSP v1 and the specified history version. See [`Self::launch_with_protocol`].
    pub async fn launch_with_history(
        config: Config,
        credential: Option<String>,
        history: HistoryVersion,
    ) -> Result<Self, Error> {
        Self::launch_with_protocol(config, credential, Protocol::V1(history)).await
    }

    /// Start an isolated child and pin the MSSP and history versions without fallback.
    /// Send configuration and the optional Store-only credential (never a Provider
    /// credential) only after confirming the role and both versions.
    pub async fn launch_with_protocol(
        config: Config,
        credential: Option<String>,
        protocol: Protocol,
    ) -> Result<Self, Error> {
        let Config {
            command,
            namespace,
            options,
            durability,
        } = config;
        let init = protocol
            .request(
                1,
                Command::Initialize {
                    protocol_version: protocol.number(),
                    history_version: protocol.history().number(),
                },
            )
            .map_err(|_| Error::InvalidConfig)?;
        let configure = protocol
            .request(
                2,
                Command::Configure {
                    namespace,
                    options,
                    credential,
                },
            )
            .map_err(|_| Error::InvalidConfig)?;
        let setup = configure.encode().map_err(|_| Error::InvalidConfig)?;
        let mut child = Process::spawn(&command)?;
        child.bind(&init, &configure, setup, durability).await?;
        Ok(Self {
            process: Some(child),
            last_id: 2,
            protocol,
            durability,
        })
    }

    /// Whether the local binding has been retired. Check after any error,
    /// including a correlated rejection, before using other claims. A true
    /// result invalidates every claim on this channel. False is not proof
    /// of child liveness or ownership.
    pub fn is_closed(&self) -> bool {
        self.process.is_none()
    }

    /// Exchange one data operation using this binding. Local validation errors
    /// and ordinary read or acquisition conflicts leave the channel usable.
    /// Only a successful acquisition grants a claim. A dispatched create,
    /// commit or release without confirmation retires the channel. Cancellation
    /// after dispatch drops the child; treat every claim as lost.
    /// Retain the exact original write and its operation ID until reconciled.
    /// On MSSP v2, use [`Self::acquire_with_capacity`] instead of [`Command::Acquire`].
    pub async fn request(&mut self, command: Command) -> Result<Reply, Error> {
        if matches!(self.protocol, Protocol::V2(_)) && matches!(command, Command::Acquire { .. }) {
            return Err(Error::InvalidRequest);
        }
        self.dispatch(command, |response| match response {
            Response::Standard(reply) => Ok(reply),
            Response::Granted(_) => Err(Error::Protocol),
        })
        .await
    }

    /// Acquire a claim and its session's commit guarantee on MSSP v2.
    /// MSSP v1 returns [`Error::InvalidRequest`] without dispatch. The same
    /// cancellation and channel retirement rules apply as for [`Self::request`].
    pub async fn acquire_with_capacity(&mut self, session_id: SessionId) -> Result<Grant, Error> {
        if !matches!(self.protocol, Protocol::V2(_)) {
            return Err(Error::InvalidRequest);
        }
        self.dispatch(Command::Acquire { session_id }, |response| match response {
            Response::Granted(grant) => Ok(grant),
            Response::Standard(_) => Err(Error::Protocol),
        })
        .await
    }

    async fn dispatch<T>(
        &mut self,
        command: Command,
        extract: impl FnOnce(Response) -> Result<T, Error>,
    ) -> Result<T, Error> {
        if self.is_closed() {
            return Err(Error::Closed);
        }
        if matches!(
            command,
            Command::Initialize { .. } | Command::Configure { .. }
        ) {
            return Err(Error::InvalidRequest);
        }
        let Some(id) = self.last_id.checked_add(1) else {
            self.process.take();
            return Err(Error::Closed);
        };
        let call = self
            .protocol
            .request(id, command)
            .map_err(|_| Error::InvalidRequest)?;
        let bytes = call.encode().map_err(|_| Error::InvalidRequest)?;

        // Own both pipe halves across every await. If this future is dropped
        // mid-frame, neither late replies nor partial writes can cross calls.
        let mut child = self.process.take().ok_or(Error::Closed)?;
        self.last_id = id;
        let result = child
            .exchange(&call, bytes, Some(self.durability), OPERATION)
            .await
            .and_then(extract);
        match result {
            Ok(_)
            | Err(Error::Rejected(
                Code::InvalidParams
                | Code::NotFound
                | Code::InUse
                | Code::AlreadyExists
                | Code::RevisionConflict
                | Code::OperationConflict
                | Code::LimitExceeded,
            )) => {
                self.process = Some(child);
                result
            }
            Err(error) => Err(error),
        }
    }

    /// Wait for idle child exit, unsolicited output or stdout failure. Poll
    /// alongside the host mailbox while idle. Dropping the pending monitor
    /// is safe; completion permanently fences the binding. This cannot detect
    /// a broken stdin alone (check on the next write) or an external lease
    /// loss that a running Store has not signaled.
    pub async fn wait_for_loss(&mut self) -> Error {
        let Some(process) = self.process.as_mut() else {
            return Error::Closed;
        };
        let error = process.wait_for_loss().await;
        self.process.take();
        error
    }

    /// Stop using the process and reap the direct child. This does not prove
    /// release of a remote claim. Release explicitly before normal shutdown.
    /// After retirement, returns [`Error::Closed`] rather than claiming that
    /// best-effort cleanup on cancellation or failure has completed.
    pub async fn close(mut self) -> Result<(), Error> {
        self.process.take().ok_or(Error::Closed)?.stop().await
    }
}
