//! Semantic Client implementation behind the SDK's public facade.
#[cfg(test)]
#[path = "../../../conformance/protocol/client_lifetime.rs"]
mod client_lifetime;
mod discovery;
pub use discovery::{SavedContinuation, SavedPage};

use crate::transport::{self, Incoming, Peer};
use moly_protocol::{auth::*, *};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    future::Future,
    pin::Pin,
    sync::{Arc, RwLock, Weak},
};
use tokio::{sync::mpsc, task::JoinSet};
use tokio_util::sync::CancellationToken;

/// Recoverable connection, encoding, or Server-operation failure.
///
/// Match [`Error::Remote`] by its machine-readable code, not its message.
/// Connection loss or cancellation of a request future leaves its outcome uncertain;
/// inspect/replay before retrying side effects. Transport internals are not public API.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    /// Opening or using the byte stream failed.
    #[error("stream I/O failed")]
    Io(#[from] std::io::Error),
    /// Invalid framing, encoding, version, or envelope; contains no payload.
    #[error("invalid protocol frame: {0}")]
    Frame(&'static str),
    /// Connection closed, including fail-closed backpressure handling.
    #[error("connection closed")]
    Closed,
    /// The bounded number of outstanding requests was exhausted.
    #[error("outstanding request limit reached")]
    Busy,
    /// This connection has already accepted 4,096 discovery agreements.
    #[error("saved discovery agreement limit reached")]
    DiscoveryLimit,
    /// A background inspection validation task could not finish.
    #[error("saved inspection worker stopped")]
    InspectionWorker,
    /// The Server rejected an operation without necessarily closing the connection.
    #[error(transparent)]
    Remote(#[from] ProtocolError),
    /// Invalid operation parameters or response.
    #[error("unexpected protocol value")]
    Json(#[from] serde_json::Error),
    /// A guarded tool's output bound cannot fit the configured hook's denial.
    /// No registration request was sent.
    #[error("guarded output bound cannot fit an approval denial")]
    DenialTooLarge,
    /// Endpoint was not a compatible Server.
    #[error("incompatible Server handshake")]
    Handshake,
}
#[doc(hidden)]
impl From<transport::Error> for Error {
    fn from(error: transport::Error) -> Self {
        match error {
            transport::Error::Io(error) => Self::Io(error),
            transport::Error::Frame(message) => Self::Frame(message),
            transport::Error::Closed => Self::Closed,
            transport::Error::Busy => Self::Busy,
            transport::Error::Remote(error) => Self::Remote(error),
        }
    }
}
type ToolFuture<T> = Pin<Box<dyn Future<Output = Result<T, ProtocolError>> + Send>>;
type Handler = Arc<Callback>;
type PrepareHandler =
    dyn Fn(ToolExecute, bool) -> ToolFuture<Preparation<PreparedCall>> + Send + Sync;
enum Callback {
    Direct(Box<dyn Fn(Value) -> ToolFuture<Value> + Send + Sync>),
    Prepared(Box<PrepareHandler>),
}

// Only the dispatch future owns this continuation. The hook gets data, never
// the captured state or the authority to substitute a different operation.
struct PreparedCall {
    preview: Option<Value>,
    execute: Box<dyn FnOnce(ToolLease) -> ToolFuture<Value> + Send>,
}
type ApprovalHandler =
    Arc<dyn Fn(ToolExecute, Option<Value>) -> ToolFuture<ToolApproval> + Send + Sync>;
struct ToolSet {
    executor_id: ExecutorId,
    approval: Option<ApprovalHandler>,
    handlers: HashMap<String, Handler>,
}

enum ExecutorUse {
    // Earlier v3 Servers used one connection ID, even for an initial unregister.
    EmptyOrdinary,
    Reserved,
}

#[derive(Default)]
struct ToolRegistry {
    sessions: HashMap<SessionId, ToolSet>,
    // A delayed assignment can outlive any number of replacements, including
    // unregistration. Remember identities, not callbacks, until disconnect.
    issued: HashMap<(SessionId, ExecutorId), ExecutorUse>,
    // Registrations are serialized across clones. Only calls for the affected
    // session wait; the dispatcher and unrelated callbacks must keep running.
    pending: Option<(SessionId, CancellationToken)>,
}
impl ToolRegistry {
    fn finish_registration(&mut self) {
        if let Some((_, finished)) = self.pending.take() {
            finished.cancel();
        }
    }
}
type Tools = Arc<RwLock<ToolRegistry>>;
type InteractionFuture =
    Pin<Box<dyn Future<Output = Result<InteractionOutcome, ProtocolError>> + Send>>;
type InteractionHandler = dyn Fn(InteractionRequest) -> InteractionFuture + Send + Sync;
struct Attempt {
    handler: Option<Weak<InteractionHandler>>,
    cancelled: CancellationToken,
}
#[derive(Default)]
struct AuthRegistry {
    attempts: HashMap<AuthAttemptId, Attempt>,
    closed: bool,
}
type AuthHandlers = Arc<RwLock<AuthRegistry>>;
struct Authenticating {
    registry: AuthHandlers,
    attempt_id: AuthAttemptId,
    peer: Peer,
    pending: bool,
}
impl Drop for Authenticating {
    fn drop(&mut self) {
        if let Some(attempt) = self
            .registry
            .write()
            .expect("auth registry not poisoned")
            .attempts
            .remove(&self.attempt_id)
        {
            attempt.cancelled.cancel();
        }
        if self.pending {
            // Dropping an auth future withdraws presentation authority immediately.
            // Cancel the remote operation best-effort without capturing a Client.
            let peer = self.peer.clone();
            let attempt_id = self.attempt_id;
            if let Ok(runtime) = tokio::runtime::Handle::try_current() {
                runtime.spawn(async move {
                    let result = tokio::time::timeout(
                        std::time::Duration::from_secs(10),
                        peer.request("auth.cancel", json!({"attempt_id": attempt_id})),
                    ).await;
                    if !matches!(result, Ok(Ok(Value::Null))) &&
                        !matches!(result, Ok(Err(transport::Error::Remote(ref error))) if error.code == "not_active") {
                        // If cancellation cannot be delivered/acknowledged, closing
                        // the initiating connection is the Server's cleanup fence.
                        peer.close();
                    }
                });
            } else {
                peer.close();
            }
        }
    }
}
struct Inner {
    peer: Peer,
    tools: Tools,
    auth: AuthHandlers,
    initialized: Initialized,
    discovery: Arc<discovery::Discovery>,
    registration: tokio::sync::Mutex<()>,
}
impl Drop for Inner {
    fn drop(&mut self) {
        self.peer.close();
    }
}
struct Connecting(Option<Peer>);
impl Drop for Connecting {
    fn drop(&mut self) {
        if let Some(peer) = &self.0 {
            peer.close();
        }
    }
}
struct Registering<'a>(Option<&'a Client>);
impl Drop for Registering<'_> {
    fn drop(&mut self) {
        if let Some(client) = self.0 {
            // An interrupted registration has unknown Server authority; never keep
            // potentially mismatched handlers or their captured Client cycles alive.
            client.close();
        }
    }
}
/// Cloneable, concurrent Client sharing one full-duplex Server connection.
///
/// Uses the caller's Tokio runtime and never spawns a Server, discovers configuration,
/// initializes a provider, or installs a tracing subscriber. Dropping the last clone
/// closes only this connection; sessions and runs remain Server-owned. Call
/// [`Client::close`] explicitly to break callback ownership cycles.
#[derive(Clone)]
pub struct Client(Arc<Inner>);
/// One item from the ordered, multiplexed subscription stream.
#[derive(Debug)]
pub enum Update {
    /// Canonical event with session sequence and bounded replay.
    Session(SessionEvent),
    /// Live queue change. Use [`Client::list_pending`] to reconcile missed changes.
    Message(MessageReceipt),
}

/// Bounded event stream for every session subscribed on this connection.
///
/// Keep and drain this receiver while subscribed. Overflow or delivery to a dropped
/// receiver closes the connection instead of silently losing events. Track each
/// session's last sequence and reconnect explicitly to request retained replay.
pub struct Events(mpsc::Receiver<Update>);
impl Events {
    /// Receive the next canonical event; `None` means the connection's dispatcher
    /// has stopped and buffered events have been drained. Canceling this receive
    /// future does not consume a canonical event. Skips live queue receipts.
    pub async fn recv(&mut self) -> Option<SessionEvent> {
        loop {
            if let Update::Session(event) = self.recv_update().await? {
                return Some(event);
            }
        }
    }

    /// Receive canonical events and live queue receipts in arrival order.
    /// Use instead of [`Self::recv`] when tracking messages. Receipts may
    /// arrive before the sending RPC returns and are not replayed by subscribe.
    pub async fn recv_update(&mut self) -> Option<Update> {
        self.0.recv().await
    }
}
/// Local decision for one invocation of a Client-hosted tool.
///
/// See [ordinary](Client::register_tools_with_approval) and
/// [guarded](Client::register_guarded_tools_with_approval) approval. Decisions are not cached.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ToolApproval {
    /// Invoke the registered callback with the original arguments.
    Allow,
    /// Skip the callback and return a correlated `tool_permission_denied` result.
    Deny,
}

/// One Client-owned executable capability. The callback does not own ToolRun state.
pub struct Tool {
    definition: ToolDefinition,
    handler: Handler,
}
impl Tool {
    /// Define an asynchronous hosted tool, automatically bound to the issued lease.
    ///
    /// Callbacks may make nested Client requests; they must not block the runtime.
    /// Return known execution failures as `Ok(json!({"error": {"code": ..., "message": ...}}))`
    /// with sanitized descriptions so the model can recover. `Err(ProtocolError)`
    /// is an RPC failure and terminates the run; the SDK does not reclassify it.
    /// Connection loss aborts callback futures, not already-performed side effects.
    /// Prefer weak captures when referencing a Client from its own callback, or
    /// explicitly call [`Client::close`] to release the registration cycle.
    pub fn new<F, Fut>(definition: ToolDefinition, execute: F) -> Self
    where
        F: Fn(Value) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Value, ProtocolError>> + Send + 'static,
    {
        Self {
            definition,
            handler: Arc::new(Callback::Direct(Box::new(move |arguments| {
                Box::pin(execute(arguments))
            }))),
        }
    }
}
/// Outcome of effect-free preparation for [`GuardedTool::try_prepared`].
pub enum Preparation<P> {
    /// An operation ready for review and possible execution.
    Ready(P),
    /// Recoverable tool output. Supply sanitized JSON within the registered bound.
    Rejected(Value),
}

/// A Client-owned tool with an effect declaration and an output byte bound.
/// Register through [guarded registration](Client::register_guarded_tools)
/// or its [approval variant](Client::register_guarded_tools_with_approval).
pub struct GuardedTool {
    registration: ToolRegistration,
    handler: Handler,
}
impl GuardedTool {
    /// Define a callback with the same execution and failure contract as [`Tool::new`].
    ///
    /// Declare effects honestly. The bound covers both success and recoverable
    /// failure output as compact JSON re-encoded by the Server, not the envelope.
    /// The Server checks the result after execution; it cannot undo side effects.
    pub fn new<F, Fut>(registration: ToolRegistration, execute: F) -> Self
    where
        F: Fn(Value) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Value, ProtocolError>> + Send + 'static,
    {
        Self {
            registration,
            handler: Arc::new(Callback::Direct(Box::new(move |arguments| {
                Box::pin(execute(arguments))
            }))),
        }
    }

    /// Prepare once per assignment and consume that same value at most once.
    ///
    /// `prepare` receives a copy of the assignment. It and `preview` must have no
    /// effects. When approval is configured, `preview` derives local review data
    /// from a shared borrow of the preparation. Neither this data nor the decision
    /// can replace the value passed to `execute` with the original lease.
    ///
    /// Own an immutable snapshot in `P`. Even without a hook, `execute` must
    /// revalidate external state (e.g. path, version and contents) immediately
    /// before acting. The SDK checks registration, not that state. Denial, faults
    /// or abandonment drop unconsumed state; do not execute on drop. As with
    /// [`Tool::new`], a `ProtocolError` fails the RPC and there is no retry.
    /// Use [`Self::try_prepared`] for recoverable preparation failures.
    pub fn prepared<P, F, Fut, V, E, Run>(
        registration: ToolRegistration,
        prepare: F,
        preview: V,
        execute: E,
    ) -> Self
    where
        P: Send + 'static,
        F: Fn(ToolExecute) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<P, ProtocolError>> + Send + 'static,
        V: Fn(&P) -> Value + Send + Sync + 'static,
        E: Fn(P, ToolLease) -> Run + Send + Sync + 'static,
        Run: Future<Output = Result<Value, ProtocolError>> + Send + 'static,
    {
        Self::try_prepared(
            registration,
            move |request| {
                let pending = prepare(request);
                async move { pending.await.map(Preparation::Ready) }
            },
            preview,
            execute,
        )
    }

    /// Like [`Self::prepared`], but preparation can reject a correctable request.
    ///
    /// After rechecking registration, the SDK returns [`Preparation::Rejected`]
    /// as ordinary tool output with the original lease, without calling `preview`,
    /// approval, or `execute`. The Server enforces the same output bound.
    /// `Err(ProtocolError)` still fails the RPC and terminates the run.
    pub fn try_prepared<P, F, Fut, V, E, Run>(
        registration: ToolRegistration,
        prepare: F,
        preview: V,
        execute: E,
    ) -> Self
    where
        P: Send + 'static,
        F: Fn(ToolExecute) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Preparation<P>, ProtocolError>> + Send + 'static,
        V: Fn(&P) -> Value + Send + Sync + 'static,
        E: Fn(P, ToolLease) -> Run + Send + Sync + 'static,
        Run: Future<Output = Result<Value, ProtocolError>> + Send + 'static,
    {
        let callbacks = Arc::new((preview, execute));
        let prepare = move |request, review: bool| -> ToolFuture<Preparation<PreparedCall>> {
            let pending = prepare(request);
            let callbacks = callbacks.clone();
            Box::pin(async move {
                let state = match pending.await? {
                    Preparation::Ready(state) => state,
                    Preparation::Rejected(output) => return Ok(Preparation::Rejected(output)),
                };
                let (preview, _) = &*callbacks;
                Ok(Preparation::Ready(PreparedCall {
                    preview: review.then(|| preview(&state)),
                    execute: Box::new(move |lease| Box::pin((callbacks.1)(state, lease))),
                }))
            })
        };
        Self {
            registration,
            handler: Arc::new(Callback::Prepared(Box::new(prepare))),
        }
    }
}
const REGISTER: &str = "tools.register";
const REGISTER_GUARDED: &str = "tools.register_guarded";
/// A headless application's asynchronous presentation callback for one auth attempt.
///
/// The SDK binds the response to the request identity. `Opened` means presented,
/// not authenticated. Do not log URLs or launch shell commands. A handler may issue
/// nested requests on the same Client. Unlike persistent tool registrations, auth
/// registrations are weak and scoped to [`Client::authenticate`]; capturing a Client
/// does not leave a registry ownership cycle after completion or cancellation.
pub struct Interaction {
    handler: Arc<InteractionHandler>,
}
impl Interaction {
    /// Define presentation policy without installing it globally on the connection.
    pub fn new<F, Fut>(present: F) -> Self
    where
        F: Fn(InteractionRequest) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<InteractionOutcome, ProtocolError>> + Send + 'static,
    {
        Self {
            handler: Arc::new(move |request| Box::pin(present(request))),
        }
    }
}
impl Client {
    /// Connect to an existing local Server and verify its role and protocol version.
    ///
    /// Endpoints are filesystem paths on Unix and named-pipe names (without the
    /// `\\.\pipe\` prefix) on Windows. No Server is spawned and no config is resolved.
    /// Requires Tokio I/O and timers. Apply a caller-selected deadline with
    /// [`tokio::time::timeout`]; canceling this future closes any partial connection.
    pub async fn connect(endpoint: &str) -> Result<(Self, Events), Error> {
        let stream = transport::local::connect(endpoint)
            .await
            .map_err(transport::Error::from)?;
        Self::from_stream(stream).await
    }
    /// Attach using an owned, full-duplex Tokio byte stream with the same handshake.
    ///
    /// The caller supplies transport security. No reconnect, retries, or implicit
    /// deadline are installed. Canceling establishment closes the partial connection.
    pub async fn from_stream<S>(stream: S) -> Result<(Self, Events), Error>
    where
        S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
    {
        let (peer, mut inbox) = Peer::spawn(stream);
        // Cancellation of the handshake must also stop the detached dispatcher.
        let mut connecting = Connecting(Some(peer.clone()));
        let tools: Tools = Arc::default();
        let handlers = tools.clone();
        let auth: AuthHandlers = Arc::default();
        let interactions = auth.clone();
        let dispatcher = peer.clone();
        let (events_tx, events_rx) = mpsc::channel(2048);
        tokio::spawn(async move {
            let mut requests = JoinSet::new();
            loop {
                tokio::select! {
                    biased;
                    _ = dispatcher.closed() => break,
                    Some(_) = requests.join_next(), if !requests.is_empty() => {},
                    incoming = inbox.recv() => match incoming {
                        None => break,
                        Some(Incoming::Event { event, params }) => {
                            let update = match event.as_str() {
                                "session.event" => serde_json::from_value(params).map(Update::Session),
                                "message.event" => serde_json::from_value(params).map(Update::Message),
                                _ => continue,
                            };
                            let Ok(update) = update else { break; };
                            if events_tx.try_send(update).is_err() { break; }
                        }
                        Some(Incoming::Request { id, method, params }) => {
                            if requests.len() >= 128 { break; }
                            let peer = dispatcher.clone();
                            let handlers = handlers.clone();
                            let interactions = interactions.clone();
                            requests.spawn(async move {
                                let result = if method == "interaction.request" {
                                    interact(&interactions, params).await
                                } else {
                                    execute(&peer, &handlers, &method, params).await
                                };
                                let _ = peer.respond(id, result).await;
                            });
                        }
                    }
                }
            }
            dispatcher.close();
            close_auth(&interactions);
            close_tools(&handlers);
            // Dropping JoinSet aborts callbacks on connection loss, not external side effects.
        });
        let handshake = peer
            .request("initialize", json!({"protocol_version":SERVER_VERSION}))
            .await;
        let initialized: Initialized = match handshake.and_then(|value| {
            serde_json::from_value(value).map_err(|_| transport::Error::Frame("invalid handshake"))
        }) {
            Ok(value) => value,
            Err(error) => {
                peer.close();
                return Err(error.into());
            }
        };
        if initialized.role != "server" || initialized.protocol_version != SERVER_VERSION {
            peer.close();
            return Err(Error::Handshake);
        }
        connecting.0.take();
        Ok((
            Self(Arc::new(Inner {
                peer,
                tools,
                auth,
                initialized,
                discovery: Arc::default(),
                registration: tokio::sync::Mutex::new(()),
            })),
            Events(events_rx),
        ))
    }
    /// Connected authority, verified rather than inferred from endpoint metadata.
    pub fn server_id(&self) -> ServerId {
        self.0.initialized.server_id
    }
    /// Disconnect all clones and release callbacks without requesting run cancellation.
    ///
    /// A run relying on this connection's executor can fail with `executor_lost`.
    /// Call explicitly if a callback captures a clone of this Client (an Arc cycle).
    pub fn close(&self) {
        self.0.peer.close();
        close_auth(&self.0.auth);
        close_tools(&self.0.tools);
    }
    /// Wait until this connection is marked closed, without polling.
    ///
    /// This does not wait for task destruction or acknowledge Server-side cleanup,
    /// and does not consume buffered [`Events`]. Canceling this wait has no effect.
    pub async fn closed(&self) {
        self.0.peer.closed().await;
    }
    /// Typed escape hatch for protocol extensions; does not expose wire peer types.
    ///
    /// Canceling the future releases its correlation slot, but cannot retract an
    /// already-sent command. Apply deadlines at the call site and do not blindly
    /// retry side effects after a lost response.
    ///
    /// The four saved discovery v1 methods are reserved. Use
    /// [Client::list_saved] and [Client::inspect_saved] for negotiated access.
    ///
    /// Raw tool registrations require a session ID and follow the same fencing
    /// and acknowledgment rules as typed registrations. Success retires that
    /// session's callbacks without installing any. Use [`Client::register_tools`]
    /// or [`Client::register_guarded_tools`] to supply callbacks.
    pub async fn request<T: DeserializeOwned>(
        &self,
        method: &str,
        params: impl Serialize,
    ) -> Result<T, Error> {
        if discovery::reserved(method) {
            return Err(Error::Frame("use typed saved discovery"));
        }
        let params = serde_json::to_value(params)?;
        let result = match method {
            REGISTER | REGISTER_GUARDED => {
                let target = SessionRef::deserialize(&params)?;
                self.replace_tools(target.session_id, method, params, HashMap::new(), None)
                    .await?
                    .1
            }
            _ => self.0.peer.request(method, params).await?,
        };
        Ok(serde_json::from_value(result)?)
    }
    /// Read the active resolved snapshot, never credential values.
    pub async fn config(&self) -> Result<ConfigSnapshot, Error> {
        self.request("config.get", Value::Null).await
    }
    /// Validate a fully resolved snapshot without changing the active revision.
    pub async fn validate_config(&self, config: &ResolvedConfig) -> Result<(), Error> {
        self.request("config.validate", config).await
    }
    /// Apply a compare-and-swap resolved configuration update.
    pub async fn apply_config(
        &self,
        base_revision: u64,
        config: ResolvedConfig,
    ) -> Result<ConfigSnapshot, Error> {
        self.request(
            "config.apply",
            ConfigApply {
                base_revision,
                config,
            },
        )
        .await
    }
    /// Populate the initial memory-only generic SecretStore over trusted local IPC.
    pub async fn put_secret(&self, key: &str, secret: &str) -> Result<(), Error> {
        self.request("secret.put", json!({"key":key, "value":secret}))
            .await
    }
    /// Perform an explicit Provider auth operation pinned to a config revision.
    ///
    /// Use a fresh attempt ID. An optional callback is installed before sending the
    /// command, and only a matching live `Login` can invoke it. Headless/default
    /// Clients return `interaction_unavailable`. No implicit human-login deadline,
    /// browser launch, process management, configuration, or persistence is provided.
    /// The callback is removed on every exit; dropping this future also aborts its
    /// callback futures and sends best-effort `auth.cancel`. For confirmed cancellation,
    /// call [`Client::cancel_auth`] concurrently and await this operation's terminal
    /// response. Lost responses remain uncertain; inspect status rather than retrying.
    pub async fn authenticate(
        &self,
        command: AuthCommand,
        interaction: Option<Interaction>,
    ) -> Result<AuthStatus, Error> {
        let attempt_id = command.attempt_id;
        {
            let mut registry = self.0.auth.write().expect("auth registry not poisoned");
            if registry.closed {
                return Err(Error::Closed);
            }
            if registry.attempts.contains_key(&attempt_id) {
                return Err(
                    ProtocolError::new("invalid_params", "auth attempt already active").into(),
                );
            }
            registry.attempts.insert(
                attempt_id,
                Attempt {
                    handler: if command.operation == AuthOperation::Login {
                        interaction
                            .as_ref()
                            .map(|interaction| Arc::downgrade(&interaction.handler))
                    } else {
                        None
                    },
                    cancelled: CancellationToken::new(),
                },
            );
        }
        let mut guard = Authenticating {
            registry: self.0.auth.clone(),
            attempt_id,
            peer: self.0.peer.clone(),
            pending: true,
        };
        let result = self.request::<AuthStatus>("provider.auth", command).await;
        guard.pending = false;
        // The operation owns the strong callback; the registry never does. Keep it
        // alive across the RPC even when the compiler can see no further use.
        drop(interaction);
        match result {
            Ok(status) if status.attempt_id != attempt_id => {
                self.close();
                Err(Error::Frame("mismatched auth attempt"))
            }
            result => result,
        }
    }
    /// Cancel an auth operation on this same connection, not an unrelated run.
    ///
    /// Await the original auth response as well: this acknowledgment alone does not
    /// establish whether completion won the race or recover a lost auth result.
    /// Once the cancel RPC returns, matching presentation callbacks are withdrawn,
    /// while the original auth request remains pending until its terminal response.
    pub async fn cancel_auth(&self, attempt_id: AuthAttemptId) -> Result<(), Error> {
        let result = self.request("auth.cancel", AuthCancel { attempt_id }).await;
        if let Some(attempt) = self
            .0
            .auth
            .write()
            .expect("auth registry not poisoned")
            .attempts
            .get_mut(&attempt_id)
        {
            attempt.handler = None;
            attempt.cancelled.cancel();
        }
        result
    }
    /// Allocate a session independent of this connection's lifetime.
    pub async fn create_session(&self) -> Result<SessionId, Error> {
        Ok(self
            .request::<SessionRef>("session.create", Value::Null)
            .await?
            .session_id)
    }
    /// Atomically replay events after `after_seq` and attach to live events.
    ///
    /// Returns the live head at attachment. Events may arrive before this response.
    /// Replay can redeliver events and is bounded by Server retention; track sequence
    /// numbers per session. Re-subscribing replaces this connection's subscription.
    pub async fn subscribe(&self, session_id: SessionId, after_seq: u64) -> Result<u64, Error> {
        #[derive(serde::Deserialize)]
        struct Head {
            live_head: u64,
        }
        Ok(self
            .request::<Head>(
                "subscribe",
                Subscribe {
                    session_id,
                    after_seq,
                },
            )
            .await?
            .live_head)
    }
    /// Stop future event delivery without canceling the session or run.
    /// Events already queued locally or in transit may still be received.
    pub async fn unsubscribe(&self, session_id: SessionId) -> Result<(), Error> {
        self.request("unsubscribe", SessionRef { session_id }).await
    }
    /// Submit a user message and authorize Server-owned inference.
    pub async fn start_run(&self, session_id: SessionId, message: String) -> Result<RunId, Error> {
        #[derive(serde::Deserialize)]
        struct Started {
            run_id: RunId,
        }
        Ok(self
            .request::<Started>(
                "run.start",
                RunStart {
                    session_id,
                    message,
                },
            )
            .await?
            .run_id)
    }
    /// Submit steering or a separate follow-up. Idle untargeted input starts
    /// immediately. A lost acknowledgment is ambiguous; never blindly resend.
    /// Older Servers return `unknown_method`; there is no fallback to run.start.
    pub async fn send_message(&self, request: MessageSend) -> Result<MessageReceipt, Error> {
        let session = request.session_id;
        let targeted = request.expected_run_id.is_some();
        let receipt: MessageReceipt = self.request("message.send", request).await?;
        // Targeted sends require an active run, so cannot deliver immediately.
        let accepted = match receipt.state {
            MessageState::Queued => true,
            MessageState::Delivered { .. } => !targeted,
            _ => false,
        };
        if receipt.session_id != session || !accepted {
            return Err(Error::Frame("invalid message acknowledgment"));
        }
        Ok(receipt)
    }

    /// Inspect eligible and held input and recent queue transitions atomically.
    /// After cancellation or failure, explicitly discard held input and submit
    /// a fresh request only if further work is intended.
    pub async fn list_pending(&self, session_id: SessionId) -> Result<PendingMessages, Error> {
        let snapshot: PendingMessages = self
            .request("message.list_pending", SessionRef { session_id })
            .await?;
        // Never advance a reconciliation cursor past missing or foreign receipts.
        let expected = (1..=snapshot.revision)
            .rev()
            .take(RETAINED_MESSAGE_RECEIPTS);
        let revisions = snapshot
            .recent
            .iter()
            .rev()
            .map(|r| (r.session_id, r.revision));
        if !revisions.eq(expected.map(|n| (session_id, n))) {
            return Err(Error::Frame("inconsistent message receipt history"));
        }
        Ok(snapshot)
    }

    /// Discard one pending message. Delivery winning the race returns
    /// `not_pending`; neither outcome cancels a run or rolls back tools.
    pub async fn cancel_message(
        &self,
        session_id: SessionId,
        message_id: MessageId,
    ) -> Result<(), Error> {
        self.request(
            "message.cancel",
            MessageCancel {
                session_id,
                message_id,
            },
        )
        .await
    }

    /// Request a terminal cancellation transition for exactly this active run.
    pub async fn cancel_run(&self, session_id: SessionId, run_id: RunId) -> Result<(), Error> {
        self.request("run.cancel", RunCancel { session_id, run_id })
            .await
    }
    /// Replace this connection's tools for a session; an empty list unregisters them.
    ///
    /// Calls execute without an approval hook, even if the previous registration
    /// used [`Client::register_tools_with_approval`].
    ///
    /// The Server rejects changes during an active run. Registration is serialized
    /// across clones. Reverse calls for this session await the outcome: acceptance
    /// publishes the new callbacks; rejection preserves the previous set. An
    /// interrupted or undecodable registration closes the uncertain connection.
    /// Replacement callbacks require a fresh ExecutorId; a peer reusing an
    /// earlier ID cannot distinguish delayed assignments, so the SDK closes.
    /// This replaces guarded tools too. Never offer the same mutation here.
    pub async fn register_tools(
        &self,
        session_id: SessionId,
        tools: Vec<Tool>,
    ) -> Result<ExecutorId, Error> {
        self.register_ordinary(session_id, tools, None).await
    }

    /// Like [`Client::register_tools`], but consult an application hook before each
    /// invocation of any tool in this registration. Other executors are unaffected.
    ///
    /// This uses ordinary registration, not [`Client::register_guarded_tools`].
    /// The hook receives a copy of the request, including sensitive, untrusted
    /// arguments. Only [`ToolApproval::Allow`] permits execution. A hook error is
    /// an RPC failure, not a denial; return only sanitized [`ProtocolError`]s.
    /// The SDK rechecks the registration after the hook returns. This does not
    /// validate tool inputs, state outside the SDK, or whether the run is still
    /// active: Server cancellation and timeout do not recall a dispatched request.
    ///
    /// Like [`Tool::new`] callbacks, hooks may issue nested requests, must not
    /// block the runtime, and should avoid strong captures of this Client.
    pub async fn register_tools_with_approval<F, Fut>(
        &self,
        session_id: SessionId,
        tools: Vec<Tool>,
        approve: F,
    ) -> Result<ExecutorId, Error>
    where
        F: Fn(ToolExecute) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<ToolApproval, ProtocolError>> + Send + 'static,
    {
        let approval: ApprovalHandler = Arc::new(move |request, _| Box::pin(approve(request)));
        self.register_ordinary(session_id, tools, Some(approval))
            .await
    }

    async fn register_ordinary(
        &self,
        session_id: SessionId,
        tools: Vec<Tool>,
        approval: Option<ApprovalHandler>,
    ) -> Result<ExecutorId, Error> {
        let (definitions, handlers) = tools
            .into_iter()
            .map(|tool| {
                let name = tool.definition.name.clone();
                (tool.definition, (name, tool.handler))
            })
            .unzip();
        let params = serde_json::to_value(ToolsRegister {
            session_id,
            tools: definitions,
        })?;
        Ok(self
            .replace_tools(session_id, REGISTER, params, handlers, approval)
            .await?
            .0)
    }
    /// Replace this connection's entire tool set for a session with guarded tools.
    ///
    /// Shares serialization and callback lifetime with [`Client::register_tools`].
    /// This replaces any previous approval hook and runs without one.
    /// Even an empty set requires `guarded: true` and a fresh executor ID. An
    /// ambiguous success closes the connection. Unsupported Servers return
    /// [`Error::Remote`] with `unknown_method`; the previous set stays registered
    /// and the SDK never falls back to ordinary registration.
    pub async fn register_guarded_tools(
        &self,
        session_id: SessionId,
        tools: Vec<GuardedTool>,
    ) -> Result<ExecutorId, Error> {
        self.register_guarded(session_id, tools, None).await
    }

    /// Like [`Client::register_guarded_tools`], with the same per-call policy as
    /// [`Client::register_tools_with_approval`]. Never falls back to ordinary tools.
    ///
    /// The hook receives the assignment and an isolated preview for prepared
    /// operations, or `None` for [`GuardedTool::new`]. Rejected preparations skip
    /// the hook. Treat inputs as sensitive and untrusted. Only [`ToolApproval::Allow`]
    /// permits execution.
    /// Every output bound must fit the denial result, otherwise registration
    /// fails locally with [`Error::DenialTooLarge`] and the old set stays active.
    pub async fn register_guarded_tools_with_approval<F, Fut>(
        &self,
        session_id: SessionId,
        tools: Vec<GuardedTool>,
        approve: F,
    ) -> Result<ExecutorId, Error>
    where
        F: Fn(ToolExecute, Option<Value>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<ToolApproval, ProtocolError>> + Send + 'static,
    {
        let size = serde_json::to_vec(&denial())?.len() as u64;
        if tools
            .iter()
            .any(|tool| tool.registration.max_output_bytes < size)
        {
            return Err(Error::DenialTooLarge);
        }
        let approval: ApprovalHandler =
            Arc::new(move |request, preview| Box::pin(approve(request, preview)));
        self.register_guarded(session_id, tools, Some(approval))
            .await
    }

    async fn register_guarded(
        &self,
        session_id: SessionId,
        tools: Vec<GuardedTool>,
        approval: Option<ApprovalHandler>,
    ) -> Result<ExecutorId, Error> {
        let (registrations, handlers) = tools
            .into_iter()
            .map(|tool| {
                let name = tool.registration.definition.name.clone();
                (tool.registration, (name, tool.handler))
            })
            .unzip();
        let params = serde_json::to_value(ToolsRegisterGuarded {
            session_id,
            tools: registrations,
        })?;
        Ok(self
            .replace_tools(session_id, REGISTER_GUARDED, params, handlers, approval)
            .await?
            .0)
    }
    async fn replace_tools(
        &self,
        session_id: SessionId,
        method: &str,
        params: Value,
        handlers: HashMap<String, Handler>,
        approval: Option<ApprovalHandler>,
    ) -> Result<(ExecutorId, Value), Error> {
        let _registration = self.0.registration.lock().await;
        let mut registering = Registering(Some(self));
        {
            let mut registry = self.0.tools.write().expect("tool registry not poisoned");
            if self.0.peer.is_closed() {
                return Err(Error::Closed);
            }
            registry.pending = Some((session_id, CancellationToken::new()));
        }
        let guarded = method == REGISTER_GUARDED;
        // A raw registration can be nonempty even though it installs no callbacks.
        let ordinary_removal = !guarded && params["tools"].as_array().is_some_and(Vec::is_empty);
        let result = self
            .0
            .peer
            .request(method, params)
            .await
            .map_err(Error::from);
        let result = match result {
            Ok(reply) if guarded && reply.get("guarded").and_then(Value::as_bool) != Some(true) => {
                return Err(Error::Frame("unconfirmed guarded registration"));
            }
            // Require a named field: Serde can also decode structs from arrays.
            Ok(reply) => {
                let id = reply
                    .get("executor_id")
                    .ok_or(Error::Frame("missing executor id"))?;
                Ok((ExecutorId::deserialize(id)?, reply))
            }
            // Remote rejection or a local failure before transmission: no commit.
            Err(error @ (Error::Remote(_) | Error::Busy | Error::Frame(_))) => Err(error),
            Err(error) => return Err(error),
        };
        let mut retired = None;
        let mut registry = self.0.tools.write().expect("tool registry not poisoned");
        if self.0.peer.is_closed() {
            return Err(Error::Closed);
        }
        if let Ok((executor_id, _)) = result {
            let key = (session_id, executor_id);
            if ordinary_removal {
                // Never clear earlier authority, even across unregistration.
                registry
                    .issued
                    .entry(key)
                    .or_insert(ExecutorUse::EmptyOrdinary);
            } else {
                match registry.issued.insert(key, ExecutorUse::Reserved) {
                    None => {}
                    Some(ExecutorUse::EmptyOrdinary) if !guarded => {}
                    Some(_) => return Err(Error::Frame("reused executor id")),
                }
            }
            retired = registry.sessions.remove(&session_id);
            if !handlers.is_empty() {
                registry.sessions.insert(
                    session_id,
                    ToolSet {
                        executor_id,
                        approval,
                        handlers,
                    },
                );
            }
        }
        registry.finish_registration();
        registering.0.take();
        drop(registry);
        drop(retired);
        result
    }
}
fn close_tools(handlers: &Tools) {
    let mut registry = handlers.write().expect("tool registry not poisoned");
    registry.finish_registration();
    registry.issued = HashMap::new();
    // A captured value's destructor can itself call Client::close.
    let retired = std::mem::take(&mut registry.sessions);
    drop(registry);
    drop(retired);
}
fn close_auth(handlers: &AuthHandlers) {
    let mut registry = handlers.write().expect("auth registry not poisoned");
    registry.closed = true;
    for (_, attempt) in registry.attempts.drain() {
        attempt.cancelled.cancel();
    }
}
async fn interact(handlers: &AuthHandlers, params: Value) -> Result<Value, ProtocolError> {
    let request: InteractionRequest = serde_json::from_value(params)
        .map_err(|_| ProtocolError::new("invalid_params", "invalid interaction request"))?;
    let attempt_id = request.attempt_id;
    let unavailable =
        || ProtocolError::new("interaction_unavailable", "no live Client interaction");
    let (handler, cancelled) = {
        let registry = handlers.read().expect("auth registry not poisoned");
        let attempt = registry.attempts.get(&attempt_id).ok_or_else(unavailable)?;
        let handler = attempt
            .handler
            .as_ref()
            .and_then(Weak::upgrade)
            .ok_or_else(unavailable)?;
        (handler, attempt.cancelled.clone())
    };
    let outcome = tokio::select! {
        biased;
        _ = cancelled.cancelled() => return Err(unavailable()),
        result = handler(request) => result?,
    };
    if cancelled.is_cancelled() {
        return Err(unavailable());
    }
    serde_json::to_value(InteractionResponse {
        attempt_id,
        outcome,
    })
    .map_err(|_| ProtocolError::new("internal", "cannot serialize interaction outcome"))
}
async fn execute(
    peer: &Peer,
    handlers: &Tools,
    method: &str,
    params: Value,
) -> Result<Value, ProtocolError> {
    if method != "tool.execute" {
        return Err(ProtocolError::new(
            "unknown_method",
            "unknown reverse method",
        ));
    }
    let request: ToolExecute = serde_json::from_value(params)
        .map_err(|_| ProtocolError::new("invalid_params", "invalid tool request"))?;
    let (handler, approval) = resolve_tool(peer, handlers, &request).await?;
    // Both preparation and a prompt can outlive the registration. Re-resolve
    // after each, without holding the registry lock across application code.
    let recheck = async || {
        let (current, policy) = resolve_tool(peer, handlers, &request).await?;
        if !Arc::ptr_eq(&handler, &current) {
            return Err(stale_lease());
        }
        Ok(policy)
    };
    let decide = async |policy: Option<ApprovalHandler>, preview| {
        let Some(approve) = policy else {
            return Ok::<_, ProtocolError>(ToolApproval::Allow);
        };
        let pending = approve(request.clone(), preview);
        drop(approve);
        let decision = pending.await?;
        recheck().await?;
        Ok(decision)
    };
    let output = match handler.as_ref() {
        Callback::Direct(run) => match decide(approval, None).await? {
            ToolApproval::Allow => run(request.arguments).await?,
            ToolApproval::Deny => denial(),
        },
        Callback::Prepared(prepare) => {
            // A stalled preparation must not retain a retired hook. Get it
            // from the same confirmed registration only when ready to review.
            let review = approval.is_some();
            drop(approval);
            let preparation = prepare(request.clone(), review).await?;
            let policy = recheck().await?;
            match preparation {
                Preparation::Rejected(output) => output,
                Preparation::Ready(call) => match decide(policy, call.preview).await? {
                    ToolApproval::Allow => (call.execute)(request.lease.clone()).await?,
                    ToolApproval::Deny => denial(),
                },
            }
        }
    };
    serde_json::to_value(ToolResult {
        lease: request.lease,
        output,
    })
    .map_err(|_| ProtocolError::new("internal", "cannot serialize tool output"))
}

fn denial() -> Value {
    json!({"error": {
        "code": "tool_permission_denied", "message": "Tool execution denied"
    }})
}

fn stale_lease() -> ProtocolError {
    ProtocolError::new("stale_lease", "obsolete Client executor")
}

async fn resolve_tool(
    peer: &Peer,
    handlers: &Tools,
    request: &ToolExecute,
) -> Result<(Handler, Option<ApprovalHandler>), ProtocolError> {
    let unavailable = || ProtocolError::new("unknown_tool", "no matching Client tool");
    loop {
        let finished = {
            let registry = handlers.read().expect("tool registry not poisoned");
            // The transport can close before dispatcher cleanup retires the set.
            if peer.is_closed() {
                return Err(unavailable());
            }
            match &registry.pending {
                Some((id, signal)) if *id == request.session_id => signal.clone(),
                _ => {
                    let set = registry
                        .sessions
                        .get(&request.session_id)
                        .ok_or_else(unavailable)?;
                    if set.executor_id != request.lease.executor_id {
                        return Err(stale_lease());
                    }
                    let handler = set.handlers.get(&request.name).ok_or_else(unavailable)?;
                    return Ok((handler.clone(), set.approval.clone()));
                }
            }
        };
        // The signal carries no authority: recheck closure, registration and lease.
        finished.cancelled().await;
    }
}
