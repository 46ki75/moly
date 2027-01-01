# Moly Agent Client SDK

Experimental Rust SDK for connecting to an existing Agent Server. Agent Server-backed
CLI operations use this library. Agent Server is the component name; `moly-server`
and existing Rust/wire identifiers remain unchanged for compatibility. Older Server
terminology aliases Agent Server. Direct Provider access uses the separate
[`moly-provider-client`](../moly-provider-client/README.md) MPP SDK instead. Available as a workspace/path dependency; not published or a stable
Rust API yet. Wire compatibility is a separate contract.

Contributors must read [CONTRIBUTING.md](../../CONTRIBUTING.md) before making changes.

The native surface includes the portable [profile catalog](#profile-catalog),
`Client`, `Events`, `Update`, `Tool`, `GuardedTool`, `Preparation`,
`ToolApproval`, `Interaction`, `Error`, the `protocol` schema re-export, and
`MemoryWorkspace`, `MemorySnapshot` and `WorkspaceError` for optional
[in-memory editing](#in-memory-editing), plus `FileWorkspace` and
`FileWorkspaceError` for [selected-file editing](#selected-file-editing).
[Read-only discovery](#read-only-saved-discovery) adds `SavedPage` and
`SavedContinuation` for compatible Agent Servers.
JSONL framing, correlation, IPC
types and dispatch tasks stay private.

The SDK never imports Agent Server code, launches processes, discovers configuration,
connects directly to Providers, installs tracing subscribers, or owns the agentic
loop or authoritative agent state. Session Store access remains Agent Server-only;
the bundled Agent Server can opt in to read-only discovery, not save/resume.

## Profile catalog

`profile::Catalog::parse` accepts at most 64 KiB of in-memory UTF-8 JSON.
`Catalog::names` lists the names in byte order. On WebAssembly targets only
the portable `profile` module is available. See [browser WASM](#browser-wasm)
for the JavaScript facade.

```json
{
  "work": {
    "provider": "gateway",
    "model": "family/model",
    "sessionStore": "workspace",
    "credentialStore": "account",
    "credentialRef": "work-api-key"
  }
}
```

A catalog is a nonempty object of named profiles. Only `credentialRef` can be
omitted. Names, backend identifiers and references are case-sensitive,
1–64 ASCII letters, digits, hyphens or underscores. Models are nonblank UTF-8
strings of at most 256 bytes without control characters. Unknown fields,
duplicates, nulls and invalid unselected entries reject the entire catalog.
No inheritance, ambient expansion or default profile is implied.

Use only nonsecret labels. There are no fields for keys, OAuth state,
commands, history or upstream continuation IDs; validation cannot recognize a
secret disguised as a model name. Parsing neither grants access to a backend
nor checks that it exists. Do not forward the catalog as Provider options.

Resolve one exact name only after choosing the input source. Do not merge
individual settings from the environment or another entry. An explicit name
that is invalid or unavailable is an error even if `default` exists.

```rust
use moly_client::profile::Catalog;

# fn main() -> Result<(), moly_client::profile::Error> {
# let input = r#"{"work":{"provider":"gateway","model":"family/model","sessionStore":"workspace","credentialStore":"account","credentialRef":"work-api-key"}}"#;
let profiles = Catalog::parse(input)?;
let selected = profiles.resolve("work")?;
assert_eq!(selected.provider(), "gateway");
assert_eq!(selected.credential_ref(), Some("work-api-key"));
# Ok(())
# }
```

A selection is a request, not a grant. Keep each credential reference scoped
to its approved profile, Provider and credential store. Never interpret a
label as a native command, URL, file, environment variable or global secret key.

### Host bindings

Supply a **separate trusted allowlist** to `profile::Bindings::parse`. For
example, for the catalog above:

```json
{
  "work": {
    "id": "approved",
    "provider": "gateway",
    "sessionStore": "workspace",
    "credentialStore": "account",
    "credentialRef": "work-api-key"
  }
}
```

`bindings.bind(selected)?` requires an exact match on the name, all three
backend labels and the optional reference, including its absence. The host
chooses a single implementation bundle rather than authorizing every
combination of individually permitted backends. Models can vary within that
scope; enforce narrower model restrictions in the host if required.
`bound.binding()` returns the host's opaque bundle ID. Look it up in trusted
host code and reject unavailable implementations. Nothing is started or
opened by this API. Never treat a serialized match as proof of authorization
across a trust boundary.

The allowlist has the same size and name limits as the catalog, with an
`id` instead of a model. IDs must be unique even ignoring ASCII case.
An empty object denies everything. Never let a profile supply the allowlist,
command, destination, or secret source. These example labels are illustrative,
not installed backends.

### Browser WASM

Rust-only consumers need no JavaScript bridge. For JavaScript, opt into the
`browser` feature. With the matching `wasm-bindgen` CLI
(version 0.2.129), from the repository root:

```sh
rustup target add wasm32-unknown-unknown
cargo rustc --locked -p moly-client --features browser --lib --release --target wasm32-unknown-unknown --crate-type cdylib
wasm-bindgen --target web --out-name moly_client --out-dir target/web \
  target/wasm32-unknown-unknown/release/moly_client.wasm
cp crates/moly-client/web/profiles.js target/web/
```

Serve those files as ES modules and WebAssembly (`application/wasm`).
For the two objects above, supplied by the caller in memory:

```js
import { init, resolveProfile } from "./profiles.js";

await init(); // Loads the local WASM module, not configuration.
const selected = resolveProfile(catalog, "work", trustedBindings);
// selected.binding === "approved"; selected.model === "family/model"
```

After initialization the call is synchronous. Pass plain JSON data objects
from the module's own JavaScript realm with enumerable own string fields,
not getters, proxies, class instances or functions. For plain data from a
same-origin iframe, call `structuredClone(data)` in the receiving realm first.
The 64 KiB limit applies to each serialized object. Bound input
before constructing it: this limit does not cover the caller's object graph
or the key arrays used during property enumeration. Duplicate keys already
discarded by a JavaScript parser cannot be detected. The
result is a null-prototype object containing the selected profile fields
plus `name` and `binding`. A missing `credentialRef` stays absent.
Errors throw without including the input values. The embedding host owns
the trusted policy and actual implementations. A browser result never
authorizes a native command. This does not implement transport, storage or
a browser agent loop. The following connection APIs are native only.

## Connect and use a session

The caller supplies a Tokio runtime with I/O and timers. `Client::connect` takes a
Unix filesystem socket path or Windows local named-pipe name without the
`\\.\pipe\` prefix. `Client::from_stream` accepts an owned, full-duplex Tokio byte
stream and performs the same Agent Server role/version handshake (wire role `server`).

```no_run
use moly_client::{Client, protocol::EventKind};
use std::time::Duration;

# async fn example(endpoint: &str) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
let (client, mut events) =
    tokio::time::timeout(Duration::from_secs(5), Client::connect(endpoint)).await??;
// The Agent Server must already have a resolved configuration before starting a run.
let session = client.create_session().await?;
client.subscribe(session, 0).await?;
let run = client.start_run(session, "Summarize this workspace".into()).await?;
loop {
    let event = events.recv().await.ok_or("Agent Server disconnected")?;
    if event.session_id != session {
        continue;
    }
    match event.kind {
        EventKind::AssistantMessage { run_id, text } if run_id == run => println!("{text}"),
        EventKind::RunCompleted { run_id } if run_id == run => break,
        EventKind::RunFailed { run_id, error } if run_id == run => return Err(error.into()),
        EventKind::RunCancelled { run_id } if run_id == run => return Err("run cancelled".into()),
        _ => {}
    }
}
client.close(); // Disconnects all clones; does not stop the Agent Server.
# Ok(())
# }
```

`config`, `validate_config`, `apply_config`, and `put_secret` accept explicit data;
there is no implicit environment or file lookup. Use `secret_ref` for a key supplied
through `put_secret`; never embed credentials in configuration options or launch
arguments/environment. Client–Agent Server protocol v3 requires
`provider: {command: {executable, args, env}, options}` in `ResolvedConfig`.
The application resolves that command; the Agent Server owns all Provider processes for
operations routed through this SDK. Provider-specific
options are opaque to Core. `apply_config` uses the observed revision for CAS.
`validate_config` invokes the selected Provider's validation operation but does not
change the revision, send credentials, or invoke a model.
Use `cancel_run(session, run)` for semantic cancellation, not a dropped RPC future.
`request::<T>` is a typed escape hatch for protocol extensions.
Sending either registration method through it still requires a session ID
and uses the same acknowledgment and replacement rules. A successful raw
registration retires previous callbacks but installs none. Use the typed
[hosted tool methods](#hosted-tools) to supply callbacks.

```no_run
use moly_client::{Client, Error, protocol::ResolvedConfig};

# async fn configure(client: &Client, config: ResolvedConfig) -> Result<(), Error> {
let snapshot = client.config().await?;
client.validate_config(&config).await?;
match client.apply_config(snapshot.revision, config).await {
    Err(Error::Remote(error)) if error.code == "revision_conflict" => {
        // Re-read and reconcile with the other Client; do not overwrite blindly.
        return Err(Error::Remote(error));
    }
    result => { result?; }
}
# Ok(())
# }
```

## Read-only saved discovery

Use `Client::list_saved` and `Client::inspect_saved` only with a trusted
local Agent Server. The [standalone Server](../../README.md#standalone-saved-discovery)
returns `unknown_method` unless its operator opted in at startup.
The SDK requires a fresh [read-only agreement](../../docs/protocol.md#saved-discovery-negotiation-v1)
for each operation before sending a binding, workspace or session ID.
The four discovery v1 methods cannot be sent via `request`.
There is no fallback, automatic retry or direct Store connection.

Resolve the binding in the host application. Choose a trusted, absolute
local executable with literal arguments, a complete environment, an
existing namespace and nonsecret options. Never use credentials or take
launch settings from history. Syntax checks cannot establish trust.
The complete binding must match the operator's pin; the Server neither
supplies the binding nor learns its launch policy from the first Client.
Choose another Server for a different binding. Handle [remote refusals](../../docs/protocol.md#discovery-refusals)
as errors, not empty listings or completed inspections.

```no_run
use moly_client::{Client, Error, SavedPage, protocol::{
    saved::handshake::Binding,
    store::{HistoryVersion, discovery::Scope},
}};

async fn first_page(client: &Client, binding: Binding, workspace: String)
    -> Result<SavedPage, Error>
{
    client.list_saved(HistoryVersion::V2, binding, Scope::Workspace { workspace }, 32).await
}
```

- The limit (1–64) counts examined candidates, including nonmatches.
  Check `unverified_scope` on every page. Only explicit `Scope::All` can
  return item-local problems. If `page.next` is `Some(next)`, call
  `next.fetch().await` to continue, even after an empty page. Keep a Client
  alive: the single-use handle does not keep the connection open. Listings
  are not snapshots across pages.
- `inspect_saved(history, binding, session_id)` does not require a listing.
  It returns a fully checked `protocol::saved::Inspection`. Keep
  `view.integrity` with the snapshot: `LaterWritesMayBeLost` marks a verified
  prefix, not an intact history. The snapshot alone loses this warning.
  Treat results as sensitive, untrusted data. Never execute from history.
- Clones share a limit of 4,096 accepted agreements per connection
  (`Error::DiscoveryLimit`), including failed queries, and one inspection
  at a time (`Error::Busy`). Set caller deadlines. Dropping a future discards
  incomplete results but cannot retract a sent request. A queued or running
  validation worker retains the inspection slot until it finishes.

## Steer or queue a follow-up

Subscribe before sending. Use `events.recv_update()` to drain both
`Update::Session` and live `Update::Message` receipts in order. The original
`events.recv()` skips receipts. A receipt may arrive before the RPC returns.

```no_run
use moly_client::{Client, Error, protocol::{MessageMode, MessageSend, RunId, SessionId}};

# async fn guide(client: &Client, session: SessionId, run: RunId) -> Result<(), Error> {
let receipt = client.send_message(MessageSend {
    session_id: session,
    mode: MessageMode::Steer,
    message: "Use the existing parser.".into(),
    expected_run_id: Some(run),
}).await?;
let snapshot = client.list_pending(session).await?;
if snapshot.pending.iter().any(|p| p.message_id == receipt.message_id && p.held) {
    client.cancel_message(session, receipt.message_id).await?;
}
# Ok(())
# }
```

Use `MessageMode::FollowUp` and `expected_run_id: None` for a separate run.
Untargeted steering may also start a new run. Targeted steering never does:
it needs a safe continuation in that run. Canceling a run or a run failing
holds pending input for inspection, **not** automatic resumption. To resume,
save the text, cancel the held ID, then send a new request explicitly.
Canceling a message cannot recall delivered input. See the
[queue contract](../../docs/protocol.md#steering-and-follow-ups) for limits,
lost acknowledgments and reconnect reconciliation. Keep pending text private.

## Explicit authentication and interactions

`client.authenticate(AuthCommand, Option<Interaction>)` sends `provider.auth` and
returns `AuthStatus`. Choose `Login`, `Status`, or `Logout`, a fresh `AuthAttemptId`,
and the observed config revision. The selected config needs a `secret_ref`, even
when login starts with an empty credential slot. Status is a local credential
inspection, not proof of model access. Validation never authenticates.

`Interaction::new` accepts an async callback returning `Result<InteractionOutcome,
ProtocolError>`. It is installed **before** the auth request and invoked only for
`interaction.request` matching that live login attempt on this connection. The SDK
binds the response identity automatically. `Opened` means presented, not successful
OAuth. With `None` (the headless default), or for unknown/completed/non-login attempts,
the SDK returns `interaction_unavailable`; it never prompts or opens a browser.

```no_run
use moly_client::{Client, Error, Interaction, protocol::{AuthAttemptId, auth::*}};

# async fn login(client: &Client) -> Result<(), Error> {
let snapshot = client.config().await?;
let attempt_id = AuthAttemptId::new();
let interaction = Interaction::new(|request| async move {
    // Application policy: validate HTTPS and present through your own UI.
    // Do not log the URL, evaluate a shell command, or treat presentation as login.
    let _ = request;
    Ok(InteractionOutcome::Declined) // Replace with your UI's actual outcome.
});
let login = client.authenticate(
    AuthCommand { attempt_id, operation: AuthOperation::Login, config_revision: snapshot.revision },
    Some(interaction),
);
tokio::pin!(login);
tokio::select! {
    result = &mut login => { result?; }
    _ = tokio::signal::ctrl_c() => {
        client.cancel_auth(attempt_id).await?;
        // The original terminal reply decides whether completion won the race.
        // Cancellation normally returns Error::Remote with code auth_cancelled.
        login.await?;
    }
}
# Ok(())
# }
```

Callbacks may issue nested commands through the same Client. Registrations are weak
and per-attempt, not persistent: captured Client clones do not create a registry
ownership cycle. Completion, failure, dropped auth futures, and connection closure
remove presentation authority and abort pending callback futures. `cancel_auth`
sends `auth.cancel` and withdraws presentation when that RPC returns; keep awaiting
the original auth operation for its terminal response. Dropping the auth future
sends best-effort cancellation but does not confirm the remote outcome. If that
cleanup cancellation cannot be acknowledged, the SDK closes the connection so the
Agent Server can abort its owned auth operation.

Do not wrap human login in a short command timeout. The Agent Server uses a separate
300-second login deadline (30 seconds for status/logout). A committed credential
replacement can survive cancellation or a lost result. Inspect status rather than
blindly retrying login. `AuthStatus.registration` is opaque **nonsecret** metadata;
applications may explicitly persist it, but must not persist credentials or adopt
registration from unrelated configured Providers. All configuration, file ownership,
and browser/UI policy remain outside this SDK. See [authentication](../../docs/authentication.md).

### CLI-owned OAuth pilot policy

This section describes Agent Server-backed mode. [`moly --direct`](../../README.md)
uses the MPP SDK instead and keeps credentials in the CLI process, not an Agent Server.

The `moly` executable offers `/login`, `/auth` (or `/auth status`), and `/logout`.
These connect/configure lazily, even as the first operation, without creating a
conversation. `/help`, `/new`, blank input, and exit before a backend operation remain
local. Ctrl-C cancels auth on the same connection and waits for its terminal reply;
EOF or `/quit` during auth cancels and exits. Other auth-time input is ignored.

For an unconfigured Agent Server, explicitly set:

```sh
export MOLY_PROVIDER=openai-codex
export MOLY_MODEL='<explicit available model>'
export MOLY_AUTH_STATE_FILE='/absolute/private-directory/auth.json'
moly
```

The directory must already exist and be trusted/private. Relative state paths resolve
against the CLI's working directory; there is no implicit home/config location.
The profile selects the sibling `moly-provider-openai-codex` binary (or an explicit
`MOLY_PROVIDER_EXECUTABLE`) with options `{model, host_id, registration?}`. It requires
a nonblank model, reserves a credential reference even without `MOLY_API_KEY`, and
never reads/sends that API key or uses `MOLY_MODEL_ENDPOINT`. There is no API-key fallback.
The CLI validates and explicitly displays an HTTPS authorization URL for the user
to open; it does not launch a shell or automatically start a browser. Token-bearing
URLs, including `id_token_hint`, are refused.

The state file is **CLI-owned**, not SDK/Agent Server-owned: `{host_id, registration?}` only.
On Unix it uses owner-only files, a sibling `.lock` for cooperating CLI writers,
and atomic synced replacement; a busy lock requires explicit retry. Symlinks,
insecure permissions, credential-like fields,
oversized/deep registration, and changed local state are rejected. Registration stays
opaque, with defensive nonsecret constraints and host binding when supplied; these
checks are not a general secret detector. Secure state-file ACLs are not implemented
on Windows, so initializing this managed profile currently requires Unix. Host identity and
registration survive Agent Server restart; tokens do not, so login is required again.

An already configured Agent Server always wins over ambient CLI configuration.
With [named profiles](../../README.md#named-profiles), only the CLI that applied
the original named OAuth configuration manages its registration, while that
configuration still matches. Attaching does not confer that ownership.
Without a named profile, login and status can persist returned registration only when `MOLY_PROVIDER=openai-codex` is
explicitly selected and the managed local state, executable/arguments/environment,
model, host ID, credential reference, and any existing registration match the
configured profile. A missing local registration can be recovered, but conflicting
nonempty registrations require explicit reconciliation rather than an account switch.
Attaching to another Provider does not adopt its registration. A config update adds registration
only to the unchanged auth snapshot via CAS; another Client's configuration is never
blindly overwritten. If the config changed, registration remains saved locally and
the CLI reports the conflict. `/auth` can recover registration after a lost login
result while the Agent Server's in-memory credential still exists.

## Hosted tools

Use `Tool::new` with a `protocol::ToolDefinition` and an async callback returning
`Result<serde_json::Value, protocol::ProtocolError>`. Register with
`client.register_tools(session, tools)` before a run; an empty list unregisters.
The SDK returns results with the Agent Server-issued lease automatically. Callbacks may
make ordinary requests through the same Client without blocking correlation.

While registration is pending, dispatch for that session waits for the reply.
Rejection leaves the old callbacks in place. A successful replacement retires
the previous executor ID; a delayed assignment for that ID cannot start the
replacement. This does not stop a callback already dispatched. The SDK remembers
one session/executor ID pair per distinct registration until disconnect, including
unregistrations. Upgrade the Agent Server and SDK together: earlier v3 Servers
reuse a connection ID. The SDK tolerates that for ordinary unregistration
and the first ordinary callback set after empty ordinary sets. It closes the
connection rather than dispatching an ambiguous replacement. Earlier
Clients do not check the ID before dispatch.

Return known execution failures as `Ok(json!({"error": {"code": ..., "message": ...}}))`
so the model receives a correlated result and can recover. Sanitize descriptions at
source: Core keeps output opaque and does not redact it. Reserve `Err(ProtocolError)`
for RPC/execution faults that must terminate the run; the SDK does not reclassify them.
`ToolCompleted` means an outcome was committed, not that the operation succeeded.

```no_run
use moly_client::{Client, Error, Tool, protocol::{SessionId, ToolDefinition}};
use serde_json::json;

# async fn register(client: &Client, session: SessionId) -> Result<(), Error> {
let echo = Tool::new(
    ToolDefinition {
        name: "echo".into(),
        description: "Return the supplied text or a sanitized argument error".into(),
        input_schema: json!({"type": "object", "properties": {"text": {"type": "string"}}, "required": ["text"]}),
    },
    |arguments| async move {
        let Some(text) = arguments.get("text").and_then(serde_json::Value::as_str) else {
            return Ok(json!({"error": {"code": "invalid_arguments", "message": "Expected a text string"}}));
        };
        Ok(json!({"text": text}))
    },
);
client.register_tools(session, vec![echo]).await?;
# Ok(())
# }
```

### Providing a workspace

Start a dedicated Agent Server with `--tools none` to provide a Client's view
of the workspace instead of the Server's files. Register for each session
before starting a run. An enabled local `read_file` cannot be overwritten.
For example, to expose one unsaved buffer:

```no_run
use moly_client::{Client, Error, Tool, protocol::{SessionId, workspace}};
use serde_json::json;

# async fn register(client: &Client, session: SessionId) -> Result<(), Error> {
let mut read = workspace::read_file();
read.description = "Read the unsaved notes.txt buffer".into();
let tool = Tool::new(read, |args| async move {
    if args == json!({"path": "notes.txt"}) {
        Ok(json!({"content": "unsaved text"}))
    } else {
        Ok(json!({"error": {
            "code": "tool_permission_denied", "message": "Only notes.txt is available"
        }}))
    }
});
client.register_tools(session, vec![tool]).await?;
# Ok(())
# }
```

The schema describes the request; it does not enforce access. Keep the
Client connected and provide related tools against the same workspace.
A missing or disconnected registration does not fall back to a local file.
All peers must be trusted: an unoccupied name is not reserved for a particular
Client. This ordinary read example is not a path to guarded mutation.

### Optional tool approval

Both `register_tools` and `register_guarded_tools` run without prompting.
To check each invocation, use the corresponding `_with_approval` method.
Approval is local policy, not a continuation guarantee. For example, an
ordinary registration can apply this policy:

```no_run
use moly_client::{Client, Error, Tool, ToolApproval, protocol::SessionId};

# async fn register(client: &Client, session: SessionId, tools: Vec<Tool>) -> Result<(), Error> {
client.register_tools_with_approval(session, tools, |call| async move {
    if call.name == "echo" && call.arguments == serde_json::json!({"text":"hello"}) {
        Ok(ToolApproval::Allow)
    } else {
        Ok(ToolApproval::Deny)
    }
}).await?;
# Ok(())
# }
```

The hook receives a copy of `protocol::ToolExecute`. Guarded approval also
receives an isolated [preview](#prepared-invocations) or `None` for
`GuardedTool::new`. Treat arguments and previews as sensitive and untrusted.
Only `Allow` permits execution. `Deny` returns a sanitized `tool_permission_denied`
result with the original lease. A hook `Err(ProtocolError)` skips execution
and fails the run. Successful replacement replaces the hook; it never gates
Agent Server-local tools or another Client's tools.

The Agent Server's 60-second reverse request timeout includes approval. A timeout
or run cancellation does **not** withdraw a pending prompt: a late approval may
still start the tool. Bound the wait in your application and decline if approval
is unavailable. Tools must still validate their own inputs and any external
state, such as the version of a file.

Neither hooks nor tool callbacks should block the Tokio runtime. Prefer weak
captures when referencing their own Client; strong captures form an ownership
cycle that requires explicit `Client::close`. Closing the connection aborts
callback futures but cannot undo side effects.

### Guarded registration

Use `GuardedTool::new` to declare an effect and a result bound. The callback and
lease contract is the same as for `Tool::new`. This example returns a constant:

```no_run
use moly_client::{
    Client, Error, GuardedTool,
    protocol::{SessionId, ToolDefinition, ToolEffect, ToolRegistration},
};
use serde_json::json;

# async fn register(client: &Client, session: SessionId) -> Result<(), Error> {
let ping = GuardedTool::new(
    ToolRegistration {
        definition: ToolDefinition {
            name: "ping".into(),
            description: "Return a fixed status".into(),
            input_schema: json!({"type":"object", "additionalProperties":false}),
        },
        effect: ToolEffect::ReadOnly,
        max_output_bytes: 32,
    },
    |_| async { Ok(json!({"status":"ok"})) },
);
client.register_guarded_tools(session, vec![ping]).await?;
# Ok(())
# }
```

All registration methods replace the **entire** set for this connection and
session, not separate namespaces. `tools.register_guarded` requires a correlated
response object with `guarded: true` and a fresh `executor_id`, even for an empty
set. An ambiguous success closes the connection. Older v3 Servers can return
`Error::Remote` with code `unknown_method`; the previous set remains active and
there is no automatic fallback. **Never offer the same mutation through ordinary
registration**, including as a compatibility fallback.

`max_output_bytes` is 1 through 1,048,576 bytes of `output` as compact JSON
**re-encoded by the Agent Server**, including recoverable error outputs. It excludes
the lease and envelope; the entire frame must still fit the transport limit. The
Agent Server fails the run with `result_contract` if the output exceeds its bound.

If any call declares `ToolEffect::Mutation`, the Agent Server rejects the whole
batch before execution if no model step remains, any call lacks a bound (including
ordinary or local tools), or the next MPP request cannot be sized to fit. Read-only
batches keep their existing admission behavior. This relies on a trusted Server
and honest executor declarations. It does not authorize tools, enable an editor,
guarantee a subsequent model response, or roll back effects on failure.

### In-memory editing

`MemoryWorkspace` supplies a guarded read and exact-text edit for one existing
UTF-8 document. The Client owns the buffer; no file is opened or saved.
Start a dedicated Server with `--tools none`. Supply the path to the model
as part of the task. Register both tools together; never combine reads of
a disk file with edits to an unsaved buffer.

**Only register documents the model is allowed to see.** Approval does not
protect confidentiality. Even with a deny-all hook, a rejected preparation
can reveal whether text is absent, unique or repeated. Tool calls and results,
including successful reads, can remain in the Server's model context.

```no_run
use moly_client::{Client, MemoryWorkspace, protocol::SessionId};

# async fn install(client: &Client, session: SessionId) -> Result<MemoryWorkspace, Box<dyn std::error::Error>> {
let buffer = MemoryWorkspace::new("notes.txt", "original\r\n")?;
client.register_guarded_tools(session, buffer.tools()).await?;
// Keep the handle: inspect buffer.snapshot().await after the run.
# Ok(buffer)
# }
```

No approval prompt is installed by default. For review, use
`register_guarded_tools_with_approval`. A read supplies no preview; a valid
edit supplies the exact `path`, `version`, `before` and `after` text. Treat the
preview as sensitive and untrusted. A read sends the content to the model;
a successful edit returns just `applied` and the new version. See the
[edit contract](../../docs/protocol.md#in-memory-editing) for failure codes.

Cloning a workspace or registering it for another session shares its state.
Make separate workspaces for isolation. An edit already dispatched may
outlive cancellation. Inspect the snapshot before proposing further changes;
neither cancellation nor a missing reply implies rollback.

### Selected-file editing

`FileWorkspace` is a separate, opt-in Executor for one existing file on
Linux. It changes **real bytes on disk**. Run a dedicated Agent Server
with `--tools none`. Trust all peers. Only select a file the model may
read and modify: the relative path appears in both schemas, and even
denied edits can reveal information through pre-review diagnostics.

```no_run
use moly_client::{Client, FileWorkspace, protocol::SessionId};

# async fn install(client: &Client, session: SessionId) -> Result<(), Box<dyn std::error::Error>> {
let file = FileWorkspace::open(&std::env::current_dir()?, "src/lib.rs").await?;
client.register_guarded_tools(session, file.tools()).await?; // no prompt
# Ok(())
# }
```

Use `register_guarded_tools_with_approval` for the same local review as
the in-memory editor. Only choose a trusted, stable local workspace where
**every writer** takes an exclusive Linux `flock` on the parent directory
around changes (or work alone with other writers stopped). Ordinary editors
may not cooperate. A check followed by rename is not compare-and-swap:
an uncooperative writer can lose changes. Otherwise keep edits in memory
and apply a reviewed patch outside Moly.

- Keep Provider executables, dependencies, configuration and auto-executed
  files out of the selection. The SDK does not know what other processes
  will load. Hosts must keep the execution environment separate and trusted.
- Use an absolute symlink-free root and a visible relative path under it,
  with the [discovery name restrictions](../../README.md#bounded-workspace-discovery).
  No links or mount crossings below the root. Requires Linux `openat2`,
  directory locking and sync, inode flag and extended attribute queries.
  Unsupported platforms return `UnsupportedPlatform`; there is no fallback.
- Select a regular, single-link, owner-writable UTF-8 file up to 64 KiB
  without special mode bits, visible extended attributes (including ACLs)
  or special inode flags. Use plain local files, not files with other
  metadata that must survive replacement. Not a sandbox or secret detector.
- The Executor stages a sibling, checks owner, group and ordinary mode,
  syncs, rechecks the selection and snapshot, then renames, syncs the
  directory and verifies the installed bytes. Inode and timestamps change.
  A crash or cleanup failure can leave a sensitive `.moly-edit-*` sibling.
  No backup or automatic rollback is provided.
- A different inode at the same path requires deliberate reselection.
  Clones share the selection. See [outcomes](../../docs/protocol.md#selected-file-editing).
  Cancellation or a lost response can leave a write in flight. Stop other
  writers and verify the actual file independently before any retry.

### Prepared invocations

Use `GuardedTool::prepared` when approval must cover a specific operation,
not just its arguments. Each assignment owns one preparation, even when two
requests and their snapshots look identical. Prepare without effects. With
a hook, derive a local preview from a shared borrow. The hook can return
a decision, not a replacement. The SDK waits for pending registration
changes and rechecks the session, executor and callback after preparation
and again after review. Only then can execution consume the original value.

Use `GuardedTool::try_prepared` when the model can correct a request. Return
`Ok(Preparation::Ready(operation))` to proceed as above. For a known failure,
return `Ok(Preparation::Rejected(output))` with sanitized JSON within the tool's
bound. After the registration check, the SDK returns that output with the original
lease without preview, approval, or execution. `Err(ProtocolError)` remains fatal.

```no_run
use moly_client::{
    Client, Error, GuardedTool, ToolApproval,
    protocol::{SessionId, ToolDefinition, ToolEffect, ToolRegistration},
};
use serde_json::json;
use std::sync::{Arc, atomic::{AtomicUsize, Ordering::SeqCst}};

# async fn register(client: &Client, session: SessionId, counter: Arc<AtomicUsize>) -> Result<(), Error> {
struct Increment { before: usize }
let source = counter.clone();
let tool = GuardedTool::prepared(
    ToolRegistration {
        definition: ToolDefinition {
            name: "increment".into(),
            description: "Increment the demo counter once".into(),
            input_schema: json!({"type":"object", "additionalProperties":false}),
        },
        effect: ToolEffect::Mutation,
        max_output_bytes: 128,
    },
    move |_| std::future::ready(Ok(Increment { before: source.load(SeqCst) })),
    |change| json!({"before": change.before}),
    move |change, _lease| {
        let counter = counter.clone();
        async move {
            let before = change.before;
            let updated = before.checked_add(1).is_some_and(|after| {
                counter.compare_exchange(before, after, SeqCst, SeqCst).is_ok()
            });
            Ok(json!({"updated": updated}))
        }
    },
);
client.register_guarded_tools_with_approval(session, vec![tool], |_, preview| async move {
    Ok(if preview == Some(json!({"before": 0})) {
        ToolApproval::Allow
    } else {
        ToolApproval::Deny
    })
}).await?;
# Ok(())
# }
```

Every tool in a guarded registration with approval must fit the serialized
denial in its own output bound. Otherwise `Error::DenialTooLarge` leaves the
old registration in place without sending a request. Never retry unguarded.

Without a hook, preparation and registration checks still run. The Executor,
not the SDK, must revalidate the actual target immediately before acting
(e.g. path, version and bytes). Do not rebuild from arguments, store operations
by argument value, or act on drop. At-most-once consumption of one preparation
does not guarantee exactly-once effects. A lost reply leaves the outcome
uncertain.

## Lifetime, replay, and errors

- Clones share one connection; dropping the last clone closes it. Agent Server sessions
  and runs outlive that connection. `closed().await` observes closure, not completion
  of task destruction or Agent Server cleanup.
- Keep and drain `Events` while subscribed. The SDK buffers at most 2,048 events;
  overflow or delivery to a dropped receiver closes the connection. Buffered events
  can still be drained after closure. There are at most 128 outstanding RPCs and
  128 active reverse callbacks.
- Record sequence numbers per session. Reconnect explicitly, then `subscribe` with
  the last observed sequence. Replays can redeliver events; an expired cursor is a
  structured `replay_unavailable` error. Events can arrive before the RPC response.
  `unsubscribe` stops future delivery, not events already buffered or in transit.
- There are no implicit auth/model deadlines, automatic retries, or reconnects.
  Wrap operations in `tokio::time::timeout` as needed; dropped auth futures send a
  best-effort cancel RPC with a bounded cleanup deadline. Canceling connection establishment cleans up its
  tasks; canceling an ordinary request releases its correlation slot but leaves
  its Agent Server-side outcome uncertain. Never blindly retry side effects. Canceling
  an in-flight tool registration or receiving a malformed acknowledgment closes
  the connection and clears callbacks because the committed registry is uncertain.
  Canceling while waiting for the registration lock does not affect the connection.
- `Error` is non-exhaustive. Match `Error::Remote` by protocol code. I/O, closed
  connections, request capacity, framing, typed JSON, and incompatible handshakes
  have separate variants. The SDK does not log credentials, prompts, or tool data.
- Local peers are trusted. Use private Unix endpoint directories and review Windows
  pipe ACLs before crossing trust boundaries. Arbitrary streams require caller-owned
  authentication and transport security.

`examples/run.rs` is a small standalone SDK consumer for a configured Agent Server:

```sh
cargo run --locked -p moly-client --example run -- <endpoint> <message>
```

It does not spawn or configure the Agent Server. Build all workspace binaries before
running subprocess conformance, or set test-only `MOLY_TEST_SERVER_BIN` and
`MOLY_TEST_PROVIDER_BIN` overrides, plus `MOLY_TEST_STORE_BIN` for Linux
[JSONL discovery tests](../../conformance/README.md#session-store-protocol).
Python 3.9+ is required for the independent fixtures. No live service is used
by ordinary tests.
