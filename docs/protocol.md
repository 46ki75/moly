# Experimental Agent Server protocol v3

Common envelope version: **1**. Client–Agent Server semantic version: **3**.
V1/v2 Clients are rejected at initialization: v3 adds explicit Provider authentication
and connection-scoped interactions. Resolved configuration, event, lease, framing,
and duplex semantics are unchanged from v2.
See the independently versioned [Moly Provider Protocol (MPP) v2](model-provider-protocol.md)
and [authentication semantics](authentication.md). MPP naming and host SDK extraction
change neither envelope v1, Provider v2 (role `model_provider`), nor Agent Server v3.

Agent Server is the component name and owns the agentic loop. Older **Server**
terminology aliases Agent Server. The executable/crate `moly-server`, Rust symbols
(including `ServerId` and `SERVER_VERSION`), wire role `server`, method strings,
schema IDs/filenames, and protocol versions remain unchanged for compatibility.

This document governs the normal Agent Server path. Opt-in
`moly --direct` uses MPP without an Agent Server; it provides model-only chat/authentication,
not an agentic loop, and does not implement this protocol or gain Agent Server
sessions, replay, tool execution, or multi-client authority. It is incompatible with
`--connect`, with no automatic fallback. Session Store access and agentic-loop
ownership remain exclusively with the Agent Server. Only read-only Store
discovery is available, not conversation persistence or CLI save/resume.

Canonical Rust schemas: `crates/moly-protocol/src/lib.rs`, `messages.rs`, `model.rs`, `auth.rs`, and `saved.rs`. Rust source compatibility,
wire compatibility, and future checkpoint compatibility are separate promises.
There is no checkpoint format in the current implementation. JSONL is the initial codec, not the semantic
boundary. A later codec must preserve operations, identities, errors, and ordering.

## Framing and connection policy

- UTF-8 JSON object followed by LF; at most 1,048,576 payload bytes before LF.
- Reads/writes may split or combine arbitrary frames. Embedded newlines are escaped
  within JSON strings. Trailing JSON whitespace (including CR before LF) is accepted.
- Clean EOF between frames closes the connection. Partial EOF, invalid UTF-8/JSON,
  invalid envelope, oversized payload, or unsupported envelope version triggers a
  best-effort uncorrelated `invalid_frame` error and closure. Flushing that error
  has a one-second deadline; an unwritable peer may only observe closure.
- Unknown object fields are tolerated unless explicitly restricted below. Unknown methods receive correlated
  `unknown_method` errors. Unknown envelope types are invalid. Clients ignore
  unknown event stream names, but fail closed on an invalid known event payload.
- Exactly one bounded writer queue writes a connection's frames. RPC is duplex:
  outstanding requests, reverse requests, responses, and events can overlap.
- Each direction independently allocates non-reused positive request IDs during a
  connection (the current peers use u64). Requesters must not reuse an outstanding ID.
  Replies to cancelled/no-longer-pending requests are ignored. Peer request deduplication
  is not provided. Browser adapters must preserve integer precision.
- Wire request and application queues have finite bounds. Excess inbound traffic
  or a stalled event consumer closes the connection; this never implies run
  cancellation. No transparent automatic retry occurs.

Envelopes:

```json
{"version":1,"type":"request","id":1,"method":"initialize","params":{"protocol_version":3}}
{"version":1,"type":"response","id":1,"result":{"server_id":"00000000-0000-4000-8000-000000000001","role":"server","protocol_version":3}}
{"version":1,"type":"error","id":2,"error":{"code":"unknown_method","message":"unknown method"}}
{"version":1,"type":"error","id":null,"error":{"code":"invalid_frame","message":"malformed, oversized, or incomplete frame"}}
```

Initialize is required before ordinary commands. Incompatible handshake versions
are rejected; repeated initialization returns `already_initialized`. The Client
verifies role and version, not just the ability to connect. All current local peers
have equivalent authority. There is no daemon-specific code path.

## Operations

| Method | Parameters | Result |
| --- | --- | --- |
| `initialize` | `protocol_version` | `server_id`, `role`, `protocol_version` |
| `config.get` | null | `revision`, optional `config` |
| `config.validate` | resolved config object | null |
| `config.apply` | `base_revision`, `config` | new config snapshot |
| `secret.put` | `key`, `value` (at most 64 KiB) | null; memory-only, trusted local peers |
| `provider.auth` | `attempt_id`, `operation`, `config_revision` | nonsecret `AuthStatus` |
| `auth.cancel` | `attempt_id` | null; initiating connection only |
| `interaction.request` (reverse) | `attempt_id`, HTTPS `url` | matching `attempt_id`, presentation `outcome` |
| [`saved.discovery.negotiate`](#saved-discovery-negotiation-v1) (opt-in) | discovery and history versions | single-use agreement |
| `saved.discovery.query` (opt-in) | agreement ID, history version, binding, query | first catalog page or inspection chunk |
| [`saved.discovery.next`](#saved-catalog-transfer-v1) (opt-in) | listing position | next catalog page |
| [`saved.discovery.read`](#saved-inspection-transfer-v1) (opt-in) | inspection position | next inspection chunk |
| `session.create` | null | `session_id` |
| `subscribe` | `session_id`, `after_seq` | `live_head` at attachment |
| `unsubscribe` | `session_id` | null |
| `run.start` | `session_id`, `message` | `run_id` |
| `run.cancel` | `session_id`, `run_id` | null |
| `message.send` | `session_id`, `mode`, `message`, optional `expected_run_id` | message receipt |
| `message.list_pending` | `session_id` | `revision`, `active_run_id`, `pending`, `recent` |
| `message.cancel` | `session_id`, `message_id` | null |
| `tools.register` | `session_id`, `tools` | `executor_id` |
| `tools.register_guarded` (additive) | `session_id`, `tools` (guarded records) | `executor_id`, `guarded: true` |
| `tool.execute` (reverse) | `session_id`, `lease`, `name`, `arguments` | matching `lease`, `output` |

Resolved config contains `provider: {command: {executable, args, env}, options}`,
absolute `workspace`, and optional `secret_ref`. The executable path is absolute,
arguments are literal, and the environment is explicitly supplied rather than
inherited. Provider options are opaque to Core. The Chat Completions Provider accepts
`options: {model_endpoint, model, profile?}`; see the
[configuration example](model-provider-protocol.md#configuration-and-process-ownership)
and [authentication profiles](model-provider-protocol.md#chat-completions-authentication-profiles).
Validation invokes the selected implementation's `provider.validate`, without a
model call or credentials. It is not configuration discovery or model connectivity
validation. The first apply uses revision zero. A conflict fails without mutating
the active snapshot. Runs retain their accepted config revision/snapshot.

`secret.put` is independent of configuration revisions. The CLI uses a fresh
reference for each initial API-key configuration attempt so a losing writer
cannot change the winner's credential. A failed attempt can leave an unselected
slot in memory until Agent Server exit. Other Clients staging keys before
`config.apply` must likewise avoid sharing references across attempts.

Authentication separately pins that snapshot and requires a selected credential reference; see
[authentication routing, cancellation, and limits](authentication.md). It is not a
hosted model tool and creates no canonical conversation events.

`tools.register` replaces that connection's registrations for one session. Each
tool has `name`, `description`, `input_schema`. The names of enabled local tools
are reserved: `read_file` with the local executor, plus `list_directory`,
`search_text` and `read_lines` only in discovery mode. With no local executor
there are no local reservations. The [standalone profile](../README.md#standalone-tool-profiles)
is a startup choice, not a wire setting. It does not restrict what a Client's
registered tools can do. Registration during an active run returns `run_busy`
without changing the registered set. A successful registration
returns a fresh `executor_id` shared by that set, not a stable connection ID.
An empty set unregisters the tools. A tool callback may issue ordinary commands
using the same Client; it does not block reverse-response correlation.

Leases bind ToolRunId, ExecutorId, and generation; the outstanding Agent Server
assignment also binds arguments/name. A Client dispatches only against the
confirmed registration for the session and matching executor. A reverse request
can arrive before the registration reply: the Agent Server must not wait for
that callback before replying to registration. Responses with mismatched
authority cannot commit tool completion.

The bundled Providers support hosted function calls and final text. The separate
Codex/ChatGPT Provider consumes upstream Responses SSE internally; this does not
add Client-visible streaming. Native provider features are a different execution
class and currently unsupported. A run may make up to 16 model steps; a provider
step may request up to 32 sequential hosted tools.

### Guarded registration and batch admission

Use the distinct v3 `tools.register_guarded` operation for capabilities that
require continuation capacity. For example, a synthetic in-memory counter:

```json
{"version":1,"type":"request","id":7,"method":"tools.register_guarded","params":{"session_id":"00000000-0000-4000-8000-000000000002","tools":[{"definition":{"name":"count","description":"Increment a test counter","input_schema":{"type":"object"}},"effect":"mutation","max_output_bytes":64}]}}
{"version":1,"type":"response","id":7,"result":{"executor_id":"00000000-0000-4000-8000-000000000003","guarded":true}}
```

- Both methods atomically replace the **same** set for this connection and
  session (at most 32 distinct tools), including replacement by an empty set.
  The same namespace, active-run and lease rules apply. A rejected replacement
  leaves the previous set in place, **which may be unguarded**.
- Each guarded record must be an object with a normal `definition` object,
  `effect` string (`read_only` or `mutation`), and integer `max_output_bytes`
  from 1 through 1,048,576. Only the definition goes to the model. Neither
  the name, schema nor call arguments can supply or override the contract.
- Publish callbacks only after a correlated success object explicitly accepts
  the whole set with boolean `guarded: true` and a fresh executor ID, even
  when unregistering. Close on ambiguous success, including an ID alone.
  Duplicate object keys anywhere in a guarded request or acknowledgment
  (including escaped variants of the same key) are invalid frames. Check
  the original JSON before accepting a parser's last value for a key.
  Older v3 Servers return `unknown_method`: report it, **never** fall back to
  `tools.register`. Extra fields on ordinary registration do not request
  enforcement. Never expose the same mutation through an ordinary alias.

If **any** requested call is a guarded mutation, the Agent Server must admit
the whole batch **before the first** `tool_started`. It requires another model
step (`step_limit`), a guarded Client bound for every call (`unbounded_result` for ordinary
or bundled siblings), and available matching registrations (`executor_lost`).
The next MPP request must fit (`provider_request_too_large`), including
history, assistant calls and replay, all maximum-size results with their
individual correlations, tools, options, context, envelope and possible
credential rotation. Count repeated calls separately. Without a declared
mutation, dispatch is unchanged: a tool can run even on step 16 or before an
oversized continuation fails.

For **every** guarded tool, including reads, the bound covers the UTF-8 bytes
of `output` alone as compact JSON **re-encoded by the Agent Server**. Include
quotes, escaping and recoverable errors; the original wire length can differ
(e.g. `1e15` can expand). The complete reverse response must independently fit
its frame. An over-bound result fails the run with `result_contract` instead
of committing that result, dispatching later calls or resuming inference.
The tool may already have acted. Check effects before repeating the action.

This is a cooperative contract, not authorization or enforcement against a
dishonest Executor. Use shallow, fixed result shapes: byte capacity does not
guarantee decoder depth in a different envelope, token limits, Provider
availability or a successful response. Cancellation and disconnection still
apply. There is no rollback, automatic retry, Server-local editor or shell.

### Tool execution outcomes

A known execution failure is an ordinary `tool.execute` response with the original
lease and structured `output`, not a protocol error. The recommended failure output is:

```json
{"error":{"code":"tool_file_not_found","message":"Requested file was not found"}}
```

Core keeps `output` opaque. The executor classifies failures and supplies sanitized
messages without credentials, host paths, or native diagnostics. Each result retains
the originating Provider call ID in model context. Unless a runtime fault or
cancellation terminates the run, all calls in an accepted batch return results
before the next model step; the model may correct a request or ask for help.
The Agent Server does not automatically retry tools.

### Reusable workspace tools

The following are optional contracts for replaceable workspace tools. A Client
can implement the same operations over a different backing store. Keep the
argument and result shapes, error codes, read-only effects and size limits;
adapt descriptions to the actual path policy. Resolve related operations
against one workspace. A description or a name does not enforce that policy,
reserve a name, or imply guarded registration.

Rust hosts can use the [shared definitions](../crates/moly-protocol/src/workspace.rs)
via `moly_client::protocol::workspace`. Validate actual inputs, not just the
advertised schema: a single path is a nonempty string without NUL, and byte
limits apply even when JSON Schema measures characters. A 64 KiB file may
need **393,230 bytes** including JSON escaping and the `content` envelope.
For guarded reads, include any error outputs in the bound as well.
The bundled Executor supplies private output limits for its enabled tools:
393,230 bytes for `read_file`, 16,384 for each discovery observation.
The Agent Server checks them on the matching assignment. These limits are
not guarded Client registrations and do not admit a mixed mutation batch.
A Client using the same tool names or schemas inherits no bounds.

The bundled `read_file` returns `{"content": string}` on success and the failure
shape above for invalid arguments, path refusals, or read errors:

| Failure | Output error code |
| --- | --- |
| Invalid arguments | `invalid_params` |
| Path outside workspace | `tool_path_outside_workspace` |
| Nonregular file | `tool_invalid_path` |
| Missing file | `tool_file_not_found` |
| Permission denied | `tool_permission_denied` |
| Other file I/O error | `tool_error` |
| Invalid UTF-8 | `tool_invalid_utf8` |
| File larger than 64 KiB | `tool_result_too_large` |

Invalid workspace configuration, stale/mismatched execution authority, executor
loss/timeouts, malformed protocol/results, and reverse RPC errors still fail the
run. Cancellation remains terminal. These faults are not converted into model-facing
results. Malformed Provider batches, including non-object arguments or
unadvertised tools, remain rejected before any tool effects. Client-hosted tools
opt into recovery by returning failure data inside `output`. An Agent Client SDK
tool callback `Err(ProtocolError)` remains fatal, even with a code such as `tool_error` (the current
Agent Server adapter redacts reverse RPC failures to `executor_lost`).

This intentionally changes bundled `read_file` failure behavior without changing
wire shapes, successful outputs, or protocol versions.

### Workspace discovery

The Agent Server's opt-in `--discover` (or `--tools read-only`) mode enables three more read-only tools
and narrows `read_file` for all sessions. The same path policy applies throughout.
`read_file` and `list_directory` take exactly one `path` string. Use `.` for
the workspace root, otherwise a relative path of up to 1,024 UTF-8 bytes and
32 nonempty components separated by `/`. No absolute paths or dot segments.
`read_file` retains its 64 KiB content limit. Listing a file returns
`tool_invalid_path`; policy denials use `tool_permission_denied`.

A successful listing returns one level, for example:

```json
{"entries":[{"kind":"directory","path":"src/lib"},{"kind":"file","path":"src/main.rs"}],"truncated":false}
```

Paths are workspace-relative and sorted within the scan. At most 512 directory
entries (including exclusions) are examined, plus one lookahead. Filesystem
order determines the scanned subset. Output is bounded to 128 entries and
16 KiB of compact JSON **before** embedding in subsequent requests. A limit
that omits entries, a non-UTF-8 name or unavailable entry metadata sets
`truncated: true`. Such results cannot establish absence. Directory I/O errors
may instead produce a sanitized tool failure. There is no pagination.

Only regular files and directories are visible. All local tools exclude symbolic
links and components beginning with a dot, containing a control character,
backslash or colon, matching `target`, `node_modules`, `credentials`,
`credentials.json`, `id_rsa`, `id_ed25519`, or ending in `.pem`, `.key`,
`.p12`, `.pfx` (ASCII case insensitive). Windows also excludes hidden entries,
reparse points, tildes and trailing dots/spaces. Exclusions do not count as
truncation. This is a name filter, not Git ignore processing, a secret scanner
or a sandbox. Use a trusted, stable workspace: hard links, mounts, filesystem
aliases and concurrent mutation can defeat name-based assumptions.

#### Locating and reading lines

`search_text` takes exactly `paths` (1–16 distinct path strings, in order)
and `query` (a case-sensitive literal of 1–256 UTF-8 bytes without CR, LF or
NUL). It does not expand directories, normalize text or use regular expressions.
It returns groups in input order, omitting files without hits. Each matching
line appears once, even for repeated hits:

```json
{"matches":[{"path":"src/lib.rs","lines":[17,26]}],"truncated":false}
```

At most 64 line numbers and 16 KiB of compact JSON are returned. If a hit
is omitted, `truncated` is true and further files need not be examined.
A read failure during the scan returns an error instead of partial matches.
Only a complete search can establish absence, and only within the named files.

`read_lines` takes exactly `path`, `start_line` (positive integer) and
`count` (1–200). Line numbers in both tools start at 1. LF separates lines;
a window preserves original terminators, including CRLF, without adding a
line after a final LF. For example:

```json
{"content":"fn main() {}\n","start_line":17,"next_line":18}
```

`next_line` is the first unread line, or null at EOF. Starting after the
last line returns empty content and null. Only whole lines fit in the
16 KiB compact JSON budget (96 bytes reserved for the envelope). If even
the first requested line cannot fit, the result is `tool_result_too_large`.

Both tools validate the **whole file** as UTF-8 within 64 KiB, even for a
single hit or line. They do not bind a file version between calls.

### In-memory editing

The optional Client workspace offers guarded `read_file` and `edit_file`
together. The Client selects one existing UTF-8 document. Both tools require
its exact path (1–1,024 UTF-8 bytes without NUL). This is an opaque identifier:
no filesystem lookup, normalization, creation, rename or deletion. A different
path returns `tool_file_not_found`. Content is limited to 64 KiB before and
after editing.

`edit_file` is a mutation. Supply exactly `path` and an array of 1–16 `edits`.
Each edit contains only `oldText` (nonempty) and `newText` (possibly empty),
both strings. For example:

```json
{"path":"notes.txt","edits":[{"oldText":"apple","newText":"pear"}]}
```

The Executor matches all targets literally against **one current snapshot**,
not the model's previous read. Each must occur exactly once, counting
overlapping occurrences. Unique, disjoint replacements apply simultaneously.
Bytes outside the spans, including line endings, are unchanged. Approval,
if configured, covers that specific version and result. Immediately before
commit the Executor compares the selected path, version and full content.
Success returns `{"applied":true,"version":2}` for the first change; the
version starts at 1 and advances once per successful batch.

Malformed requests (`invalid_params`), missing, ambiguous or overlapping
targets (`missing_match`, `ambiguous_match`, `overlapping_matches`, including
duplicates), an unchanged result (`no_change`) or an oversized result
(`tool_result_too_large`) reject the entire preparation before review. A
denial (`tool_permission_denied`), changed snapshot (`stale_snapshot`) or
exhausted version (`version_exhausted`) also leaves this call unapplied.
These return the ordinary structured error shape. Because match diagnostics
precede approval, registration itself permits content probing. Use only with
documents already authorized for disclosure to the model. Reread on conflict;
a lost reply is **not** such a result and is unsafe to retry blindly.

### Selected-file editing

The opt-in [Linux Client Executor](../crates/moly-client/README.md#selected-file-editing)
uses the same two guarded contracts, input shapes, output bounds, exact
matching, approval previews and success shape as the in-memory editor.
It restricts each path schema to a one-element enum and independently
enforces the exact relative name. No model input selects a filesystem path.

The version is local to the selection, starts at one and advances for each
commit and each observed change or failed snapshot refresh. Unrelated in-place changes before
preparation are preserved. The Executor binds review to the parent, inode,
owner, group, mode, modification and change times and full bytes. It rejects
observable drift or an unverifiable snapshot as `stale_snapshot` at commit. This is not a durable change
log: an unobserved edit and undo indistinguishable at filesystem timestamp
resolution cannot be detected. An external inode replacement is **not** a
new grant. Unavailable reads or preparations return `tool_file_not_found`.
A known pre-rename refusal such as lock contention during execution can
return `edit_unavailable`. Once rename is attempted, a failure to establish
success is a fatal `edit_uncertain` callback error, not a recoverable edit
conflict. Inspect disk before repeating work. No wire version changes.

## Steering and follow-ups

These additive v3 commands use named parameter objects. Queue requests require
unique JSON keys throughout (including escaped spellings); ambiguous frames
are invalid. Send and cancel reject unknown parameters rather than ignoring
a misspelled constraint. Older Servers return `unknown_method`; do not fall
back to starting or canceling a run.

- `message.send` accepts 1–65,536 UTF-8 bytes, like `run.start`. The session
  mailbox orders competing sends, cancellations and completions. Either mode
  without a target starts a run immediately if idle. Otherwise input queues.
  `run.start` itself still rejects overlapping work with `run_busy`.
- `mode: "steer"` takes priority. After **all** accepted foreground calls
  have matching results, append at most one steer as a user turn before the
  next model step of that run. No interruption or extra step. Check the actual
  continuation with the same worst-case credential allowance as guarded
  admission. If the head cannot fit, defer it without bypassing it, failing
  the underlying continuation, or spending its reserved capacity.
- Optional non-null `expected_run_id` is for steering only. Reject a nonactive
  target with `stale_run`. A final answer ends the run; it does not create
  another in-run model step. Any undelivered targeted input is now held with
  outcome `target_ended`, never retargeted.
- `mode: "follow_up"` always requests a separate run. On normal completion
  the Server immediately starts the next eligible input: untargeted steering
  first, then follow-ups, FIFO within each mode. Further steering can enter
  the new run. Continuous steering can delay follow-ups. A new run uses the
  configuration snapshot captured for that send, with current available tool
  registrations at delivery. In-run steering retains the active run's config.
- Run cancellation or failure **holds** all still-pending input. Held entries
  never schedule, even after another run. Inspect with `message.list_pending`;
  save the desired text, discard the old ID with `message.cancel`, and only
  if intended submit a fresh send (new ID, explicitly choose any new target).
  Discard and resend are not atomic. Canceling a pending or held message
  never cancels a run. A delivered, unknown, or already discarded ID gives
  `not_pending`. Cancellation never rolls back external effects.

Pending input is in memory, outside history. Per session the combined limit
is 16 entries and 131,072 UTF-8 bytes of text including held entries;
`queue_full` rejects overflow without eviction. Immediate delivery needs no
queue slot. Disconnecting the sender does not withdraw work. All attached
peers with the session ID can inspect and discard pending text. Treat it as
sensitive. There is no durable queue or retry deduplication.

A send returns `{session_id, message_id, revision, state, run_id?}` with
`state` either `queued` or `delivered`. Session subscribers receive each
transition as a live `message.event` with the same receipt shape. Other
states: `canceled` (explicit discard), `held`, `target_ended`. Only
`delivered` and `target_ended` include `run_id`. Delivery means accepted
into model input, **not** successful inference. It commits canonical
`message_accepted` (also mid-run), and, for new runs, `run_started`, before
the delivery receipt and next `model_call_started`. Accepted user messages
survive subsequent cancellation or failure; partial assistant/tool context does not.

Queue revisions start at zero and increment once per transition. Receipts
may precede RPC replies. They neither consume canonical sequence numbers
nor replay on subscribe. Subscribe first, then reconcile via
`message.list_pending`: one atomic snapshot of queue revision, nullable
active run ID, pending entries (`message_id`, `mode`, `message`, nullable
`expected_run_id`, `held`; eligible in priority order then held), and the
last 64 receipts oldest first. Ignore already reconciled revisions. A lost
acknowledgment or truncated receipt window can leave an uncertain outcome;
never blindly repeat a request.

## Canonical events and ordering

Events use `type: event`, `event: session.event`, and a typed `params` object with
`session_id`, `seq`, and `kind` plus kind-specific fields. The session actor assigns
contiguous sequence numbers at commit, starting with `session_created` at 1.
Network arrival across connections is not a semantic ordering guarantee.

A successful hosted-tool run follows:

```text
session_created
message_accepted
run_started(config_revision)
model_call_started(ModelCallId)
tool_started(ToolRunId, ExecutorId, generation)
tool_completed(matching lease)
model_call_started(new ModelCallId)
assistant_message
run_completed
```

`tool_completed` means a matching result was committed, including a known execution
failure; it does not assert that the requested operation succeeded. The event does
not carry the result or a success flag. Known failures are conveyed in model context.

`run_failed` and `run_cancelled` are alternative terminal transitions. Outstanding
ToolRuns become unsuccessful when their owning run terminates; the current implementation does not emit a
separate terminal event for each abandoned tool. Late completions are fenced by
both RunId and lease.

The bundled Agent Server checks run cancellation before starting local work and
while a reverse `tool.execute` frame is queued or waiting for its first write.
Cancellation observed there discards the unsent request. The first write can
race cancellation. Once any bytes have been accepted the writer must finish the
frame or close the connection, not splice in another message. There is no v3
recall message. An executor may still start or finish that callback **after**
`run_cancelled`. Cancel does not undo external effects.

Subscribe replay and live attachment are a single mailbox operation: events after
`after_seq` are replayed before subsequent live events, without a gap. Events may
arrive before the subscribe or run-start response. Re-subscribing can intentionally
redeliver events; consumers track per-session sequence. The Agent Server retains the most recent
1,024 events. Too-old cursors return `replay_unavailable`; cursors ahead of the live
head return `invalid_seq`. There is no durable head, persistence, or retention
promise across Agent Server restart.

Common error codes: `not_initialized`, `incompatible_version`, `unknown_method`,
`invalid_params`, `invalid_config`, `revision_conflict`, `not_found`, `run_busy`,
`not_active`, `not_configured`, `invalid_seq`, `replay_unavailable`, `invalid_tool`,
`unknown_tool`, `executor_lost`, `stale_tool_result`, `tool_timeout`, `step_limit`,
`unbounded_result`, `provider_request_too_large`, `result_contract`,
`slow_consumer`, and provider/executor-specific failures. Consumers must tolerate
new codes and must not parse human-readable messages.

## Saved discovery negotiation v1

The [handshake](../conformance/schemas/saved-handshake-v1.json),
[catalog](#saved-catalog-transfer-v1) and [inspection](#saved-inspection-transfer-v1)
are supported by the [native Client SDK](../crates/moly-client/README.md#read-only-saved-discovery).
The bundled Agent Server returns `unknown_method` for all four unless the
operator [enabled discovery at startup](../README.md#standalone-saved-discovery).
These methods do not change ordinary v3 initialization, read or change
Provider configuration, create live sessions or enable saving.
Only trusted local Clients may select trusted, credential-free local Stores.
The Agent Server must authorize each request. Neither a workspace filter
nor a negotiation or transfer ID grants access.

After v3 initialization, negotiate separately for **each** new listing
or inspection. Do not send configuration, a workspace or a session ID yet:

```json
{"version":1,"type":"request","id":2,"method":"saved.discovery.negotiate","params":{"saved_discovery":1,"history_version":2}}
{"version":1,"type":"response","id":2,"result":{"role":"server","saved_discovery":1,"history_version":2,"read_only":true,"negotiation_id":"00000000-0000-4000-8000-000000000002"}}
```

Offer discovery 1 and history 1 or 2 as unsigned 16-bit integers.
Distinguish unsupported versions (`incompatible_version`) from malformed
offers (`invalid_params`). Require the exact affirmative response above
with the offered versions and a fresh canonical nonnil UUID. Unknown method,
legacy initialization, wrong role, refusal or malformed response: stop
without sending configuration. Never downgrade, retry or fall back.

Only then send `saved.discovery.query` with exactly
`{negotiation_id, history_version, binding, query}` on that connection.
Repeat the exact identity and history version. Atomically consume the
matching negotiation before processing the request, even on failure.
Reject unknown, expired, reused or cross-connection identities. Bound the
number and lifetime of pending negotiations; drop them on disconnect.

- `binding` is `{command, namespace, options}`. Use the [Store namespace
  and options rules](session-store-protocol.md#establishing-a-discovery-channel).
  The Client resolves the command explicitly; no credentials anywhere,
  including options, literal arguments or environment. No launch data
  from history. Opaque options cannot enforce this trust policy.
- `command` requires an absolute local `executable`, an `args` array and
  the complete `env` object, even when empty. No shell or inherited
  environment. At most 128 arguments and 128 variables. No NUL. Paths,
  arguments and values each allow 32,768 UTF-8 bytes. Variable names
  require 1–256 UTF-8 bytes without `=`. Enforce platform launch rules
  separately, including a native `.exe` and distinct keys on Windows.
- `query` is either `{kind:"list", scope, limit}` for the first
  [catalog page](#saved-catalog-transfer-v1), or
  `{kind:"inspect", session_id}` for the first
  [inspection chunk](#saved-inspection-transfer-v1). No Store position,
  creation, claim or activation. Pin the binding and history format for
  the observation. Do not send configuration again on continuations.

The standalone Server requires one operator-approved binding for its
lifetime. Its startup document is the `Binding` definition in the handshake
schema, **not** a query or an envelope. Apply the same duplicate-key,
numeric token and command rules as for a query. Both the input including
whitespace and its compact representation must fit 1 MiB. The Server
checks every field against this pin before launch and publication. Compare decoded
strings exactly (including paths and environment keys), arrays in order,
and objects by key and value regardless of member order. No case folding
or path resolution. Compare integers exactly; fractions and exponents
use finite binary64, distinct from integers. Distinguish signed floating
zero; the bundled decoder treats `-0` as negative floating zero.
Whitespace and equivalent string escapes do not affect the match.
The pin is not returned to Clients. All trusted local Clients with a
match may inspect the whole namespace.

Negotiation must never launch a Store. Only an explicit authorized query
or catalog continuation can do so. The Agent Server independently
[negotiates with each Store](session-store-protocol.md#establishing-a-discovery-channel)
before sending its binding. Never create a namespace during discovery.

Reject extra or missing payload fields, noncanonical identities and
malformed integers. Check the entire encoded 1 MiB Agent frame, not just
the configuration. The Agent JSON decoder requires literal string type
`request` for these two methods and `saved.discovery.read` and
`saved.discovery.next`, and `response` for replies marked by
`result.saved_discovery`. Reject numeric variant indices and duplicate
keys anywhere in such frames, including escaped spellings. For query
requests also enforce the [Store numeric token rules](session-store-protocol.md#version-and-channel)
before forwarding opaque options. Nested opaque markers alone do not
select these framing rules.

### Discovery refusals

Use ordinary correlated v3 errors. Do not expose configuration, private
positions, child output or stored content. The bundled Server uses:

| Code | Meaning |
| --- | --- |
| `invalid_params` | Invalid payload or unknown, expired, consumed or wrong-connection position or agreement |
| `incompatible_version` | Unsupported discovery or history offer |
| `discovery_denied` | Binding mismatch or Store denial |
| `discovery_busy` | Server capacity or retained-state limit |
| `discovery_not_found` | Store reported `not_found` (e.g. missing namespace or session) |
| `discovery_view_lost` | Store rejected a missing, expired or mismatched inspection view (`revision_conflict`); the session may still exist |
| `discovery_corrupt`, `discovery_limit` | Store reported corruption or exceeded a limit |
| `discovery_incompatible` | Incompatible Store handshake or unsupported data |
| `discovery_protocol` | Invalid Store response or snapshot after negotiation |
| `discovery_timeout` | Observation or Store exchange timed out |
| `discovery_unconfirmed` | Could not confirm child launch or cleanup status, or lost worker |
| `discovery_unavailable` | Other Store or service failure, including a success that could not be sent |

A refusal is not an empty result. Discard incomplete transfers; do not
retry a position. A connection can close without a usable reply, including
after partial delivery. The bundled Server allows 30 s for pending
agreements and five minutes from the first result for a transfer, not per
page. See [Server limits](architecture.md#discovery-supervision).

## Saved catalog transfer v1

The [page contract](../conformance/schemas/saved-catalog-v1.json) requires
an explicit [scope and limit](session-store-protocol.md#scanning-a-catalog).
Keep both fixed, along with the connection and Store binding. A workspace
filter is not authorization; never substitute all-accessible on failure.

Each successful page returns exactly
`{saved_discovery: 1, position, items, unverified_scope, more}`:

- `position` is `{listing_id, page}`. Generate a fresh opaque canonical
  nonnil UUID per listing, independent of session IDs. Number pages from
  zero using unsigned 32-bit integers. Never wrap.
- Preserve the [Store item and gap semantics](session-store-protocol.md#scanning-a-catalog)
  and order, including any loss warning and advisory availability.
  Only all-accessible pages may include problem IDs. Reject an entire
  failed page; do not report a partial result or imply a complete listing.
- `more` is true exactly when the Store supplied a private continuation.
  Never send that cursor: it can identify an omitted session. Even an
  empty filtered page can have more. This is not a cross-page snapshot.

When `more` is true, send only the exact position with `page` incremented
by one as the parameters of `saved.discovery.next`. Reject missing or extra
fields, mismatched IDs, skipped pages and replay. Use the same frame
and duplicate-key rules as inspection. Limit retained state and lifetime;
discard continuations on completion, failure, expiry or disconnect.

The Agent Server must check the real cursor before projecting each page.
A Client can check only **possible** progress. Interpret UUIDs in lexical
order as unsigned 128-bit integers. Start with lower bound zero. Require
strictly increasing visible IDs above that bound. The minimum candidates
examined is the row count plus one for a scope gap, or at least one when
`more` is true. It must fit the requested limit. Advance the bound by that
minimum, raising it to the last visible ID if greater. Reject overflow
or a nonfinal page with no IDs remaining. All-accessible nonfinal pages
cannot be empty. Never use this inferred bound as a Store cursor.

## Saved inspection transfer v1

The [inspection contract](../conformance/schemas/saved-inspection-v1.json)
requires a [separate negotiation](#saved-discovery-negotiation-v1).
Never treat a listing as an installed inspection.

The [Store's pinned entry pages](session-store-protocol.md#inspecting-one-history)
are not Agent Server frames. Even a single valid header can exceed 1 MiB
once quoted. Instead, after independent validation, transfer one immutable
UTF-8 JSONL snapshot: the exact original header and all entry lines in
strictly increasing sequence order, followed by the selection constructed
from the inspected head and revision. Terminate **each** line with LF;
no raw CR. Require full-tree history v1 or v2 with all original and compact
size limits. Preserve whitespace, siblings, opaque data and integer spelling.
Carry any possible-loss warning separately on every chunk: the portable
snapshot has no field for it.

Each successful inspection or subsequent read returns a chunk
`{saved_discovery: 1, position, text}`. The position contains:

- `inspection_id`: a fresh, opaque, canonical nonnil UUID for this transfer.
  Not a session, Store cursor, claim, live activation or permission.
- `history_version`: the negotiated portable format, integer 1 or 2.
- `view` and `availability`: the [exact inspected metadata](session-store-protocol.md#scanning-a-catalog),
  including the integrity status and any verified byte boundary on every
  chunk. Availability is advisory and frozen at inspection time.
- `total_bytes`: integer 1–67,108,864 for the whole snapshot including LFs.
- `offset`: zero-based integer byte position in that snapshot, initially
  zero. Not an entry index or journal position.

Take the **longest** prefix of the remaining data ending at a Unicode
scalar boundary within 393,216 UTF-8 bytes. Measure decoded text, not
characters or JSON-quoted length. Records can span chunks. Of the raw bytes
below 0x20 only LF and tab are permitted. With compact UTF-8 JSON,
use short escapes for these, double quotes and backslashes. Thus quoting
adds at most one byte per input byte plus two delimiters. Still enforce
the 1 MiB limit on the entire envelope.

Add the decoded byte length to the offset. Equality with the total ends
the transfer; otherwise send the position with **only** that offset updated
as the parameters of `saved.discovery.read`. Never re-open, seek, skip,
retry or mix inspections. Reject extra or missing payload fields, noncanonical
identities, malformed integers, zero progress and any mismatched position.
Apply the [saved discovery framing rules](#saved-discovery-negotiation-v1).

The Agent Server must bind the transfer to the authorized connection and
Store binding, limit its lifetime and memory, and release it on completion,
failure, expiry or disconnect. On either end discard incomplete transfers.
Before presenting content, recheck all branches, selection, order, session
ID and count against the view. Keep warnings attached. Nothing here
authenticates the source, changes stored data or authorizes execution.

## Compatibility evidence

Root `conformance/` traces use fixed logical IDs and explicit sequence numbers.
Tests exercise fixtures independently of Agent Server process IDs and endpoint locations.
The same framing and duplex suites exercise the Agent Client SDK's and Agent Server's
private local-IPC transports. Agent Client SDK end-to-end tests spawn the actual
`moly-server` executable and exercise its listener, provider HTTP boundary, state
machine, and executors with deterministic
local fixtures. Neither SDK nor CLI links Agent Server implementation code. The common
MPP host SDK, `moly-provider-client`, has a separate private Provider STDIO transport;
the Agent Server uses it without importing the Agent Client SDK. Separate independent-host
and direct CLI process checks are recorded in [verification.md](verification.md).
The preserved v1 trace uses its historical configuration DTO, not the live v3
configuration schema. The v1 Provider JSON schema is also retained as a historical
contract; live Providers use v2. Cross-language Provider tests use a Python implementation
spawned by the Agent Server and exercised through the public Agent Client SDK. MPP has a
language-neutral JSON Schema; there is no whole-system schema generator or
separately packaged conformance runner yet.
