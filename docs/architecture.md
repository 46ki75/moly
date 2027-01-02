# Architecture generation 0

Status: experimental, in-memory, single-machine runtime with replaceable Provider
processes. The Moly Provider Protocol (MPP) host boundary supports the Agent Server and
explicit direct CLI model-only chat. The Session Store protocol has an internal
process client, two bundled backends and a test peer, not runtime persistence.
The repository started empty; no implementation has been archived.
See [verification results and limits](verification.md).

Agent Server is the formal component name: it owns the agentic loop, coordinating
model calls, hosted tools, and continuation. Older **Server** terminology aliases
Agent Server. The `moly-server` executable/crate, Rust symbols such as `ServerId`
and `SERVER_VERSION`, wire role `server`, method strings, schema IDs/filenames, and
protocol versions remain unchanged for compatibility.

## Conversation history contract

[Conversation history v1](conversation-history.md) is a separate, independently
versioned data contract in `moly-protocol::history`, not MPP or an Agent Server
runtime checkpoint. Pure JSONL codecs/validation preserve session IDs, typed entry
ancestry, selected heads, and opaque Provider replay/continuation data. They do not
activate sessions, reconstruct model context, persist credentials, or execute work.
[History v2](conversation-history-v2.md) adds a separate full-tree validator
in `moly-protocol::history::v2`. It checks run order, bounded admission and
attempt correlation across branches. Inspection reports unfinished runs and
unacknowledged dispatches independently of the selected path. Neither version
implements runtime save/resume or direct-mode persistence.

[Agent Server Core's projection](../crates/moly-server/src/core/reconstruction.rs)
is compiled only for conformance until saved-session integration. It validates
the entire v2 tree, requires a settled session and a between-run boundary or
root, and derives a candidate from the selected path. Completed runs contribute
all messages in order. Other closed runs contribute only the recorded
`start` and `steer` messages. The candidate keeps Provider metadata and
separate historical assistant attribution. Each user message has a position
and a reference to its exact source entry in this snapshot, outside the
message itself. Identical text can occur twice in one run or on different
branches.

This is a structural preview, not a ModelRequest. An input can survive
[a crash before mailbox acceptance](https://github.com/46ki75/moly/issues/68#issuecomment-8270307744).
Neither its source entry nor closing the run establishes acceptance or
permission to send it to a model. The candidate can exceed one MPP frame
and does not establish replay compatibility, current authority, Provider
binding, credentials or queue state.

The [title preview](../crates/moly-server/src/core/naming.rs) is also
conformance-only. It checks the whole v2 tree but does not need an idle
session or a selected branch. For an unnamed, nonforked conversation,
the host supplies one consistent, authorized observation with synthetic
acceptance bounds for every start. A queued turn counts at acceptance;
steering cannot be first because delivery requires an accepted start.
Even if all starts were accepted, [receipt consumption can differ from
write order](https://github.com/46ki75/moly/issues/68#issuecomment-8268453542).
Suggest a title only if one confirmed start's latest possible acceptance
strictly precedes every other start's earliest possible acceptance.
Missing information about acceptance or renaming is not proof of absence.

The fixture uses only the first line, trims whitespace and controls,
replaces internal ones with spaces and limits the result to 80 Unicode
scalars including any truncation mark. A blank line gets a placeholder.
These are preview choices, not storage limits or terminal escaping.
A manual rename takes precedence over an initial name or a suggestion.
A preview cannot authorize a later write. Publication would have to
respect intervening renames. Current Stores supply neither the necessary
evidence nor editable [title metadata](session-store.md#titles-and-retention).

The experimental [Moly Session Store Protocol (MSSP) v1 and v2](session-store-protocol.md)
defines a separate boundary. `moly-protocol::store` checks individual payloads
(up to 4 MiB excluding LF) and correlates replies, not transport, channel
state or ownership. The codec, process client and both bundled Stores
pin the MSSP and history versions independently for a whole channel.
MSSP v2 acquisition adds a protected per-session commit count. Linux JSONL
reports the unused part of its 100,000 distinct commits; volatile memory
reports zero because quotas are shared. This does not check history limits,
reserve disk space or enable saved execution. A mismatched stored format
fails explicitly, including during discovery; no migration or fallback.
Commits and pages carry at most 64 entry strings totaling at most 1 MiB decoded. Full-tree validation still requires
the session header, all pages and selection. Frame limits bound encoded bytes,
not intermediate JSON allocations.

The separate [read-only discovery v1 codec](session-store-protocol.md#read-only-discovery-v1)
uses the same frame and record limits. A page examines at most 64 candidates,
not just matches. Explicit workspace filters are 1–16,384 UTF-8 bytes.
Inspection pins one immutable view per channel, including any loss warning.
The standalone Linux Store and internal process host implement this channel.
The [Agent inspection codec](protocol.md#saved-inspection-transfer-v1)
uses sequential UTF-8 slices of at most 384 KiB inside the smaller 1 MiB
Agent Server frame. Both sides check the complete snapshot and its view.
The [catalog codec](protocol.md#saved-catalog-transfer-v1) retains the
actual Store cursor on the Agent Server side. Clients see a listing ID and
page number, not omitted session IDs. The [Agent handshake codec](protocol.md#saved-discovery-negotiation-v1)
checks a one-use agreement before a trusted Client supplies the resolved
Store binding and initial query. The [native SDK](../crates/moly-client/README.md#read-only-saved-discovery)
implements the Client side. On the standalone Agent Server, this requires
[operator opt-in](../README.md#standalone-saved-discovery) for a single
trusted local binding.

Each SDK connection remembers up to 4,096 accepted discovery agreements
and at most one initial transfer ID per agreement, without eviction.
For discovery, the reader rejects a reply if the local byte stream has
not yet accepted the complete request frame at correlation. This is not
proof of receipt by a trusted Server. The reader records IDs before waking
a waiter that may never resume. As for other RPCs, it ignores late replies
after cancellation removes a pending request.

Reused agreements invalidate a still-waiting query. A repeated listing
ID also invalidates the earlier continuation and any outstanding fetch:
the next request would otherwise be ambiguous. Before each first-byte
attempt, the writer checks for invalidation and dropped discovery waits.
A write already in progress can race cancellation. After any progress
the writer must finish the frame or close the connection.
Continuation handles do not keep a Client alive. The SDK admits one
inspection per connection and moves assembly and tree validation onto
Tokio blocking workers. Dropping the wait does not free a worker's slot
early. This bounds concurrent assembly, not process memory, connections
or results retained by the application.

The snapshot codec bounds records to 1 MiB, snapshots to 64 MiB, entries to 100,000,
and JSON-valued payloads to 64 nested edges. Unknown semantic records, malformed
references, duplicate JSON keys, and lossy integer conversions fail explicitly.
These are history limits, independent of MPP framing and Agent Server event replay.

The [recording planner](../crates/moly-server/src/core/recording.rs) is also
compiled only for conformance. Given an MSSP v2 grant and ordered v2 entries
from a reconciled revision, it previews one new commit or checks room for
inference. It validates the entire proposed tree and measures both original
and compact records, including LFs and the replacement selection. Even an
empty selection change spends a commit. This reference check revalidates
the tree per change; it is not a runtime performance target.

For the [remaining recording budget](session-store.md#recording-budget),
assume one compact entry per future commit, consecutive revisions above
the proposed revision and maximum-width timestamps. Before inference
allow a full assistant record and the longest end. Admission may share
the proposed commit with the first dispatch intent. Include every bounded
result and check both ways to close an unanswered attempt.

Explicit recovery needs only the remaining acknowledgment and/or
interrupted closure. Check for sequence exhaustion before constructing
the proposal: the two entries can share a commit but not a sequence. A hidden
run can be closed without changing the selected head. This preview neither
spends the grant nor establishes ownership, durability, fresh operation
IDs, live authority or consent. After a write, advance or reconcile the
view before checking more work.

### Private writer conformance

The [Agent Server writer](../crates/moly-server/src/core/recording/owned.rs)
uses a dedicated supervised Store process for **one session**, not
a live activation. It requires MSSP v2, history v2 and `process_crash`. It
acquires a fresh claim, pins page count and head to that grant, bounds the
aggregate bytes, and validates the complete tree before accepting the view.
It retains the original records for exact prefix comparison. Full reloads
and validation here are reference checks, not a paging optimization.

Opening existing history and [creating a fresh session](../crates/moly-server/src/core/recording/owned/creation.rs)
have different requirements. For creation, take the configured execution
directory from the Agent Server, not a Client's listing filter. Keep it
available for the pre-save notice. Resolve the discovery key outside the
configuration lock. Missing configuration, failed resolution or a key
outside the discovery byte limits prevents creation. The tests supply
synthetic keys, not a Git or filesystem resolver.

Admission checks the same Server, revision and execution directory before
launch. Even changing away and back invalidates a preparation. After
admission, reconfiguration cannot retarget the write. The Agent Server
generates the session ID, operation ID and exact full-tree header with
that key as the workspace hint, without a user message, title or fork.
A group key alone cannot recover the exact execution directory.
Retain the binding and creation command outside the worker.
Only a matching durable creation receipt permits acquisition
on that channel. It proves neither ownership nor that the tree is still
empty. Check the exact header bytes, revision zero, null head and zero
count before reading even the empty page. A later commit selecting the
empty root still disqualifies the session. The returned idle writer is not
permission to accept input; the actual recording budget still applies.

Keep the creation owner outside Client tasks. The host must drive
`wait` to completion, but can drop and repeat that wait without losing
either worker or its result. Even a completed wait inside a canceled
join leaves the writer or failure with the owner. The host takes the
result once, synchronously, and must retain any writer it receives.
Check for channel loss both when collecting the worker result and when
handing over the writer. Neither check proves continued ownership.

Distinguish nondispatch, unconfirmed creation (including a lost first
worker), and confirmed creation without a fresh writer. These failures
do not trigger retry, deletion or resumption. Unlike a commit at a
superseded base, a creation retry could still publish. This in-memory
owner provides neither crash reconciliation nor live shutdown supervision.

The writer previews each new commit and updates its view and remaining
guarantee only on a matching durable receipt. Losing the channel fences
the writer. An ambiguous write, including a dropped exchange, leaves its
exact command pending. Explicit reconciliation launches the same binding,
reacquires and compares immutable history:

- With no outstanding write, reload the validated view without a retry.
- For a pending write, reacquisition at the unchanged base rules out
  publication. Never resend in that case, even if a read subsequently
  fails and another owner writes. Still validate the full latest view.
- Otherwise, at a higher revision require evidence consistent with the pending
  change. Retry only the exact operation with the new claim and the **old
  base**, which cannot publish now. Only a verified receipt confirms it.
  Keep the latest acquired selection and grant, not the receipt revision.
- A lost page or retry receipt leaves the writer fenced. Keep the latest
  pin, observed heads, record bytes, selection sizes and sequence intervals
  across attempts. Check each head against the prefix where it was selected,
  not just the final tree. A contradictory view retires this writer.
  Revision distance bounds possible spending; it never establishes capacity.
  A new grant replaces the old one.
  Check pending revision, head, count and grant constraints before reading
  pages. Reject reuse of any claim observed by this writer, including on
  failed attempts. This reference check retains one ID per acquisition
  until the writer is dropped, not in the journal.

The private [recovery decision layer](../crates/moly-server/src/core/recording/owned/recovery.rs)
uses that reconciled view, not a Client-supplied snapshot. Inspection identifies
the open run and any unanswered dispatch across the tree, including the exact
historical request by assistant and call index. A local pin matches only that
writer's installed view. Any successful change or reacquisition invalidates
prior pins, even if the revision is unchanged. Neither a pin nor a Store
claim establishes an activation, a user's inspection or the absence of live work.
The caller must establish those separately.

An explicit decision names the dispatch to acknowledge after inspection or
the run to close as interrupted. Closing with an outstanding attempt requires
both targets and records both entries in one commit. Acknowledgment alone
never moves the head. Closure explicitly keeps the old selection or selects
the new end. The [history rules](conversation-history-v2.md#closure-and-unknown-outcomes)
and recording budget still apply; no other execution evidence is created.

In conformance, the host gives the sole writer and one decision to
`Recovery::begin` and keeps the owner outside Client tasks. A worker
runs the low-level write independently. Dropping `wait`, even after it
returns readiness, leaves the outcome and writer for one synchronous
`take`. Worker loss returns neither and does not rule out publication.
The worker arms the idle monitor before queuing its result. Joining the
worker and taking the result each recheck for observable loss. This
can fence the writer without erasing a confirmed write or a specific
refusal. Ambiguous writes still require explicit reconciliation.

The test-only `Writer::fork_evidence` previews the installed selection of
an idle writer. Like mailbox admission, it requires an unfenced writer,
a settled **whole tree** and a root or end selection. It borrows the
original records in sequence order and identifies the immediate source
session and branch point. Keep the ancestry and exactly the
[acknowledgments](conversation-history-v2.md#closure-and-unknown-outcomes)
of its dispatches. These administrative leaves can precede or follow an
end. Ancestry alone loses them; a sequence prefix can also include
unrelated branches. At the virtual root the record set is empty.

This is source evidence only. It does not select a new head, check live
work or consent, assign destination metadata, establish capacity, or
publish a fork. Ordinary creation followed by commits would expose an
incomplete copy. There is no runtime fork or deletion.

No automatic restart, recreation, run continuation or tool retry. The
host must monitor idle loss, keep the writer independent of run and
Client lifetimes, and separately supply Store credentials. Pending commands
do not survive loss of the Agent Server process. These checks cannot prove
Store honesty, detect silent remote lease loss or validate user consent.

### Saved turn cancellation conformance

A [private mailbox](../crates/moly-server/src/core/recording/owned/mailbox.rs)
exercises the [saved cancellation rules](session-store.md#cancellation-races)
for successive starts with synthetic model outcomes.
It requires an owned, settled tree at a boundary. After inspecting the
tree and before issuing an activation, check for channel loss again:
even a freshly extracted writer can lose its claim. On observed loss,
return the original writer fenced for explicit reconciliation. Preserve
any history refusal as the reason for denying activation.

The activation is an in-process identity, not a public address.
The mailbox retains up to 1,024 nonzero
submission IDs per live connection and activation, including early
cancellations and rejected starts. A new scope is needed at exhaustion.
Retire the scope on disconnect without cancelling the turn. The submission,
live run, durable start entry and Store operation have separate identities.

The host fixture supplies attachment and cancellation permission as
ordered mailbox updates, not Client assertions. Retain only the IDs of
attached connections allowed to cancel. Check membership, connection
closure and activation for both submission and accepted-run cancellation.
Detachment or revocation removes permission, not submission history.
The live run ID becomes addressable only when the mailbox consumes the
start receipt, even for a queued start. This tests cancellation, not
authentication, authorization to submit input or a public attach method.

When the mailbox accepts a direct start, delivers a queued start or
delivers a steer, it reports the corresponding history entry ID even if
no work can follow. Each steer has its own entry ID. These IDs identify
records within the bound session, not across Stores or copies. This
in-memory observation is separate from later reconciliation; it is not a
durable record of acceptance or proof that a Client was notified.

For this proof, the mailbox retains those entry IDs in acceptance order
for its own activation, at most one per new user entry. A checked counter
shared by clones of the same Agent Server orders acceptances across its
mailboxes. Assign the position when consuming the validated receipt, before
issuing work or retiring the activation. Workers can finish in a different
order, and hosts can collect reports from different mailboxes out of order.
Different Servers and exhausted positions are incomparable. Exhaustion
does not erase acceptance or wrap the counter.

Reopening starts with no local observations. Settlement can resolve
a queued delivery without witnessing the original acceptance. These
observations do not establish a complete snapshot, survive a restart,
or suffice for title publication or `--continue`.

The mailbox owns one writer, either idle or in one worker. The join handle
ties a completion to the pending step; no second turn can replace it.
Poll the completion or idle loss alongside requests. The host must retain
the mailbox through settlement. `Mailbox::next` returns a borrow: dropping
even a completed wait leaves the report in the mailbox. Only a synchronous
`Report::take` transfers it to the host. A following worker can finish in
the meantime, but its result cannot overtake the report. Collect it before
submitting more work, changing the head, closing, reconciling or extracting
the writer. Cancellation and disconnect remain independent.

Before returning work or an idle writer, arm loss monitoring in the worker
and check again when the mailbox consumes the completion. This includes
every terminal disposition, even if the last queued input is discarded
while the receipt waits. Check the retained writer again at report
collection and at extraction, even on a retired activation. A pending
check does not prove the pipe or lease is live.

Cancellation or observed Store loss before collection suppresses new work,
not confirmed inputs, deferrals, terminal outcomes or settlement. Recheck
the original Executor route before handing out a synthetic assignment.
If it closed, fail the turn rather than reassigning it; the recorded
dispatch still requires inspection and acknowledgment. This handoff
does not recover a report lost after transfer or a Server crash.

A locally refused start or head change also returns an idle writer.
Check for loss in the worker and again when consuming the refusal,
even though no write was sent. Preserve the refusal and hold any
reserved input. Retire the activation on observed loss, not on the
refusal alone.

A checked final proposal belongs to the exact installed view.
If cancellation wins before the mailbox accepts it, discard
the proposal. Otherwise record it and then the completed end. A rejected
candidate instead leads to a failed end.

If a model call fails without an answer, there is no candidate to check.
The host supplies the run ID and, for tool-enabled turns, the exact
outstanding model call ID. The mailbox rejects late failures, including
during tool execution or answer validation. If failure wins, stop work
and submit only a failed end, without Provider error details. As with
cancellation, report the end only on confirmation and hold pending input.
An uncertain write stops the mailbox; reconcile explicitly, never resume
the old run automatically.

The [queued-start proof](../crates/moly-server/src/core/messages/saved.rs)
reuses v3 input validation, send-time configuration and the bounded priority
list. For a host-authorized send, check the original activation and sender
connection at mailbox admission. A matching session or run ID cannot
substitute for the activation. Reject a sender already known to be closed;
a later disconnect does not retract queued input. Only a confirmed running
turn accepts test sends, not an idle mailbox or one with a pending write.

At a confirmed completed end, expire all targeted input and reserve the
eligible head in the same mailbox transition.
Recheck for observed ownership loss before doing so. A failure or cancellation
holds pending input instead. The reserved item stays inspectable and charged
against both limits but cannot be discarded. It has no Client submission ID.
An exact internal run cancellation is distinct from discard and confers no
public cancellation permission.

Confirming a queued start consumes its reservation even if no work can
follow. Definite nonpublication holds the input and stops automatic delivery;
an uncertain receipt leaves it reserved. When the mailbox stops during
a queued start or steer, it immediately holds every other pending message
without its send-time configuration. Only the unresolved message cannot
be discarded. The pending order stays the same if it later becomes held.

If the writer survives, the stopped mailbox reuses its worker slot for
explicit reconciliation without requiring the user to discard held input.
An unchanged exclusive base can rule out publication even if a later read
fails. Hold the input in that case but keep the writer fenced. Even a
recovered delivery cannot signal work or revive the mailbox. Pending or
held input blocks ordinary writer extraction and remains volatile.

The test-only mailbox also serializes explicit
[execution-head changes](session-store.md#what-survives). The host supplies
an authorized request for a different head at an exact activation and
revision. Require an idle mailbox with no pending or held input. In the
worker, check for the virtual root or a run end, then commit the selection
without appending entries. While waiting, refuse competing changes and
starts. A local preflight refusal leaves the old selection in place.

On confirmation the fixture retires the activation, not the session.
Otherwise a delayed start addressed before the switch could land on a
different branch. Even switching back must not revive that address. A
fresh mailbox requires a settled writer and new attachment decisions.
On an uncertain write, reconcile the exact operation: another owner
could have selected the same head or superseded the change. This models
neither public branch controls nor Client notification and reattachment.

Explicit idle close uses the same activation, live connection, revision
and idle checks. The host authorizes it separately from cancellation.
Disconnect alone does not close the session. On admission, retire the
address **before** dispatching `store.release` on the sole writer. Local
observers can wait for retirement, which also occurs on mailbox loss or
writer extraction. This signal is neither a release receipt nor delivery
to any Client.

Keep polling the worker after requester loss. `Released` requires both a
confirmed release and successful direct-child cleanup. `ReleaseCleanup`
preserves confirmation if cleanup fails. Neither says the session is now
available: another owner may already hold it at the same revision. A lost
worker, channel failure or unconfirmed reply cannot establish release or
reaping. Never retry release or reconcile a retired writer. Closing spends
no commit and does not delete history.

The [tool-turn proof](../crates/moly-server/src/core/recording/owned/mailbox/tools.rs)
uses the first confirmed direct input in a fresh conversation. A trusted
fixture supplies the registry and configuration, not stored history. Each
model step gets a fresh ID. Confirm the assistant proposal, check the whole
batch and its recording budget, then confirm admission and each individual
dispatch intent. Only then expose a one-use synthetic assignment after
checking the route and observed Store loss. There is no live reassignment.

A route return and mailbox intake are separate from worker validation.
A cancellation after intake revokes work, not the obligation to validate
and record a valid reply. A confirmed result gates the next intent or,
after the full batch, the next model step with fresh history and request
capacity checks. Report a recording capacity refusal separately from
generic closure; neither is terminal confirmation. An unanswered
dispatch fences further turns even after a failed or cancelled end.
Enable tools before queuing any steering. After the entire batch is
confirmed, the mailbox checks the [optional steering head](session-store.md#recording-budget)
against the active configuration and recording budget. Preview does not
reserve the input. After rechecking cancellation, observed ownership loss
and the exact waiting head, reserve only a fitting steer. Use the same
receipt and reconciliation rules as a queued start but keep the original
run, configuration and model step. On deferral or discard, continue with
the checked unsteered request unless cancelled or fenced.

This is test-only, not the live v3 session actor. It does not start
Providers or Executors or send Client notifications.
Synchronous validation and Store I/O use a blocking worker per outstanding
step in these tests. A runtime host must budget workers **and** pipe
capacity, handle shutdown and limit concurrent bindings. A worker failure
stops progress and may lose in-memory evidence; it is not proof of
nonpublication.

## Dependency boundaries

| Crate | Responsibility | Surface / stability | Allowed project dependencies |
| --- | --- | --- | --- |
| `moly-protocol` | IDs, Component payloads, history DTOs and pure validation | Envelope v1, Agent Server v3, MPP v2, MSSP v1/v2, Store discovery v1, history v1/v2 (independent) | None |
| `moly` | CLI executable; lazy backend selection, config resolution, UI, local direct context | Product / experimental, unpublished | `moly-client`, `moly-provider-client` |
| `moly-client` | Agent Client SDK; public headless Agent Server API, private transport and callback dispatcher | SDK / experimental, unpublished | `moly-protocol` only |
| `moly-provider-client` | Common MPP host SDK; explicit Provider child supervision and private STDIO transport | SDK / experimental, unpublished | `moly-protocol` only |
| `moly-store` | Bundled volatile and Linux JSONL Stores, private STDIO service | Protocol implementation / experimental, unpublished | Protocol only |
| `moly-store-client` | Internal MSSP transport and explicitly selected Store process | Internal / experimental, unpublished | `moly-protocol` only |
| `moly-server` | Agent Server executable; agentic-loop Core, credential authority, Provider host policy, executors, and Agent Server-side transport | Product / experimental, unpublished | `moly-protocol`, `moly-provider-client`, `moly-store-client` |
| `moly-provider-openai` | Standalone STDIO Model Provider; Chat Completions HTTP | Protocol implementation / experimental, unpublished | Protocol only |
| `moly-provider-openai-codex` | Standalone STDIO Provider; ChatGPT OAuth and Responses SSE | Protocol implementation / experimental, unpublished | Protocol only |

All five executable crates are binary-only. None depends on another executable
implementation, including for tests or by source inclusion. Client/Agent Server and
host/Provider communication cross process protocol boundaries. The CLI uses
`moly-client` for Agent Server access and `moly-provider-client` for explicit direct MPP
access; the Agent Server uses the MPP SDK, never the Agent Client SDK. Both SDKs depend
only on `moly-protocol` among project crates. The schema crate has no Tokio,
connection management, Provider implementation, or transport dependencies.
Bundled Providers depend only on protocol among project crates; upstream HTTP/OAuth
belongs in those executables, not either SDK or the Agent Server.

The [portable profile catalog](../crates/moly-client/README.md#profile-catalog)
belongs to the Agent Client SDK. It accepts explicit data, never discovers
configuration and does not change the wire protocol. The SDK library's WASM
build excludes IPC, native Executors and the UUID-based protocol facade. It is
not a browser Agent Server connection or a WASM agent loop.

```text
crates/
├── moly/src/
│   ├── main.rs        argv and lazy runtime/tracing composition
│   ├── repl.rs        line input, local commands, and SDK event rendering
│   ├── backend.rs     shared CLI config resolution and Agent Server startup policy
│   └── direct.rs      direct MPP chat/auth host; local history and credential slot
├── moly-client/src/
│   ├── lib.rs         public Agent Client SDK and protocol facade
│   ├── client.rs      semantic Client and callback dispatcher
│   ├── client/discovery.rs read-only discovery through an Agent Server
│   ├── memory.rs      optional Client Executor over one in-memory document
│   └── transport/     private client-side IPC, JSONL, duplex RPC
├── moly-provider-client/src/  public MPP operations; private framing/supervision
├── moly-store/src/            bounded MSSP STDIO; private volatile and Linux JSONL backends
├── moly-store-client/src/     internal MSSP process client; no Store implementation
├── moly-server/src/
│   ├── main.rs        Agent Server composition root
│   ├── core.rs        authoritative live state machine
│   ├── core/discovery.rs  optional read-only Store supervision and connection state
│   ├── core/registry.rs session capabilities and execution routes
│   ├── core/guarded.rs  registration contracts and batch admission
│   ├── model_provider.rs  MPP SDK adapter; binds UI, Core retains leases/deadlines
│   ├── secrets.rs     generic memory-only credential storage
│   ├── executors.rs   physical local side effects
│   └── transport/     listener, protocol adapter, JSONL, duplex RPC
├── moly-provider-openai/src/  private STDIO service and Chat Completions adapter
├── moly-provider-openai-codex/src/  private OAuth and Responses adapter
└── moly-protocol/src/        Component schemas; independent history DTOs/validation
```

The Agent Client SDK and Agent Server retain separate local-IPC transports. The common
MPP SDK owns a third, private host-side STDIO transport shared by the Agent Server and
direct CLI. Each Provider retains its independent bounded STDIO implementation.
Transport does not belong in the schema crate; sharing host machinery does not
link executable implementations or transfer authority. Core and executors remain
Agent Server-internal; concrete Provider code is not a Rust library API.

The [Agent Client SDK](../crates/moly-client/README.md), `moly-client`, provides
Agent Server connections, typed commands, events, and hosted callbacks. It uses the
caller's Tokio runtime and has no process spawning, config discovery, Provider
hosting, automatic retry, or reconnection logic. Normal CLI mode and the standalone
Agent Server-client example use this library.

The [MPP host SDK](../crates/moly-provider-client/README.md), `moly-provider-client`,
exposes stateless `ProviderClient`
(`Default`/`Clone`/`Copy`) operations `validate`, `authenticate`, `check_step`, and
`step`, plus an `Interaction` callback for explicit authentication. It re-exports
`moly-protocol` as `protocol`. The offline `check_step` does not launch a child.
Each Provider operation launches one initialized child from a resolved
`ProviderConfig`; options and credentials come from that config and the borrowed
credential slot, not stale copies in request fields. A step without a credential
scope sends no credential. Status may read but not replace; login/logout/model
refresh may replace only the selected slot. Committed replacement survives later
errors or cancellation. The host must serialize the slot for the entire operation;
the SDK has no secret store.

Interaction callbacks run inline and are dropped with cancellation, not retained
in a detached registry. The SDK supplies the matching attempt ID in its reverse
response. It owns framing, correlation, bounded cleanup, and sanitized typed
`ProtocolError` failures, not config discovery, UI, persistence, conversation policy,
or an agent/tool loop.

```text
moly executable
    │ moly-client SDK → private client-side transport
    │ local byte stream (Unix socket / Windows named pipe)
    ▼
moly-server executable: Agent Server-side transport / connection adapter
    │ ordinary command / connection-scoped effect channels
    ▼
Agent Server router → optional discovery host → Store client → read-only Store
                    → session mailbox → sequential live state machine
                                         │
                                         ├ model step → MPP SDK → Agent Server-owned Provider → HTTP
                                         └ hosted tool → local executor / Client reverse RPC

moly --direct executable: local context / credential slot / interaction UI
    │ moly-provider-client SDK → private MPP STDIO transport
    ▼
CLI-owned Provider executable → upstream HTTP/OAuth
    (no agentic loop, Agent Server, Session Store, tools, or session/replay authority)
```

One Agent Server listener accepts multiple directly connected Clients. Agent Server,
session, run, model call, executor, connection, and ToolRun identities are separately
typed UUIDs, not PIDs or endpoint paths. An Agent Server ID identifies this live incarnation; crash restoration
and identity across restoration are not implemented.

## Authority and execution

The Agent Server alone owns the agentic loop and is authoritative for agent runs
routed through it. Direct CLI hosting provides only model-chat/authentication, not
an agentic loop or access to Agent Server sessions, history, ToolRuns, or subscriptions.
Session Store access remains Agent Server-only under [the requirements](REQUIREMENTS.md);
runtime access is read-only. Live sessions have no persistence or CLI save/resume.
The [append-only Store proposal](session-store.md) and its disposable
experiments do not change the current ephemeral policy.

The [volatile reference](session-store-protocol.md#volatile-reference-implementation)
runs as `moly-store --memory`. It grants exclusive claims only inside its
own process. Channel termination loses the entire instance; a fresh process
cannot recover it. The same binary with `--jsonl` implements a separate
[private Linux journal](session-store-protocol.md#linux-jsonl-implementation)
with cross-process claims and synchronized append-only commits. It
requires an explicit private root and never falls back to memory. Both
backends validate the full proposed snapshot in the negotiated format
before publication, including v2 run order on unselected branches.

The Linux scanner constructs an appendable journal only after a complete
scan. Both Linux modes reject EOF before the observed file length.
Ordinary operations keep the namespace lock through validation and
publication. For ordinary reads, one nonfinal page can leave a private
[validation index](session-store-protocol.md#linux-jsonl-implementation)
of up to 6,144 block digests, lengths and entry counts plus session,
revision, selected head and file length. It retains no records, journal
descriptor or append state. Every page still rereads the journal.

The separate [`--jsonl-discovery` mode](session-store-protocol.md#linux-discovery-channel)
opens an existing namespace without creating it. For one page or inspection,
it captures journal identities, lengths and advisory availability under the
lock, then releases it before reading. Cooperative writers can append during
validation without changing the captured bytes.

In discovery, a bounded unterminated last line after a verified creation
yields a possible-loss warning with the last verified byte offset, revision
and head. Known-ID inspection also returns the original verified records.
Neither discovery path acquires a claim or returns append state. The
reader retains the verified entries of one inspection for subsequent
reads, not a live file or lock.

The catalog shares the ordinary lexical scan (100,000 directory entries,
one page plus one lookahead ID). It examines up to 64 candidates, stopping
after the journal sizes charged for validation reach 32 MiB, including
damaged and filtered journals. One journal can exceed the threshold.
It isolates invalid data, unsupported formats, unsafe files and missing
sidecars by ID. Invalid journal names, directory failures and unclassified
I/O errors fail the page. There is no snapshot across pages. A
[workspace filter](session-store.md#first-filesystem-candidate) can produce
empty nonfinal pages. Ordinary MSSP operations still reject torn journals.
The CLI does not start or access a Store.

The internal `moly-store-client` is reserved for the Agent Server. Only
its [discovery path](#discovery-supervision) serves runtime requests.
The following writer behavior is exercised in conformance only.
Unlike a one-shot Provider invocation, `StoreClient` keeps
the same explicitly launched process and binding across operations. The
host supplies an absolute trusted executable (on Windows, an `.exe`),
literal arguments, complete environment and separate Store credential.
No inherited environment, shell expansion, forwarding of child stderr,
credential lookup, automatic retries or backend substitution. After verifying
the role and both versions it sends configuration and checks the namespace
and exact durability policy before accepting data operations.

One exclusive borrow serializes calls. Deadlines cover handshake I/O (3 s)
and each configuration or data exchange (10 s), not process spawning or
synchronous validation. Once sending a create or commit starts, only a
valid receipt confirms publication. A missing or invalid reply is uncertain.
Even a well-formed error carries no operation ID: the host preserves its
code as `Unconfirmed`, retires the channel and requires reconciliation.
This conservative policy can lose a volatile instance on a conflict.
Failure detected before attempting the write does not require write
reconciliation, but a failed channel still invalidates claims. Dropping a
pending exchange closes the channel and requests child termination; all
claims on that channel must be treated as lost. An idle host can poll
`wait_for_loss` for child exit, stdout failure or unsolicited output. This
cannot detect silent loss of a backend lease or a closed child stdin alone
(the next write can fail). Readable unsolicited replies
before dispatch and buffered surplus fail the channel. This requires a trusted
Store: correlation is not authentication or proof that a peer stored anything.
Only successful explicit shutdown of a live channel confirms reaping;
cancellation uses best-effort cleanup. Cleanup covers the direct
child, not descendants, abrupt host death or external effects. Stores must
not pass their pipes to descendants. In particular, Windows blocking pipe
workers can outlive retirement while another process holds the opposite end,
causing replacement timeouts or unbounded runtime shutdown. Budget two
blocking workers per channel including overlapping cleanup, in addition
to unrelated work. Explicit release and reconciliation under fresh ownership
remain host responsibilities.

### Discovery supervision

Only the standalone Server's final `--saved-discovery-stdin` option
enables the four [discovery RPCs](protocol.md#saved-discovery-negotiation-v1).
It reads one trusted binding through EOF before binding the listener.
Invalid input or a native command syntax failure stops startup. The
operator must trust the executable, dependencies, working directory,
configuration and all endpoint users. A path pin cannot detect a replaced
binary or make a Store read-only. Startup does not launch or probe it.
Neither ordinary initialization, Provider configuration, a tool profile
nor the first Client can enable or redirect discovery.

The [read-only host](../crates/moly-store-client/src/discovery.rs)
uses the same process supervision and frame checks, not a writer binding.
Each explicit list page or inspection starts its own child. It validates the
request and binding before launch and requires exact read-only negotiation
before sending options. It never sends a credential. An inspection reads
all pages from that one channel, even for an empty history. In addition to
the per-exchange deadlines, all entry reads share a 120 s I/O budget.
Failure discards the entire observation. Success requires reaping the
direct child. Dropping the operation uses best-effort cleanup only.

For bounded supervision use `list_until` or `inspect_until`. Signal a stop
and keep polling the operation even after the requester disconnects. A
ready stop before spawn prevents launch; a stop during I/O ends the
exchange, not the cleanup. Termination and reaping have a separate 3 s
deadline. A stop during cleanup discards a successful observation, not a
prior refusal. Neither spawning nor synchronous validation is preemptible.
Recheck authorization before delivery.

Only reuse child capacity after success, `Cancelled` or `Operation`.
A process builder can fail **after** starting a child, before returning
a supervisor. Treat even a missing executable reported by that builder
as `LaunchUnconfirmed`. On that error, `Cleanup` or loss of the supervising
worker, withhold the slot: there is no proof the child is gone. The
original `list` and `inspect` preserve their operation-first error reporting
and cannot supply this distinction. Reaping does not join Windows blocking
pipe workers.

Before returning inspected content, the host checks the original 64 MiB
snapshot budget (including LF delimiters and the reconstructed selection),
compact sizes, cross-page sequence order and all branches. The portable
snapshot does not encode the possible-loss warning; keep the exact view
with it. History size limits are not process memory limits.

[Agent Server discovery workers](../crates/moly-server/src/core/discovery.rs)
share a pool admitting at most two operations, with no queue. Each runs
on a dedicated thread with a private Tokio runtime and two blocking workers
available for pipes. The thread drives the exchange,
cleanup and full-tree checks even if the requesting task goes away. Runtime
teardown joins outstanding blocking work before releasing capacity. A successful
result waiting in the reply channel still occupies its slot. An unconfirmed
launch or cleanup, or worker loss, permanently removes that slot from the pool.

Disconnect, a dropped wait, shutdown or a 150 s observation deadline signals
interruption. The deadline also excludes late results; it cannot preempt
synchronous work. Shutdown closes admission and waits up to 5 s. It reports
unconfirmed settlement on lost capacity or a drain timeout, without aborting
workers. A stuck syscall can outlive that wait.

The [discovery state machine](../crates/moly-server/src/core/discovery/state.rs)
uses the same pool across all connections.
It accepts up to 64 pending negotiations (16 per connection) for 30 s.
Taking a matching ID consumes that connection's state before decoding
the rest of the request, even on failure. Negotiation never starts a Store.

The Server compares the entire compact Client binding (up to 1 MiB)
against the operator pin before worker admission and again before
publication. It retains the approved command, namespace, options and
negotiated history format for the transfer. A catalog continuation launches a
fresh reader for the next page; an inspection continuation reads only the
retained snapshot. Neither accepts replacement configuration.

Reserve up to 16 listings and two inspections across the host, counting
in-flight requests and stored continuations together. Worker charges
remain independent on cancellation. The five-minute transfer lifetime
starts with the first result and never resets. It also limits work on
later pages. Check expiry and connection closure on access; one host
maintenance loop sweeps idle state every second. Shutdown clears the table
and drains workers.

[Discovery reply delivery](../crates/moly-server/src/transport/delivery.rs)
reserves one of eight host-wide reply slots without waiting before
starting an observation. Include offers, final pages and final chunks. Keep the slot until local flush or discard. The ordinary
128-frame connection queue holds only a ticket; a separate task holds
the bounded frame until the single writer reaches that ticket. A stalled
earlier event cannot prevent expiry or cancellation of the queued data.
These limits bound the number of successful replies, not process memory.

Hand staged results directly to that connection's writer. Allow 10 s from
staging through flush, capped by the original expiry. An abandoned wait,
disconnect, shutdown or timeout before any bytes are accepted skips the
ticket. Once bytes have been accepted, an interrupted write or flush
closes that connection; already accepted bytes cannot be retracted.
Only local flush opens the gate for the next request, even if the Client
saw the complete frame earlier. A waiting follow-up consumes the position
immediately but leaves the snapshot in the table for cleanup on failure,
abandonment or expiry. Local flush does not prove Client receipt. Failed
handoffs leave no usable position. If no response bytes were accepted,
the dispatcher can send a correlated refusal instead. Discovery refusals
use the ordinary writer with a one-second budget for enqueue and flush
together. Close on failure or ambiguous progress, never send two replies.

One discovery host belongs to the enabled Server. Its maintenance task
owns the registry, not a Server clone.
Server shutdown, final owner drop, losing the task, or exiting the
[listener](../crates/moly-server/src/transport/server.rs) even by failure
or cancellation closes admission, interrupts work and clears idle state.
Disconnecting one Client does not shut down the host.

The same task drains workers and outstanding reply and transfer reservations
within **one** five-second budget from the first shutdown. Losing a worker
does not skip other cleanup. Dropping a waiter cannot cancel or restart
the drain. The listener preserves its I/O failure; if settlement is
unconfirmed, it reports that instead and retains the I/O failure as the
source. Task loss cannot confirm settlement. This needs a running host
runtime and does not join unrelated traffic or guarantee OS termination.

### Live execution

Each Agent Server session actor alone commits its canonical sequence. Different sessions
progress independently. Provider/executor tasks return results through that
mailbox; they do not mutate authoritative conversation state. One active run per session is
supported. Completion, failure, and cancellation are terminal. A cancelled run's
late completions cannot mutate a replacement run.

The same mailbox orders [steering and follow-ups](protocol.md#steering-and-follow-ups).
Pending input is session-owned across disconnects: at most 16 messages and
128 KiB of text, including held input. Each eligible entry pins its send-time
configuration for a possible new run (not a credential or tool lease). At a
tool-batch boundary Core preflights at most one steering addition with the
MPP SDK; it never interrupts a call or invalidates guarded admission. Normal
completion can start another run; cancellation and failure only hold input.
A distinct live receipt stream and 64-transition suffix keep queue state
out of canonical event replay and older Clients' closed event enum.

A run pins resolved config at acceptance. Agent Server config updates use a global
compare-and-swap revision, separate from per-session event sequences. The Agent Server
never searches for config files or expands environment variables. The CLI resolves
environment overrides after the first user input requiring a backend. Secrets are
sent separately to an in-memory generic store and referenced by key in config.

For [named profiles](../README.md#named-profiles), the CLI first checks for
an existing Server configuration. Otherwise the portable SDK matches logical
settings to a trusted host binding. The CLI maps that bundle to a bundled
Provider, volatile context and in-memory credential policy or rejects it.
Neither the catalog nor a claim of authorization goes over IPC. The Server
validates the same resolved v3 configuration as before, including Provider
validation. There is no Session Store field in Provider configuration: the CLI cannot select a
persistence backend. API keys and named OAuth use fresh slots for each setup,
not portable credential labels. The unmanaged Server does not inherit
`MOLY_PROFILE*`. Named selection never changes tool profiles or queue policy.

Explicit [authentication](authentication.md) routes Provider interactions
to the initiating Client. Providers own OAuth/refresh mechanics and replace opaque
records through the MPP SDK's scoped host service; Core does not interpret tokens.
The Agent Server holds the credential lease for the full SDK operation, including inline
interaction. No durable secret store or zeroizing vault is implemented; login is
required after Agent Server restart.

Every inference step in an Agent Server agent run originates in its actor, with SessionId,
RunId, ModelCallId, and call kind. The [Moly Provider Protocol (MPP)](model-provider-protocol.md)
uses normalized user/assistant/tool-result context and opaque replay metadata.
A direct CLI supplies local conversation and fresh turn/model identities instead;
these are MPP correlations, not Agent Server sessions or runs.
Only the selected Provider encodes upstream requests and interprets authentication.
The bundled `moly-provider-openai` implements nonstreaming OpenAI-compatible Chat Completions,
including explicit [X-API-Key and OpenCode Go profiles](model-provider-protocol.md#chat-completions-authentication-profiles),
and returns `Completed` or `AwaitHostTools`.
The Go profile derives its session header from the host-supplied SessionId, independent
of Provider child lifetime: Agent Server-issued in normal mode, CLI-local in direct mode.
Reasoning text stays in opaque replay metadata, not assistant output. Core never
constructs Chat Completions JSON or Go headers.
Unsupported outcomes fail explicitly; native features and opaque continuations are
not fabricated. The separate Codex Provider buffers Responses SSE into the same
outcomes while keeping OAuth outside Core. Generic affinity/cache controls,
Client-visible streaming, and usage accounting remain unimplemented.

The Client supplies the Provider executable, literal arguments, explicit environment,
and opaque options. Validation uses that implementation without model access or
credentials. In Agent Server mode, configuration is committed only after successful
validation and CAS; direct mode has no Agent Server config revision.
The host invokes the common MPP SDK to lazily spawn one process per validation,
authentication operation, or model step over STDIO and terminate it afterward.
For Agent Server-routed operations the Agent Server alone owns those children; direct CLI
operations own independent children. Handshake/validation deadlines are three
seconds each; a model step has a 65-second deadline. The Agent Server includes credential
contention in its total deadline. Login has 300 seconds; status/logout have 30
seconds. No process reuse, shell/PATH lookup, ambient environment inheritance,
service attachment, detached workers, or transparent retries occur. Dropping the
operation kills its owned child with bounded cleanup; Provider errors and stderr
are never forwarded verbatim. This is a hosting policy, not a
requirement that every implementation have a separate package or fixed process count.
Third-party executables are trusted code, not an OS sandbox.

The session's [registry](../crates/moly-server/src/core/registry.rs) holds
the definition, executor identity, route and optional contract for each
name. Client replacement validates the entire set before retiring the
previous one. Each run snapshots definitions and authority, not connections:
local tools in executor order, then Client tools in name order. Dispatch
requires the advertised executor's route; losing it never selects a substitute.

The standalone Agent Server defaults to a local executor with `read_file`.
Its [startup profile](../README.md#standalone-tool-profiles) applies to all
sessions. `--tools none` omits the local executor; it neither prevents Client
registration nor promises filesystem isolation. The opt-in
[discovery mode](protocol.md#workspace-discovery) adds
`list_directory`, `search_text` and `read_lines` and restricts all local tools to
the same relative paths. A listing
examines at most 512 entries plus one lookahead and returns at most 128 entries
and 16 KiB of JSON. It does not recurse or read file contents. Literal search
examines at most 16 explicit files and returns at most 64 matching line numbers.
A window returns up to 200 complete lines. Both reuse the 64 KiB UTF-8 reader
and cap output at 16 KiB of compact JSON; they save context, not file I/O.
These are per-call limits, not guarantees about cumulative history or inference cost.
`read_file` is intentionally not a shell tool. Canonical path checks confine ordinary
reads to the workspace, but are **not an OS sandbox**: concurrent filesystem mutation
can race checks. Use only trusted local workspaces. Client tools use the same logical
lease/result contract. A ToolRun has an independent ID, chosen executor, and
execution generation. V0 issues generation 1 only and rejects mismatched leases;
it does not retry or reassign side effects. Cancellation does not undo side effects
already performed. The Server carries run cancellation through its reverse
request queue and skips work observed canceled before the first write. It
[does not recall in-flight frames](protocol.md#canonical-events-and-ordering)
or revoke an already dispatched callback. Connection closure aborts callbacks;
run cancellation rejects their late results.

Client-hosted tools run without approval by default. A Client can attach an
[async approval hook](../crates/moly-client/README.md#optional-tool-approval)
to one session's ordinary or guarded tool registration. This local policy
cannot gate other executors or detect a canceled run from the lease. The
Agent Server's 60-second timeout includes preparation and review.

A [prepared invocation](../crates/moly-client/README.md#prepared-invocations)
owns its operation in the Client dispatch future. The hook sees only request
and preview data. After each asynchronous preparation or review, the SDK
waits for pending registration and checks the original executor and callback.
The Executor consumes that same preparation and must recheck external state
before acting, even without review. A recoverable preparation rejection
returns a bounded tool result after the authority check, without preview,
approval or execution. An RPC failure remains fatal. Guarded approval
requires room for denial in every declared result bound. No preview or
decision protocol is added to Agent Server IPC.

[Guarded registration](protocol.md#guarded-registration-and-batch-admission)
binds an Executor's effect and output bound to a confirmed capability. Core
snapshots that contract with the executor ID for the run, so losing a
registration cannot turn a mutating batch into an ordinary one. It checks the
bound on the matching assignment before committing a result. Only a declared
mutation triggers whole-batch admission; ordinary callbacks can still run
before a failed continuation or on the last step.

The bundled Executor supplies a compact output limit alongside each enabled
definition, covering successes and recoverable errors. Core snapshots that
limit independently of guarded Client contracts and checks it after the
lease, before recording completion or advancing. Only the definition is
model-visible. Neither ordinary Clients using matching names nor v3's
guarded mutation admission can borrow these limits.

The session actor serializes dispatch, so no other step can consume the
reserved capacity. Core checks the next model request with maximum-size
JSON values in every result slot and the SDK's offline `check_step`. A
selected slot reserves 64 KiB at six escaped bytes per byte plus quotes.
This allows rotation without holding a credential lease across callbacks.
The SDK still checks the actual frame. This is not an inference guarantee,
approval policy, or defense against an untrusted Executor.

Under conformance only, [saved-batch preflight](../crates/moly-server/src/core/guarded/saved.rs)
applies the same next-step, route and MPP checks even to read-only batches.
It requires ordered bounds for all calls within the history v2 output cap,
including bundled limits for reads. A guarded mutation still requires guarded
Client siblings. It separately sizes compact Client requests and responses
with maximum-width IDs and generation. This assumes an already validated
proposal; it cannot guarantee response shape, depth or peer encoding.
The bounds are input to the recording planner, not a reservation,
a durable admission or permission to execute. No live session uses this path.

The optional [in-memory Executor](../crates/moly-client/README.md#in-memory-editing)
binds both tools to a single Client-selected document, at most 64 KiB of
UTF-8. Its mutex covers snapshot capture or atomic compare-and-commit,
never approval. Version, path and content must all match. The review copy
stays local; the Server sees ordinary guarded outputs, bounded to 393,230
bytes for reads and 256 for edits. Neither the Client's memory workspace
nor the Server's bundled tools write files or run commands.

The opt-in [physical Executor](../crates/moly-client/README.md#selected-file-editing)
is also Client-owned. Both editors share pure exact replacement validation;
only this Executor resolves a physical path. Linux-specific descriptor and
metadata checks, directory locks, staging and independent readback run off
the async runtime. The selected parent and file stay pinned across calls.
No lock spans approval. A dispatched blocking operation may outlive its
callback; even closing the Client is not rollback.

Known local tool execution failures are typed in the executor and returned as
sanitized `output.error` data with the original lease. Core commits the result,
retains the Provider call ID, finishes the accepted tool batch, and resumes inference
within the existing 16-step limit. `ToolCompleted` denotes a committed outcome,
not successful file access. Invalid workspace configuration, authority violations,
transport faults, and reverse RPC errors still terminate the run. Client-hosted
tools use the same output convention explicitly; Core does not classify arbitrary
RPC errors by their codes. See [tool outcomes](protocol.md#tool-execution-outcomes).

Agent Server conversation history is extended with the accepted user message. Tool-call
and assistant working context is promoted on successful completion only; cancellation
and failure discard that run's partial model/tool context. Canonical events still
record its observable committed transitions.

## CLI startup and process lifetime

### Normal Agent Server mode (unchanged)

```text
minimal argv → flush line prompt → read input / handle local commands
    → first message → initialize runtime/tracing → connect or spawn Agent Server
    → use existing config, or resolve/apply it in the CLI → session → run
```

V0 is a single-line REPL, not a raw-terminal/full-screen TUI. Help, blank lines,
unknown slash commands, `/new`, and exit before the first message do not create a
runtime, connect, scan a project, or initialize a provider. Messages reuse one
session until `/new`; old sessions remain Agent Server-owned.
Explicit authentication commands also trigger lazy backend initialization, but do
not submit a model message. Browser presentation uses generic reverse RPC; the
Provider never reads the terminal. In an existing Agent Server conversation
the CLI handles explicit `/steer`, `/followup`, `/pending` and `/discard`
commands during runs. It targets only its own active run for steering and
tracks returned IDs through live receipts to render its own follow-ups, not
other Clients' answers. It never infers idleness from event timing. Ordinary
input, including `/new`, waits for this CLI's outstanding work; one lookahead
line blocks further reads from the channel, preserving input order.
Ctrl-C cancels this CLI's active run/auth operation, or exits at the idle
prompt. A blocked queue command does not prevent cancellation of a known
active run. Ctrl-C can abandon the read-only edit-mode follow-up check
before submission. Once issued, the CLI polls the command and cancellation
concurrently with independent deadlines, then drains events in order. Ctrl-C during session setup closes the
connection rather than reusing a partial subscription. When only queued
work remains, use `/discard`. During authentication,
EOF or `/quit` cancels and exits; other input is ignored.

A bounded input channel fed by a detached OS thread keeps blocked stdin reads out
of Tokio's shutdown path. The idle loop drains events and notices connection loss
without another keystroke. Configuration and run errors return to the prompt;
connection loss and 10-second Agent Client SDK command deadlines exit without
automatic retry.
Inference has no CLI-wide deadline. There is no line editor, persistent input
history, completion, or streaming rendering. Backend startup waits for a readiness
record, not PID/process scanning or a polling sleep. The Agent Server is explicitly
unmanaged and survives CLI exit. The printed endpoint allows another protocol
Client to connect directly to that Agent Server. V0 has no idle shutdown, session browser,
or daemon discovery. Explicitly stop the process when finished; its printed PID is diagnostic only. The Agent Server does not receive a hidden
shutdown command on disconnect. Spawned Agent Servers use a separate process group
so terminal Ctrl-C reaches the CLI's cancellation handler, not the Agent Server.

### Selected-file CLI mode

On Linux, `--edit <relative-path>` chooses the physical Client Executor
instead of a Server-local tool profile. The CLI starts a fresh Server
with `--tools none`. It pins the selection on the first model message,
not on local commands or authentication. The CLI compares file identity
against the configured Provider executable before registration and on
subsequent model submissions, including follow-ups. This assumes trusted peers, stable configuration
and no indirect execution of the file. Registration must be confirmed
before starting a run. The CLI installs no approval hook. `/new` first
retires the old registration with an empty guarded replacement, then
unsubscribes. The next conversation reuses the selection, not the old
executor ID. Selection, registration or retirement failure closes the
connection instead of falling back. A Server interrupted during startup
is not intentionally left unmanaged before readiness.

### Explicit direct mode

`moly --direct` is opt-in and incompatible with `--connect`; there is no fallback
from Agent Server mode or to another model. The first prompt and local commands remain
lazy. The first authentication/model operation resolves the same Provider profiles,
explicit environment, and nonsecret registration policy, then invokes the MPP SDK
without spawning or contacting an Agent Server.

The CLI owns login/status/logout UI, a memory-only credential slot, and multi-turn
context with opaque metadata. Credentials survive `/new` and fresh Provider children,
but vanish on CLI exit. Only nonsecret host identity/registration persists, with
the same Unix owner-only permissions and conflict protections as normal mode.
Successful turns promote their model context; failed/cancelled turns discard
working context. A fresh local SessionId on `/new` has no Agent Server session authority;
turns use fresh RunId/ModelCallId correlations.

Initial direct mode advertises no tools and rejects requested tools without effects.
It has no agentic loop, Agent Server sessions, event replay, saved-session access,
Session Store connection, or multi-client continuity. Input queued during inference
waits for completion; Ctrl-C drops the active SDK operation and kills its child.
During authentication, EOF or quit cancels/exits and other input is ignored.
When idle, `/new` resets conversation only, not login. Direct mode does not provide
a persistent service after CLI exit.

### Fresh storage policy (conformance only)

The [CLI planner](../crates/moly/src/saving.rs) models
[saving by default](session-store.md#saving-by-default) for new conversations.
Direct mode bypasses storage lookup. An invocation-wide opt-out skips
that lookup for every fresh conversation. If host policy requires saving,
reject opt-out or an explicit ephemeral choice. For explicit persistent
storage, preserve the configured binding or propagate its resolution
error. Only the automatic choice
consults the [Linux defaults](session-store.md#linux-destination-and-workspace-at-creation).
Reject an invalid nonempty data home rather than silently switching
locations. Other platforms require a configured Store or explicit opt-out.

The planner uses injected settings. A candidate path establishes neither
filesystem safety nor Server approval. The CLI does not inspect or provision
storage.

The [notice tests](../conformance/session-store/cli_notice.rs) model
[pre-save disclosure](session-store.md#linux-destination-and-workspace-at-creation)
with one notice state per invocation. Direct and volatile plans skip
display lookups. The fixture assumes exact workspace groups and directories,
the bundled root as the effective local destination or a trusted host
description of a configured Store. The description must identify the
destination without exposing bindings or credentials.

Quote and escape display values, including control characters. Remember the
last destination and storage format only after local flush. Always report a
workspace mismatch, even if the main notice need not repeat. Missing facts
or output failure block the simulated step. Flush proves neither receipt
nor consent. There is no profile resolution, negotiation, terminal or REPL
integration for saving. Neither automatic saving nor `--no-session` is enabled.

### Latest session policy (conformance only)

The [CLI decision](../crates/moly/src/saving/latest.rs) models
[which session is latest](session-store.md#which-session-is-latest).
It needs a complete, consistent observation in one authorized binding
and the exact current workspace. Ordinary discovery pages supply neither
a consistent cross-page view nor acceptance order. Never use listing order,
history entries, timestamps or revisions as substitutes.

The fixture gives each session one of three facts about accepted user
input: none, possible up to an upper bound, or definite with an inclusive
range for the most recent acceptance. Bounds are synthetic relative ranks,
not a proposed protocol. The evidence must count delivered steering and
accepted queued messages but not pending input or later assistant activity.
If a session already has accepted input, uncertainty about a later
acceptance can widen its range but cannot make it empty.

Select a definite candidate only when its lower bound exceeds every
other nonempty or possibly nonempty session's upper bound. Check blockers
after ranking. A known blocked winner stays identified, with its reason
and whether inspection can be offered. Otherwise, if no winner is proven,
explain why and offer the workspace picker interactively or return an
error. Direct mode, opt-out and unresolved workspace fail before discovery.
The selector uses linear space to check distinct IDs. It neither obtains
evidence nor implements a flag, picker, inspection or activation.

### Picker display policy (conformance only)

The [display fixture](../crates/moly/src/saving/picker.rs) takes one
authorized batch of up to 64 rows in a single binding. Each synthetic
title and its verified association belong to the same observation.
Discovery v1 pages do not supply these facts. Do not reuse a cached
match or reveal across bindings, even for identical IDs and revisions.

[Mask titles](session-store.md#titles-and-retention) unless the verified
group exactly matches the current Client workspace. An explicit
all-accessible view with no usable current group masks every title.
A workspace-filtered view requires an exact match on every row.
An explicit reveal displays one row from that batch without changing
the next listing. The fixture quotes and escapes previews of up to 80
Unicode scalars, marking truncation outside the quotes. This display
bound is not a storage limit.

Group rows by accepted, uncertain or absent user input, independently
of titles and blockers. The fixture models neither title generation
nor listing acquisition, pagination, interactive input or authorization.

### Saved-session prompts (conformance only)

Deletion and continuation share [one pending prompt](../crates/moly/src/saving/review.rs)
per UI. Each new check withdraws the previous prompt, even if it fails or
needs no confirmation. Only a successful display and flush yield a single-use
handle. A late answer cannot confirm or cancel a newer prompt, even for the
same target. An affirmative answer returns the original observation, not
permission to act. The UI must withdraw invalidated proposals and supply a
decision for that interaction, not the next REPL line: input can be buffered
before display.

### Deletion confirmation (conformance only)

The [CLI fixture](../crates/moly/src/saving/deletion.rs) identifies
[one proposed target](session-store.md#titles-and-retention) by full session
ID, revision and a quoted, escaped destination label. The host must supply
a nonsecret label that distinguishes the Store and namespace. The prompt
warns that copies of shared history may remain in forks. It needs no title,
workspace association, fork list or conversation text.

A discovery view cannot substitute for
a current deletion proposal. For example, the same ID and revision can occur
in different bindings, and an incomplete tail can grow without changing the
verified prefix. There is no terminal integration, Server authorization,
atomic target check, deletion protocol or storage mutation here.

### Continuation workspace policy (conformance only)

The [CLI fixture](../crates/moly/src/saving/location.rs) checks
[where a saved conversation would continue](session-store.md#where-would-it-run).
It assumes one authorized session in one binding and an immutable proposal
with exact Agent Server directory and group, not the CLI launch directory.
Inspection needs neither a proposal nor confirmation. For a changed directory
or group, or an unknown original directory, display the session ID and both
locations, identifying unknown fields. Quote and escape the values. Require
an affirmative answer for that display after flushing the prompt. Never
carry a decision over to another proposal or redraw.

The [v3 queue](protocol.md#steering-and-follow-ups) shows why a current
configuration lookup cannot supply that proposal. If two untargeted steers
queue during run A, the first can start run B on completion of A. The second
can then enter B after a tool batch. It uses B's execution directory, not
necessarily A's, its own send-time directory or the current global setting.
A future Server must ensure that the actual execution location is covered
by the check. The fixture does not resolve paths, bind a response to live
Server state, handle queued delivery or replace permission and recovery checks.

## Deliberate limits and pressure points

- No Daemon yet: no Agent Server adoption, Daemon supervision/restart, or scheduler.
  Checkpoints, persistence, durable ACKs, and multi-agent orchestration are also absent. Logical identities and
  multiple direct connections to the Agent Server leave room to add it as an ordinary
  Agent Client SDK consumer; direct CLI chat is not a multi-client service.
- No remote access policy, TLS gateway, TCP listener, WebSocket, or Client–Agent Server
  STDIO RPC (Provider STDIO is supported). Local peers are trusted and equally authoritative. Unix endpoints belong in an
  owner-only directory. Windows pipe ACL behavior needs platform/security review
  before use across trust boundaries.
- Agent Server event history is a bounded in-memory suffix, not durability. Disconnection never
  deletes a session or cancels a run. Slow consumers close instead of silently
  dropping events; reconnect explicitly with the last observed sequence.
- Agent Server sessions and conversation context are memory-resident and currently have no
  quota, deletion, compaction, or expiration. Each [MPP request](model-provider-protocol.md)
  must still fit in a 1 MiB frame. Tool results and opaque replay metadata can leave
  [even a successful turn](coding-agent-research.md#where-moly-runs-out-of-room) too large
  for the next request (`provider_request_too_large`). The CLI can start a fresh
  session with `/new`. This is a local experiment, not a hardened multi-tenant service.
- No automatic reconnect, request deduplication, or exactly-once command delivery.
  A lost response leaves command outcome uncertain: inspect/replay, do not blindly
  retry side effects. Request cancellation is not semantic run cancellation.
- Tool registrations are connection-scoped and session-specific. No placement
  policy, tool input-schema validation engine, tool-output streaming, retries,
  process trees, or persistent executors. An executor disappearing during work
  fails the run rather than migrating its side effect. Bundled tools are read-only.
  Tool events do not carry outputs or an
  explicit success/failure flag; known execution failures are carried in model context.
- Config updates have CAS but no `config.changed` subscription yet. Secret updates
  are separate and serialized per reference; a config revision does not freeze secret
  contents. A committed rotation survives cancellation of the surrounding operation.
- Authentication is a same-machine, single-profile pilot. No remote callback routing,
  device-code login, durable credentials, or cross-host refresh coordination. Host
  identity and nonsecret registration metadata are Client-owned persisted config,
  not conversation persistence. Agent Server auth IDs are connection-scoped and bounded;
  direct auth uses local attempt identities and inline callbacks. See
  [routing and limits](authentication.md#routing-cancellation-and-limits).
- MPP v2 (Provider semantics) supports cross-language extensions and scoped reverse
  interaction/credential services but is experimental, not a stable API. No persistent
  Provider workers, dynamic Rust ABI, WASM, cluster, or consensus abstraction.

These are scope limits, not claims that the architecture has already failed in
production. Record measured pressure before adding machinery.

## Lessons from recorded implementation checkpoints

Earlier architectural lessons remain applicable. Current MPP extraction checks
are recorded separately in [verification.md](verification.md).

- The initial five-crate packaging obscured application ownership: the CLI package
  imported Agent Server internals and housed both binaries. Role consolidation made the
  process boundary structural. The subsequently requested Client SDK extracts only
  client-side code; it does not reintroduce a shared runtime. A Cargo-metadata
  regression now guards the role dependency graph, and SDK fixtures spawn the actual
  Agent Server instead of linking it. Provider extraction removes HTTP from Agent Server dependencies.
  Agent Server protocol v2 intentionally changes resolved configuration; envelope v1 and
  the original trace fixture remain preserved. The sixth crate adds an independent
  OAuth/Responses Provider with Provider v2 and Agent Server v3; historical schemas/traces
  stay at the root. The subsequent MPP SDK adds a seventh crate for a real shared
  host boundary, not a shared agent runtime. The dependency regression and independent
  host/direct CLI process tests exercise that extraction. These packaging changes
  do not require a new archive generation.
- Logical lifetime separation is insufficient if the spawned Agent Server inherits the
  CLI's foreground process group. A terminal-group SIGINT originally killed both
  processes. Separate process groups fixed it; the Unix product smoke now checks
  cancellation followed by direct reattachment after CLI exit. Windows uses
  [`CREATE_NEW_PROCESS_GROUP`](https://learn.microsoft.com/en-us/windows/win32/procthread/process-creation-flags);
  its console behavior still needs native runtime verification.
- Cancelling a handshake future originally leaked its detached dispatcher and
  stream. An establishment guard now closes both; a regression test aborts the
  handshake after observing its request and verifies EOF.
- Slow-consumer closure must interrupt an already-blocked writer enqueue, not
  just the outer connection loop. A regression saturates all three output layers
  while another Client continues mutating the session, then verifies closure.
- Installing Client callbacks before registration succeeded allowed a rejected
  replacement to run. The Agent Server now issues a fresh executor ID per set.
  The SDK waits for the affected session's registration outcome, checks the
  current ID at dispatch, and closes on uncertain outcomes. It retains one
  identity per distinct session/executor pair until disconnect to reject reuse
  across replacements and unregistrations. Disconnect retires callbacks even when they capture Client clones. [Lifetime tests](../conformance/protocol/client_lifetime.rs)
  cover delayed assignments, rejection, interruption, and closure. This fences
  registration changes, not canceled runs within an unchanged registration.
- Validation must agree across boundaries: the Core originally accepted a
  whitespace-only model that the provider rejected. A regression test now requires
  rejection before any configuration revision advances.

## Rewrite protocol

When a real architectural limit appears: record the failure, extract its invariant,
tag the revision, snapshot the old workspace into `archive/vN`, and start small
again. Each immutable archive owns its Cargo manifest/lock, optional toolchain, and
a README covering Model, What worked, Architectural limit, New invariant, and
Superseded by. Root Cargo must exclude it. Never move root `conformance/` assets
into an archive: those semantics and traces outlive implementations.
