# Append-only Session Store proposal

Status: **approved product direction, proposed implementation**.
Moly does not yet save or resume live sessions. The flags and operations
below are design targets, not supported commands. The exception is
[read-only discovery](../README.md#standalone-saved-discovery) through an
explicitly enabled standalone Agent Server. It uses one
[operator-approved binding](https://github.com/46ki75/moly/issues/68#issuecomment-8254078861),
not the proposed CLI defaults. See the
[saving decisions](https://github.com/46ki75/moly/issues/62#issuecomment-8212652623),
[run recovery and tool decisions](https://github.com/46ki75/moly/issues/68#issuecomment-8218242873),
[capacity decisions](https://github.com/46ki75/moly/issues/68#issuecomment-8222490745),
[cancellation decisions](https://github.com/46ki75/moly/issues/68#issuecomment-8237018438),
and requirements [§19](REQUIREMENTS.md#19-persistence) and
[§25](REQUIREMENTS.md#25-model-provider-and-session-store-extension-surfaces).

## Saving by default

For a new Agent Server-backed conversation, resolve the effective policy
before sending conversation content. Respect existing Server configuration
and [trusted profile bindings](../README.md#named-profiles). Keep the
prompt and local commands [lazy](REQUIREMENTS.md#32-cli-startup).
Saving a new session does not select an old one for resumption.

| User choice | Expected behavior |
|---|---|
| No storage preference | Automatically save to the bundled local filesystem Store. |
| Explicit persistent backend | Save to that trusted binding and namespace only. |
| Explicit ephemeral policy | Keep history volatile. An in-memory Store cannot claim durability. |
| `--no-session` | Start a volatile conversation without reading or writing a Session Store for it. |
| Direct mode | No Agent Server session or Store access. |

`--no-session` opts out even with a persistent backend configured. It applies
to each new conversation in that invocation, including after `/new`. It
neither erases saved data nor disables Provider-side retention. It cannot
turn an existing saved session into a volatile one. Reject incompatible
requests before submitting content. For example, reject `--no-session`
with `--resume`, `--continue` or a host policy that forbids opting out.
If a required Store is unavailable, unsupported or rejected by the Server,
report it. If the default Store is unsupported or safe storage cannot be
established, require a compatible configured Store or an explicit opt-out.
Never silently switch backends, start unsaved or persist against the user's
choice.

Ship automatic saving and `--no-session` together.
[Develop the filesystem Store on Linux first](https://github.com/46ki75/moly/issues/68#issuecomment-8240702323),
adding macOS and Windows support incrementally. This is not a release plan.

**JSONL is the local layout, not a requirement on other Stores.** Select
backends through trusted Client configuration. For example,
SQLite or PostgreSQL could store entries in rows and commit the new head
in the same transaction. DynamoDB or a custom service could use conditional
writes. Each must provide the same logical guarantees, including consistent
reads and exclusive ownership. These are possible implementations, not
bundled database adapters. Selecting a backend does not migrate data.

### Linux destination and workspace at creation

The [approved defaults](https://github.com/46ki75/moly/issues/68#issuecomment-8254079397)
apply to future saving, not to the standalone discovery binding.

- **Destination.** Treat retained conversations as user data, not cache.
  For the bundled Linux Store the CLI resolves `$XDG_DATA_HOME/moly/sessions`,
  using `$HOME/.local/share/moly/sessions` when `XDG_DATA_HOME` is unset or
  empty. [XDG base directories](https://specifications.freedesktop.org/basedir/latest/#basics)
  must be absolute. Never resolve a relative value against the workspace.
  Do not assume backups.
- **Association.** At creation, retain [both the workspace group and the
  exact execution directory](https://github.com/46ki75/moly/issues/68#issuecomment-8257291887)
  from the Agent Server's configuration. Use the group for discovery and
  the directory for continuation checks. Keep both out of logs and model
  input. Later attachments neither change the association nor expand tool
  access.

Before the first save of each CLI invocation, show a
[compact notice](https://github.com/46ki75/moly/issues/68#issuecomment-8256822212)
with the effective destination, retention until explicit deletion and
`--no-session` opt-out. Explain that both location identifiers are retained
as sensitive metadata. For local JSONL, warn that prompts, source code,
tool data and opaque replay metadata are stored in plaintext and may
contain secrets. This is not a confirmation prompt. There is no need
to repeat it for every `/new`.

Still show any mismatch between the CLI launch workspace and the Agent
Server execution workspace before saving. For example, if the CLI starts
in worktree B and the Server operates in A, associate the session with A.
Default discovery from B still filters for B; use A or explicitly list
all accessible sessions to find it.

## Choosing a saved session

The [CLI selection rules](https://github.com/46ki75/moly/issues/68#issuecomment-8244446887)
are targets for Agent Server sessions, not current flags. Plain `moly`
starts fresh.

| Invocation | Selection |
|---|---|
| `moly --resume` | Open an interactive picker. |
| `moly --resume <id>` | Select that session in the configured Store and namespace. |
| `moly --continue` | Select the session with the latest accepted user message in the current workspace. |

Selection does not start inference, execute tools or restart interrupted
work.

[Default discovery](https://github.com/46ki75/moly/issues/68#issuecomment-8240775414)
groups subdirectories by Git worktree root, not by the repository shared
between worktrees. Outside a worktree, use the current directory. Never
broaden a failed filter. Offer an explicit all-accessible view within the
configured Store and namespace, including unassociated sessions.

### Which session is latest?

[Count user input on acceptance](https://github.com/46ki75/moly/issues/68#issuecomment-8256821405),
including delivered steering and accepted follow-ups, not merely queued
text. If B accepts a message while A is running, a later reply, tool
result or completion in A does not put A ahead of B. Browsing, renaming
and selecting a branch do not count either.

- Show [empty sessions](https://github.com/46ki75/moly/issues/68#issuecomment-8257239609)
  separately in the picker and exclude them from `--continue`. Empty means
  no accepted user message. An ambiguous write proves neither acceptance
  nor absence.
- If a tie, missing ordering information or incomplete discovery prevents
  a unique choice, explain why. Offer the workspace picker interactively;
  return an explicit error noninteractively. Never guess or widen the scope.
- If the latest session is known but blocked, identify it and explain why
  (for example, another Server owns it or its journal is damaged). Offer
  authorized inspection where possible or let the user explicitly choose
  another session. Never silently open an older one.

This requires reliable ordering across sessions. Revisions order changes
only within a session. The [current discovery pages](session-store-protocol.md#read-only-discovery-v1)
provide neither that order nor a snapshot across pages. Listing order and
the mere presence of input in history cannot establish the latest acceptance.

### Where would it run?

Grouping changes neither the configured execution workspace nor the files
tools may access. Authorized inspection needs no workspace-switch prompt.
For [continuation](https://github.com/46ki75/moly/issues/68#issuecomment-8257239047),
compare the proposed **Agent Server execution directory** with the original.
The CLI launch directory alone cannot establish a match. Show any workspace
or directory change and require explicit confirmation, even from `repo/src`
to `repo/tests` in the same worktree. If the original directory is unknown,
say so, show the proposed directory and require confirmation. Do not guess
or permanently limit the session to inspection for that reason alone.
Confirmation does not change the saved association, grant tool access or waive
[recovery checks](#where-saving-changes-the-agent-loop).

## Titles and retention

Derive a short [default title](https://github.com/46ki75/moly/issues/68#issuecomment-8240775414)
locally from the first **accepted** user message, without a model call.
Do not use pending input or infer acceptance from an unconfirmed write.
Allow manual renaming. Treat titles as sensitive display text. Never log
them or add them to model context. Show current-workspace titles. Mask
[titles from other workspaces](https://github.com/46ki75/moly/issues/68#issuecomment-8256822212)
and those without a verified workspace association until the user
explicitly reveals them. Listing all accessible sessions is not a reveal
request. Masking is a display rule, not an access control.

Retain saved sessions, including empty ones, until the user explicitly
confirms deletion. Do not expire sessions or evict older ones to free
space. Neither renaming nor compacting model context deletes history.
The confirmation must identify the target and explain that shared history
may remain in [independent forks](https://github.com/46ki75/moly/issues/68#issuecomment-8257239609).
Delete only the confirmed session. Deleting A must leave a fork B usable
with the history it needs and its record of the source session and branch
point.

The current MSSP versions have no rename or delete operation. A session
header is part of the original creation operation, not a mutable title slot.

## What survives

Adopt [Pi's tree model](https://github.com/earendil-works/pi/blob/v0.99.2/packages/coding-agent/docs/session-format.md),
not its file format. The Agent Server assigns session and entry IDs, parent
links, commit order and selected head. A new child never overwrites a sibling.
Selecting an earlier head **without sending a message** is a commit too.
Browsing is not selection. Serialize explicit execution-head changes through
the Agent Server session mailbox. Reject them while a run, pending input or
an unresolved write could still target the old head. A fork gets a new
session ID and records its source. Neither operation changes workspace
files; rollback belongs to version control.

Keep three representations separate:

- A **journal** records immutable changes, including selection changes.
  Only the filesystem implementation needs to use files.
- A **snapshot** exports a consistent tree or selected ancestry. Existing
  [history v1](conversation-history.md) ends in exactly one selection record;
  appending after it is invalid. It is neither a journal nor a runtime checkpoint.
- **Model context** is derived by the Agent Server from the selected ancestry.
  Compaction must add a summary and retained boundary, not erase the originals.
  Historical tool definitions, paths and Provider identifiers grant no authority.

### Which heads can continue?

A valid selection is not permission to run inference. Allow inspection
and export at any valid head. Initially start a new run after restoration,
rewind or fork only at the virtual root or a verified between-run boundary,
after deriving context and validating complete
[tool batches](model-provider-protocol.md#model-semantics)
and required Provider replay data. Do not infer a boundary from the last
message type. Reject mid-run cuts and unknown boundaries until an explicit
reconstruction policy exists. Never fill gaps with sibling results, invented
replies or repeated calls. Rewinding or forking does not resolve uncertain
effects.

For example, in the [branched fixture](../conformance/history/branched.jsonl)
entry 7 requests two tools. The path through 9 has only one result, even
after reaching the assistant at 20. That is legal v1 history, not a replayable
batch. The [Provider state rules](conversation-history.md#restoration-and-provider-sessions)
also apply: a rewind cannot blindly reuse upstream state from a later turn.

## One commit, one decision

Proposed logical operation, independent of encoding:

```text
commit(session, claim, operation_id, expected_revision,
       ordered_entries, selected_head, new_revision)
  -> operation_id, committed_revision, durable_through
```

Scope the operation ID to one Store namespace and session. It is independent
of an RPC ID, claim, connection or tool call. Serialize decisions per session:

1. Require the current claim and a healthy Store. No mutation on unknown ownership.
2. For an already committed operation ID, compare the **entire** original
   change, including both revisions and the nullable head. An exact retry
   returns the original revision even after later writes; different content
   is an error. Retain this evidence across restart. Never infer durability
   just from readable bytes.
3. Otherwise require the current revision to equal the expected revision.
   Validate the whole proposed change before writing. Entry sequences increase
   above that revision and are covered by the strictly higher new revision.
   Gaps are allowed. Check identities, parents, correlations and head against
   the resulting tree. Empty entry lists allow a selection-only change,
   including selecting the virtual root.
4. Publish all entries and the selection together or none. Persistent Stores
   synchronize each commit before acknowledgment, using a file sync or
   equivalent durable database commit. Acknowledged history must survive
   a process crash under the Store's documented assumptions. Track live
   and durable revisions separately. A lost reply or write/sync failure
   after possible publication is **uncertain**, not a rollback. Stop new
   work and reconcile under ownership. Retrying a Store operation never
   means retrying a tool.

### First filesystem candidate

The [experimental Linux implementation](session-store-protocol.md#linux-jsonl-implementation)
supports v1 and v2 trees independently of the runtime. The table below describes
the [recovery and discovery target](https://github.com/46ki75/moly/issues/68#issuecomment-8240702323).
Only the separate [Linux discovery channel](session-store-protocol.md#linux-discovery-channel)
can report a recovery warning or a mixed page of healthy and damaged
sessions. Ordinary MSSP v1/v2 reads and listings that encounter a torn
journal still fail closed.

Use one private UTF-8 JSONL journal per session plus a stable advisory lock
file. Create the journal exclusively, sync its contents and containing
directory before acknowledging creation. Never truncate an existing session
as part of open. Use an independent open of the lock file per acquisition;
hold the lock for the whole claim. Never replace or unlink that file while
the namespace is in use. Lock contention means in use, other lock errors
mean unknown, and an availability check is not an acquisition.

A versioned header identifies the session and history format. Each following
LF-terminated record commits one bounded change, including its head. The
[experiment](../conformance/session-store/journal.py) chains checksums of
fixture bytes to detect accidental edits. This does not authenticate writers
or detect removal of a whole valid suffix. Indexes and caches are rebuildable.
Define exact encoding, size limits and retry equality before standardizing;
a maximum-size history record plus its envelope does **not** fit another
same-size frame. Preflight before acceptance, including space for outcomes
before dispatch. Reject unsupported sizes explicitly, never split a change
into independently visible fragments.

| Observation on open | Action |
|---|---|
| Complete valid commits | Rebuild identities, operation results and explicit selection. Synchronize recovered data before any new durable acknowledgment. |
| Read error or EOF before the observed file length | Fail the request. Never treat a short stream as a shorter history or a recoverable final write. |
| Incomplete last line after a verified prefix | Report the byte offset immediately after the last verified LF, revision and selected head. Warn that later writes may have been lost. Allow read-only inspection. No automatic truncation, append or activation. |
| Missing/partial header, malformed complete line, broken chain, graph or revision | Fail closed. Never skip a bad middle record or present an empty conversation. |
| Unknown version or unsupported data | Report incompatibility. Never rewrite the only copy on load. |

For discovery, mark individual damaged sessions and continue listing healthy
ones. A namespace-wide failure must not look like an empty or complete
listing. A verified prefix is evidence, not a complete history or a new
durability acknowledgment. Even if the last line appears parseable, without
its LF the entire change is outside the verified boundary.

For [workspace discovery](#choosing-a-saved-session), the
[private Linux catalog](../crates/moly-store/src/files/catalog.rs) supports
exact matching of supplied hints, not how a host identifies a workspace
or chooses an association at creation. If damage prevents verification,
signal the gap without including unmatched IDs in scoped results. Keep
backend scan positions private; even an empty page can have a continuation.

Start with cooperating writers on a trusted, stable local Linux filesystem.
Target process-crash recovery; a process kill does **not** simulate power
loss. Sync each commit before acknowledgment. Network filesystems, hostile
directory replacement and external deletion are outside this failure model.

Use private, owner-only directories and files outside tool-accessible
workspaces. Never change permissions on existing files or directories
to make a destination usable.
Keep authentication material, leases and launch configuration out of the
history schema and exports. Do not log payloads. Treat saved data as
untrusted: validate the entire loaded revision before activation and never
derive commands, paths to open or access policy from it.

## Replaceable boundary

The Client resolves an explicitly trusted Store binding. The Agent Server
alone supervises the child and invokes the independently versioned Session
Store protocol through a private client crate ([§26](REQUIREMENTS.md#26-crate-boundaries)).
The bundled filesystem Store, a per-instance in-memory Store and independent
implementations must share the contract, not a Rust ABI. Memory cannot
promise durability or coordination beyond its instance. Only the Agent
Server decides what constitutes a live session. Direct mode stays model-only.

[Experimental MSSP v1 and v2](session-store-protocol.md) share a role/version
handshake and bounded, correlated JSONL requests and responses over
standard I/O. This wire encoding is independent of both the local journal
and portable export. The following groups are design goals, not Agent Server
methods.

| Group | Required behavior |
|---|---|
| Configure | Validate explicit namespace/options and supported history versions without model credentials. No ambient discovery. Keep any Store credential channel separate from Provider slots. |
| List, inspect, read | Logical IDs, metadata and available/in-use/unknown status. Pin paged history and head to one revision; fail on stale or mismatched cursors. |
| Create, acquire, release | Exclusive creation or atomic claim and consistent load; fresh claim per acquisition. Idempotent creation must not overwrite an existing session. |
| Commit, reconcile | Implement the decision above. Distinguish missing, denied, unavailable, conflict, corrupt, unsupported and uncertain outcomes. |

Keep Store configuration separately revisioned from Provider validation so
history can be listed, read and restored without a working model. Pin the
trusted Store binding and namespace for each saved session. Scope all
lookups to that pair and the session ID; never route by ID alone. Changing
a profile does not migrate history. No automatic fallback to ephemeral
mode or a different binding.

**Compatibility:** v3 can accept unknown configuration fields and ignore
`session.create` parameters. Require distinct saved-session operations and
an affirmative acknowledgment of the chosen binding, session and persistence
policy. Reject unsupported peers before sending history or credentials. Legacy
creation stays ephemeral. Reject legacy access by session ID alone.

Give each new live actor a fresh activation ID, separate from the stable
session ID and Store claim. Bind saved-session commands, subscriptions,
events and queue snapshots to that activation. Preserve canonical ordering
within it. Reject stale activations even if sequence numbers match. After
reactivation, subscribe afresh and reconcile history and pending state;
never carry over event or queue cursors. Reattaching to the same live actor
does not reset them.

A Client disconnect, including CLI exit, does not release ownership. The
unmanaged Agent Server may still be running. Reuse its live actor on reopen;
provide explicit idle close/release rather than stealing a claim. Refuse
close with pending input or unsettled writes. Retire the activation, notify
attached Clients and fence further work before release. A second Server
reports in use while the claim is held. On loss of its parent channel,
the Store child should stop accepting work, settle outstanding writes and
exit. Never force-unlock an apparently orphaned claim.

On Store death or uncertain ownership, stop initiating mutations and
execution, fence late replies, and reacquire and reconcile before continuing.
Previously dispatched effects may still finish. A restarted child cannot
inherit authority from a prior RPC or a reused process ID.

## Where saving changes the agent loop

The [session mailbox](../crates/moly-server/src/core.rs), not the event stream,
orders saving. Return asynchronous Store completions to that mailbox and
match session, claim, operation and run before advancing. Service cancellation
while a write is outstanding; a late acknowledgment cannot restart work.

- Save user input before publishing acceptance or starting inference.
  Include delivered steering; queued and held input is volatile. Do not
  restore pending work, callbacks or subscriptions.
- Record assistant output and tool requests incrementally. For saved sessions
  require enforceable output bounds for **every** call, including trusted
  bounds for bundled tools. Refuse unbounded batches before dispatch; leave
  ephemeral v3 registration unchanged. Check storage capacity separately
  from transport and model-continuation budgets. After admission, durably
  record each dispatch intent before allowing the effect. Record a result
  only after current lease, correlation and bound checks. Preserve v3 results
  as opaque, unclassified replies: even an `error` field need not indicate
  a failure. A separate success or failure
  classification would require an explicit Executor report. Intent without
  a confirmed outcome means **outcome unknown**, even after cancellation.
- Persist terminal disposition before reporting it or advancing the queue.
  On failure or cancellation keep the raw evidence, but project only
  accepted users from that run into subsequent model input, as
  [v3 does today](protocol.md#steering-and-follow-ups).
- Restoration itself must not call a model, execute tools, revive leases,
  restart runs or reuse upstream state blindly. Preserve session identity;
  future work needs fresh authority and a compatible Provider binding.
  Report missing tools, attachments and replay data explicitly.

If a tool may have acted without a confirmed outcome, allow inspection
but block further inference and dispatch. After inspecting the affected
resource, the user must explicitly acknowledge the identified uncertainty.
Record that decision separately; the original outcome remains unknown.
Neither acknowledgment nor reopening retries the tool, restores permissions
or rolls back files. Acknowledgment does not bypass the checks for a
[valid continuation boundary](#which-heads-can-continue).

### Recording budget

Saved execution requires the [MSSP v2 commit guarantee](session-store-protocol.md#commit-guarantee).
The Agent Server must also check the whole tree's entry count, revision
and sequence space, original and compact bytes including LFs and the new
selection, and each individual record and frame. Check these independently
of the next model request. Recheck after every proposed change, including
a selection-only commit, **before** publishing it.

Before accepting a turn or delivering steering, include the input itself
and leave room for a maximum valid next assistant record (1 MiB before LF)
and the largest applicable end. Require that room before each inference.
Once a batch is known, also budget admission, each intent and each bounded
result before dispatch. Do not speculate about tool calls before seeing
the proposal. A new proposal may be refused without dispatch.

Protect the alternative paths, not just success: an unanswered dispatch
may require acknowledgment then interrupted closure, or failure/cancellation
then acknowledgment. A confirmed result and an acknowledgment of that same
attempt are mutually exclusive. Never spend recovery space on steering.
This is a logical budget, not a guarantee of a valid response or a physical
write.

After confirming all results in a batch, check at most the waiting
steering head against both budgets. Use the active run's configuration
and credential allowance. While checking, the input is still discardable.
If it no longer fits or was discarded, keep the unsteered continuation;
do not substitute another message at this boundary. Cancellation before
reservation prevents delivery. Once reserved, keep the input visible,
charged and non-discardable until settlement. Confirm delivery before
using it or reporting a cancelled end. A lost receipt requires
reconciliation, not an unsteered fallback.

Keep valid existing histories inspectable and exportable even when full.
For an already interrupted session, reconcile first and check just the
necessary recovery changes. Report an explicit capacity blocker if they
cannot fit. Do not bypass the blocker by changing branches, fabricating
evidence, deleting data or silently migrating it.

### Cancellation races

Address a saved start by a Client-generated, single-use submission ID
within one connection and activation. The Client need not wait for a run
ID to cancel. An earlier cancellation blocks that exact start, not the
current run or a different Client's submission. Reject new identities on
exhaustion; do not evict an earlier cancellation. Disconnecting does not
cancel a reserved or accepted turn. A lost reply does not prove cancellation.

Reservation is not acceptance. If cancellation wins during the start
write, settle it. Publish committed input before the cancellation terminal
event, without starting inference. Do not report a run or terminal event for
an input that was never committed.

Once the mailbox accepts a direct or queued start, [any authorized
Client attached to that live session](https://github.com/46ki75/moly/issues/68#issuecomment-8240775414)
may target its exact activation and run ID, even after the submitter
disconnects. Check current attachment and cancellation permission at
mailbox arbitration for both kinds of address. Never redirect a stale
request to a newer run. A queued start has no Client submission ID.

For a final answer, cancellation can win during validation. **Acceptance
by the mailbox after preflight of both the answer and closure** freezes
completion, not arrival of the model reply or a Store receipt. Cancellation
may be too late before the answer is visible. Save the answer then the
completed end; publish the answer only after confirming the end.

For a tool reply, distinguish two earlier decisions:

1. **Return by the authorized route.** A later Executor disconnect prevents
   further use of the route but does not erase the returned report, even if
   the mailbox has not seen it yet. A reply waiting on a transport is not a
   return. If disconnect wins at the route, there is no report.
2. **Mailbox intake for the outstanding assignment.** If cancellation wins
   first, do not wait for or accept a later reply. If intake wins, stop new
   work on cancellation but finish validation. Check the exact assignment,
   lease and generation, correlation, compact output bound and history.
   Confirm a valid result **before** closing as cancelled. Keep it as raw
   evidence only. A failed check never supplies a result; unanswered intent
   still blocks continuation after a failed or cancelled end.

Choose exactly one terminal disposition in the mailbox **before** submitting
the terminal write. If run cancellation wins, stop new dispatch immediately
and settle earlier writes before recording cancellation. If a terminal
decision already won, reject cancellation as too late, even if the Store
reply is outstanding. Never publish a competing outcome. Until the chosen
write is confirmed or reconciled, freeze context promotion and queue
advancement. A crash without a committed terminal record leaves an
interrupted run, not a completed or automatically resumable one.

After reconciliation and any required inspection and acknowledgment,
allow the user to **close as interrupted**. Record the distinct disposition
without removing evidence. Retain accepted user messages, including delivered
steering, in that branch's context, not provisional assistant or tool content.
Require a new user action to start another run. Neither a head change nor a
fork may bypass an open run or an unacknowledged effect on another branch.

For saved sessions, reserve a queued message in the mailbox **before**
submitting its acceptance write. Discard wins only before reservation.
While reserved, keep the input charged against the queue's count and
text limits so it can still be held without eviction. Expose delivery as
unresolved and refuse discard rather than reporting success. A confirmed
commit makes delivery irrevocable; publish it before any run cancellation
terminal event, even if cancellation prevented inference. On definite
noncommit hold the input for inspection; on uncertainty freeze progress
until reconciliation. Do not resend. These intermediate states need a
persistence-aware Client, not a new variant sent to old v3 peers.

### History evolution

History v1 cannot express all of this. For example, a tool may complete,
a steer may be accepted, and the next model step may fail. The result belongs
in history but not in the next turn's context; the steer belongs in both.
A missing tool result alone cannot distinguish never dispatched from an
effect whose reply was lost. [History v2](conversation-history-v2.md)
represents run boundaries, admission, dispatch attempts, acknowledgments
and terminal dispositions without reinterpreting v1. It accepts only full
trees. A checkpoint is separate again.

## Before enabling real persistence

The [wire conformance tests](../conformance/README.md#session-store-protocol)
cover both history versions with a non-Rust peer and both bundled backends.
The [approved read-only path](https://github.com/46ki75/moly/issues/68#issuecomment-8244574338)
through the Agent Server and Rust Client SDK does not authorize saving.
Only launch a trusted local reader on an explicit request. Negotiate before
sharing configuration, use no credentials and never create a namespace
during discovery.
Verify the CLI default and opt-out together,
including unsupported peers, unavailable bindings and no Store access
for `--no-session`. The [current probes](../conformance/README.md#session-store-experiment)
exercise a candidate, not a conforming backend.
