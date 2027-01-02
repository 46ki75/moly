# Long-lived behavior assets

Keep this directory outside implementation archives.

- `architecture/`: dependency graph checks for nine crates: protocol, two distinct
  SDKs, an internal Store client, and five binary-only executables. CLI uses Agent Client and MPP SDKs; Agent Server
  uses protocol, MPP SDK and the internal Store client, never Agent Client SDK.
  Each SDK and bundled Provider
  uses only protocol among project crates; only Providers own upstream HTTP/OAuth.
- `protocol/`: framing and duplex contract tests for the Agent Client SDK and Agent Server
  private local-IPC transports; MPP framing is a separate host–Provider boundary.
  [Saved-batch cases](protocol/saved_batch.rs) exercise offline Agent Server
  preflight against run snapshots, reverse frames and the next model request.
  No saved-session dispatch or Store reservation is involved.
- `sdk/`: external-consumer checks against the public Agent Client SDK facade.
- `model-provider/`: independent Python Moly Provider Protocol (MPP) v2 peer and
  real-process Agent Client SDK/Agent Server tests; these peers are also reused by MPP SDK tests.
- `mpp/`: external-consumer tests for the public MPP SDK, using those Python peers
  and additional independent framing/auth/lifetime scenarios without an Agent Server.
  SDK-private framing also runs the nine shared root framing checks.
- `auth/`: independent Python auth Provider and real-Agent Server Agent Client SDK tests
  for initiating-Client interaction routing, declined/unavailable presentation, private credential
  replacement, fresh-child status/model calls, and sanitized logs/config/history.
  Adversarial JSONL cases cover reused/wrong attempt IDs, unsafe URLs, cancellation,
  stale replies, and disconnect. Gated processes verify scoped refresh serialization,
  concurrent Client secret writes, immediate replacement commits, logout, and denied
  writes during validation/status or without a selected reference.
- `history/`: independent v1 and [v2](../docs/conversation-history-v2.md)
  golden JSONL and public codec/semantic tests. V2 checks full-tree run order,
  bounded admission, attempt correlation, explicit closure and acknowledgment.
  [Projection cases](history/projection.rs) run in the Agent Server test
  binary (`cargo test --locked -p moly-server --bin moly-server core::projection::`).
  They check candidate messages, their exact user sources across branches
  and session-wide blockers, not acceptance, Provider replay, disk durability
  or runtime restoration.
  [Title cases](history/naming.rs) in the same binary (`core::naming::`)
  check first acceptance across branches, ambiguous order, existing names,
  manual rename precedence and bounded local suggestions. They use synthetic
  acceptance and rename evidence, not live events or stored title updates.
  Build workspace binaries first (see below), then run
  `cargo test --locked -p moly-server --bin moly-server recording` for
  [live-step previews](history/recording_live.rs), [recovery](history/recording_recovery.rs),
  [size boundaries](history/recording_sizes.rs) and a preflighted batch.
  These previews are offline capacity checks, not Agent Server persistence. The size
  cases vary residual counters rather than building full 64 MiB snapshots.
- `schemas/`: language-neutral Component and history contracts, including preserved
  Provider v1. History format versions are independent of MPP/Agent Server versions.
- `traces/`: fixed-identity JSONL semantic fixtures, not production captures.
- `fixtures/`: deterministic provider and workspace inputs when shared fixtures
  become useful; current tests construct isolated temporary inputs inline.
- `state-transitions/`: multi-client, cancellation, replay, executor, and REPL
  conformance. Tool cases cover correlated recoverable outcomes, mixed batches,
  the model-step limit, fatal RPC/configuration faults, and cancellation/lease fences.
  REPL cases cover lazy local commands, multi-turn history, `/new`, errors, EOF,
  and idle disconnect with stdin open. A Go-profile case verifies conversation
  headers, missing-file recovery, tool/turn reasoning replay, `/new`, and CLI selection
  through actual CLI/Agent Server/Provider processes with local mock HTTP. The optional
  Unix Python smoke also checks process-group isolation and active/idle Ctrl-C.
- `support/`: subprocess test harness; builds are supplied externally, never started
  recursively by a test. Agent Server-path fixtures talk to the actual Agent Server executable;
  direct MPP fixtures host separate Providers, not Agent Server implementation code.
- `startup.py`: first-prompt latency measurement with an unusable backend endpoint.
- `discovery.py`: offline generator and grader checks for the [paired discovery
  pilot](../docs/coding-agent-research.md#can-the-model-find-both-files). Run
  separately with `python3 conformance/discovery.py`; no model or credentials required.

`mise run --silent test` builds the workspace executables before running test adapters.
For standalone tests, first build the workspace binaries beside the test profile,
or set `MOLY_TEST_SERVER_BIN` and `MOLY_TEST_PROVIDER_BIN` to explicit executables.
Linux recording and SDK discovery tests also support `MOLY_TEST_STORE_BIN`.
Only test harnesses read these overrides. Python 3 is required for cross-language
Provider tests (`python3` on Unix, `python` on Windows). Missing executables or
interpreters are failures, not skips; no external Python packages are required.

## CLI session policy

Run `cargo test --locked -p moly --bin moly saving::`. The
[policy tests](session-store/cli_saving.rs) use parsed CLI modes with
a synthetic opt-out and injected host settings. They check repeated
fresh decisions, direct-mode isolation, required saving, explicit
selection and the Linux default path. The [notice tests](session-store/cli_notice.rs)
exercise destination changes, workspace mismatches and output failures
using memory buffers. They do not read the environment, check the filesystem,
launch a Store or exercise an opt-out flag, real terminal or save.

The [latest-session tests](session-store/cli_latest.rs) use synthetic
acceptance evidence, not listing pages. They enumerate the possible
rankings for three sessions, check blocked winners and verify that an
unresolved workspace or incompatible invocation never requests discovery.
The [picker display tests](session-store/cli_picker.rs) use the same
acceptance facts with synthetic titles and workspace groups. They check
masking, explicit reveal, separate empty and uncertain sections, quoting
and failed output. There is no runtime `--continue` or picker.

The [deletion prompt tests](session-store/cli_deletion.rs) check target
identification, the fork warning and single-use answers across redraws,
withdrawal and failed output. They use synthetic decisions, not REPL input,
and never delete data.

The [workspace tests](session-store/cli_location.rs) compare original and
proposed Agent Server locations. They check delayed answers across redraws,
failed output, separate UIs and switches between continuation and deletion.
They do not resume a session. Separately, the [v3 queue tests](state-transitions/messages.rs)
use two Clients, a standalone Server, the bundled Provider and loopback
HTTP. They check which directory the bundled file reader uses when an
untargeted steer joins a run started by an earlier queued message.

## Session Store protocol

Run `cargo test --locked -p moly-protocol --test store` with Python 3.9+
(standard library). The [MSSP v1/v2](../docs/session-store-protocol.md) suite
exercises the public Rust codec and an [independent Python peer](session-store/peer.py)
over actual pipes with synthetic data. It reassembles the branched golden tree,
tests revision fences, retry identity, ownership changes and discovery, and
checks malformed replies and size limits. The fixture is one volatile namespace
per process with empty options and no credentials. It checks typed entries,
v1 structural links, v2 run order and bounds, and both snapshot size limits.
[Snapshot cases](session-store/snapshot.py) call the Python request handler
directly for all four version pairs. They fill a branched tree to 64 MiB in
both encodings, check each one-byte overflow independently, and verify retries
and selection-only changes at the boundary.
[History v1 cases](session-store/entry_interop.rs) exercise all seven entry kinds
under both MSSP versions, including malformed data off the selected path,
atomic rejection and byte-exact reads after a corrected commit.
[Negotiation cases](session-store/negotiation.rs) check both history versions
through the Rust codec. [Capacity cases](session-store/capacity_interop.rs)
check MSSP v2 acquisition, sparse and head-only commits, competing sessions
and exact retries. The Python peer models 100,000 commits per session on
MSSP v2, unlike the shared pools of the volatile Rust Store.
[Run cases](session-store/run_interop.rs) exercise
cross-commit evidence, per-call capacity, acknowledgment, interrupted closure,
selection and exact paged reads. The Python peer does not test concurrent
processes, persistent storage, live activation or a remote service.

The separate [read-only discovery cases](session-store/discovery.rs)
exercise the [discovery v1 codec](../docs/session-store-protocol.md#read-only-discovery-v1)
only: affirmative negotiation, writer rejection, scoped scan progress,
item problems, warned inspection boundaries, maximum records and exact
read pins. The [schema](schemas/session-store-discovery-v1.json) describes
individual frames, not channel state.

Run `cargo test --locked -p moly-store` to exercise the same
[process suite](session-store/interop.rs) against the bundled Rust
[volatile reference](../docs/session-store-protocol.md#volatile-reference-implementation).
The Rust Store revalidates the complete negotiated snapshot before publishing
a change. A reduced-capacity unit test checks instance-wide accounting and
retries. Neither volatile process provides durable storage.

On Linux the same command exercises the
[JSONL mode](../docs/session-store-protocol.md#linux-jsonl-implementation)
with the shared suite and a [real-process fixture](session-store/filesystem.py).
Set `TMPDIR` to an absolute path on a supported local filesystem. The
fixture uses Python 3.9+, `/proc` and `prlimit` to exhaust descriptors in a
disposable Store child and verify that a failed lookup does not release ownership.
Synthetic Store processes contend for ownership, read under another claim,
lose replies, exit or die with claims outstanding, reopen histories, retry
and reject corrupt files. Mixed-version cases check identity and claim isolation;
history v2 recovery preserves unanswered attempts across restart and rewind.
A lost reply and an MSSP v1 writer exercise v2 grant accounting across restarts.
Unit tests cover file and directory policies, publication and recovery sync
errors, every byte cut of a small journal in each format
and invalid histories with correct checksums. Private
[inspection cases](../crates/moly-store/src/files/tests/inspection.rs)
check read-only access to a verified prefix with a loss warning, including
a torn tool result. [Catalog cases](../crates/moly-store/src/files/tests/discovery.rs)
exercise mixed healthy and damaged pages, scoped gaps, work limits and
namespace failures. They interleave real appends between capture and
validation and simulate journal displacement. Truncating disposable files
after size observation simulates early EOF during discovery and ordinary
write retries; it is not a supported Store operation.

An [independent Python host](session-store/discovery.py) drives the separate
[Linux discovery channel](../docs/session-store-protocol.md#linux-discovery-channel)
against synthetic journals. It checks no-create binding, method isolation,
scope gaps, damage, warning pins, availability, maximum-sized records,
a full page with only four free descriptors and snapshot reads across
concurrent commits and failed inspections. These are not tests of power
loss, hostile replacement, storage hardware or live Agent Server saving.

The [Agent inspection transfer cases](protocol/inspection.rs) exercise
[bounded chunks](schemas/saved-inspection-v1.json), exact position echoes,
duplicate rejection, UTF-8 cuts, full-tree checks and loss warnings in
`cargo test --locked -p moly-protocol --test saved`. They use synthetic
snapshots and Agent envelopes, not a live connection or a Store.
The same suite checks [catalog pages](protocol/catalog.rs) against the
[public payload contract](schemas/saved-catalog-v1.json), including empty
nonfinal results, hidden cursor progress, scope gaps and replay rejection.
[Handshake cases](protocol/handshake.rs) check the [discovery offer,
acknowledgment and initial query](schemas/saved-handshake-v1.json) without
opening a connection, launching a Store or granting execution authority.
[Native SDK cases](protocol/saved_client.rs) exercise negotiations, page
and chunk validation, cancellation, identity reuse and connection lifetime
against a scripted duplex peer. [Writer gates](protocol/saved_writes.rs)
cover premature replies and cancellation before and after the first byte.
The [public API suite](sdk/public_api.rs) checks default Server refusal.
[Opt-in cases](sdk/discovery.rs) run the standalone Server with a scripted
Store and observe launches before Store negotiation. They check invalid
startup input, mismatched bindings, page and inspection lifetimes and
remote errors without a Provider.

On Linux, [public SDK tests](sdk/jsonl.rs) use a private socket, the
standalone Server and the bundled JSONL discovery process. An independent
[Python writer fixture](session-store/sdk_writer.py) holds a claim during
workspace pagination, then commits the rest of a v1 or v2 tree, releases
the claim and adds an incomplete tail. The tests check scope gaps, typed
refusals, the new selection and exact warning boundary, and snapshot bytes
across Store pages and Agent chunks. The fixture compares files and metadata
before and after each read phase, excluding access times. Only the fixture
writes; the SDK and Server do not save or resume a conversation.
After building the binaries, run
`cargo test --locked -p moly-client --test public_api discovery::jsonl`.

Run `cargo test --locked -p moly-store-client` for the internal process host.
These tests use the same volatile peer and an independent [fault script](session-store/fault.py).
They exercise explicit launch, credential and environment separation,
reacquisition, cancellation, damaged write receipts and direct child lifetime.
The scripted child also exercises opt-in history v2 and refusal of mismatched
handshakes and pages. It is not a v2 Store implementation.
The separate [discovery host tests](session-store/discovery_client.rs)
use a [scripted read-only peer](session-store/discovery_peer.py) to check
negotiation, scoped results, whole-tree validation, warnings, channel
isolation and cancellation. Separate cases drop the operation or signal
interruption and await settlement at negotiation, binding, listing,
inspection and pinned reads. Unit tests gate cleanup and inject failures
to check result precedence; socket closure alone does not prove reaping.
In-memory transport tests check disclosure ordering and deadlines using
a paused clock. Neither an Agent Server nor a persistent backend is
involved in these process host tests.

The [Agent Server worker tests](session-store/discovery_workers.rs) use
the same scripted Store for private catalog cursors, split warned snapshots
and interruption during a pinned read. Synthetic gates hold both blocking
workers past the exchange and exercise queue refusal, shutdown and lost
capacity. The [connection-state tests](session-store/discovery_state.rs)
exercise single-use negotiation, host policy checks, private continuations,
shared reservations, disconnect and absolute expiry. They call private
methods with fixture permissions, not a live Server RPC or launch policy.
The [reply tests](session-store/discovery_delivery.rs) drive the single
connection writer over in-memory streams. They gate earlier events,
first and partial writes, and flush to check shared reply limits,
expiry, shutdown, correlated refusals and follow-ups that race delivery.
The [lifecycle tests](session-store/discovery_lifecycle.rs) install the
host on one Server. They use real local connections for signal,
explicit shutdown and dropped service tasks, and inject a listener error
alongside a stalled writer and a scripted Store read.
[Routing cases](session-store/discovery_routing.rs) exercise the v3
dispatcher, including cross-connection denial, exact operator pins,
concurrent ordinary requests and disconnect during a Store read.
Run `cargo test --locked -p moly-server --bin moly-server core::discovery`.

The Agent Server test binary exercises the internal writer and Linux
[read-only discovery host](session-store/owned_linux.rs) with real
supervised Store processes. Discovery inspects a multi-page history
alongside an independent writer and checks a warned prefix after release.
An enabled v3 connection over an in-memory stream also checks missing
namespace refusal and a warned inspection against the Linux Store.
Run `cargo build --locked --workspace --bins`
then `cargo test --locked -p moly-server --bin moly-server core::recording::owned`.
[Fresh creation tests](session-store/creation.rs) use a [scripted
Store](session-store/creation.py) to separate receipt, acquisition and
validated empty read. They cover cancellation during a wait and after
a join buffers its result, intervening changes, failed workers and
channel loss before settlement, at extraction and before activation.
Synthetic Server configurations and workspace keys test stale preparation
and reconfiguration between admission and creation.
Linux tests also check exclusive ownership after
dropping a completed wait, exact scoped discovery before and after release,
and an empty tree after reopening. These tests do not resolve Git worktrees
or display a CLI notice.
The [scripted peer](session-store/owned_peer.py) simulates receipt loss
and changes across processes; its durability echo is not a persistence
test. [Recovery waits](session-store/recovery.rs) cover dropped waits
before and after a receipt, worker loss, unconfirmed writes, local refusal
and channel loss while queued or awaiting handoff.
On Linux, [JSONL cases](session-store/owned_linux.rs) use a disposable
private root with the bundled binary next to the profile's `deps` directory
or an explicit `MOLY_TEST_STORE_BIN` override. The writer cases exercise
synthetic decisions on pinned inspections, acknowledgment and interrupted
closure, including exclusive ownership through an abandoned wait and
projection after reopening. They do not establish user
consent or involve live activation, inference, tools or the CLI.

The writer tests also check fork evidence after reconciliation and at
zero remaining commits. [Linux fork fixtures](session-store/fork_linux.rs)
check hidden blockers and mid-run selections. They seed small synthetic
copies in separate private JSONL roots, then reopen them to compare
original record bytes, provenance and projected context. These are not
tests of atomic fork publication or deletion.

The same command exercises [saved turn cancellation](session-store/mailbox.rs).
A [scripted child](session-store/mailbox.py) holds individual receipts or
loses replies. [Accepted-run cases](session-store/accepted.rs) distinguish
Client cancellation from internal control across direct and queued
receipts. [Local ordering](session-store/input_order.rs) separates worker
completion, mailbox acceptance and report collection. It checks Server
isolation and counter exhaustion, not durable recency. The fixtures
[abandon completed waits](session-store/handoff.rs) inside unfinished
joins, then check immediate recovery of the original report, including
failures and one-use assignments. They check report order across queued
starts and suppress work revoked before collection.
Attachment and permission changes are synthetic, not authentication
tests. [Linux cases](session-store/mailbox_linux.rs) check the
private mailbox against real JSONL processes, including early cancellation,
identity exhaustion, activation changes, scheduling and restored context.
[Execution-head changes](session-store/selection.rs) cover a gated
receipt, dropped waits, exhausted capacity, ownership loss and explicit
settlement. [Linux selection cases](session-store/selection_linux.rs)
reopen the same JSONL tree after switching branches without input. They
also check delayed submissions, queued and held input, and the parent of
the next synthetic start.
[Idle close](session-store/idle_close.rs) checks local retirement, a
disconnected requester, dropped waits, worker loss, missing or invalid
release receipts and simulated cleanup failure after confirmation.
[Linux close cases](session-store/idle_close_linux.rs)
exercise a successor claim before the mailbox consumes the old receipt
and verify that closing neither changes history nor discards queued input.
[Queued starts](session-store/queued_start.rs) check the original activation
and sender at admission. They also exercise reservation, lost receipts,
explicit reconciliation and observed ownership loss. For both queued starts
and steering, a lost receipt must leave only the reserved message unresolved.
Other pending messages are held and discardable before the host collects the
failure, even if reconciliation never succeeds.
[Idle writer handoffs](session-store/idle_handoff.rs) close the scripted
Store's stdout while keeping the child alive. They separate confirmed ends
and delivery outcomes from ownership at receipt consumption, report
collection, extraction and subsequent mailbox creation. Refusing an
unfinished run also returns a fenced writer if its channel was lost.
The same gates check that a local start or selection refusal survives
channel loss without leaving a usable address or stranding queued input.
The [Linux queue cases](session-store/queued_start_linux.rs) check priority,
expiry, held limits and projected input order after reopening. They also
reject delayed sends after a head change or return to the original branch
while preserving input queued before disconnect.
[Tool receipt gates](session-store/tool_gates.rs) use a [scripted
Store](session-store/tool_gates.py) for held dispatch, result,
[steering](session-store/steering_gates.rs) and end
receipts, observed channel loss and exact reconciliation. Model failures
without answers race cancellation before the end receipt. The cases
also cover stale calls, lost end replies, held input and loss of Store
ownership after a confirmed tool result and failed end.
[Linux tool
cases](session-store/tool_replies.rs) reopen real journals after cancellation,
Executor disconnect, stale or invalid replies and successive batches.
[In-run steering](session-store/steering_linux.rs) checks the working
continuation, discard and cancellation during preview, capacity, queue
priority and projected users across completed, failed and cancelled runs.
It also matches the entry IDs reported at a direct start, two steers and
a queued start to their sources after reopening a Linux journal, with
identical text for all four inputs.
Submission IDs, model completions and route returns are synthetic. No
Provider, Executor or tool callback runs in these mailbox tests.

## Session Store experiment

The [design proposal](../docs/session-store.md) is not a production Store.
Run `cargo test --locked -p moly-protocol --test history journal::` with
Python 3.9+ (standard library). The [Python fixture](session-store/journal.py)
models a small checksummed journal over the existing synthetic branched tree.
It checks every byte cut, corrupt records, exact and conflicting retries,
ownership changes and stale revisions. Rust validates the projected history
v1 snapshots, including a head-only return to the virtual root and back.

On Linux the same command also runs the process test, or run it separately
with `python3 -I conformance/session-store/journal.py filesystem`. It kills
test writers at controlled append and sync boundaries and checks advisory
lock contention and recovery in a private temporary directory. This tests
process loss on the local filesystem, not power loss, remote locking,
hostile writers, a real Store protocol or restoration of live work.

## Browser profiles

`profiles/cases.json` supplies expected results to the native Client SDK test
and an actual browser. Build the [web module](../crates/moly-client/README.md#browser-wasm)
and run on Linux with Python 3.10+ and a sandbox-capable Chrome:

```sh
python3 conformance/profiles/browser.py target/web "$(command -v google-chrome)"
```

The launcher serves only the test page, fixtures and module on ephemeral
loopback, with a fresh browser home. It requires a positive result within
30 seconds. The browser checks plain-object inputs and exact results and
errors, not Agent Server transport, stores or inference. The Linux job
in [check.yml](../.github/workflows/check.yml) pins the wasm-bindgen tool
digest and reports the runner's Chrome version.

## MPP extraction and direct-mode acceptance coverage

The gate includes independent SDK cases in `mpp/` and direct CLI subprocess cases
in `crates/moly/tests/direct.rs` with its independent Python fixture. See
[verification.md](../docs/verification.md) for completed checks and their limits.

Shared-host tests must preserve envelope v1, MPP/Provider v2, Agent Server v3, and
roles `server` / `model_provider`. Agent Server is the component name; older Server
terminology aliases it. `moly-server`, Rust symbols, wire identifiers, schema
IDs/filenames, and protocol versions remain unchanged for compatibility.
Agent Server-path audits must still show Agent Server-owned children and agentic loops,
credential leases, interactions routed only to the initiating Client, authoritative
session events, and model work surviving Client disconnect. Independent MPP SDK
fixtures must cover scoped credentials/replacement, inline callback cancellation,
bounded process cleanup, framing/tool limits, and sanitized errors without an Agent Server or an SDK-owned agentic loop.

Direct CLI subprocess fixtures must cover opt-in `--direct`, incompatibility with
`--connect`, lazy startup without any Agent Server, login/status/logout, memory-only
credentials, nonsecret registration permissions/conflicts, successful multi-turn
context and opaque metadata, `/new` preserving login, failed/cancelled turn discard,
queued input, and cancellation/child cleanup. They must verify `tools: []`, rejection
of returned tools before effects, and no agentic loop, Agent Server/Session Store
access, sessions/replay, multi-client authority, automatic host/model fallback, or
transparent retries. CLI save/resume is not implemented.

## Retained contracts and fixture limits

The active workspace supplies thin test adapters. A rewrite may replace those
adapters, but must explicitly explain any changed invariant or incompatible trace.
The suites use Rust adapters and a Python Provider; they are not a separately
packaged language-neutral conformance runner. The original v1 JSONL trace remains
unchanged and is decoded using its historical configuration schema. Its Provider v1
schema and schema tests are preserved independently of current Agent Server v3/MPP v2.
MPP naming does not rename `model-provider-v1.json`, `model-provider-v2.json`, or
historical trace files.

Auth tests use Python's standard library and private local gates, not a live OAuth
service or the bundled Codex implementation. They validate host-service authority,
Agent Client SDK routing/lifetime behavior, and credential isolation, not OpenAI
registration, OIDC verification, refresh endpoints, revocation, or model entitlement. Provider audit
files intentionally contain fake sensitive sentinels and are temporary test evidence;
production host logs, config snapshots, and session history must not contain them.
Local OAuth/token/JWKS and Responses fixtures for the bundled Provider are separate
from these host tests; neither kind establishes live-service compatibility.
