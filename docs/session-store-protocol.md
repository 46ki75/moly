# Experimental Moly Session Store Protocol (MSSP) v1

MSSP is the Agent Server–Session Store contract for storing full conversation
history trees and coordinating access. The Store owns persistence, not live
sessions, execution, or model context. Only the Agent Server may host a Store;
Clients (including the direct CLI) and Model Providers have no Store access.

The language-neutral contract is the [JSON Schema](../conformance/schemas/session-store-v1.json)
plus the semantics below. Rust types live in `moly_protocol::store`. MSSP is
experimental, with no long-term compatibility guarantee. Agent Server v3,
MPP v2 and [conversation history v1](conversation-history.md) are unchanged.

The executable Python stdio peer is a conformance fixture for synthetic inputs
only. It does not establish crash durability or coordination across processes.
The separate Rust executable implements the modes below. Both bundled modes
and the Python peer support history v1 and [history v2](conversation-history-v2.md),
one negotiated format per channel. There is no Agent Server integration or
CLI save/resume yet.
See the [Session Store proposal](session-store.md) for future product behavior.

## Volatile reference implementation

The bundled `moly-store --memory` executable implements this protocol over
stdin/stdout. It requires the explicit mode, accepts only empty options
(`{}`) and a null credential, and reports `volatile`. It is a reference
for interoperability, **not** a way to save sessions. No other component
starts it automatically.

One process hosts one namespace on one channel. Requests are serialized.
A claim is valid only in that instance for the acquired session until
release or channel loss. Loss of the process or channel invalidates all
claims and discards all history. There is no stale-owner override, shared
state or coordination across instances, even for identical namespaces.
Start a fresh instance empty, never as a fallback for a failed binding.

In addition to the limits below, an instance allows at most 256 sessions,
100,000 successful distinct commits (including head-only changes), and
128 MiB of original UTF-8 header and entry strings in total. New writes
over these limits fail with `limit_exceeded`. Exact retries do not consume
capacity. These are not memory or latency guarantees: the reference
rebuilds and validates the entire proposed snapshot on each new commit,
including all branches. Transient decoded values and indexes cost extra.

## Linux JSONL implementation

`moly-store --jsonl` speaks the same protocol. Bind with a null credential
and options `{"root":"/absolute/path/to/private/directory"}`. No other
options, ambient defaults or fallback. On other operating systems JSONL
configuration is unsupported. Use a **dedicated**, trusted, stable,
owner-only directory outside any tool-accessible workspace. The root must
already exist. This is plaintext storage, potentially including source,
prompts, tool data, Provider metadata and secrets embedded in content.
No expiry or automatic cleanup of history. Never send authentication
material as content. A killed process can leave private staging files.

Scope: cooperating processes on the same Linux machine, local ext4 or
tmpfs (while mounted), case-sensitive directories, working `openat2`,
advisory locks, no-replace rename and file/directory synchronization.
The Store checks filesystem type (ext-family magic or tmpfs); this alone
cannot establish mount behavior. Keep directory names, ownership, modes
and lock files stable. No network filesystems, hostile writers, external
replacement or deletion, media errors, reboot or power-loss guarantee.
The filesystem is responsible for preserving successfully synchronized
data and previously written bytes when a process dies during append.

The root and its namespace subdirectory must be owned by the effective
user with mode 0700. The dedicated JSONL process sets umask 0077 and
creates the namespace if absent. It never changes permissions on existing
files or directories. Reject symlinks in the root path; resolve children
relative to pinned descriptors without following symlinks or crossing
mounts. Per-session `<uuid>.jsonl` journals
and `<uuid>.lock` sidecars must be regular single-link files owned by the
same user with mode 0600. The sidecar is stable, not a PID or stale flag.
An independent exclusive advisory lock held until release or process
exit fences claims across instances. EOF ends the service; the lock may
outlive disconnection until the Store observes it or exits. Never steal it.
A second nonblocking directory lock serializes transactions across the
namespace. A busy transaction returns `unavailable`; a busy lifetime claim
returns `in_use` on acquisition. Discovery and revision-pinned reads are
allowed while someone else owns a session.

The private format is not a portable snapshot or a requirement on other
backends. Each LF-terminated line contains a typed record and the lowercase
hex SHA-256 of the previous raw digest (initially 32 zero bytes) followed
by the record's compact UTF-8 JSON bytes. Require the exact encoding.
The version-1 creation record binds namespace, session, operation and
original header. This journal version is independent of the history
version in the header. Both history formats use the same filenames and
locks. Prefer separate namespaces: discovery fails if it encounters a
session in the other format. Each commit records the operation ID, base and new
revisions, nullable head and exact entry strings, never a claim or RPC.
The chain detects accidental changes, not a forged history or removal of
a complete suffix. Validate the whole tree, operation sequence and **every**
historical selection and size limit. Never infer the head from the last entry.

For `process_crash`, synchronize staged creation before exclusive publication,
then synchronize the directory. On definite prepublication failure, try
to clean up only names created by that transaction. Never remove a prior
sidecar or a new one after possible publication. Process death or cleanup
failure can leave private residue that consumes capacity.
Append and synchronize a complete line
per commit before replying. A full unacknowledged record may survive.
Synchronize recovered data on acquisition and before duplicate receipts;
a failed sync after possible publication is `uncertain`. No automatic
repair. Ordinary operations on a torn journal return `corrupt`, including
discovery of that journal. The scanner can verify a complete prefix, but
v1 cannot report its boundary with a loss warning. Do **not** interpret
failure as absence or try to append to the damaged file.

In addition to the MSSP limits, allow 100,000 commits per journal, 4 MiB
per line before LF, 192 MiB per file and 100,000 directory entries
including dot entries, sidecars and staging residue. Listing retains at
most one page plus a lookahead and finishes a page after inspecting
at least 32 MiB of journals, even if the requested count is higher.
Each data read revalidates the selected journal; large histories can be
slow or exceed a host deadline, particularly in debug builds. These are
encoded limits, not peak-memory or latency guarantees.

## Version and channel

The host sends requests on child stdin and reads replies on stdout. Buffer
partial reads and split on LF. Each frame is one UTF-8 JSON object, at most
4,194,304 bytes **before** the terminating LF, including envelope and escaping.
No raw CR or LF is allowed in the payload. Reject duplicate keys at every depth,
including equivalent escaped spellings. Allow at most 127 nested containers
(objects and arrays, counting the envelope). Keys and string values must be
Unicode scalar sequences: accept escaped surrogate pairs, reject unpaired
surrogates. Violations close the channel. MSSP objects require every listed field,
even when nullable, and allow no extras. Integer fields use integer tokens
(no fraction or exponent; `-0` is not unsigned). At the outer JSON layer
reject a frame containing any integer token outside −2^63 through 2^64−1
or any decimal/exponent value outside finite binary64, even in options.
This is a channel failure, like duplicate keys. An invalid history record
inside a valid JSON string is instead a parameter error.
The outer request requires exactly `version`,
`type`, `id`, a string `method` and an object `params`. Close the channel on framing failure (including
partial EOF), malformed JSON or malformed outer envelope. Check the method and
its arguments separately: not every failure against the full `Envelope` schema
is a channel failure.

Common envelope version **1** is independent of both negotiated versions.
Allow one outstanding request per channel, no events or reverse calls. Request
`id` is a strictly increasing positive 32-bit unsigned integer; exactly one
response or error echoes it. Start with:

```json
{"version":1,"type":"request","id":1,"method":"initialize","params":{"protocol_version":1,"history_version":1}}
{"version":1,"type":"response","id":1,"result":{"role":"session_store","protocol_version":1,"history_version":1}}
```

The host offers exactly one history version (`1` as above or `2` for
[run evidence](conversation-history-v2.md)). The Store may support one or
both. Success must echo that offer exactly; the selected version applies
to **every** operation on that channel. Check role and both versions before
sending configuration, credentials or history. Never infer a version from
entry kinds: some entries are valid in both. Do not reinterpret, convert or
hide a stored session with an incompatible header; return `unsupported`
on encountering it, including during discovery. Separate namespaces can
isolate different formats. A format mismatch cannot authorize a new session
under an existing ID, grant a claim, or yield a successful retry. A claim
must belong to the requesting channel; preserve the `stale_owner` check
on writes and releases even when another channel uses a different format.

Rust's `Request::new`, `decode` and `decode_in` remain history v1 only.
Use `Request::new_for` and `Request::decode_for` to pin another format.
A dual-version Store may call `Request::decode_initial` in the new phase
and, after successful initialization, bind `request.history_version()`
for subsequent `decode_for` calls. Check replies against the original
request, not a guessed version. The internal host's `StoreClient::launch`
still requests v1; `launch_with_history` takes an explicit `HistoryVersion`.

Both version parameters are unsigned 16-bit integers; out-of-range values
are malformed parameters, not version offers. Reject
incompatible versions (`incompatible_version`); never downgrade. Unknown methods
in valid envelopes return `unknown_method`. Before `initialize` succeeds,
other known methods return `not_initialized`. Then `store.configure` must
succeed before any data operation (`not_configured`). Repeating either
successful step returns `already_initialized` or `already_configured`,
respectively. Otherwise bad arguments return `invalid_params`.

Schema `$defs` identify `params` and `result` objects by method. There is no
additional result tag.

| Method | Parameters | Result |
| --- | --- | --- |
| `initialize` | `Initialize` | `Initialized` |
| `store.configure` | `Configure` | `Configured` |
| `store.list` | `List` | `Listed` |
| `store.create` | `Create` | `Receipt` |
| `store.inspect` | `Session` | `Inspected` |
| `store.acquire` | `Session` | `Acquired` |
| `store.release` | `Release` | `Released` |
| `store.read` | `Read` | `Page` |
| `store.commit` | `Commit` | `Receipt` |

## Values and limits

- MSSP IDs other than the RPC ID, including `claim`, are canonical lowercase
  hyphenated non-nil UUID strings. `head` is an entry ID or null (virtual root).
- `Revision` is an ASCII decimal **string** from `"0"` to `"18446744073709551615"`,
  without leading zeros. Compare numerically. Counts and offsets are JSON
  integers from 0 to 100,000; `limit` is an integer from 1 to 64.
- `header` and each element of `entries` are opaque strings containing one
  JSON record of the negotiated history version, including `type` (`session`
  or `entry` respectively).
  After outer JSON decoding each is 1–1,048,576 UTF-8 bytes, with no raw CR or
  LF, not even a final LF. Each commit or read page carries an array of at most
  64 entries totaling at most 1,048,576 decoded UTF-8 bytes. This aggregate
  batch budget counts original strings only, not their compact re-encodings.
- Round-trip record strings losslessly, including whitespace and numeric lexemes,
  regardless of storage layout. Never round integers through floating point or
  normalize opaque data. Separately validate under the negotiated history rules,
  including duplicate rejection, exact unsigned 64-bit fields and the
  67,108,864-byte snapshot limit. Per-record and snapshot size limits apply
  to originals and to compact re-encoding, which writes absent optional fields
  as null. For size checks, binary64 uses the shortest round-trip decimal,
  fixed notation for decimal exponents −5 through 15 (including `.0` for
  integral floats), otherwise `e` with explicit sign and unpadded exponent.
  Opaque integer token `-0` encodes as `-0.0`.
- Validate each entry's own fields and limits on commit and read. For v2
  this includes the user, call count, admission bound and output limits
  and local parent/reference relationships. A page may start mid-run.
  Only validation of the entire resulting tree can establish the run
  order, corresponding per-call bound, attempt and acknowledgment state.
  In Rust, use `ConversationHistory::from_jsonl` from `moly_protocol::history`
  for v1 or `moly_protocol::history::v2` for v2 on the header, ordered entries
  and one synthesized `selection` with `head` and **integer** revision, each
  terminated by LF. Only `full_tree` is supported.

## Configuration, discovery, and ownership

`store.configure {namespace, options, credential}` binds the channel to one
namespace and returns `{namespace, durability}`. Namespace matches ASCII
`[a-zA-Z0-9_-]{1,64}`. Options are an implementation-specific JSON object
(including `{}`, never a string); reject duplicates even in nested options.
Limit options to 64 nested edges from their root. Use signed 64-bit negative
or unsigned 64-bit nonnegative integer tokens and finite binary64 numbers
for fractional or exponent forms. Use strings for other precision needs.
The Store credential is null or a nonempty string of at most 65,536 UTF-8 bytes,
separate from Provider credentials and never part of history. Verify the echoed
namespace and required durability. Pin the trusted Store binding, namespace and
session ID together; do not discover or substitute another backend.

`Summary` is `{session_id, revision, head, count, availability}`. Count includes
all branches. Availability (`available`, `in_use`, `unknown`) is advisory, not a
claim or proof of process liveness. Only `store.acquire` grants ownership.

- `store.list {after, limit}` returns `{sessions, next_after}` with up to `limit`
  summaries in ascending lexical session ID order. Start with `after: null`,
  then exclude IDs through `after`. `next_after` is the last returned ID if
  more remain, otherwise null.
- `store.inspect {session_id}` returns a consistent `{summary, header}`.
- `store.acquire {session_id}` atomically grants a fresh exclusive claim and
  returns `{summary, header, claim}` with availability `in_use`. Contention,
  even by the same owner, returns `in_use`; a missing session returns
  `not_found`, unknown availability returns `unavailable`. Stores must define their coordination scope and loss detection.
- `store.release {session_id, claim}` requires the current claim (`stale_owner`
  otherwise) and returns `{session_id, released:true}`. Dropping the Store
  channel releases its claims; disconnecting a Client does not.

`store.read {session_id, revision, offset, limit}` returns
`{session_id, revision, head, count, offset, entries, next_offset}` for the
current revision only (`revision_conflict` otherwise). Offset is a zero-based
index in increasing sequence order, at most `count`, not a sequence number.
Return up to `limit` entries, making progress while entries remain. `next_offset`
is offset plus page length if more remain, otherwise null. At `count` return
an empty page. Never mix revisions, even across head-only changes.

## Atomic writes and retries

Serialize decisions per session. `store.create {session_id, operation_id, header}`
exclusively creates an unclaimed empty tree with matching header ID, null head
and revision `"0"`. Check retries before returning `already_exists` for another
operation on an existing session. Never overwrite it.

`store.commit {session_id, claim, operation_id, base_revision, revision, head, entries}`
atomically appends entries and sets the head. The header and existing entries
are immutable, even on abandoned branches. Apply these checks in order:

1. Require the current claim (`stale_owner`), even for retries.
2. Check the operation ID. Create and commit share one keyspace per namespace
   and session. Compare the method and all decoded fields except claim and RPC
   ID, including exact record strings, not outer JSON encoding. An exact retry
   returns the original receipt without mutation, even after later commits.
   Reuse with a different method or body returns `operation_conflict`.
3. Require the current revision to equal `base_revision` (`revision_conflict`).
   The new revision must be higher. Sequences must increase strictly above the
   base and not exceed the new revision. Gaps and `entries: []` are legal,
   including selection of the virtual root.
4. Validate the entire resulting tree under the negotiated version, including
   identities, ancestry, call correlations, selected head and (for v2) run and
   effect transitions, before publication (`invalid_params`).
   Exceeding capacity, including a v2 result exceeding the compact byte
   budget admitted for that call, is `limit_exceeded`.
   Publish all changes and the retry decision together or none.

The ordering above applies to well-formed requests. Check the envelope,
channel state and method parameter shapes first; malformed records, invalid
batches and non-increasing revisions can be rejected as `invalid_params`
without an ownership or operation lookup.

Both writes return `{session_id, operation_id, revision, durable_through}` for
that operation. With `volatile`, `durable_through` is null; no durability or
coordination beyond the instance is promised. With `process_crash`, it equals
the receipt revision. Synchronize before acknowledgment and retain acknowledged
history and retry evidence across process crashes under documented assumptions.
Readable bytes alone do not prove durability. Power loss is not covered.

## Errors and caller obligations

An `Error` uses only the codes specified here and this exact static message:

```json
{"version":1,"type":"error","id":2,"error":{"code":"not_configured","message":"Session Store request failed"}}
```

In addition to the codes above, distinguish missing sessions (`not_found`),
access refusal (`denied`), unavailable storage (`unavailable`), `corrupt` or
`unsupported` data, and `limit_exceeded` for operations exceeding capacity.
Preflight encoded frames; never truncate or split a commit. Do not log payloads,
credentials, or peer diagnostics. Errors imply no mutation except `uncertain`,
which means publication may have occurred. A lost write reply is also uncertain.

Treat an error for the wrong method as an invalid reply, not evidence of
nonpublication. `unknown_method`, `invalid_params`, `limit_exceeded`, `corrupt`,
`unavailable`, `denied` and `unsupported` are general. Other codes are restricted:

| Codes | Applicable methods |
| --- | --- |
| `already_initialized`, `incompatible_version` | initialize |
| `not_initialized` | all except initialize |
| `already_configured` | configure |
| `not_configured` | all except initialize and configure |
| `in_use` | acquire |
| `already_exists` | create |
| `not_found` | inspect, acquire, release, read, commit |
| `stale_owner` | release, commit |
| `revision_conflict` | read, commit |
| `operation_conflict`, `uncertain` | create, commit |

The caller must check correlation, result shape, echoed identities, revisions,
receipt durability and cursor progress. Reject unexpected replies and unknown
errors rather than trusting peer text. For activation, acquire first, then
read from offset zero under that claim. Verify stable header identity, revision,
head and count, contiguous pages, sequence order and complete validation
under the negotiated format.

Storage validity is not permission to activate. Only the Agent Server can
establish a live activation and decide whether the selected ancestry supports
continuation. Neither session ID nor claim is an activation ID. Loading must
not call a model, run tools or restore leases.

On lost or uncertain ownership or writes, stop new mutations and execution,
fence late replies and reconcile under confirmed ownership, reacquiring as
needed. Retrying storage never retries or undoes external effects. History v1
alone cannot establish safe run boundaries or resolve unknown tool outcomes.
