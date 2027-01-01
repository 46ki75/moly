# Conversation history v2

Status: experimental **data contract** for full trees with explicit run
boundaries and tool attempts. The [decisions for #68](https://github.com/46ki75/moly/issues/68#issuecomment-8218242873)
require explicit closure of interrupted runs and bounded saved tool batches.
The bundled Stores support this format through explicit
[MSSP v1/v2 negotiation](session-store-protocol.md). [History v1](conversation-history.md),
Agent Server v3, MPP and CLI behavior are unchanged.

## Portable JSONL snapshot

The [JSON Schema](../conformance/schemas/conversation-history-v2.json) describes
individual records. `moly_protocol::history::v2::ConversationHistory` provides
pure `from_jsonl`, `validate`, `to_jsonl` and `inspect` operations. Record
validation alone cannot establish a valid run history.

Use the [v1 snapshot framing and fields](conversation-history.md#portable-jsonl-snapshot):
one `session`, zero or more `entry` records, then one `selection`. Set
`format_version: 2` and `scope: "full_tree"`. The optional nullable `name`,
`workspace` and `forked_from` retain their v1 meanings. Only entry `data`
changes shape. UUIDs must be canonical, lowercase and non-nil. `parent_id`
and `head` are required; `null` means the virtual root.

Apply [v1 codec limits](conversation-history.md#safety-and-limits), including
strict integer and float handling, duplicate key rejection even in opaque JSON,
and rejection of unknown fields outside opaque data. Allow at most 1,048,576
bytes per record before LF, 67,108,864 bytes per snapshot including delimiters,
100,000 entries and 64 nested edges per JSON payload. Enforce both original
and compact record and snapshot limits. As in the [v1 sizing rules](session-store-protocol.md#values-and-limits),
write omitted optional fields as null and use shortest round-trip binary64
formatting. In opaque JSON, integer token `-0` means negative binary64
zero, encoded as `-0.0` (four bytes). Unsigned fields reject `-0`.
Compact UTF-8 JSON has no whitespace outside strings; escape
quote and backslash, use short escapes for backspace, tab, LF, form feed
and CR, and six-byte Unicode escapes for the other C0 controls. Do not
escape other characters. Key order does not affect byte counts.

Validate **all branches** in ascending `sequence` order, also the canonical
output order. Physical entry order and timestamps do not determine transitions.
Entry IDs and positive sequences must each be unique; gaps are allowed. Every
parent must resolve earlier. `head` may select any entry or the root for
inspection. `revision` must be at least every entry sequence.

## Run order and entry data

One session mailbox orders runs. A `start` may branch from the root or **any**
earlier `end`, including a boundary already used by another run. An open run
or an unacknowledged dispatch anywhere in the session blocks every new run.
Rewinding or selecting a sibling cannot bypass either condition.

`start` establishes the run tip. Except for `start` and `acknowledge`, each
entry must name the exact current tip as `parent_id` and become the new tip.
Only the transitions below are valid. A snapshot may stop after any valid
step, even mid-batch; never infer a missing result or `end`.

`data` is a closed object with `kind` and the indicated fields. All are
required unless marked optional.

- `start`: `text`, the accepted initial user message. The entry ID identifies
  the durable run, not a live `RunId`.
- `steer`: `text`, a delivered user message, not queued work. Allow at most
  one after all results of a nonempty batch and before the next assistant.
  For both user kinds, `text` is a string of 1–65,536 original UTF-8 bytes,
  without trimming or counting JSON escapes.
- `assistant`: nullable `text`, a `tool_calls` array and optional nullable
  `metadata` and `attribution` as in [v1](conversation-history.md#typed-entries).
  Allow only immediately after `start`, a complete batch or its `steer`. At most
  32 calls; IDs are unique within this assistant only. With zero calls, `text` must
  be a string (possibly empty). This is a final answer candidate, not success;
  only `end` may follow. No runtime step limit applies to archived runs.
- `admit`: `assistant_id` must identify the immediately preceding assistant
  with a nonempty batch. `max_output_bytes` lists one unsigned integer per
  call in order, each 1–1,048,064 (1 MiB less 512 bytes for the worst-case
  result wrapper). Admission may commit with the first dispatch intent but
  is neither a reservation nor a dispatch.
- `dispatch`: `assistant_id` identifies that admitted batch; `call_index` is
  its zero-based unsigned index (0–31). Start at zero immediately after
  `admit` and advance by one after each matching result. Never skip calls or
  overlap attempts. The entry ID identifies the attempt. Record intent durably
  before allowing an effect. Without a result, the outcome is unknown even
  if the attempt never reached an Executor.
- `tool_result`: `dispatch_id` must identify the immediately preceding
  dispatch. The compact JSON encoding of `output` must fit that call's byte
  bound, independent of transport framing. Any JSON value, including `null`
  or an error-shaped object, is opaque. Infer no success or failure from it.
  Recording a live result requires current lease and correlation checks.

## Closure and unknown outcomes

`end` names the open run's `start` ID in `run_id` and closes it exactly once.
Its `disposition` must be one of:

- `completed` only immediately after a zero-call assistant.
- `failed` or `cancelled` at any unfinished step, even before admission or
  dispatch. An unanswered dispatch remains unresolved after closure.
- `interrupted` for explicit closure, only after acknowledging any unresolved
  dispatch. Neither recovery nor closure triggers inference.

`acknowledge` is an administrative leaf. Both `dispatch_id` and `parent_id`
must equal the unanswered dispatch's ID. Allow it once, never for a known
result, and only in these two positions:

- Immediately after the dispatch. Only `end` with `disposition: "interrupted"`
  may follow in that run, never a late result or more execution. Its parent
  is still the dispatch.
- After a `failed` or `cancelled` end that left the dispatch unanswered.

Acknowledgment does not advance the execution head, supply a result or make
the outcome known. At runtime require explicit user action after inspection
and reconciliation, checked against the current activation and revision.
History cannot prove those checks occurred. Nor can it verify that a
producer declaring `full_tree` supplied every branch. Never use a fork,
partial export or imported acknowledgment as a substitute for reconciling
an active session against its authoritative Store.

## Inspection and authority

`inspect` validates the full snapshot. `selected` is the selected ancestry;
`at_boundary` is true exactly at the root or an `end`, even if work is blocked.
Regardless of selection, `open_run` identifies a `start` without an `end` and
`unacknowledged` identifies a dispatch without a result or acknowledgment.
These are evidence, not model context or permission to start, resume or retry
work.

Preserve all raw history. For later context use only selected ancestry:
completed runs contribute all messages; failed, cancelled and interrupted runs
contribute only accepted users (`start` and delivered `steer`), never provisional
assistant or tool messages. The [Agent Server projection tests](../conformance/history/projection.rs)
exercise this rule with synthetic inputs, without activating a session.
The format does not record whether the mailbox consumed a write receipt.
A crash can leave a `start` or `steer` in history before acceptance. Even
after explicit closure, a structural projection of that branch cannot
establish the input's eligibility for later context.

A candidate still requires independent checks for a trusted binding, replay
compatibility, fresh authority and capacity before inference. The projection
is not a live operation; there is no runtime saving or restoration here.

Treat snapshots as untrusted and sensitive. Keep credentials, bearer handles
and leases out of history. Never log payloads; report typed, redacted errors.
Reject partial trees, v1 conversion, prompt or tool-definition changes, Provider
state changes, session metadata entries, attachments, compaction and usage
records rather than silently dropping unsupported data.
