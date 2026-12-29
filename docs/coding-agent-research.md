# Coding-agent research: what to build next in Moly

Original research snapshot · December 29, 2026 · Moly `b6536c7` / `6f0f0ed`

**Follow-up:** [On-demand discovery](#on-demand-discovery-results) found
both target files more often, but required more steps and bytes. The
[discovery tools](protocol.md#workspace-discovery) are opt-in and read-only.

**Test bounded path discovery and budget each model request before enabling
writes.** Moly's default tool, `read_file`, needs a known path and returns
a whole file. In six paired live trials, the model made 147 failed reads
without a path list and none with one. In a separate local experiment, 15
valid reads and a successful answer left a session unable to send a two-byte
follow-up.
A discovery tool that returns too much data can trade one problem for the other.

- [Where Moly runs out of room](#where-moly-runs-out-of-room) — scripted HTTP
- [Can the model find both files?](#can-the-model-find-both-files) — live pilot
- [Lessons from twelve agents](#lessons-from-twelve-agents)
- [Implementation order and acceptance tests](#implementation-order-and-acceptance-tests)
- [Discovery plan](#next-experiment) and [results](#on-demand-discovery-results)
- [Reproduce the local measurements](#reproduce-the-local-measurements)

## Where Moly runs out of room

At `b6536c7` the probe used the real Agent Client SDK, Agent Server, local
executor, MPP host SDK and `moly-provider-openai` against scripted loopback
HTTP responses. Each case began
in a new session. **No live inference, credentials, or third-party agent runs.**
These measurements describe the runtime, not a model's accuracy or billing.

| Synthetic reads in one run | Initial run | Next two-byte user message |
| --- | --- | --- |
| 15 × 64 KiB of `x`, 2-byte or 16 KiB final answer | Completed | Completed |
| Same reads, 32 or 64 KiB final answer | Completed | Failed twice; fresh session worked |
| 16 × 64 KiB of `x` | Failed after 16 tool completions | Completed in same session |
| 8 × 64 KiB of backslashes | Failed after 8 tool completions | Completed in same session |

All failures above were `provider_request_too_large` before the failing step
reached HTTP. This is a deliberate transport limit, not a model rejection.
The [executor](../crates/moly-server/src/executors.rs) permits 64 KiB per read.
[MPP](model-provider-protocol.md) permits 32 calls per batch but only
1 MiB per JSONL frame, including context, tools, replay metadata and envelope.
JSON escaping alone doubled the backslash content. Tool completion counts show
committed outcomes, [not proof of successful reads](protocol.md#tool-execution-outcomes).
When the next frame cannot reach HTTP, the reproducer checks the same inputs
in smaller control batches in separate sessions.

The two failure patterns have different remedies:

- **Failed run:** [Core](../crates/moly-server/src/core.rs) retains the accepted
  user message but discards partial model/tool context. A smaller follow-up can fit.
- **Successful run:** Core promotes the working context. The [Chat Completions
  Provider](../crates/moly-provider-openai/src/provider.rs) returns both normalized
  text and the original assistant message as opaque replay data. Thus 960 KiB of
  files plus a 32 KiB reply represented twice already fills 1 MiB before overhead.
  A short follow-up cannot repair that. In the CLI, `/new` starts over without
  the old context. Don't repeat a run that may already have changed files.

Batching helped **only while the results fit**. For each file size, the probe
requested the same 12 files in two ways. The totals cover HTTP request bodies
through the two-byte answer, excluding the follow-up. The executor still ran
the reads sequentially.

| Bytes per file | One read per model step | All 12 reads in one model step |
| --- | ---: | ---: |
| 65,536 | 13 HTTP calls · 5,133,310 bytes | 2 calls · 789,179 bytes |
| 1,024 | 13 HTTP calls · 101,374 bytes | 2 calls · 15,035 bytes |

At 64 KiB, batching avoided **84.6% of request bytes** by resending less history.
The last request still carried all 12 results. HTTP bytes are not MPP frame
sizes, billed tokens, or credit savings. The small files simulate smaller tool
results; no range tool was tested.

## Can the model find both files?

We asked for a numeric boundary and two independent pieces of evidence, one
from the implementation and one from its integration test. **All 12 answers
contained the correct number.** Without a path list the model found the relevant
test in only three of six trials. Grading just the number would have missed
the difference. A had a short README; B added a sorted list of relative paths.

| Paired layout | Both files verified, A → B | Strict answers, A → B | Read attempts, A → B | Failed reads, A → B | Model steps, A → B |
| --- | ---: | ---: | ---: | ---: | ---: |
| Two conventional layouts | 2 → 2 | 2 → 2 | 10 → 10 | 0 → 0 | 6 → 6 |
| Two nested layouts | 0 → 2 | 0 → 2 | 88 → 12 | 80 → 0 | 13 → 6 |
| Two nested with similar names | 1 → 2 | 1 → 2 | 77 → 12 | 67 → 0 | 13 → 6 |
| **Total** | **3 → 6** | **3 → 6** | **175 → 34** | **147 → 0** | **32 → 18** |

**Intervention.** Each pair shared a generated Rust library with 16 modules,
a test per module, random thresholds and independent random 64-bit markers in
source and test comments. Both arms used identical instructions naming the
README and target module. Only the README contents differed within a pair.
Nested layouts used Rust path attributes and a test entry point. The last two added
similarly named decoys. The model could navigate without the list; no outside
search or shell was available.

**Measurement.** Each run used a fresh Moly CLI, Agent Server, workspace and
session. We ran one A/B and one B/A pair per family, at most two pairs at a
time. The normal Moly loop and Chat Completions Provider used a loopback
adapter. For each step it passed the transcript to a fresh, tool-disabled Pi
process using live `openai-codex/gpt-6.3-astra` inference with low reasoning
effort. The adapter translated a constrained JSON decision into reads or a
final answer. The model saw synthetic file contents only through the reads
it requested. Neither the grader nor the Moly source tree was in the workspace.
The harness checked correlated read results against the generated files in
memory. Strict success required both markers in order and the largest accepted
count as three whitespace-separated fields. All 12 runs finished; no rerolls.

Run `python3 conformance/discovery.py` to check the [fixture generator and
scoring rules](../conformance/discovery.py) offline. This executable specification
recreates the layouts with fresh randomness, not the original trial data or
model behavior. It does not include the live adapter or contact a service.

**Limits.** This tests the combined Moly/adapter/model setup, not native Codex
OAuth, a configured external gateway, or native model tool calling. Two
variants per family and one observation per arm cannot establish a general
success rate. Paths were informative, files tiny and every target present.
The target was always last in the module declarations. Nested layouts also
changed the test entry point, so directory depth alone cannot explain the
failures. On both conventional layouts, the list increased request bytes
without saving a read. Across all pairs, request bodies sent to the adapter totaled 164,529
bytes in A and 45,322 in B. Those totals exclude adapter-to-model traffic and
are not a cost estimate. The next comparison should test *on-demand* discovery,
not assume every request should carry an index.

## Lessons from twelve agents

Papers describe particular models and tasks. Product docs describe intended
behavior. Issue reports are examples, not prevalence estimates or claims about
current releases. The comparison is about design choices, not product rankings.

| Agent | Evidence and failure mode | What to take into Moly |
| --- | --- | --- |
| SWE-agent | [Table 3 and §5.1](https://arxiv.org/html/2405.15793v3): on 300 SWE-bench Lite tasks with GPT-4 Turbo, summarized search resolved 18.0%, one-match-at-a-time search 12.0%, and no search 15.7%. The agent often paged through every hit. A 100-line viewer beat whole files (18.0% vs. 12.7%). | Return a grouped overview and let the model jump to a range. Test window sizes; don't hard-code 100 as universal. |
| Aider | Its [repo map](https://aider.chat/docs/repomap.html) ranks symbols under a token budget. Its [editing guide](https://aider.chat/docs/troubleshooting/edit-errors.html) warns about excess files and unapplied edits. | Test paths alone before indexing symbols. Measure whether an edit applied separately from whether it fixed the task. |
| Pi | [Issue #6879](https://github.com/earendil-works/pi/issues/6879) reported overflow inside a long tool turn. [Merged PR #8782](https://github.com/earendil-works/pi/pull/8782) moved preparation before post-tool model requests. | Check every continuation, not just new prompts. Also test the turn *after* a large successful answer. |
| Gemini CLI | [Loop detection](https://raw.githubusercontent.com/google-gemini/gemini-cli/main/packages/core/src/services/loopDetectionService.ts) considers repeated calls and lack of progress. [#9276](https://github.com/google-gemini/gemini-cli/issues/9276) describes a debugger where repeated `next` calls are useful. | Compare outcomes as well as arguments. Start with a warning, not a universal repeated-call kill switch. |
| OpenCode | [#69959](https://github.com/anomalyco/opencode/issues/69959) reports identical edit retries after another session changed the file. Its [permissions guide](https://opencode.ai/docs/permissions/) notes shell directory inference is best effort. | Distinguish stale reads from unmatched text. Don't equate command-pattern matching with confinement. |
| Codex | [#17541](https://github.com/openai/codex/issues/17541) reports incompatible replay after changing deployments. [Codex security docs](https://developers.openai.com/codex/agent-approvals-security) distinguish approval from OS enforcement. | Keep replay opaque and reject incompatible reuse explicitly. A user's approval is not a sandbox. |
| Claude Code | [Rewind limitations](https://code.claude.com/docs/en/checkpointing) include files changed only by Bash and later human edits lost on restore. Separately, [Anthropic's SDK experiments](https://www.anthropic.com/engineering/effective-harnesses-for-long-running-agents) found agents declaring features done without end-to-end checks. | Separate conversation navigation, workspace undo and verified task completion. Show what was actually checked. |
| Cline | [Checkpoints](https://docs.cline.bot/core-workflows/checkpoints) use shadow Git and offer separate file/task restore. [#4386](https://github.com/cline/cline/issues/4386) documents storage complaints. | Preserve the separate operations. Require size limits, retention and conflict checks before automatic workspace snapshots. |
| Cursor | In [Cursor's coordination experiment](https://cursor.com/blog/scaling-agents), a shared locked task file reduced 20 agents to the effective throughput of two or three. | First measure one worker. If testing parallelism, compare independent read-only investigations against that baseline, including merge and review time. |
| Roo Code | The [listing implementation](https://github.com/RooCodeInc/Roo-Code/blob/b867ec9145750d0ae1ff7f02d35406e9bf2a0b16/src/core/tools/ListFilesTool.ts#L39-L49) requests up to 200 entries and passes a limit flag and ignore policy to formatting. | Apply exclusions before exposing paths. Distinguish a partial listing from an empty directory. |
| OpenHands | [#1395](https://github.com/OpenHands/software-agent-sdk/issues/1395) describes a summary splitting a call/result pair or parallel batch. [Merged #1508](https://github.com/OpenHands/software-agent-sdk/pull/1508) also considers whole tool loops. | A safe cut can span more than one pair. Validate the projected transcript with the Provider, including opaque replay. |
| Goose | [Merged #12161](https://github.com/aaif-goose/goose/pull/12161) binds advertised tools to an execution lease. [#13606](https://github.com/aaif-goose/goose/issues/13606) reports approved CLI commands lacking that authority. | Test every invocation route. A name or user approval cannot identify the executable callback on its own. |

### Implementation tradeoffs

- **Paths versus ranking.** [Aider's map builder](https://github.com/Aider-AI/aider/blob/5dc9490bb35f9729ef2c95d00a19ccd30c26339c/aider/repomap.py#L629-L705)
  measures rendered subsets of ranked tags against a token budget. Start
  with paths. Add ranking only if path results saturate the budget before
  the model can identify the relevant files.
- **Two bounds, not one.** [Pi's reader](https://github.com/earendil-works/pi/blob/d5c6ac060b2949b62a0ff274da7e27fb10ed0cbb/packages/coding-agent/src/core/tools/read.ts#L307-L350) reports the
  next line and distinguishes an oversized first line. [OpenCode's grep](https://github.com/anomalyco/opencode/blob/cd555ffe8ccddcb67c060864bd88c35fa92a3a79/packages/core/src/tool/plugin/grep.ts#L46-L79)
  reserves bytes for its truncation notice. Reserve space for a continuation
  or refinement hint *inside* each result cap. Neither a line limit nor a
  match limit alone bounds serialized bytes.
- **History versus inference.** [Codex's trace reducer](https://github.com/openai/codex/blob/cfbdbdcc4a6308425c91e70d30fca332f1bdd530/codex-rs/rollout-trace/src/reducer/compaction.rs#L115-L167)
  records a boundary for replacing live context. In Moly, a canceled run can
  have a completed tool result that does not enter the next model request.
  The [future store](REQUIREMENTS.md) must still retain that result independently;
  a completion event alone lacks its output. Restoring it must never replay an effect.

Two findings argue for inexpensive controls. [Lindenbauer et al.](https://arxiv.org/abs/2508.21433)
found hiding older tool observations roughly halved cost versus raw history and
matched or slightly exceeded summarization's solve rate. [Their follow-up](https://blog.jetbrains.com/research/2025/12/efficient-context-management/)
needed different windows for OpenHands. A [study of repository instructions](https://arxiv.org/abs/2602.11988)
found over 20% higher mean inference cost without a general success gain. Keep
required project rules; test optional context rather than appending a generated
repository overview to every request.

## Implementation order and acceptance tests

These are proposed milestones, not deadlines or new wire contracts.

1. **Make callback authority explicit.** At `6f0f0ed` the [Client](../crates/moly-client/src/client.rs)
   installed a replacement before the [Agent Server](../crates/moly-server/src/core.rs)
   confirmed it. A duplex test reproduced the proposed handler running before
   rejection. [The registration fix](https://github.com/46ki75/moly/pull/2)
   targets that race. Require the confirmed set, distinguish delayed assignments across
   replacements, and keep nested RPCs working. Separately gate a queued reverse
   RPC, cancel before dispatch, then release it and check for zero callback
   entries. Rejecting late results does not prove the effect never started.
2. **Budget initial and continuation requests.** Agent Server owns admission
   policy; the [MPP SDK](../crates/moly-provider-client/src/transport.rs) owns
   exact serialized sizing and final rejection. Test the exact limit and one
   byte over, escaping, credentials, varying replay overhead, mixed batches and
   repeated failed submissions. Assert no oversized `provider.step`, no silent
   truncation and no duplicate effects. Reserve room for likely results and
   another turn, but treat that reserve as advisory: the frame limit does not
   predict future replay overhead or negotiate hosted output budgets. Estimate
   tokens separately.
   Rejecting an impossible user message *before acceptance* would change the
   [current history semantics](architecture.md#authority-and-execution).
3. **Compare bounded discovery tools.** Start with relative paths; compare
   grouped text search and line ranges separately. Prototype via [Client-hosted tools](../crates/moly-client/README.md)
   in trusted fixtures without changing `read_file`. Bound work scanned, output
   bytes and entries. Test huge lines, no matches, invalid UTF-8, symlinks,
   excluded paths and partial results. Define one sensitive-file policy across
   listings, snippets and reads. Ordinary path checks are not confinement.
   Keep [result correlation](protocol.md#tool-execution-outcomes) and reject an
   [invalid batch](../conformance/model-provider/suite.rs) before any effect.
4. **Before writes, decide when effects may start.** The [step-limit test](../conformance/state-transitions/e2e.rs)
   commits 16 missing-file outcomes. Effects requested on the last step cannot
   reach another model call. Test a harmless counter on that step and before
   an oversized continuation. Decide whether to refuse a mutation without
   continuation capacity; do not silently change current read semantics.
   Measure unchanged misses versus corrected paths before enforcing loop limits.
5. **Then test one reviewed edit and an independent check.** Bind approval to
   an exact diff and expected file version. [OpenCode #67715](https://github.com/anomalyco/opencode/issues/67715)
   illustrates an external edit during the approval wait. Revalidate at commit,
   reject conflicts, and test cancellation and lost acknowledgments. Never retry
   uncertain effects automatically. Test commands run repository code: require
   explicit authority and isolation. Report patch and check status separately.

If bounded observations still overflow, compare explicit branch-relative edits
with summaries. Preserve the original history, complete tool exchanges and
opaque metadata. Track nonsecret binding/model provenance separately. Test two
deployments sharing a message format: incompatible reuse must reach neither
inference nor tools on the second deployment. This is proposed behavior, not
a guarantee of [history v1](conversation-history.md). Keep the loop in Agent
Server, effects in Executors and `--direct` model-only. Defer persistence and
parallel workers until a single worker can reliably find and verify evidence.

## Next experiment

This was the original plan. See [results below](#on-demand-discovery-results).

Compare the same read-only baseline with a bounded, on-demand path listing.
Include missing targets, large directories, opaque filenames and references
across modules. Hold instructions, model settings, time and step limits fixed.
Precommit sample size, balanced randomized order, stopping criteria and the
primary metric before inference. Keep answer keys outside the workspace. Use
scripted responses first to validate isolation, grading, failure handling and
caps; use independent live navigation to judge the tool.

Count verified implementation **and** test discovery for present targets.
For missing targets, define the searchable scope and what counts as a match
in advance. Credit absence only when the fixture key confirms it **and** the
agent has checked an exhaustive manifest or a complete search of that scope.
A guessed path that fails, a partial listing or an exhausted budget leaves the
answer **inconclusive**. Score that separately from a false claim of absence.
Record paired wins, losses, ties, timeouts, fabricated evidence, strict
correctness, reads and steps by layout. Grade before revealing the arm. Persist
only aggregate measurements and opaque trial IDs, never prompts, tool
arguments/results, Provider bodies or credentials. Do not
select the best retry ([evaluation guide](https://www.anthropic.com/research/demystifying-evals-for-ai-agents)).

If listing reduces misses but large directories hide the targets, compare
filtered search. If both arms locate the files but answers still fail, separate
context overflow from reasoning errors before adding another tool.

## On-demand discovery results

**Live retrieval.** At `5891544`, [eight matched pairs](https://github.com/46ki75/moly/issues/9#issuecomment-8188075271)
compared default `read_file` with the same tool plus `list_directory`
under the stricter discovery path policy. This was **before** line windows
and grouped search. Each arm had a fresh workspace, CLI, Agent Server and
session. After 16 scripted controls, the live trials used the configured
Chat Completions gateway through a loopback adapter, not the earlier Pi
translation. The adapter checked returned bytes and call IDs in memory.
One trial per arm, balanced order, no retries.

| Six pairs with both targets present | Default | Discovery |
| --- | ---: | ---: |
| Both files verified | 2/6 | 6/6 |
| Both witnesses and exact maximum | 2/6 | 5/6 |
| Reads / listings | 35 / 0 | 24 / 26 |
| Tool errors | 22 | 1 |
| Model steps | 29 | 48 |
| HTTP request-body bytes | 58,931 | 172,002 |

[Retrieval improved in four pairs](https://github.com/46ki75/moly/issues/9#issuecomment-8188268613)
and tied in two. Strict answers improved in four, tied in one and regressed
in one. Only discovery established absence for the 15-file missing-target
case. Both 600-file trials returned HTTP 503 before any tool ran. The
scripted control treated a truncated listing as inconclusive, not proof of
absence. These trials do not estimate billing or general model accuracy.

**Scripted capacity.** At `8ea378b`, [six loopback controls](https://github.com/46ki75/moly/issues/20#issuecomment-8188886657)
advertised all four discovery-mode tools. Each 64 KiB file had a marker
on line 257. With eight files, whole reads used 537,481 total HTTP
request-body bytes, known line windows used 6,593, and grouped literal
lookup followed by windows used 9,790. With sixteen, the whole-read
continuation exceeded the MPP frame limit before HTTP. Line windows used
9,525 bytes and lookup plus windows used 13,602.

These are different questions: the retrieval trial tested which files a
model could find; the capacity controls prescribed the calls. Narrower
observations reduced context, not whole-file validation or I/O. A separate
guided live smoke retrieved one witness with listing, search and a window.
It did not test whether an unprompted model would choose that sequence.

## Reproduce the local measurements

The instructions below reproduce the original scripted pressure tests,
not the later discovery trials or live model behavior.

<details>
<summary>Ten synthetic cases, no credentials or external model calls</summary>

Run from the repository root on Unix with the [build prerequisites](../CONTRIBUTING.md#tooling).
Review the Rust block first. This extracts it into a disposable copy of the
original [end-to-end fixture](../conformance/state-transitions/e2e.rs), not the
working tree. Building may download dependencies. Expect **one** passing test
and ten rows. These assertions describe this revision, not desired future behavior.

```sh
(
  set -eu
  unset MOLY_TEST_SERVER_BIN MOLY_TEST_PROVIDER_BIN CARGO_TARGET_DIR
  scratch=$(mktemp -d)
  printf 'Disposable experiment: %s\n' "$scratch"
  git archive b6536c7 | tar -xf - -C "$scratch"
  awk '/^```rust$/ { emit=1; next } /^```$/ && emit { exit } emit' \
    docs/coding-agent-research.md >> "$scratch/conformance/state-transitions/e2e.rs"
  cd "$scratch"
  export CARGO_TARGET_DIR="$scratch/target"
  cargo build --locked --workspace --bins
  cargo test --locked -p moly-client --lib tests::e2e::research_pressure -- --exact --nocapture
)
```

```rust
// Diagnostic for b6536c7, not a requirement that future versions fail.
fn request_bytes(request: &ProviderRequest) -> Result<usize, TestError> {
    let (_, value) = request
        .headers
        .lines()
        .filter_map(|s| s.split_once(':'))
        .find(|(key, _)| key.eq_ignore_ascii_case("content-length"))
        .ok_or("missing length")?;
    Ok(value.trim().parse()?)
}

fn overflow(events: &[SessionEvent]) -> Result<bool, TestError> {
    match &events.last().ok_or("missing terminal event")?.kind {
        EventKind::RunCompleted { .. } => Ok(false),
        EventKind::RunFailed { error, .. } if error.code == "provider_request_too_large" => {
            Ok(true)
        }
        EventKind::RunFailed { error, .. } => Err(error.code.clone().into()),
        _ => Err("unexpected outcome".into()),
    }
}

fn check_reads(req: &ProviderRequest, count: usize, size: usize, byte: u8) -> TestResult {
    let messages = req.body["messages"].as_array().ok_or("missing messages")?;
    let results: Vec<_> = messages.iter().filter(|m| m["role"] == "tool").collect();
    assert_eq!(results.len(), count);
    for result in results {
        let raw = result["content"].as_str().ok_or("missing result")?;
        let output: Value = serde_json::from_str(raw)?;
        let content = output["content"].as_str().ok_or("missing content")?;
        assert!(content.len() == size && content.bytes().all(|b| b == byte));
    }
    Ok(())
}

#[tokio::test]
async fn research_pressure() -> TestResult {
    tokio::time::timeout(Duration::from_secs(60), measure_pressure()).await?
}

async fn measure_pressure() -> TestResult {
    let mut fixture = Fixture::new().await?;
    let (client, mut events) = fixture.client().await?;
    fixture.configure(&client).await?;
    let full = 65_536;
    for (label, count, width, size, byte, reply, fails, next_fails) in [
        ("serial", 12, 1, full, b'x', 2, false, false),
        ("batch", 12, 12, full, b'x', 2, false, false),
        ("serial-small", 12, 1, 1024, b'x', 2, false, false),
        ("batch-small", 12, 12, 1024, b'x', 2, false, false),
        ("fits", 15, 15, full, b'x', 2, false, false),
        ("full", 16, 16, full, b'x', 0, true, false),
        ("escape", 8, 8, full, b'\\', 0, true, false),
        ("reply16", 15, 15, full, b'x', 16_384, false, false),
        ("reply32", 15, 15, full, b'x', 32_768, false, true),
        ("reply64", 15, 15, full, b'x', full, false, true),
    ] {
        let names: Vec<_> = (0..count).map(|i| format!("p{i:02}")).collect();
        for name in &names {
            tokio::fs::write(fixture.directory.path().join(name), vec![byte; size]).await?;
        }
        if fails {
            // Check every input through the executor before forcing a frame failure.
            // HTTP embeds JSON tool output in a string. Four backslash files
            // alone fill the mock HTTP limit after both layers of escaping.
            for subset in names.chunks(3) {
                let control = client.create_session().await?;
                client.subscribe(control, 0).await?;
                let run = client.start_run(control, "go".into()).await?;
                let calls: Vec<_> = subset
                    .iter()
                    .map(|n| (n.as_str(), "read_file", json!({"path": n})))
                    .collect();
                fixture.next_request().await?.respond(tool_batch_response(&calls)).await?;
                let req = fixture.next_request().await?;
                check_reads(&req, subset.len(), size, byte)?;
                req.respond(final_response("ok")).await?;
                assert!(!overflow(&until_terminal(&mut events, run).await?)?);
            }
        }
        let session = client.create_session().await?;
        client.subscribe(session, 0).await?;
        let run = client.start_run(session, "go".into()).await?;
        let mut bytes = Vec::new();
        for chunk in names.chunks(width) {
            let req = fixture.next_request().await?;
            bytes.push(request_bytes(&req)?);
            let calls: Vec<_> = chunk
                .iter()
                .map(|n| (n.as_str(), "read_file", json!({"path": n})))
                .collect();
            req.respond(tool_batch_response(&calls)).await?;
        }
        if !fails {
            let req = fixture.next_request().await?;
            bytes.push(request_bytes(&req)?);
            check_reads(&req, count, size, byte)?;
            req.respond(final_response(&"y".repeat(reply))).await?;
        }
        let committed = until_terminal(&mut events, run).await?;
        assert_tool_leases(&committed, count);
        assert_eq!(overflow(&committed)?, fails);
        assert!(fixture.requests.is_empty());
        for _ in 0..if next_fails { 2 } else { 1 } {
            let next = client.start_run(session, "ok".into()).await?;
            if !next_fails {
                fixture
                    .next_request()
                    .await?
                    .respond(final_response("ok"))
                    .await?;
            }
            let after = until_terminal(&mut events, next).await?;
            assert_eq!(overflow(&after)?, next_fails);
            assert!(fixture.requests.is_empty());
        }
        if next_fails {
            let fresh = client.create_session().await?;
            client.subscribe(fresh, 0).await?;
            let retry = client.start_run(fresh, "ok".into()).await?;
            fixture
                .next_request()
                .await?
                .respond(final_response("ok"))
                .await?;
            assert!(!overflow(&until_terminal(&mut events, retry).await?)?);
        }
        let total = bytes.iter().sum::<usize>();
        let requests = bytes.len();
        println!(
            "{label}: requests={requests} bytes={total} overflow={fails} next_overflow={next_fails}"
        );
    }
    client.close();
    fixture.stop().await
}
```

</details>
