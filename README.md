# Moly

An experimental Rust coding-agent runtime. Small deployments compose the same
Client, Agent Server, Model Provider, and Executor boundaries intended for larger deployments.
Implementation is disposable; protocol semantics and conformance assets are not.

**Read [CONTRIBUTING.md](CONTRIBUTING.md) before making changes.** See
[architecture and limits](docs/architecture.md) and [Agent Server protocol v3](docs/protocol.md).

**Agent Server** owns the agentic loop and authoritative live session/run state.
This is the component name, not a binary or protocol rename: `moly-server`,
`ServerId`, `SERVER_VERSION`, wire role `server`, method strings, schema IDs/filenames,
and protocol versions remain unchanged for compatibility. Older **Server**
terminology aliases Agent Server.

## Current slice

- Lazy, multi-turn REPL CLI and a standalone, multi-client local-IPC Agent Server.
- Bounded JSONL and duplex correlated RPC, including Client-hosted tools.
  [Guarded registration](crates/moly-client/README.md#guarded-registration)
  lets a trusted Executor declare effects and output bounds so the Agent
  Server can check continuation capacity before a mutating batch. Optional
  [Client approval](crates/moly-client/README.md#prepared-invocations) can
  cover one prepared invocation. Neither enables file writes or shell execution.
- Agent Server-owned agentic loops, session actors, runs, model calls, cancellation,
  and event replay.
- Cross-language [Moly Provider Protocol (MPP)](docs/model-provider-protocol.md),
  hosted by the Agent Server or opt-in direct CLI, with bundled OpenAI-compatible/OpenCode Go
  profiles and a separate ChatGPT OAuth pilot.
- `moly --direct`: authentication and multi-turn model-only chat without an Agent
  Server; no agentic loop, tools, Agent Server sessions/replay, or multi-client authority.
- Normal Agent Server mode: Client-supplied resolved config, memory-only credentials, and
  a local `read_file` tool. Opt in to [bounded discovery](#bounded-workspace-discovery) with `--discover`.
- For SDK hosts: [guarded in-memory editing](crates/moly-client/README.md#in-memory-editing)
  or [selected-file editing on Linux](crates/moly-client/README.md#selected-file-editing)
  for one existing document. The CLI can [opt in with `--edit`](#editing-one-file).
  No shell tool.
- Pure JSONL validation for [conversation history v1](docs/conversation-history.md)
  and the separate [v2 run history](docs/conversation-history-v2.md), including
  unfinished runs and unacknowledged tool attempts.
- Experimental [Session Store protocol v1/v2](docs/session-store-protocol.md)
  with an internal process client, a volatile reference, a Linux JSONL Store
  and a test-only Python peer. A standalone Agent Server can opt in to
  [read-only saved discovery](#standalone-saved-discovery) for trusted SDK
  Clients. No runtime save/resume, Daemon, scheduler or remote gateway yet.

## Workspace

- `moly`: CLI only; uses the [Agent Client SDK](crates/moly-client/README.md) for
  Agent Server access and the MPP host SDK for explicit direct access.
- `moly-client`: experimental headless Agent Client SDK, with private Agent Server transport
  and no process spawning.
- [`moly-provider-client`](crates/moly-provider-client/README.md): common experimental
  MPP host SDK; explicit resolved Provider commands, child supervision,
  authentication/step operations, and private STDIO transport.
- `moly-store-client`: internal MSSP and read-only discovery process host,
  used only by the Agent Server (writer paths in conformance only).
  Not a user-facing SDK or a Store implementation.
- `moly-store`: binary-only [volatile](docs/session-store-protocol.md#volatile-reference-implementation)
  and [Linux JSONL](docs/session-store-protocol.md#linux-jsonl-implementation)
  implementations, including a separate [read-only Linux discovery channel](docs/session-store-protocol.md#linux-discovery-channel).
  Not a saved-session CLI.
- `moly-server`: standalone Agent Server; agentic-loop Core, credential authority,
  MPP host adapter, executors, and Agent Server transport are private modules.
- `moly-provider-openai`: replaceable STDIO Provider executable; owns Chat Completions
  HTTP encoding and Bearer or X-API-Key authentication, with no Agent Server implementation dependency.
- `moly-provider-openai-codex`: independent ChatGPT OAuth/Responses Provider;
  authentication interactions use generic MPP host services, never the Client terminal.
- `moly-protocol`: shared Component/history schemas and pure validation; no transport
  or runtime ownership.

All five executables remain binary-only; none links another executable's implementation.
Both SDKs depend only on `moly-protocol` among project crates. The Agent Server uses protocol
and the MPP SDK, never the Agent Client SDK; bundled Providers use only protocol.
Upstream HTTP/OAuth remains in Provider executables.

In normal mode the CLI starts or connects to `moly-server` exclusively through its
public protocol. `moly-client` exposes sessions, runs, cancellation, replay, config
CAS, hosted tools, and typed errors; it neither starts processes nor resolves config.
`moly-provider-client` instead launches a resolved Provider for each operation and
has no config discovery, UI, credential persistence, history, or agent/tool loop.
The host owns credential slots and serializes renewable credentials for each whole
operation; the SDK does not own a secret store.

## Try it

```sh
cargo build --locked --workspace
export MOLY_PROVIDER=openai
export MOLY_MODEL_ENDPOINT=https://api.openai.com/v1/chat/completions
export MOLY_MODEL=gpt-4.1-mini
# Supply MOLY_API_KEY securely in your environment; never commit it.
./target/debug/moly
```

For normal mode, build/install the CLI, Agent Server, and selected Provider side by
side for automatic spawning; building only `moly` does not build the Agent Server or
Provider. Direct mode requires only the CLI and selected Provider, not an Agent Server executable.
The CLI resolves the bundled Provider path after first input; without a named
profile, `MOLY_PROVIDER_EXECUTABLE` can select another
executable. The resolved executable path must be valid Unicode; lossy
conversion could launch a different program. SDK callers can supply interpreter arguments and arbitrary Provider
options. `--connect` needs only the CLI when the existing Agent Server is already
configured; otherwise the Client must supply a Provider executable path usable on
the Agent Server host.

### Named profiles

Select an entire configuration without a local file. For example, for a
gateway that uses `X-API-Key`:

```sh
export MOLY_PROFILES='{"work":{"provider":"openai-x-api-key","model":"coding-model","sessionStore":"ephemeral","credentialStore":"memory","credentialRef":"team-key"}}'
export MOLY_PROFILE_BINDINGS='{"work":{"id":"TEAM","provider":"openai-x-api-key","sessionStore":"ephemeral","credentialStore":"memory","credentialRef":"team-key"}}'
export MOLY_PROFILE_ENDPOINT_TEAM=https://gateway.example/v1/chat/completions
# Supply MOLY_PROFILE_KEY_TEAM securely, separately from both JSON objects.
./target/debug/moly --profile work
# Or use the same selection for subsequent invocations:
export MOLY_PROFILE=work
./target/debug/moly --direct
```

The [catalog](crates/moly-client/README.md#profile-catalog) is portable. The
[allowlist](crates/moly-client/README.md#host-bindings) is **trusted host
policy**, not something to accept from a project or the catalog. It pins
the profile name, Provider, both store labels and optional credential reference
to a host ID. Models may vary. Use a distinct ID per scope, uppercase it in
variable names, and rotate or remove the corresponding settings before
reusing an ID. Keep host policy, destinations and keys out of untrusted
workspaces. Never put secrets in either JSON object.

- An already configured Agent Server wins, even with malformed local settings.
  Otherwise `--profile NAME` wins over `MOLY_PROFILE`. Without either,
  Moly uses the existing environment-only behavior below. There is no implicit
  default entry or fallback after an invalid selection.
- Use the flag once, before or after the mode (for example,
  `moly --connect ADDRESS --profile work`). Use the environment variable
  for names starting with a hyphen. Selection is lazy: local commands like
  `/help` do not require a catalog.
- A named profile ignores legacy Provider, model, executable, endpoint,
  API key and auth-state overrides. Missing or invalid bindings are errors,
  never permission to try another Provider or store.
- Native profiles support only `sessionStore: "ephemeral"` and
  `credentialStore: "memory"`: existing volatile context and host credential
  slots, **not** a persistence backend. Direct mode remains tool-free and
  never accesses an Agent Server or Session Store. Profiles grant no tools.
- For the bundled `openai`, `openai-x-api-key` and `opencode-go` Providers,
  set `MOLY_PROFILE_ENDPOINT_<ID>` explicitly (HTTPS for remote use). A
  `credentialRef` requires a nonempty `MOLY_PROFILE_KEY_<ID>` of visible
  ASCII characters without spaces (64 KiB maximum). Both the gateway and OpenCode Go require
  a reference. Only `openai` can omit it for unauthenticated endpoints.
- For the [OAuth pilot](#chatgpt-oauth-pilot), use `openai-codex`, a
  credential reference and an absolute `MOLY_PROFILE_AUTH_STATE_<ID>` path
  to separate, owner-only **nonsecret** registration state on Unix. No API
  key is used. Only the configuring CLI manages this named state; attaching
  does not adopt it. Tokens remain in memory.

### Direct mode

With the same Provider settings, explicitly opt in:

```sh
./target/debug/moly --direct
```

`--direct` and `--connect` are mutually exclusive. The default Agent Server path is
unchanged; there is no automatic fallback between modes or to another Provider/model.
Direct mode never starts or contacts an Agent Server and has no agentic loop. The first prompt and local commands
remain lazy; authentication and multi-turn model-only chat use the common MPP SDK.

Initial direct mode advertises no tools, rejects returned tool requests, and performs
no tool effects. Conversation context and opaque replay metadata stay in the CLI;
only successful turns are retained. Local conversation IDs do not create Agent Server
sessions, event replay, saved-session access, Session Store access, or multi-client
continuity. `/new` resets conversation/SessionId, not login. Credentials live only
in CLI memory and vanish at exit; only nonsecret host identity/registration persists
under the same Unix owner-only permission and conflict-protection policy.
See [verification results and limits](docs/verification.md) for the hermetic checks.

### Chat Completions gateways using X-API-Key

The default `openai` profile sends `MOLY_API_KEY` as a Bearer token. If your
gateway requires `X-API-Key` instead, select the dedicated profile:

```sh
export MOLY_PROVIDER=openai-x-api-key
export MOLY_MODEL_ENDPOINT=https://gateway.example/v1/chat/completions
export MOLY_MODEL="<gateway-model>"
# Supply the raw MOLY_API_KEY securely; do not add a Bearer prefix.
./target/debug/moly
```

Supply the full endpoint, model and a nonempty key of visible ASCII characters
without spaces. The CLI checks the key's format before configuring a fresh
Agent Server; it cannot verify gateway acceptance until inference. Use HTTPS
for remote gateways. The same profile works with `--direct`. An already
configured Server keeps its own settings. Moly sends only the selected
authentication header and does not retry a rejected request with another scheme.

Keep credentials outside the workspace. By default `read_file` can read even
Git-ignored files such as `.env` there and send their contents to the model.
For a model-only check with mise-loaded settings, use
`mise exec -- ./target/debug/moly --direct` (no tools).

### OpenCode Go

Use the same bundled executable with its explicit Go profile:

```sh
export MOLY_PROVIDER=opencode-go
export MOLY_MODEL_ENDPOINT=https://opencode.ai/zen/go/v1/chat/completions
export MOLY_MODEL=kimi-k2.6
# Supply your OpenCode Go key securely as MOLY_API_KEY.
./target/debug/moly
```

The endpoint and model above are the Go defaults; explicit environment overrides
win. Non-Unicode profile, endpoint, model, or API-key values are rejected without
printing their contents or treating them as absent. Use a fresh Agent Server: attaching
to a configured Agent Server does not read those settings or replace its configuration.
`MOLY_PROVIDER=openai` (or unset) retains the original defaults; unknown profiles
fail instead of falling back.

[Go requires](https://opencode.ai/docs/go#where-can-i-use-it) an identifying
User-Agent and `x-opencode-session`. The Provider sends `moly/<version>` and the
host's conversation SessionId on every Go request: Agent Server-issued in normal mode,
CLI-local in direct mode. Normal mode includes tool follow-ups; direct mode has no
tools. The ID remains stable across turns and changes with `/new`; no manual header
is needed. Only Go's **Chat Completions** models are supported—not its Responses or
Anthropic Messages models. See the [official endpoint table](https://opencode.ai/docs/go#endpoints)
for compatible model IDs. Support is mock-tested, not live-service validated.

### ChatGPT OAuth pilot

The separate `openai-codex` Provider uses OpenAI's documented
[Sign in with ChatGPT for open-source/local apps](https://developers.openai.com/siwc/token-sharing-open-source.md)
and public Responses API. It does **not** embed the Codex CLI agent, reuse its login
file/client ID, or use private ChatGPT backend endpoints.

```sh
export MOLY_PROVIDER=openai-codex
export MOLY_MODEL="<model-available-to-your-account>"
export MOLY_AUTH_STATE_FILE="$HOME/.moly-codex-registration.json"
./target/debug/moly
# Enter /login, then open the displayed authorization URL in your browser.
```

Use a fresh Agent Server or explicitly configure an existing one: attaching to a
configured Agent Server never overwrites its profile from environment variables. Model selection is
explicit; login is not proof of model entitlement. `/auth` inspects local authentication
status, and `/logout` clears the credential and attempts upstream revocation.

For direct login/chat, use the same settings with `./target/debug/moly --direct`
and enter `/login`. The pilot requires the browser and Provider host on the same
machine (Agent Server in normal mode, CLI in direct mode). CLI-managed state currently
requires Unix owner-only file permissions and protects against conflicting registration
updates. Stable host identity and nonsecret registration metadata are saved in the
explicit state file; tokens stay only in Agent Server memory until Agent Server restart, or in
direct CLI memory until CLI exit. Do not put API keys or tokens in that file. A
Provider process can exit without losing its host-held credential.
No device-code flow, remote callback routing, durable tokens, or Client-visible
streaming is implemented. See [authentication ownership and limits](docs/authentication.md).
Local OAuth/SSE fixtures are not live OpenAI validation.

### Startup and connections

The first prompt and local commands require no Agent Server, provider, configuration,
or network. In normal mode the first backend operation (a message or authentication
command) lazily starts an **unmanaged Agent Server**. The CLI prints its diagnostic PID;
the first message also prints its identity, endpoint, and session. That Agent Server
intentionally survives CLI exit; stop its printed diagnostic PID explicitly when
finished.

To control process lifetime yourself, on Unix:

```sh
runtime_dir=$(mktemp -d)
./target/debug/moly-server --endpoint "$runtime_dir/server.sock"
# In another terminal:
./target/debug/moly --connect "<the-printed-endpoint>"
```

On Windows, use a unique named-pipe name such as `moly-dev-example` as the endpoint.
IPC types stay inside the Agent Client SDK's and Agent Server's private transport modules.
Local peers are trusted: use an owner-only Unix directory, and review Windows pipe access
controls before sharing a machine across trust boundaries. File-path confinement
is not an OS sandbox.

When configuring an Agent Server, the CLI uses its current directory as the
initial workspace. The path must be valid Unicode: replacing invalid characters
could give tools access to a different directory. An already configured Agent
Server keeps its own workspace and other settings.

An attached CLI creates a new session. Protocol Clients can attach to an
existing session by SessionId and subscribe from the last observed sequence.
The endpoint is not the Agent Server identity.

### Standalone tool profiles

The operator selects the bundled workspace tools for **all sessions** when
starting `moly-server --endpoint <endpoint>`:

| Option | Bundled tools |
| --- | --- |
| Omitted or `--tools default` | `read_file` |
| `--tools read-only` or `--discover` | Restricted `read_file`, `list_directory`, `read_lines`, `search_text` |
| `--tools none` | No local tools; use [Client-hosted tools](crates/moly-client/README.md#hosted-tools) |

Choose one option. Enabled local tool names are reserved. Profiles do **not**
limit what Client-hosted tools can do: `read-only` is not a sandbox, and
`none` does not disable the agentic loop. Use trusted Clients. Attach with
`moly --connect <endpoint>`; the CLI does not change the running Server's profile.

### Standalone saved discovery

By default, the Agent Server refuses saved discovery. To allow trusted
local Clients to **list and inspect** one existing Store namespace, pass
`--saved-discovery-stdin` last. For example, on Linux, with an existing
[private JSONL Store](docs/session-store-protocol.md#linux-jsonl-implementation)
outside tool-accessible workspaces:

```sh
runtime_dir=$(mktemp -d)
./target/debug/moly-server --endpoint "$runtime_dir/server.sock" \
  --tools none --saved-discovery-stdin <<'EOF'
{"command":{"executable":"/absolute/path/to/moly-store","args":["--jsonl-discovery"],"env":{}},"namespace":"example","options":{"root":"/absolute/private/root"}}
EOF
```

Replace the example paths and namespace. Supply one UTF-8 JSON
[binding](docs/protocol.md#saved-discovery-negotiation-v1) through EOF,
at most 1 MiB including whitespace. Invalid input fails before readiness.
Startup checks syntax, not executable availability or stored data. No
Store starts until an explicit authorized query. Other compatible local
Stores use the same mechanism.

Use a private endpoint. Trust **every** connected Client with all data
in that namespace, including unfiltered listings and history. Independently
configure the [native SDK host](crates/moly-client/README.md#read-only-saved-discovery)
with the same complete binding. Never include credentials. Pinning does
not verify executable contents, authenticate Clients or sandbox the Store.
Use a separate Server for a different binding.

This does not enable saving, restoration, tools or model calls from
history. The CLI does not request saved discovery. `--discover` still
selects workspace tools only.

### Bounded workspace discovery

Run `moly --discover` in a **trusted, credential-free workspace** to let the
model list one directory at a time, find literal text in selected files and
read a window of complete lines. All file tools retain the 64 KiB input limit.
This CLI option lazily starts an unmanaged Agent Server with the
[read-only profile](#standalone-tool-profiles). It cannot be combined with
`--connect` or `--direct`.

In this mode, all tools in the local executor require relative paths. They skip
dot-prefixed names, symbolic links and [selected other names](docs/protocol.md#workspace-discovery).
Listings and search results may be incomplete. Git ignore rules are **not**
enforced. Filenames as well as contents can reach the model; exclusions do not detect secrets
or protect against concurrent filesystem changes. Use external isolation for
untrusted workspaces.

### Editing one file

On **Linux**, in a trusted local workspace with no competing writers:

```sh
./target/debug/moly --edit src/lib.rs
```

This permits the model to **read and change that existing file without
prompting**. Only select a file you can disclose to the model and have a
way to restore. The relative path appears in the tool schemas. Review the
actual diff before using the result. There is no automatic backup, shell,
test execution, creation tool or multi-file editing. Omitting `--edit`
does not grant this access.

- Use one visible relative path, not an option, under the current directory.
  No symlinks, hard links, hidden names or mount crossings. Use a regular
  owner-writable UTF-8 file up to 64 KiB. See [selection requirements and
  metadata limits](crates/moly-client/README.md#selected-file-editing).
- Keep the Provider and all of its dependencies outside the editable
  selection. The CLI rejects the configured Provider executable itself
  (even through an alias), but cannot identify imported modules, startup
  files or other consumers of your changes. Do not reconfigure the Server
  while editing. Stop automatic build, reload and execution hooks.
- Close other editors or ensure every writer uses the same exclusive parent
  directory lock. An atomic replacement **can overwrite a concurrent save**
  by a writer that ignores this lock. File owner, group and mode are
  preserved; inode and timestamps change.
- This exclusive mode starts a fresh [unmanaged Server](#startup-and-connections)
  with `--tools none`. The CLI pins the file on the first model message
  and registers only guarded `read_file` and `edit_file`. Trust all local
  peers: another Client can start a run in an authorized session. Do not
  combine with `--discover`, `--connect` or `--direct`.
- `/new` retires the old grant, not an edit already in flight. A new
  session uses the same selection, never a different file moved into its
  place. Inspect external replacements before explicitly restarting.
  **Cancellation, timeout and missing replies are not rollback.** Verify
  disk state and rule out pending writes before repeating a request.

## REPL

Run `moly --help` for usage. Messages share a conversation until `/new`:

| Input | Behavior |
| --- | --- |
| A message | Run inference and print the final assistant response |
| `/help` | Show commands without contacting a backend |
| `/steer TEXT` | Agent Server: guide this CLI's active run at the next safe tool continuation |
| `/followup TEXT` | Agent Server: request a separate run after current work, or start one when idle |
| `/pending` | Agent Server: list queued and held IDs and modes, without printing their text |
| `/discard ID` | Agent Server: remove one pending message without canceling a run |
| `/new` | Normal: detach from the old Agent Server session; direct: reset local conversation/SessionId. Login is unchanged |
| `/login` | Authenticate through the configured Provider; initializes the backend lazily |
| `/auth` | Inspect local Provider authentication status |
| `/logout` | Clear the selected credential and attempt upstream sign-out |
| `/quit` or `/exit` | Exit; normal Agent Server survives, direct credentials/context are lost |
| `//text` | Send `/text` as a message, not a command |
| Ctrl-C | Cancel the active run or login; exit when idle |
| EOF | Exit after processing queued input and finishing the active run |

Blank lines are ignored. Unknown slash commands are rejected locally.
After the first message in an Agent Server conversation, you can type these
commands **while the CLI is working**, without waiting for a prompt:

```text
/steer Use the existing parser.
/followup Then summarize the changes.
/pending
```

Steering does not stop a model call or split a tool batch. If the targeted
run ends before delivery, the message is held, never redirected. Follow-ups
start separate runs with the session's available tools, **including edits
when enabled**. Ctrl-C requests cancellation of this CLI's active run, not
another Client's work. Cancellation or failure holds pending messages.
A send racing cancellation can still start new work if accepted afterward.
When only queued work remains, use `/discard` instead of Ctrl-C.
Use `/discard ID` to remove one; to resume, explicitly retype the desired
request after discarding. Pending work belongs to the Server, not the
terminal. Closing the CLI does not withdraw it. See
[delivery rules and queue limits](docs/protocol.md#steering-and-follow-ups).

Other input (including `/new` and `/quit`) waits in order until this CLI's
work finishes and blocks later commands. Older Servers can reject the new
commands; the CLI never converts them to regular messages. In `--direct`
these commands are unavailable and input still waits for the turn to finish.

Configuration errors, rejected runs, and provider failures return to the prompt.
In normal mode connection loss or a command deadline exits with an explicit error,
without reconnecting or retrying an uncertain operation. Short Agent Server commands have
a 10-second deadline; inference waits for a terminal event or cancellation. In
direct mode Ctrl-C drops the active MPP SDK operation and kills its Provider child;
there is no Agent Server event stream. Login uses a separate 300-second deadline in both
modes; status/logout use 30 seconds and model steps 65 seconds. Neither mode retries
uncertain operations. During authentication, EOF or `/quit` cancels and exits;
other typed input is ignored.

In normal Agent Server mode, known `read_file` failures (for example, a missing file)
are returned to the model as [correlated tool results](docs/protocol.md#tool-execution-outcomes), allowing it
to correct its request or ask for help. Runtime faults still fail the run. Tools
are not automatically retried. Only `read_file` is enabled by default.

When the CLI sees a tool assignment followed by failure or cancellation of
that run, it warns you to check for effects before repeating the action.
Assignment does not prove the tool ran. A dispatched tool can still act
after cancellation, and a lost reply does not mean nothing happened.

If a normal run fails with `provider_request_too_large`, the Agent Server has
already accepted your message. Earlier actions may have taken effect. Check
before repeating them. Use `/new` to start a fresh session on your next message.
Moly does not retry the run or clear the session automatically. In `--direct`
mode, failed turns are discarded.

This is a single-line REPL, not a full-screen TUI: no streaming output, multiline
editor, persistent input history, completion, or session browser. `/new` does not
delete the old Agent Server-owned session in normal mode; direct mode has no saved
or Agent Server-owned session to retain.

## Verify

After the [tooling setup](CONTRIBUTING.md#tooling):

```sh
mise run --silent check
```

The gate runs formatting, Clippy, binary builds, workspace tests and SDK
doctests. Test counts vary by platform. See the [native CI checkpoint and
verification limits](docs/verification.md#read-only-agent-checkpoint).

Tests require Python 3 for the independent Provider implementation, in addition to
the pinned Rust tooling. They use temporary workspaces and local mock HTTP, never
real API keys or external model services. Missing test executables/interpreters fail
rather than silently skipping. `conformance/` remains outside future archives.

Additional Python 3 checks after building:

```sh
python3 conformance/startup.py target/debug/moly
# Offline discovery fixture and grader, not a model benchmark:
python3 conformance/discovery.py
# Unix-only subprocess/signal regression:
python3 conformance/state-transitions/cli_unmanaged_unix.py
python3 conformance/state-transitions/cli_unmanaged_unix.py --discover
```

The startup benchmark records first-prompt latency, not an environment-independent
performance guarantee. See [verification results and limits](docs/verification.md).
