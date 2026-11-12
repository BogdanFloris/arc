# Antigravity ACP capability probe — 2026-11-26

**The official harness works with an honestly identified ARC client.** Personal
Google authentication, Gemini replies, system instructions, MCP, cancellation,
and session resume were exercised. Native tool execution and hidden context state
do not satisfy ARC's existing execution and replay guarantees.

This is an experiment report, not an amendment to `DESIGN.md` or approval of a
production integration.

## Setup

- Erebor, `agy 1.5.13`, launched as `agy acp --disable-telemetry --log-file …`.
- Disposable workspace and Python JSON-RPC clients under
  `/tmp/arc-antigravity-probe.kUMqiZ/`, outside ARC's checkout and runtime state.
- Honest `clientInfo`: `arc-capability-probe`, version `0.1.0`.
- Protocol version 1; newline-delimited JSON over stdin/stdout.
- Environment allowlist: home, executable paths, locale, XDG paths, certificate
  paths, timezone, and temporary-directory settings. No API-key, ADC, or daemon
  credential environment variables passed.
- Explicit `authenticate {"methodId":"oauth-personal"}` succeeded using the
  harness's cached sign-in. The probe did not read credentials or implement OAuth.
- Gemini 3.8 Flash / low was selected for most generation tests through the
  returned configuration options, not command-line flags.
- Files created or changed by model tools were disposable probe fixtures. Shell
  execution was denied. No ARC runtime configuration, provider code, schemas,
  identity, or user workspace files were changed.

The authentication response reported tier id `g1-plus-tier`, labelled
`Antigravity Starter Quota`. This establishes the personal-account path, not which
paid subscription allowance was charged. Billing and remaining allowances were
not independently verified.

## Observed capabilities

| Capability | Live result |
| --- | --- |
| Initialization | Succeeded; server identifies as `Antigravity ACP Server`, version `1.5.13`. |
| Authentication | Personal Google authentication succeeded; no interactive login was needed. |
| Model discovery | `session/new` returned account-visible models and configuration options. |
| Model / effort selection | `session/set_config_option` accepted `model=gemini-3.8-flash` and `thought_level=low`. Responses and notifications reflected the selections. |
| Conversation | Exact-answer probe succeeded; a second turn recalled a nonce from the first. |
| System instructions | Vendor append metadata changed the model's answer, including when the user requested no additional text. |
| Embedded text context | A `resource` prompt block supplied a nonce that the model returned without calling tools. |
| Native file tools | Native `read_file` read a fixture; native `write_file` created the requested file and exact content. |
| Client filesystem delegation | Despite advertising both standard filesystem capabilities, neither `fs/read_text_file` nor `fs/write_text_file` was called in the tested read/write turns. |
| Permissions | A harmless `printf` command requested permission. Selecting the offered `reject_once` option produced a failed tool update and an empty `end_turn` response. |
| MCP injection | `session/new.mcpServers` launched a local stdio MCP server; Gemini called its synthetic echo tool with the requested arguments. |
| Cancellation | After text began streaming, `session/cancel` returned `stopReason=cancelled`; a following turn succeeded. |
| Steering | A concurrent second prompt was accepted and eventually answered. It did not interrupt the current text generation: counting reached 1000 before the steering answer appeared. |
| Resume after process restart | A fresh process resumed the native session without replay notifications and recalled the original nonce. |
| History load | A separate fresh process loaded the session and replayed its user/assistant messages. |
| Close | `session/close` succeeded. |
| Usage | Prompt responses included token counters; `usage_update` supplied used context and a reported size of 1,048,576 tokens. |
| Native compaction | `/compact` returned `end_turn`, token usage, and no assistant text. No compaction events or summary were exposed despite advertising client compaction support. Actual context reduction was not established. |

Image support was advertised, not tested. Audio support was advertised as false.
Fork was not advertised and was not tested.

## Wire details verified by behavior

### System-prompt append

The agent advertises this vendor extension:

```json
{
  "agentCapabilities": {
    "_meta": {
      "antigravity": {
        "systemPrompt": { "append": true }
      }
    }
  }
}
```

The working `session/new` request used:

```json
{
  "cwd": "/absolute/probe/workspace",
  "mcpServers": [],
  "_meta": {
    "antigravity": {
      "systemPrompt": {
        "append": "Append the probe marker to every final reply."
      }
    }
  }
}
```

The model appended a marker supplied only through this field. It also retained
that instruction for the next turn containing an embedded text resource.

This is a vendor extension, not the standard top-level `systemPrompt` field.
The exact shape was found in T3 Code's ACP client and then tested against the real
binary. Google’s public ACP guide does not describe the metadata shape.

### MCP

The working server entry contained `name`, an absolute `command`, `args`, and an
empty `env` array. No proxy Google endpoint or replacement agent was involved.

The server implemented MCP initialization, tool listing, and a read-only echo
tool. It fsynced the received call before returning a nonce. Antigravity asked ACP
permission for the MCP call; the probe selected the offered `allow_once` option.
The model then returned the nonce, with harness-supplied timestamps.

This proves a possible transport for ARC memory/archive tools. It does not prove
that an ARC tool result would reach the model byte-for-byte: the harness added
timestamps, and its ACP completion update did not include the MCP result.

## Integration consequences

### Native tools are not ARC-executed calls

Under the installed permission settings and returned `default` mode, the native
file read and write required no permission callback. Advertising filesystem
handlers did not force delegation in this run.

Their ACP lifecycle was `tool_call` / `tool_call_update`. Those notifications do
not provide an execution barrier at which ARC can fsync before the operation.
The read completion did not include the file contents; the write completion did
include a diff. The MCP completion likewise omitted its returned contents.

Do not translate these observations into ordinary `ToolCallIssued` /
`ToolResultRecorded` pairs that imply ARC controlled execution or captured every
result. No general native-tool disabling or mandatory delegation mechanism was
established.

### Resume resets configuration

The original session was explicitly changed to Flash / low. A fresh process's
`session/resume` response returned Neon / high, the original defaults. Conversation
memory survived, but the in-memory model/effort selection did not.

ARC must reapply and verify its model and effort pin after native session setup
and before generation. Never assume native resume preserves those settings.
Whether mode selections also reset was not tested.

### Usage and context are different readings

The second chat turn reported `inputTokens=2134`, `cachedReadTokens=7051`,
`outputTokens=7`, and `totalTokens=9192`. Cached reads are separate from the
reported input counter in that sample.

Multi-step tool turns returned aggregate usage larger than the final
`usage_update.used`. Use the latter as the agent's reported current context
reading, not aggregate turn usage. These are measured examples, not a guarantee
of every model's accounting semantics. No monetary cost was reported.

The first prompt response in the steering test had no usage; the second had
usage for the combined activity. An adapter must not require counters on every
successful prompt response.

### Compaction is not ARC compaction

Reloading after `/compact` replayed the original three user/assistant exchanges
plus the literal `/compact` user message. It exposed no summary.

Do not claim that a native compaction response is equivalent to
`SessionCompacted`, that the context shrank, or that ARC can reconstruct the
agent's active context from those replay messages.

### Session ownership needs a separate backend

The results support an Antigravity session adapter above ARC's per-model-step
`Provider` interface. They do not support pretending Antigravity is a stateless
completion endpoint.

Before production code, explicitly resolve:

1. Native execution observability versus ARC's fsync-before-execution guarantee.
2. Native conversation state versus log-only replay, forks, rewind, and backup.
3. Native context management versus ARC-owned compaction.

MCP can retain ARC's durable execution path for ARC-owned tools. It does not
resolve those guarantees for Antigravity's own tools or internal context.

## Not established

- Paid allowance consumption, remaining quota, or reset times.
- Authentication expiry, account switching, and rate-limit behavior.
- Image delivery, HTTP MCP, and terminal-client delegation.
- Cancellation during a running native command or pending permission request.
- Hard-crash recovery around native side effects or lost prompt responses.
- Fork, rewind, backup/restore, and importing an arbitrary ARC transcript.
- System-append persistence or replacement on fresh-process resume.
- A complete record of what the model saw, including native tool results.

## Sources

The results above are local observations. Sources used to construct requests:

- [Google: CLI ACP](https://antigravity.google/docs/cli/acp/).
- [Google: other editors / ACP](https://antigravity.google/docs/ide/extensions/acp/).
- [ACP v1 schema](https://github.com/agentclientprotocol/agent-client-protocol/blob/main/schema/v1/schema.json).
- [T3 Code: Antigravity ACP support](https://github.com/pingdotgg/t3code/blob/main/apps/server/src/provider/acp/AntigravityAcpSupport.ts).

External sources were read on 2026-11-26. T3 Code supplied an extension example,
not authority for Google subscription terms. No client-name impersonation,
credential extraction, unofficial Google API requests, vendor SDK, or fake
Antigravity application was used.
