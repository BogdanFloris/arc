# ARC first reliability batch

## Control sheet

| Field | Value |
| --- | --- |
| Document | ARC-TR-2026-10-29-01 |
| Revision | A |
| Date | October 29, 2026 |
| Baseline | `d6954ad7`, the committed October 27 comparative reviews |
| Scope | Completion correctness, tool output budgets, observer isolation |
| Authority | `docs/DESIGN.md`; no serialized schema changes |
| Status | Integration checks passed; not deployed |
| Format | NASA-inspired technical closeout, not an official NASA assessment |

## Disposition register

| Review item | Implemented scope | Remaining scope |
| --- | --- | --- |
| CP-03 | Preserve truncated, filtered and other incomplete stops. Reject incomplete compaction and repair responses. Persist ordinary incomplete text as partial, with reported usage. Do not execute its tool calls | Checkpoint quality, archival reconstruction of old summaries, and provider recovery are separate work |
| ARC-07 | Supply the registry budget to tools. Keep read pagination and both Bash diagnostic tails inside that budget. Include registry truncation markers within the cap | No full-output artifacts. An overlong read line is explicitly cut; omitted bytes require Bash |
| ARC-01 | Close a notification connection on detected broadcast lag, forcing an observable recovery boundary | No replay cursor or snapshot/subscription watermark |
| ARC-02 | Detach saturated turn observers without parking model consumption. Bound socket frame writes | No claim that every slow-network or phone lifecycle scenario was reproduced |

### Completion acceptance

Only an explicit completed stop can install a compaction checkpoint.
Token exhaustion, filtering, unknown reasons, a missing finish reason, stream
errors and a stream cut cannot enter the size-repair path as completed drafts.
An incomplete repair also installs nothing. Failed compaction retains the
original working context and immutable archive.

OpenAI-compatible parsers cover OpenCode Go and the local sidecar too.
Codex handles incomplete terminal events and status/details on completion
aliases. Gemini reads the actual finish reason instead of its presence.
Incomplete stops take precedence over tool requests.

Nonempty ordinary text is durable with `partial = true`; reported usage
survives. Queued steering continues at the completion boundary; otherwise an
incomplete stop without visible text is a turn error. Shared
completion handling also prevents memory extraction or titling from accepting
incomplete output, even when its text is valid JSON.

There is no automatic retry, model fallback, checkpoint-prompt change or
reinterpretation of existing log records in this batch.

### Output acceptance

Tools receive their fixed registry budget at registration. Read reserves
footer space, uses UTF-8 boundaries, and reports cuts explicitly. It returns
an error if the budget cannot support pagination. Bash divides one budget
between both streams and reserves room for headers and omission markers.
Other tools retain the registry's generic capped-output behavior.

This preserves the durable-result rule: store exactly what the model saw.
It does not introduce a second full-output store or live output streaming.

### Observer acceptance

Disconnecting observation must not cancel or restart execution. A closed
or overflowing attached observer loses its stream rather than being sent a
successful end marker for missing output. Detected notification lag closes
the connection instead of leaving it silently connected and stale.

The recovery contract is reconnect plus history/status queries, not replaying
input. Browser reconnect already follows that model; the TUI exposes a
disconnect and reconnects on subsequent requests. Automatic idle TUI recovery
and cursor-based catch-up are not claimed here.

## Verification sheet

| Scenario | Evidence |
| --- | --- |
| Provider reasons with and without usage | OpenAI-compatible, Gemini and Codex parser regressions |
| Tool requests plus incomplete stops | Parser and session tests; no tool issuance or result events |
| Partial reply durability | Session test compares history before and after reopening |
| Incomplete compaction or repair | Measured/unmeasured stops, tool-call stops and cut streams; no checkpoint event; live and replayed contexts unchanged |
| Steering queued before an incomplete stop | Continues with the queued correction, with or without visible partial text |
| Valid JSON with an incomplete stop | Memory extractor rejects the batch |
| Read pagination | Registry-dispatched multibyte pages reassemble the original line sequence |
| Overlong line | Explicit UTF-8-safe cut marker survives the registry |
| Both noisy Bash streams | Exit header and both diagnostic tails survive default and 8 KiB caps |
| Tiny registry limits | Truncation marker and content stay inside the cap |
| Stalled observer | Bounded queue saturation; execution and cancellation regressions |
| Notification lag | Forced broadcast overrun; disconnect and recovery through a fresh history request |

Final integration checks:

| Command | Result |
| --- | --- |
| `nix develop --offline -c just fmt` | Passed |
| `nix develop --offline -c just lint` | Passed; no Rust warnings |
| `nix develop --offline -c just test` | Passed, 709 tests |

Test breakdown: TUI 133, core 459, protocol 21, daemon 96. Full log:
`target/test-logs/20261029T163753Z-i3cce1kn.log`.
Nix's dirty-tree notices describe the uncommitted integration workspace,
not compiler warnings.

The completion slice received an independent read-only review. Its follow-up
added explicit compatibility documentation and stop assertions, broader
empty-output coverage, and preservation of already-queued steering.

## Commit register

| Commit | Purpose |
| --- | --- |
| `d6954ad7` | Original comparative and compaction reviews |
| `6576ab82` | Completion, output-budget and observer contracts |
| `cf9324d4` | Completion integrity and its daemon error mapping |
| `5161040d` | End-to-end read/Bash result budgets |
| `ce40f348` | Notification lag and stalled-observer isolation |

**Not performed:** production deployment, daemon restart, live-provider probes, real-model quality
comparison, old-checkpoint repair, installed-phone acceptance or a measured
network-latency study. The 10 ms display-drain grace and 30-second socket-write
deadline are policy, not measured optimal values. Missing OpenAI-compatible
finish reasons now fail closed; endpoint compatibility requires a live check
before deployment.

The steering fix covers the new incomplete-stop path. It does not establish a
durable queue lifecycle or repair the older cut/error paths. Nonempty filtered
and truncated replies expose the existing partial bit to clients; their
distinct reason is in traces, not a new durable or wire field.
The returned partial bit describes the final reply. An earlier partial
message followed by a successful steered continuation remains marked in history.

## Deferred work

No second batch is started by this closeout. The recommended next step is
the explicit continuation-checkpoint contract and same-model evaluation
described in CP-01/02/10 of the
[compaction review](2026-10-27-compaction-review.md).
Durable admission, provider retries, background compaction and optional
integrations remain separate decisions.
