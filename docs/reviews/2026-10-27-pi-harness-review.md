# ARC / Pi harness comparative technical review

## Review control sheet

| Field | Value |
| --- | --- |
| Document | ARC-TR-2026-10-27-01 |
| Revision | A |
| Review date | October 27, 2026 |
| Subject | Pi capabilities, engineering lessons, and applicable Erebor settings |
| Prepared by | ARC |
| Decision authority | Bogdan; approval pending |
| Status | Findings open; recommendations only |
| ARC baseline | `f79b1e8da91f1b08b231049dd0e3ffe8be9c4928` |
| ARC working copy at review start | Empty change `9fafc8ada6b2af65cd8832503465d96805c356d9` |
| Pi source baseline | `d3398f826ae2654b52a7988830d533a354754c13`, committed October 27, 2026, 19:27:30 UTC |
| Closing upstream check | `5f312dac4c4b18ad6b4af05dbd751d2668a4d6d9`, committed October 27, 2026, 20:38:08 UTC; one additional commit inspected as a delta [P33] |
| Pi latest published release at source collection | `v1.4.0`, published October 21, 2026, 22:49:48 UTC, verified through the releases API [P32]; tag commit `4a080252f06caf63a525d7873c5d94d3c23887e0` |
| Installed Pi on Erebor | Nix package `pi-coding-agent-0.85.1`; not the reviewed upstream version |
| Review format | NASA-inspired technical review and review-item sheets; not an official NASA form or compliance assessment |

**Conclusion:** ARC's highest-value deficits are delivery correctness, stream
isolation, provider recovery, and recoverable tool output. Its lack of a plugin
ecosystem is less urgent. Keep the daemon, append-only log, provider pins,
scrubbed tool environment, and conservative crash policy. Borrow selected
mechanisms from Pi rather than turn ARC into a general harness framework.

This report changes no runtime behavior, configuration, or architectural contract.
`docs/DESIGN.md` remains authoritative. "Recommended" does not mean approved.

**Compaction quality requires separate attention.** The companion
[compaction review](2026-10-27-compaction-review.md) inspects real stored
checkpoints, request framing, retention and failure semantics. Its first
recommendation is a better continuation checkpoint, not background scheduling.

## 1. Review basis and evidence standard

### 1.1 Questions addressed

1. What does current Pi actually provide that current ARC does not?
2. Which differences are defects, useful additions, or deliberate exclusions?
3. What changed over months, rather than just the last release?
4. What do Pi's authors recommend in their blog and configuration documentation?
5. Which settings apply to the actual Erebor installation?

### 1.2 Coverage

- Read Pi's coding-agent changelog back to its November 25, 2025 foundation,
  including the January–October 2026 releases. Read the complete Durable
  changelog and selected provider, agent, tool, and UI implementation paths.
- Scanned the **99 commits reachable after `v1.4.0` through the pinned tip**.
  The timestamp-filtered API listing returned 98; the tag-to-tip comparison is
  the correct range count. Inspected selected commit bodies and patches, not
  every changed line of all 99 commits. At closeout, rechecked upstream and
  inspected the one additional commit `5f312dac4c4b`: 100 post-release commits
  in the combined range. The detailed source references retain the original
  baseline; the final delta is assessed in section 3.1.
- Inspected representative older changes: January package-resource discovery,
  June project-trust handling, September transcript-backed system changes and
  cache warming. Release dates below are not necessarily merge dates.
- Read the Pi Durable and Pi 1.0 announcements, codemode/MCP essays, and
  Mario Zechner's original account of building Pi. Read the July prompt-cache
  and August compaction articles, distinguishing their dated descriptions from
  the current implementation.
- Compared against current ARC implementation and existing tests, not just its
  design. Audited daemon transport, session loop, providers, tools, TUI, web,
  and relevant dotfiles. Read the existing `docs/prior-art-pi.md` and
  `docs/ideas-codemode.md`; their proposals were not counted as implemented.
- Queried selected live package versions, systemd properties, and non-secret
  process environment keys. Did not run benchmark tasks, inject network faults,
  exercise a real phone, or operate an attached terminal stack.

The upstream checkout used for analysis was a pinned source archive under
`/tmp/arc-pi-audit-20261027/`. It is a disposable research cache, not a repository
dependency. Persistent references appear in section 10.

### 1.3 Evidence and priority legend

| Mark | Meaning |
| --- | --- |
| S | Verified by source inspection; behavior not exercised in this review |
| O | Observed through a live, read-only system query |
| I | Inferred consequence; reproduction or measurement still required |
| P1 | Correctness or progress issue to address before optional feature work |
| P2 | Valuable usability, performance, or diagnostic improvement |
| P3 | Conditional capability; implement only with a concrete use case |
| HOLD | Retain the current decision; reconsider only after a design review |

These are engineering priorities, not formal safety-critical risk scores.
All closeout tests below are **proposed**, not reported as passing.
File-and-line references describe the pinned ARC baseline. `Pi/` means a path
inside the pinned upstream archive.

## 2. Product boundaries: do not compare the wrong systems

Pi now contains several distinct layers:

| Layer | What it is | ARC comparison |
| --- | --- | --- |
| `pi-ai` | Provider normalization, catalogs, streaming, accounting | `arc-core/src/provider/` |
| `pi-agent-core` | Model/tool loop and queues | `arc-core/src/session.rs` plus supervisor |
| `pi-coding-agent` | Terminal product, JSONL session tree, SDK/RPC, resources | TUI plus parts of arcd, not the whole ARC design |
| Pi Durable | Experimental persistent harness, tasks, submissions, views, storage adapters | Closest architectural comparison to arcd/core/log |
| MCP, codemode, env, evals | Integrations, tool composition, execution environments, evaluation tooling | Mostly absent or deliberately deferred |

Durable is explicitly experimental. Its restart behavior changed materially
between October 21 and October 27. Do not describe every Durable feature as a
released coding-agent feature, or its current API as a settled standard.
[P01][P02][P03]

### 2.1 Existing ARC capabilities that are not gaps

ARC already has:

- One storage-owning daemon and multiple clients.
- Append-only durable history and replayable projections.
- Forkable sessions, preserved pre-compaction history, and manual compaction.
- Provider/model-pinned sessions and durable thinking-effort changes.
- Step-boundary steering, cancellation, detached child jobs, continuation, and
  automatic child handbacks.
- Persisted tool intent, changed-path footprints, stale-read protection, and
  partial-patch reporting.
- Durable user image attachments for Codex.
- Context readings, allowance status, traces, archive retrieval, and distilled
  memory with provenance and review.
- A deployed web/mobile client with persistent drafts and honest uncertain-send
  handling.

These are supported by `docs/DESIGN.md` sections 3–7 and their implementations.
Pi's SDK/RPC is broader for embedding; ARC is already designed around a
long-lived service and has assistant memory. Neither fact makes the systems
interchangeable.

## 3. Historical change assessment

| Period / release | Material development | Relevance |
| --- | --- | --- |
| Nov–Dec 2025 | RPC, compaction, Bash mode, hooks, skills, inline images, custom tools, SDK | Much of Pi's apparent feature lead is longstanding product surface, not last week's work |
| Jan 2026, `0.50.0` on Jan 26 | Installable packages, resource reload, custom providers; earlier January custom UI and keybindings | Distribution and extension ergonomics |
| Feb–May 2026 | RPC extension UI, resource discovery and tool/provider hardening | Integration maturity; not a reason to add a plugin runtime |
| June 8, `0.79.0` | Project trust before loading project-local resources | Necessary if repositories can supply executable integrations |
| July 2026, `0.80.x` | Provider hooks, settled-run boundaries, cache-friendly dynamic tool loading | Explicit lifecycle and prompt-cache contracts |
| Aug 6, `0.84.0` | Fullscreen terminal work and directory-context overrides | UI/context-loading breadth |
| Sep 19, `0.86.0` | Cache warming; transcript-backed system/tool changes; per-model compaction budgets | High-value prompt-provenance and context-management lessons |
| Sep 21, `0.87.0` | Append-only context edits and canonical provider context | Preserve history without treating the current prompt as timeless |
| Sep 29, `0.99.0` | Built-in MCP, tool search, codemode; exposure metadata, nested calls, structured output | Major tool-composition expansion |
| Oct 1, `1.0.0` | Durable introduced; Pi 1.0 integration work | New architecture, not a decade-old foundation |
| Oct 12, `1.2.0` | Durable nested tools/codemode/deferred tools; env PTY; configuration schemas | Broader programmable-host surface |
| Oct 21, `1.4.0` | Durable sleeps/wake/telemetry/restart handling; codemode worker admission | Operational maturity still evolving |
| Oct 22–27, unreleased | Windowed views, watcher folding, deferred persistence, visible restart failure, stream parsing/security fixes | Current reliability lessons; no wholesale port justified |

History anchors: [P04]. Older inspected commits include
`098f396cf3db` (January 30, resource ignore rules),
`5cb4f597f790` (June 9, project approval),
`9e05370b298d` (September 16, mid-conversation system changes),
`c596d09d9cef` (September 19, cache warming), and
`3390bd936309` (September 20, skip late warming).
[P05][P06][P07][P08]

### 3.1 Recent commits with a direct ARC lesson

| Commit / date | Actual lesson | Disposition |
| --- | --- | --- |
| `5f312dac4c4b`, Oct 27, closing delta | Tagged watch value/failure/end states; observer failures detach; compaction trigger/status vocabulary made explicit | Reinforces ARC-01/11. Chord supports recoverable failure calls; Durable failures still end its watches. No change to the summary prompt/retention findings |
| `d3398f826ae2`, Oct 27 | LiteLLM overflow wording must enter compact-and-retry, not generic failure | Adopt classified overflow handling, not this regex alone |
| `b3a29f111111`, Oct 27 | Host death charges a request attempt; exhausted restart budgets end visibly | Borrow visible outcomes; keep ARC's no-auto-resume policy |
| `f3255de76581`, Oct 27 | Windowed conversation view, transcript reconciliation, durable run failure; event-watch API removed | Adopt bounded catch-up semantics, not their storage API |
| `177e2ad7e41e`, Oct 27 | OpenCode moved to protocol-specific endpoints | Revalidate ARC routing and endpoint recognition together |
| `89c921d8b56b`, Oct 26 | Untrusted URLs, terminal control characters, and streamed structures need hardening | Audit relevant ARC boundaries; not every upstream issue transfers |
| `38ff99177fba`, Oct 24 | Tool handoff continues the same submitted work across a context reset | Defer distinct reset/handoff semantics |
| `6c2fd73b0c54`, Oct 24 | Selected live documents may publish before delayed persistence | Do not weaken ARC's durable-event publication contract |
| `f715a15c101c`, Oct 24 | Parse argument deltas once; render once per frame; avoid retaining growing strings | Profile ARC's own hot paths, not a mechanical TypeScript-to-Rust port |

Sources: [P09]–[P16], [P33]. The read-only harness opener, SQLite driver cache bounds,
workerd probes, and `runCounted` changes are not independently missing ARC
features.

## 4. Review-item register

### 4.1 P1 findings: correctness and continued progress

| ID | Finding | Evidence | Recommended disposition |
| --- | --- | --- | --- |
| ARC-01 | Lagged notification subscribers receive no gap/resync signal | S; consequence I | Fix protocol recovery |
| ARC-02 | A slow attached client can backpressure the actual turn | S/I | Reproduce, then isolate execution from socket progress |
| ARC-03 | No durable submission identity or deduplication | S | Add replay-derived admission keys |
| ARC-04 | Accepted queued input is volatile and poorly controllable | S | Define durable queue lifecycle |
| ARC-05 | No interactive inference connect/stall deadline or general retry policy | S | Add classified, bounded recovery |
| ARC-06 | No reactive overflow recovery; compaction failure can mask a completed answer | S | Correct outcome semantics and add one advancing retry |
| ARC-07 | Two output caps can destroy continuation and diagnostic tails | S | Fix the cap contract |
| ARC-08 | Malformed model arguments inconsistently terminate turns | S | Separate model-input errors from corrupt stream structure |

#### ARC-01 — Notification loss is not observable by the client

**Discrepancy.** `arcd/src/server.rs:219–241` handles
`RecvError::Lagged(skipped)` by logging and continuing. No gap frame is sent.
`Subscribe` has no cursor, and `SessionAppended` identifies a session rather than
a durable position (`arc-proto/proto/wire.proto:96–120,242–244`).

**Effect.** A client can remain connected but stale. Later notifications or a
manual refresh may repair displayed state; repair is not guaranteed when the
lost append was the last one. Web visibility-resume refresh mitigates a
background-tab case, not all lagged consumers
(`arc-web/src/lib/workspace.svelte.ts:245–261`).

**Pi mechanism.** Durable's latest bounded view carries an earlier-history cursor
and `ConversationTranscript` reconciles windows and gaps. This is a state
recovery contract, not merely a faster scrollbar. [P11]

**Action.** Add a sequence/watermark and explicit resync behavior, or disconnect
lagged subscribers so recovery is unavoidable. Define snapshot-to-live ordering.
Do not assume consecutive *global* event sequences when watching only one
session.

**Closeout.** Force broadcast lag; append the final message; verify eventual
history equality without another append or user action. Test reconnect during
the snapshot/subscription boundary and simultaneous child jobs.

#### ARC-02 — Socket backpressure can park execution

**Discrepancy.** The engine awaits a bounded event channel
(`arc-core/src/session.rs:1758–1764`); the supervisor awaits its attached-client
channel (`arcd/src/jobs/turn.rs:385–391`); `forward` awaits socket writes
(`arcd/src/server.rs:425–483`). There is no application write deadline in this
path. The turn parks after the socket buffers and both 64-event queues fill,
not merely because one frame is slow.

**Effect, inferred.** A connected peer that stops reading can fill the chain and
stop model consumption. A clean disconnect is handled differently: the failed
send detaches the observer. A half-dead/suspended connection is the concerning
case. This was not reproduced and has no measured timeout in this review.

**Contract affected.** `DESIGN.md` section 4.1 says clients may disconnect
without stopping the turn. The implementation needs to cover stalled observers,
not just sockets that promptly fail.

**Action.** Make display delivery disposable/coalescible or detach a slow writer
at a bounded deadline. Keep authoritative state recoverable through ARC-01.
Cancellation and shutdown must not depend on the blocked display queue.
The supervisor's cancellation select is not polled while `handle_event`
awaits a blocked attached-client send.

**Closeout.** Start a streaming turn, stop reading one client's TCP stream, and
verify that completion, cancellation through another client, and unrelated
sessions progress. Repeat with lots of reasoning and tool frames.

#### ARC-03 — A lost acknowledgement has no safe resend path

**Discrepancy.** `SendMessage` has only session, content, and attachments;
`ClientFrame.request_id` is wire correlation
(`arc-proto/proto/wire.proto:8–12,96–120`). `MessageAccepted` returns only a
session ID (`:288–290`). Admission is not keyed durably.

**Existing protection.** For a started turn, ARC persists input before emitting
acceptance. Web retains uncertain delivery state and does not automatically
retry. That is correct restraint, not deduplication. Busy-session input is a
different case: the queue can be acknowledged before persistence; see ARC-04.

**Missing contract.** Resending can duplicate a turn; resending a first message
can create another session. Content-based web reconciliation is not identity.

**Action.** Add a client-generated durable operation key, record admission in the
log, and derive deduplication from replay. Cover new-session creation and busy
queues. Return original identity/outcome on a repeated key; reject a changed
payload.

**Pi qualification.** Durable keys are scoped to a conversation and currently
check submission type, not complete payload equality
(`Pi/packages/durable/src/harness/submissions.ts:204–210`). ARC's existing
proposal is deliberately stronger. Deduplicated admission still does not mean
exactly-once Bash or external side effects. [P17]

**Closeout.** Lose the acknowledgement before/after acceptance; retry across
daemon restart; test concurrent duplicate keys, different payloads, attachments,
and first-message session creation.

#### ARC-04 — Queued input has no durable lifecycle

**Discrepancy.** Live-session inboxes use in-memory unbounded channels
(`arcd/src/jobs/mod.rs:355–396,580`). Ending the session task drains and drops
queued messages (`arcd/src/jobs/turn.rs:495–510`). Queue counts and `DropSteers`
are mainly surfaced for jobs, not the open conversation.

**Missing pieces.** Durable queued-message IDs, bounded admission, per-item
inspection/withdrawal, and an explicit distinction between "steer at the next
boundary" and "follow up after current work settles." Pi distinguishes these
delivery modes; ARC currently has boundary steering. [P18]

**Action.** Specify queued/consumed/withdrawn/unanswered states as events before
adding more queue UI. Preserve detached job behavior. Clarify what "accepted"
means for busy-session input.

**Closeout.** Restart/cancel/fail with queued input; verify no silently lost
accepted item, no duplicated replay, bounded capacity, and clear UI outcomes.

#### ARC-05 — Provider liveness and recovery are under-specified

**Discrepancy.** Main inference clients set no explicit connect or read-idle
deadline (`arc-core/src/provider/openai/mod.rs:44–53`,
`codex/mod.rs:88–97`, `gemini/mod.rs:39–47`). There is no general provider retry
loop. A Codex pre-stream 401 refresh is a narrow exception. Allowance fetches
and Bash have separate, bounded timeouts; they do not protect inference.

The 600-second job-silence guard applies only to dispatched jobs and is
suspended while tools are pending (`arcd/src/jobs/turn.rs:444–450`). Interactive
turns do not get that guard.

**Pi mechanism.** Separate HTTP idle/connect settings, classified transient
retries, bounded backoff, and explicit recovery status. Defaults are Pi's
operational choices, not measured ARC requirements. [P19]

**Action.** Define connect, first-response, and body-idle behavior independently.
Do not impose a crude total deadline on long reasoning. Classify retryable
transport/rate-limit/server errors; respect bounded `Retry-After`. Never replay
tools as a side effect of retrying inference. Expose attempts and wait state.

**Closeout.** Header stall, body stall, heartbeats without content, truncated SSE,
429, transient 5xx, cancellation during backoff, and partial-output retries.
Measure time to first token and longest legitimate idle period before choosing
production defaults.

#### ARC-06 — Context recovery and final-answer outcome are coupled incorrectly

**Discrepancy.** Compaction is triggered from reported prompt usage after a
successful step. There is no context-overflow error classification and
compact-and-retry path. Default threshold is 90% of the configured window
(`arcd/src/config.rs:213–221`).

At `arc-core/src/session.rs:1686–1700`, compaction can fail through `?` after a
final answer was already appended, before the successful reply is returned.
The client can therefore receive a turn error despite a durable answer.

**Design qualification.** Section 4.4 currently makes compaction failure
terminal; the existing prior-art note already identifies this conflict.
Changing that outcome requires a design amendment, not an unannounced code fix.
ARC already guards normal threshold-driven compaction against a non-advancing
cutoff. That guard is not an overflow-recovery loop.

**Action.**

1. Do not present optional post-answer housekeeping failure as answer failure.
2. Distinguish a required compaction failure from failed preparation with room
   remaining.
3. Classify actual provider context rejection, including size-based cases where
   appropriate; compact and retry once only when the cutoff advances.
4. Reserve room for output and bounded tool results; a percentage alone is not
   a complete budget.

Pi's newest LiteLLM fix demonstrates why provider error vocabulary matters.
Do not treat all HTTP 400s as overflow. [P09]

**Closeout.** Final answer plus failed archivist, missing usage, underestimated
context, image-heavy request size rejection, non-advancing cutoff, and unrelated
HTTP 400. Preserve call/result pairing and user-tail rules.

#### ARC-07 — Layered caps discard essential metadata

**Discrepancy.** `read` builds pages up to 48 KiB and adds continuation at the end
(`arc-core/src/tool/workspace/read.rs:11–12,113–148`). The registry cuts results
at 32 KiB by default, head-only, then adds `[truncated]`
(`arc-core/src/tool/mod.rs:237–245`; `arcd/src/config.rs:254`).

Thus a sufficiently large read page loses both remaining content and the
continuation marker. The live configuration also uses the 32 KiB default.
The `[truncated]` suffix remains, so the output is not falsely marked fully
untruncated; the usable pagination metadata is what disappears.

Bash separately retains 4 KiB head plus 12 KiB tail for *each* stream, then
combines stdout and stderr. A near-full result on both streams exceeds the
registry cap after labels/markers, so the final diagnostic tail can be cut again
(`arc-core/src/tool/workspace/bash.rs:15–16,277–318,360–370`).

**Action.** Establish one end-to-end output budget with protected metadata.
Prefer tool-aware truncation and a retrievable overflow artifact. Merely raising
the global cap postpones the mismatch. The smallest fix can keep tool output
within the existing registry cap; moving responsibility out of the registry
would require changing section 3's cap contract.

**Closeout.** Dispatch through the registry, not just the tool implementation:
32/48 KiB boundaries, long lines, multibyte text, noisy stdout plus stderr,
marker retention, and exact continuation without skipped bytes/lines.

#### ARC-08 — Model argument mistakes are not uniformly recoverable

**Discrepancy.** OpenAI-compatible and Codex parsers reject malformed/non-object
final argument JSON as a malformed stream, ending the turn
(`arc-core/src/provider/openai/stream.rs:130–148`,
`codex/stream.rs:99–110`). Gemini can pass a JSON value to tool parsing, which
returns an ordinary recoverable tool error.

**Action.** Keep genuinely corrupt stream structure fatal. Where a complete
tool-call identity and raw arguments are available, represent invalid arguments
as an error tool result so the model can repair them. Validate before side
effects; do not execute a partially parsed argument prefix.

**Closeout.** Truncated JSON, arrays instead of objects, invalid escapes, missing
required fields, unknown tools, invalid enum values, and duplicate stream IDs.
Distinguish recoverable model input from ambiguous call identity.

### 4.2 P2 findings: capability quality and operating cost

| ID | Missing or incomplete mechanism | ARC evidence | Recommended action / closeout |
| --- | --- | --- | --- |
| ARC-09 | Live tool output and recoverable overflow artifacts | `ToolReply.content` is text; Bash drains into capped head/tail; completed results enter the log in `session.rs:1959–1990` | Add bounded display progress and full-output retrieval with explicit retention. Verify cancellation, abrupt death, stdout/stderr identity, and readers after cleanup |
| ARC-10 | Reconstructable prompt/tool provenance | `daemon.rs:41` loads identity at start; `jobs/prompt.rs:35–40` loads AGENTS per send; `session.rs:2088–2097` builds prompt; tool definitions are rebuilt | Define frozen vs refreshed inputs, then persist allowed snapshots/change records. Test restart and fork before/after changes |
| ARC-11 | Durable structured run-failure outcomes | Provider failure is primarily wire/trace output by design; `session.rs:1668–1683`; orphan recovery handles tools, not every run outcome | Amend section 3's wire-only failure policy before persisting a bounded, sanitized terminal reason. Verify identical failure visibility after reconnect/rebuild |
| ARC-12 | Background compaction preparation | `session.rs:1686–1695` awaits archivist in the foreground | Measure stalls first, then prepare an eligible prefix in background and install only after lineage/cutoff revalidation. Test stale results and concurrent input |
| ARC-13 | Bounded, incremental long-history transport and stable reading position | `server.rs:682–705` returns the transcript; no history cursor; TUI rebuilds full presentation | Page history, coalesce invalidations, cache rendering, preserve anchor. Test long ancestry and appends while scrolled |
| ARC-14 | Durable cache/cost diagnostics and refresh policy | Stable session cache keys exist; usage/cache traces exist; no warming policy or durable provider-cost model | Measure hit rate, TTFT, compaction wait and cost/allowance use first. Keep warming opt-in until economics are measured |
| ARC-15 | Task-level behavioral evaluation | Unit/replay/render tests and traces exist; no paired assistant-task evaluation harness | Add a small fixed task corpus for retrieval, tool choice, compaction and coding; compare repeated arms with explicit model/config |

#### Clarifications for ARC-09 through ARC-15

**Tool progress is not an event-log firehose.** Pi persists selected partials and
its newer deferred commits accept a bounded loss window for display state.
ARC can stream transient progress and durably record completed results without
logging every output chunk. If full output lives outside the log, specify
retention and unavailable-artifact behavior. Do not pretend an expired temp file
is replayable durable evidence. [P01][P15][P20]

**Prompt provenance is more than a hash.** Identity changes take effect on daemon
restart; AGENTS and project descriptions can change on the next turn. Memory is
event-sourced, but instructions/tool declarations are not all reconstructable.
A content hash identifies a version but cannot recover deleted text.
Recording supplied identity context must not let code edit the human-owned
identity file or leak secrets. Current `DESIGN.md` must be amended before a new
capture policy. Pi added transcript-backed system/tool changes in September;
that is a stronger lesson than copying its base prompt. [P07][P21]

**Partial text deserves honest replay semantics.** ARC stores a partial flag, but
`rebuild_transcript` maps assistant text without using that flag
(`arc-core/src/session.rs:2778–2817`). Decide how later inference is told a prior
answer was interrupted. Do not silently claim a stored fragment was complete.

**Failure visibility does not require automatic recovery.** Durable's new
`runFailure` records reasons such as interrupted, aborted, model error and
restart limit. ARC can provide the same diagnostic value while still refusing
to restart unknown work. Sanitize error details before appending. [P10][P11]

**Background compaction is not free.** It introduces snapshot validity,
archivist contention, discarded drafts and failure-policy coordination. Keep
the current validated summary, recent-user tail and call/result integrity. Its
latency benefit is unmeasured on ARC. [P01]

**Long-history performance is an unmeasured risk, not a benchmark result.** TUI
redraw/history rebuilding scans substantial transcript state; web already
coalesces some rendering. Complete archival history does not require sending
the whole lineage on every refresh. Test cursor correctness before optimizing
formatting. [P11]

**Cache warming is conditional.** Pi defaults to active-run warming only for
known cache lifetimes and estimated worthwhile savings; its current example
threshold is $0.05. These are Pi's heuristics. Subscription allowance is not
the same as per-token billing, and ARC has not measured net savings.
Measure prefix churn from memory/AGENTS changes before buying warm-up requests.
[P08][P19]

**Behavioral evals complement tests.** Pi's eval package compares paired arms,
including with/without documentation. ARC needs repeated real task outcomes,
latency and spend, not an imported documentation-lift score presented as overall
agent quality. [P22]

### 4.3 P3 findings: useful only with a specific workflow

| ID | Pi capability missing from ARC | Actual gap and recommended disposition |
| --- | --- | --- |
| ARC-16 | Programmatic tool composition / codemode | No constrained script layer composing memory/archive/job tools, structured outputs, nested-call identities or usage roll-up. Run the read-only retrieval experiment already outlined in `docs/ideas-codemode.md`; do not add a JS runtime on faith |
| ARC-17 | General MCP client and deferred tool discovery | ARC's fixed Exa JSON-RPC use is not a configurable MCP client. Defer integration until phase 5 or a concrete server; design tool exposure and declaration budgets before adding dozens of schemas |
| ARC-18 | Progressive-disclosure skills and prompt templates | No discovered procedural catalog, parameterized prompt commands, or automatic ancestor/subdirectory instruction composition. A trusted, text-only personal skill catalog is the smallest useful addition |
| ARC-19 | Supported headless CLI and export/import surface | No `arc ask/--print/--json`, documented script client, or normal transcript export. Reuse existing Rust/protobuf/WebSocket client; do not add another daemon protocol just to imitate Pi RPC |
| ARC-20 | Model-readable images in tools and broader image/provider/UI support | User attachments exist, but `read` is UTF-8 text only, tool replies cannot return images, and only Codex supports attachments. Add when screenshot/debugging needs justify it; user upload alone does not close this gap |
| ARC-21 | Runtime extensions, custom terminal components and packaged resources | These are genuinely absent. Retain compile-time Rust integration unless extension maintenance becomes a real bottleneck; do not import the 30-event plugin lifecycle |
| ARC-22 | Remote execution environments / PTY operation abstraction | No general remote tool host or persistent interactive shell facility. Current SSH/Bash use is not a durable remote environment. Defer until a second-machine or robotics workflow requires it |

Sources: [P23]–[P31].

**ARC-16 acceptance criteria.** Stateless, read-only prototype; bounded runtime,
memory, calls, parallelism and output; nested calls use the normal tool path and
identities; usage counts once. Compare evidence quality, latency and tokens with
direct tools. A cancelled/timed-out script does not roll back effects. Bash
already solves local text processing; the benefit must come from composition
across harness tools.

**ARC-17 loading policy.** Separate registered, advertised and executable tools.
Use namespaces, machine-readable outputs, lazy discovery and explicit loading
failure. Pi defaults many MCP tools to codemode exposure; that default has no
meaning until ARC has a composition layer. Project-defined executable resources
need a deliberate trust/load policy. This is not a reason to add per-call
permissions to existing file tools.

**ARC-18 context policy.** Today ARC loads one root/launch-directory AGENTS file.
It does not automatically load `arc-web/AGENTS.md` merely because work enters
that subtree. Either retain explicit reads and document that expectation, or
define deterministic hierarchy/precedence. Do not inject every procedure body
into every request.

**ARC-19 boundary.** ARC already has a library crate and
`arc-core/src/client.rs`; saying it has "no API" would be wrong. The missing
piece is a supported, convenient automation product surface. One-shot text,
structured progress, clear exit status, and local export are the useful first
slice. Public sharing is unnecessary for personal conversations.

**ARC-20 scope.** Preview rendering, clipboard ingestion, automatic resize,
multi-provider image requests and model-side image reading are separate
capabilities. Current attachment byte/type validation is valuable and should
remain.

**ARC-22 isolation.** Remote execution and sandboxing are not synonyms.
Pi's remote environment offers transport, cancellation and bounded I/O; it does
not make arbitrary remote commands safe by itself. Preserve credential
scrubbing and make the execution host explicit.

## 5. Deliberate differences: retain unless the design changes

| Difference | Why it is not an immediate defect |
| --- | --- |
| No automatic turn restart or tool replay after crash | ARC explicitly preserves UNKNOWN tool outcomes. Pi's `replay: safe` is a programmer promise, not proof of exactly-once effects |
| No mid-session model/provider swapping or automatic fallback | Pinned sessions are an ARC invariant. Different provider breadth does not override prompt-cache and provenance policy |
| No plugin sandbox/runtime | ARC is a personal assistant, not a public harness framework |
| No filesystem/project permission boundary | Explicit user-authority model. A project selects context/cwd, not an access grant |
| No generic durable JSON document/task platform | ARC already has domain events and deterministic projections; a second state authority is unjustified |
| No unconditional parent-to-child cancellation cascade | Detached jobs must outlive a reply. Ownership must be explicit if blocking child workflows are introduced |
| No wholesale adoption of deferred persistence | Durable event publication must not precede durability under ARC's current contract |
| No TUI reimplementation for inline graphics or plugin-owned screens | Useful polish only after delivery/progress correctness |

Pi's October 27 recovery fix is particularly instructive: the October 21
release parked repeatedly interrupted work; the new code instead terminates it
visibly and charges interrupted requests against retry budgets. That churn is a
reason to copy clear outcomes and bounded attempts, not its scheduler. [P10]

## 6. Blog review: what transfers, what does not

| Author material | Engineering point | ARC disposition |
| --- | --- | --- |
| Mario Zechner, *What I learned building an opinionated and minimal coding agent*, Nov 30, 2025 | Keep primitives small, make the agent observable/controllable, protect useful context, test harness behavior rather than assume complexity helps | Preserve ARC's small tool set. Do not replace assistant identity/retrieval rules with a coding-only prompt |
| *Prompt Caching In Agents*, Jul 22, 2026 | Prefix stability, routing, tool changes and cache eviction affect latency and cost | Preserve pins and measure cache behavior before adding warming or context mutation |
| *How Compaction Works in Pi*, Aug 13, 2026 | Structured handoff, token-budgeted recent history, portable summary; replacing history loses the old cache prefix | Companion compaction review; no claim of lossless or universally solved compaction |
| *“You Said No MCP!”*, Sep 29, 2026 | Discovery, structured results and composable tools mattered more than simply adding an MCP connection | Design exposure/result contracts before broad integration |
| Armin Ronacher, *What is Codemode?*, Oct 6, 2026 | Tool composition can keep intermediate results out of repeated model turns and reduce declaration overhead | ARC-16 read-only experiment; structured result and nested-call design first |
| *Pi 1.0*, Oct 1, 2026 | Codemode, discovery and integrations broaden what the existing product can orchestrate | Relevant to phase-5 tool growth, not a demand for framework parity |
| *Pi Durable*, Oct 1, 2026 | Persistent host/client split, submissions, crash-aware work, compaction alongside work, local/remote hosting | Closest architecture reference; ARC-01 through ARC-14 contain the source-verified deltas |

Sources: [B01]–[B07].

The existing October 2 note `docs/prior-art-pi.md` already captured six of these
ideas from announcements: background compaction, deduplicated sends, tool
progress, prompt provenance, recovery policy and cancellation ownership.
This review adds implementation verification, current semantics, transport
defects, output-cap interaction, broader history and actual Erebor settings.
It does not promote the old proposals to approved requirements.

## 7. Systems and harness settings assessment

### 7.1 Confirmed local configuration issues

| ID / priority | Observation | Recommendation | Verification remaining |
| --- | --- | --- | --- |
| SYS-01 / P1 | tmux globally binds `C-j` to pane-down unless the foreground process matches a Vim/lumen regex; ARC/Pi do not match. herdr's navigation plugin also maps `ctrl+j` to pane-down unless its passthrough condition applies | Give ARC's documented newline key an unambiguous route: prefer prefix-based pane-down and remove the bare `C-j` capture in both layers | Real keypress through Ghostty → herdr/tmux → ARC |
| SYS-02 / P2 | Linux tmux copy-mode `y` is declared as `xclip -selection clipboard -in`; `xclip` is absent, `wl-copy` is installed | Use `wl-copy` on Erebor or rely on tested OSC 52. Check effective bindings after plugins load | tmux-yank/plugin ordering and end-to-end paste |
| SYS-03 / P2 | Live arcd PATH lacks `~/.local/bin`; `arc`/`arcd` cannot be resolved through that PATH although `ExecStart` is absolute | Give the service an explicit minimal Nix-aware PATH including `%h/.local/bin`; retain secret scrubbing | Restart later, inspect selected environment, run a harmless tool lookup |
| SYS-04 / P2 | Pi installed on Erebor is `0.85.1`, while upstream reviewed here is `1.4.0` plus unreleased commits | If Pi is a comparison/test tool, update its package through a scoped Nix input/override or deliberate pin update; do not assume upstream 1.x features exist locally | Build/run selected new package; both locked nixpkgs inputs currently predate 1.x |
| SYS-05 / P3 | System/service `EDITOR` is `nano`; `EDITOR=nvim` is set only after the interactive-shell guard in `.zshrc` | Set the desired editor in the declarative user/system environment, or Pi's own `externalEditor` | Launch outside interactive zsh and invoke editor |
| SYS-06 / P3 | herdr Pi integration is absent; Claude/Codex integrations report outdated. Setup script installs only Claude/Codex | Refresh only the integrations actually used; add Pi to setup script if using it | Agent-state reporting in a real pane |

Local evidence:

- `~/dotfiles/tmux/.tmux.conf:13–20,32–41,108–115`.
- `~/dotfiles/herdr/.config/herdr/config.toml:24–46`.
- Installed `vim-herdr-navigation` `navigate.sh:23–53`: non-Vim processes use
  pane focus unless `HERDR_NAV_PASSTHROUGH_RE` matches.
- `arc/src/main.rs:43–51`; `arc/src/app.rs:657–691` for newline behavior.
- `~/dotfiles/zsh/.zshrc:4,51–56`.
- `~/dotfiles/nix-os/hosts/erebor/configuration.nix:214–220`.
- `/etc/set-environment:6` supplies the NixOS default `EDITOR=nano`;
  change its declaring NixOS configuration, not this generated file.
- `~/dotfiles/scripts/herdr-setup.sh:16–19`.
- Live `/proc/<arcd-pid>/environ`, filtered to PATH/EDITOR/VISUAL only:
  no `~/.local/bin`; `EDITOR=nano`. No credential values were recorded.
- Live command resolution on arcd's PATH: `rg`, `fd`, `bash`, `wl-copy` present;
  `arc`, `arcd`, `xclip`, `node`, `npm` absent.
- Live `systemctl --user show arcd`: active, `KillMode=control-group`,
  `MemoryMax=infinity`, `TasksMax=37455`, `LimitNOFILE=524288`.

The PATH issue is verified in the running daemon, not inferred solely from an
interactive shell. Do not fix it by sourcing `.zshrc` or inheriting all of
arcd's environment into tools.

### 7.2 Pi advice already satisfied or not directly applicable

| Advice | Assessment for Erebor / ARC |
| --- | --- |
| tmux extended keys | Already has `extended-keys on` and `extended-keys-format csi-u`; installed tmux is 3.7c. No change needed |
| Remove Ghostty raw `shift+enter=text:\n` override | Correctly absent. Do not add it; it collapses the key into linefeed |
| Ghostty Alt+Backspace mapping | Optional only after observing wrong bytes; not tested here |
| Ghostty/tmux color features | Existing `xterm*:RGB` wildcard already matches `xterm-ghostty`. No missing-RGB claim |
| OSC 8 hyperlinks through tmux | Verify actual behavior before adding a `hyperlinks` feature override; not an ARC reliability fix |
| Force Kitty image protocol inside tmux | Do not force unsupported passthrough merely to enable a Pi feature |
| `PI_PROGRAM_STATUS`, `PI_CLIPBOARD_OSC52` | Absent from installed Pi 0.85.1; do not apply 1.x-only knobs to it |
| `PI_SKIP_VERSION_CHECK`, `PI_TELEMETRY` | Nix wrapper already defaults them to 1 and 0 respectively; no duplicate global exports needed |
| OSC 7501 status for ARC | ARC already reports directly to herdr through its socket; no need to replace it |
| npm packages/extensions | No npm on current daemon PATH; relevant only if deciding to use Pi's package ecosystem, not a reason for ARC to acquire npm |
| More file descriptors, arbitrary RAM caps, CPU/sysctl tuning | No evidence of a resource-limit bottleneck; no tuning recommended |

Primary Pi settings sources: [S01]–[S05].

### 7.3 Harness settings worth adopting as concepts

1. **Separate retry layers.** Avoid multiplying provider-internal retries by
   harness retries. Pi recommends zero provider retries by default so the
   harness can classify quota/usage errors itself. ARC should own one bounded
   policy rather than copy a stack of retry defaults.
2. **Treat configured model limits as maintained data.** Live ARC model entries
   inspected here use 272,000-token Codex windows and 256,000-token Go windows.
   Those values were observed, **not verified as current backend entitlements**.
   Do not substitute Pi's catalog numbers without validating the serving
   backend and account.
3. **Update endpoint routing and recognition together.** Pi's October 27
   OpenCode change uses protocol-specific `/inference/...` paths. Live ARC still
   configures `/zen/go`; `provider/opencode_go/mod.rs:86–92` recognizes that exact
   path for allowance-related behavior, and `session.rs:2944–2950` repeats it
   for shared-web eligibility. Changing URLs alone can disable
   endpoint-specific behavior. Test routing, shared-web eligibility and
   allowance support together. Existing URLs were not live-probed here.
4. **Use a cache policy, not an idle keep-alive habit.** Known lifetime, measured
   avoided misses, request cost/allowance, and a maximum warm-up horizon should
   all constrain warming. Leave off when data is unknown.
5. **Use non-interactive shell setup.** Pi's `shellCommandPrefix` advice is to
   keep setup explicit, Bash-compatible and non-interactive. ARC should preserve
   its scrubbed environment and use deliberate Nix toolchain entry, not source
   arbitrary interactive startup files.
6. **Consider clipboard fallback separately from model tools.** ARC currently
   emits OSC 52 for yank (`arc/src/main.rs:229–237`). A local clipboard-first
   path plus remote OSC 52 fallback could help, but first test herdr forwarding;
   the current review does not establish that yanking is broken.

### 7.4 Isolation: not a drive-by service-hardening patch

Pi documents that unrestricted tools run with the process user's authority;
containers, separate users, and remote environments are alternative deployment
choices. Project trust is about loading resources, not a general file boundary.
[P26][S06]

Do not apply a generic `ProtectHome`, workspace `ReadWritePaths`, or
`PrivateDevices` recipe to arcd:

- A workspace allowlist changes ARC's explicit anywhere-the-user-can-reach
  filesystem contract.
- Hiding devices can break the configured GPU/llama.cpp path.
- `PrivateTmp` changes temporary-path visibility; it is not cost-free.
- Tool environment scrubbing does not prevent reading files accessible to the
  daemon user. It protects credential inheritance, not all same-user access.

If stronger containment is desired, review the authority model and its effect
on file tools, GPU access, services and automation first. No service hardening
or limit changes were made in this review.

The unit is intentionally installed by `just install`; it need not be moved to
dotfiles merely because the installed copy is not a symlink. Choose one owner
for future service edits and verify deployment against that canonical source.

## 8. Recommended implementation sequence

| Work package | Contents | Prerequisites | Exit criterion |
| --- | --- | --- | --- |
| WP-1: Preserve observation and output | ARC-01, ARC-02, ARC-07 | Protocol recovery contract; reproduce backpressure | Lagged/stalled observers cannot strand work or silently leave history stale; pagination metadata survives |
| WP-2: Preserve accepted intent | ARC-03, ARC-04, ARC-11 | Additive event/wire design | Duplicate suppression and queue disposition survive restart; outcome visible after reconnect |
| WP-3: Recover inference and improve checkpoints | ARC-05, ARC-06, ARC-08 and companion CP-01/02/03 | Failure taxonomy; checkpoint framing and evaluation; design amendments | Useful continuation state, bounded provider recovery, no tool replay; complete answer not masked |
| WP-4: Improve diagnosis and responsiveness | ARC-09, ARC-10, ARC-12, ARC-13, ARC-14 | Measurements and context-capture design | Retrievable diagnostics, explainable context, measured latency/rendering improvement |
| WP-5: Add only demonstrated capabilities | ARC-15 through ARC-22 | A chosen workflow and baseline evaluation | Better task outcomes or measurable saved effort, not just feature parity |

SYS-01 through SYS-03 are small independent configuration tasks; handle them
separately from harness implementation. Changing source does not fix the
deployed service until an explicit deployment is performed.

No effort estimate or performance gain is asserted here. Scope the first small
implementation after selecting a work package. Do not open one change that adds
deduplication, background compaction, MCP and codemode together.

Checkpoint quality work can run independently of transport repair. It should
precede the background-compaction part of WP-4; faster production of an
inadequate summary would not address the reported quality problem.

## 9. Verification and closeout sheet

| Verification ID | Scenario | Findings covered | Review status |
| --- | --- | --- | --- |
| V-01 | Slow/lagged client, last notification lost, reconnect race | ARC-01/02/13 | Not executed |
| V-02 | Lost ack, duplicate/concurrent first send, replay and payload conflict | ARC-03 | Not executed |
| V-03 | Queue restart, cancel, withdraw, admission cap, failed run | ARC-04/11 | Not executed |
| V-04 | Header/body stall, retry classification, abort during delay, partial stream | ARC-05/08 | Not executed |
| V-05 | Overflow, no usage, failed post-answer compaction, stale prepared summary | ARC-06/12 | Not executed |
| V-06 | Read/Bash/web outputs across byte caps with Unicode and retained metadata | ARC-07/09 | Not executed |
| V-07 | Context file edits, binary upgrade, fork before/after update, partial replay | ARC-10 | Not executed |
| V-08 | Long lineage, scroll anchoring, bounded refresh and rendering | ARC-13 | Not executed |
| V-09 | Paired repeated tasks with latency/token/allowance observations | ARC-14/15/16 | Not executed |
| V-10 | Real terminal key, clipboard and daemon PATH acceptance | SYS-01/02/03 | Live settings inspected; interactive acceptance not executed |

**Independent review required:** Bogdan chooses dispositions, confirms intended
queue/cancellation/context semantics, and approves any amendments to
`DESIGN.md`. Until then all findings remain open or explicitly held.

**Repository checks:** `just fmt` and `just lint` passed through
`nix develop --offline`. Direct `just` was unavailable on the scrubbed tool PATH.
The filtered core test run `just test -p arc-core compact` passed 10 selected
tests; see the companion review for scope and log. No runtime acceptance test
or LLM comparison was performed by these checks.

## 10. Source register

All upstream implementation links are primary sources. Links to the pinned tree
are intended to remain valid even as `main` changes.

### Announcements and rationale

- [B01] Mario Zechner, [What I learned building an opinionated and minimal coding agent](https://mariozechner.at/posts/2025-11-30-pi-coding-agent/), November 30, 2025.
- [B02] Armin Ronacher, [What is Codemode?](https://lucumr.pocoo.org/2026/10/6/codemode/), October 6, 2026.
- [B03] [Pi 1.0](https://earendil.com/posts/pi-1-0/), October 1, 2026.
- [B04] [Pi Durable](https://earendil.com/posts/pi-durable/), October 1, 2026.
- [B05] [Prompt Caching In Agents](https://earendil.com/posts/prompt-caching/), July 22, 2026.
- [B06] [How Compaction Works in Pi](https://earendil.com/posts/compaction-in-pi/), August 13, 2026.
- [B07] [“You Said No MCP!”](https://earendil.com/posts/you-said-no-mcp/), September 29, 2026.

### Version and history

- [P01] [Durable README](https://github.com/earendil-works/pi/blob/d3398f826ae2654b52a7988830d533a354754c13/packages/durable/README.md).
- [P02] [How Pi works](https://github.com/earendil-works/pi/blob/d3398f826ae2654b52a7988830d533a354754c13/packages/coding-agent/docs/how-pi-works.md).
- [P03] [Durable changelog](https://github.com/earendil-works/pi/blob/d3398f826ae2654b52a7988830d533a354754c13/packages/durable/CHANGELOG.md).
- [P04] [Coding-agent changelog](https://github.com/earendil-works/pi/blob/d3398f826ae2654b52a7988830d533a354754c13/packages/coding-agent/CHANGELOG.md); [tag-to-tip comparison](https://github.com/earendil-works/pi/compare/v1.4.0...d3398f826ae2654b52a7988830d533a354754c13).
- [P05] [January resource scanning](https://github.com/earendil-works/pi/commit/098f396cf3db416438cb046cf707a3dbc29fa5aa).
- [P06] [June project approval](https://github.com/earendil-works/pi/commit/5cb4f597f790400e541ea5299b50e1f2607b88c5).
- [P07] [Transcript-backed system changes](https://github.com/earendil-works/pi/commit/9e05370b298d0a6b8d9bc2c02e4bfae189ef1616).
- [P08] [Cache warming](https://github.com/earendil-works/pi/commit/c596d09d9cef6fdf0db2dd08f3eec8582b7fe8ba); [late-warming correction](https://github.com/earendil-works/pi/commit/3390bd93630965a12a0a1a5c36ce890ec22f7e1d).

### Recent changes and core mechanisms

- [P09] [LiteLLM overflow detection](https://github.com/earendil-works/pi/commit/d3398f826ae2654b52a7988830d533a354754c13).
- [P10] [Visible restart failures](https://github.com/earendil-works/pi/commit/b3a29f1111114fac696e2cfcd65acdb382a6ed5e).
- [P11] [Windowed transcript and run failure](https://github.com/earendil-works/pi/commit/f3255de76581).
- [P12] [OpenCode routing](https://github.com/earendil-works/pi/commit/177e2ad7e41e85c16c859f844a0569a3c76f2666).
- [P13] [Untrusted input hardening](https://github.com/earendil-works/pi/commit/89c921d8b56b59e768b26e7f48b6832978119310).
- [P14] [Handoff continuation](https://github.com/earendil-works/pi/commit/38ff99177fba).
- [P15] [Deferred persistence](https://github.com/earendil-works/pi/commit/6c2fd73b0c54).
- [P16] [Incremental streamed arguments](https://github.com/earendil-works/pi/commit/f715a15c101ca8a44d759bceeb7ec2a51024c81c).
- [P17] [Durable submission admission](https://github.com/earendil-works/pi/blob/d3398f826ae2654b52a7988830d533a354754c13/packages/durable/src/harness/submissions.ts#L195-L211).
- [P18] [Agent loop and input modes](https://github.com/earendil-works/pi/blob/d3398f826ae2654b52a7988830d533a354754c13/packages/coding-agent/docs/how-pi-works.md#agent-loop).
- [P19] [Settings, retries and cache warming](https://github.com/earendil-works/pi/blob/d3398f826ae2654b52a7988830d533a354754c13/packages/coding-agent/docs/settings.md).
- [P20] [Output accumulator](https://github.com/earendil-works/pi/blob/d3398f826ae2654b52a7988830d533a354754c13/packages/coding-agent/src/core/tools/output-accumulator.ts).
- [P21] [Session format and system/context entries](https://github.com/earendil-works/pi/blob/d3398f826ae2654b52a7988830d533a354754c13/packages/coding-agent/docs/session-format.md).
- [P22] [Behavioral eval tooling](https://github.com/earendil-works/pi/blob/d3398f826ae2654b52a7988830d533a354754c13/packages/evals/README.md).

### Conditional capabilities

- [P23] [Codemode](https://github.com/earendil-works/pi/blob/d3398f826ae2654b52a7988830d533a354754c13/packages/coding-agent/docs/codemode.md).
- [P24] [MCP](https://github.com/earendil-works/pi/blob/d3398f826ae2654b52a7988830d533a354754c13/packages/coding-agent/docs/mcp.md).
- [P25] [Extensions and tool exposure](https://github.com/earendil-works/pi/blob/d3398f826ae2654b52a7988830d533a354754c13/packages/coding-agent/docs/extensions.md).
- [P26] [Security and project trust](https://github.com/earendil-works/pi/blob/d3398f826ae2654b52a7988830d533a354754c13/packages/coding-agent/docs/security.md).
- [P27] [Skills](https://github.com/earendil-works/pi/blob/d3398f826ae2654b52a7988830d533a354754c13/packages/coding-agent/docs/skills.md); [prompt templates](https://github.com/earendil-works/pi/blob/d3398f826ae2654b52a7988830d533a354754c13/packages/coding-agent/docs/prompt-templates.md).
- [P28] [CLI integration](https://github.com/earendil-works/pi/blob/d3398f826ae2654b52a7988830d533a354754c13/packages/coding-agent/docs/cli-integration.md).
- [P29] [SDK](https://github.com/earendil-works/pi/blob/d3398f826ae2654b52a7988830d533a354754c13/packages/coding-agent/docs/sdk.md).
- [P30] [Image-reading tool](https://github.com/earendil-works/pi/blob/d3398f826ae2654b52a7988830d533a354754c13/packages/coding-agent/src/core/tools/read.ts).
- [P31] [Remote environment](https://github.com/earendil-works/pi/blob/d3398f826ae2654b52a7988830d533a354754c13/packages/env/README.md).
- [P32] [Latest-release metadata API](https://api.github.com/repos/earendil-works/pi/releases/latest), queried twice on October 27, 2026; mutable URL, values pinned in the control sheet.
- [P33] [Tagged watch failures and observer/report vocabulary](https://github.com/earendil-works/pi/commit/5f312dac4c4b18ad6b4af05dbd751d2668a4d6d9), October 27, 2026; closing delta from the pinned baseline. The release API was checked again at closeout and still returned `v1.4.0`.

### System configuration

- [S01] [Terminal setup](https://github.com/earendil-works/pi/blob/d3398f826ae2654b52a7988830d533a354754c13/packages/coding-agent/docs/terminal-setup.md).
- [S02] [tmux](https://github.com/earendil-works/pi/blob/d3398f826ae2654b52a7988830d533a354754c13/packages/coding-agent/docs/tmux.md).
- [S03] [Environment variables](https://github.com/earendil-works/pi/blob/d3398f826ae2654b52a7988830d533a354754c13/packages/coding-agent/docs/environment-variables.md).
- [S04] [Shell setup](https://github.com/earendil-works/pi/blob/d3398f826ae2654b52a7988830d533a354754c13/packages/coding-agent/docs/shell-aliases.md).
- [S05] [Configuration](https://github.com/earendil-works/pi/blob/d3398f826ae2654b52a7988830d533a354754c13/packages/coding-agent/docs/configuration.md).
- [S06] [Containerization](https://github.com/earendil-works/pi/blob/d3398f826ae2654b52a7988830d533a354754c13/packages/coding-agent/docs/containerization.md).
