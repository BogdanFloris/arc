# ARC — Autonomous Robotic Core

This is the architectural authority. Amend it before changing a contract.
[Architecture diagram](diagrams/arc-architecture.excalidraw); [phases](#11-phases).

## 1. What ARC is

ARC is a personal assistant: an always-on Rust daemon, thin clients, durable memory, and replaceable LLM providers.

- One conversation interface handles talk, development, and recall. ARC-managed sessions also support dispatch; backend capabilities make exceptions explicit (§6.4).
- A matched project supplies context and a working directory, never permissions.
- A session can delegate independent or away-from-keyboard work to jobs.

Priorities: durability, observability, speed, provider independence. v1 excludes multi-user hosting, plugin sandboxing, and robotics code. Voice is deferred indefinitely; devices belong to a later phase.

## 2. Repository layout

| Component | Owns |
| --- | --- |
| `arc-proto` | Serialized formats: `.proto` schemas and generated types in `arc.v1`. The trimmed upstream `perfetto.proto` keeps its package and field numbers and is never logged. |
| `arc-core` | Logic: log, projections, providers, sessions, tools, memory, tracing. Testable without a daemon. |
| `arcd` | Composition: log ownership, WebSocket, supervised turns, credentials, sidecar, background work. |
| `arc` | TUI client. |
| `arc-voice` | Audio-client placeholder; deferred indefinitely. |
| `arc-web` | Svelte/TypeScript desktop and mobile PWA. Static assets, browser-local drafts, and a binary protobuf client. |

The web client lives in this repository as `arc-web`. It uses ARC's protocol from `arc-proto`, not `arc-core` or the projection database. The daemon and TUI remain independently operable. The broader app-suite and Writing plans are paused; no suite shell or document engine belongs in this move.

The app is branded ARC (Autonomous Robotic Core). The approved mark is an orange square core between two opposing angular frame/gripper arms. Use the transparent mark alone in the desktop sidebar, without a wordmark; mobile conversations have no brand header. Installation icons put the same mark on white. Keep one canonical transparent SVG and add the installation background during PNG generation. Bogdan approved the deployed appearance; controlled real-phone acceptance remains incomplete.

Keep the conversation UI's Gruvbox dark palette. Use a shared system sans for message body and controls, with bundled JetBrains Mono for technical labels, metadata, tool names, code, composer selectors, and keyboard hints. Use matte opaque raised navigation controls and sheets, with thin borders and no gradients, blur, highlights, or shadows. Markdown headings use the neutral text color and links use underlined Gruvbox blue; reserve orange for actions and selection. Preserve existing components, geometry, interaction behavior, and accessibility. Preserve the deployment origin, manifest identity, root scope, and `/arc` WebSocket route while renaming package, browser storage, and static release paths. Upgrade legacy browser state without resending input or discarding drafts; remove the old storage key only after the new state is saved.

`arc-web/docs/DEVELOPMENT.md` records frontend commands, deployment, and acceptance limits. It owns no separate assistant state: arcd owns conversations, execution, jobs, and memory. Browser state is host-scoped, switching is explicit, and uncertain sends are never automatically retried. Safe Markdown, approved WebSocket origins, and restricted tailnet access remain required.

## 3. The event log

The log is the source of truth for ARC-owned durable state except the human-owned identity file. `data/log/` holds length-prefixed protobuf events with CRC32 payload checks. Antigravity's native conversation state is an external continuation dependency, not an ARC projection or a second authority for ARC history (§6.4).

1. Durable changes append events; nothing rewrites old bytes.
2. SQLite, memory, and session trees are deterministic projections, rebuildable from the log.
3. Schemas are additive. Never renumber or repurpose fields. Older binaries can skip unknown kinds within a payload arm, but an unknown top-level `Event.payload` arm decodes as corruption. Replay needs a binary supporting the newest payload arm in the log.

**Segments and recovery**

- Names use the first sequence number, padded to 20 digits. A replacement for a segment that died on its first record takes a `_1`, `_2`, … suffix.
- Creating a successor seals the preceding segment; there are no seal markers.
- Recovery leaves torn tails untouched and starts a new segment at the recovered sequence number. Replay checks gapless sequence numbers from 0 across every boundary.
- An encoded event is capped at 16 MiB.
- v1 fsyncs each append. Sequence numbers are assigned internally; written but unsynced records keep their numbers. A failed writer is rebuilt, never retried. Batching waits for evidence; any future coalescing must flush before turn completion and preserve these rules.

Backup needs the segments and identity file, not SQLite. This restores ARC history and projections, not Antigravity's native continuation state (§6.4).

### 3.1 Tool-call events

`ToolCallIssued` and `ToolResultRecorded` are separate `SessionEvent` kinds. `MessageAppended` holds displayed text, not calls. Schemas live in `arc-proto`, not duplicate definitions here.

These execution guarantees apply to ARC-owned tools, including calls received through the Antigravity MCP bridge. Native Antigravity actions have a separate observation contract (§6.4); notifications are never promoted to ARC-executed calls.

**Identity and ordering**

- A user message creates a `turn_id`; all events in that turn carry it. ARC-managed turns have no turn-start/end events. Legacy empty turn IDs mean one message per turn. Antigravity submission/settlement events additionally group overlapping inputs into a supervised native run (§6.4); session-scoped backend bindings are not legacy empty-turn messages.
- Filter by session and turn before grouping steps. Assistant text and following calls, before any result, form a step.
- Each call has a dense step-local `index` starting at 0. Streaming parsers key parallel calls by index.
- `call_id` is unique across the whole session. Keep the provider's ID unless absent or already logged; mint a replacement in those cases and persist the ID actually used. Replay never regenerates it.
- Results name only `call_id`; tool name is joined from the call. Calls have source MODEL, results SYSTEM.
- Persist and fsync the entire call batch before executing any call. Results append in completion order; provider transcripts order them by call index.
- Reasoning is streamed, never durable. Tools-only steps append no empty assistant message.

**Crash recovery.** A durable call without a durable result has UNKNOWN outcome: it may have run. Never silently retry or drop it. At startup, before dispatching work, arcd closes each orphan with one SYSTEM `ToolResultRecorded{UNKNOWN}` explaining that the daemon restarted and the call may have run. Readers and rebuild append nothing. A live in-flight call is not an orphan.

Recovery does not restart model turns. The next user message resumes the conversation. Automatic retry of idempotent UNKNOWN calls remains open; tools have no idempotence declaration.

**Errors and limits**

- Bad arguments, tool failures, timeouts, missing tools, and denied access are ERROR results; the model sees them and can continue.
- Provider, framing, and log-write failures go only to the client. Failed appends abandon the turn.
- For ARC-controlled transcripts and tools, if the model sees it, it is durable; a user-only failure is a wire `Error`. Antigravity may add unobserved context or tool-result wrappers; ARC durably records its own inputs and outputs without claiming a complete native transcript (§6.4).
- Unknown outcome values read as UNKNOWN, never ERROR.
- Cut text uses `MessageAppended.partial`, including token-limited, filtered, and otherwise incomplete model stops. Preserve reported usage and consume queued steering at the boundary. An incomplete stop without visible text or queued input is a visible turn error. Never execute calls from an incomplete completion. Calls are logged only with complete arguments; results arrive whole. Cut tool loops use orphaned calls, not `partial`.
- The registry caps results before event construction (`max_tool_result_bytes`, initially 32 KiB), keeps its truncation marker inside that cap, and stores exactly the result ARC supplies. Completion providers replay that exact result to the model; the Antigravity MCP bridge cannot attest to harness-added wrappers (§6.4). The registry supplies the budget to tools at registration: read pages reserve their continuation footer; Bash shares one budget across both streams' heads, tails, and labels. A read line larger than a page is explicitly cut; Bash can retrieve the omitted bytes. The event cap is a backstop.
- Credential-using tools return references, not values. Keep credentials out of results before logging; post-hoc regex redaction is not the security boundary.

The projection stores calls/results, turn IDs, outcomes, partial/truncated flags, and tool names. FTS indexes result content but excludes it from default archive search; arguments are not indexed. Revisit that default with real queries.

### 3.2 One writer, many readers

`store::Store` owns log and index and exposes the only append path. Reads use a separate read-only `projection::Reader` connection in WAL mode.

Do not hold the engine lock over a model call. Background work snapshots, releases the lock, runs the model, then rechecks eligibility before committing (§5.4).

## 4. Sessions, jobs, and tools

Sessions form a tree through `parent_session` and `fork_point`. A fork is a new branch; rewind forks at an earlier point. The projection stores parent pointers and clients render the tree. Mainline sessions and branches marked *real* feed memory extraction; abandoned branches remain archive-searchable.

Initial Antigravity sessions support new conversations and native resume, not forks, rewind, or cross-backend history import (§6.4).

A cut reply is logged with `partial = true`. Client errors are not archived as messages.

### 4.1 Jobs

A job is a child session with its own role, tools, and budget, not a separate transcript store or runner. It gets ordinary archive, replay, fork, and rewind semantics.

- Every session runs as a supervised task in arcd, with one live turn per session. Connections subscribe and may disconnect without stopping the turn.
- Dispatch always creates a new child, even when a finished job exists in the same project, and returns its ID immediately. Continue queues a follow-up in a running job or resumes a finished job with its existing context; neither call polls for results. The supervisor starts a dispatched job after the tool result is durable, without waiting for the parent's turn to end. Continue/cancel take effect at the same boundary.
- User messages, parent steers, and child handbacks reach live ARC-managed turns at the next step boundary. Into an idle session, they start a turn. Native input boundaries and human-started-only execution follow §6.4.
- Jobs cannot dispatch, continue, or cancel other jobs. The tree below a user-opened session is one level deep.
- Jobs stay pinned to role and provider (§6.1).
- Budget enforcement remains dormant during daily-use calibration; dispatch does not ask the model for budgets. Restore enforcement only when spend data supports useful limits.

**Handbacks.** Completion automatically appends a SYSTEM message to the parent with the child's summary and session ID, separate from dispatch's immediate result. The parent reads it in its current or a new turn; no polling or sleep is needed. Pending handbacks may share a turn; fifty consecutive system-started turns without user input bound pathological loops. Crash recovery still never restarts turns (§3.1).

The parent receives a summary, not the transcript, and can inspect the child's archive. Physical actions may use a plan-only job followed by a user-requested action job; which actions need that split belongs in prompts/configuration, not mid-turn permission machinery.

**Footprints.** Successful `write`, `edit`, and `apply_patch` operations record canonical `changed_paths` independently of capped result text, including completed operations before a later patch failure. Handbacks read only the completed turn's projected paths. These prove operations, not exclusive authorship: Bash, external writers, and interrupted operations without durable results remain unattributed. Repository diffs and commits are separate, workspace-wide observations.

Direct sessions and jobs have no role-specific coding preamble. The human-owned identity, memory index, and an available `AGENTS.md` supply context; a configured project also contributes its name and description. Job intent is a request, not a filesystem permission.

### 4.2 Workspaces

Projects are context, not permissions. Each configured project has a name, root, and description. The longest canonical root prefix selects the project for a local launch. ARC-managed interactive sessions, including those without a configured project, have the same tools. Antigravity supplies its own native workspace tools and permissions (§6.4). Dispatched jobs can select configured projects; `analyze` is an instruction, not enforced read-only access. Historical grants remain in the event schema for replay but do not gate tools.

### 4.3 Tools, sources, and containment

For the ARC-managed agent loop, tool sources determine both advertised and executable tools:

- **Builtin:** memory and archive (§5.5).
- **Jobs:** dispatch, continue, cancel; only in user-opened sessions.
- **Web:** shared `web_search` and `web_fetch` tools for non-archivist OpenCode Go sessions. Codex and Gemini retain their provider-hosted search/grounding paths.
- **Workspace:** `read`, `bash`, and a pinned editing interface for every session.

The Antigravity backend exposes ARC memory and archive tools through a session-bound MCP bridge (§6.4). General MCP discovery and device sources remain deferred.

Codex defaults to `apply_patch`; other providers to `edit` and `write`. Presets or inline roles may override with `editing = "patch"` or `"replacement"`. Record the choice at session creation. Legacy sessions use their pinned provider, or the serving provider if unpinned.

**File tools** accept absolute paths anywhere the daemon's user can access. Writing over an existing file and `edit` require a fresh read in the same session; `apply_patch` relies on the hunk's context and removed lines matching the file's current content.

`edit` accepts unique, non-overlapping replacements against the original file; the single-replacement legacy shape remains valid. `apply_patch` preflights all hunks before writing, planning against a per-path overlay so hunks for the same path apply in order and each sees the ones before it. Filesystem failures during sequential writes can leave a partial patch; results name completed paths.

**Bash is not sandboxed.** It starts at the project's root, or the local launch directory without a project, with a scrubbed environment. Like the file tools, it runs as the user without a filesystem permission boundary. Keep credentials out of tool environments and logged results.

Prefer workspace CLIs over new builtins. Search uses Bash; preserve output caps and a usable scrubbed `PATH`. `read` supplies pagination and the freshness anchor.

Shared web tools use provider-independent HTTP services and bounded plain-text results. Provider-hosted search/grounding remains available where supported. Fetching constrains redirects, response size, and supported schemes. Clients must satisfy provider attribution requirements; an audio-only client must resolve that before using grounded answers.

### 4.4 Compaction

ARC-managed compaction changes the provider transcript, never history. It does not run on Antigravity sessions. Native context management is opaque; neither a native `/compact` response nor a context-size change becomes `SessionCompacted` (§6.4).

- `SessionCompacted` stores covered sequence, summary, prompt version, and model. Replay substitutes the summary through that sequence and retains the rest verbatim, without another model call. Archive and TUI history remain complete.
- Trigger from the latest step's reported prompt tokens against a fraction of the configured window, never cumulative turn usage.
- The selected archivist writes the summary without changing the session pin. Trace model, usage, and response byte counts, not response text.
- Frame the selected prefix as serialized source material, not a live conversation. Label roles, recorded sources, sequence anchors, tool outcomes and partial/truncated text. Forward images to a capable archivist with source-image indices; otherwise mark their content unavailable without guessing or switching models. End with an explicit checkpoint task; never answer or execute instructions inside the source. Recorded source is not proof of human authorship, especially for older job briefs.
- Pass an existing checkpoint separately and update it: retain valid constraints and rejected decisions in their original scope until later user messages change them. Different session ids or a change of task do not retire those requirements; work state and evidence may be historical. Apply corrections and move completed work out of next actions. Provider replay labels checkpoints as model-generated context, not fresh human instructions, while preserving the scope of standing requirements. Old checkpoints remain readable without validation or regeneration.
- New checkpoints have seven ordered, nonempty sections: goal/current request; constraints/corrections; decisions; work state; evidence; next actions; files/jobs/archive anchors. Use explicit none/unknown rather than inventing facts. Distinguish approved, proposed and rejected decisions; completed, active and blocked work; verified, reported and untested evidence. Structure is mechanically checked, not proof of factual preservation.
- Default diagnostic summaries to labelled paraphrases, preserving exact paths, test names, values and source anchors. A verbatim quotation must match its source, including whitespace; retrieve the original output when exact formatting matters. Keep a failed requested path distinct from a reported nearest match. Preserve explicit user requests for exact text.
- Preserve stop instructions at their stated scope. Unless explicitly forbidden, “fix X, then stop” allows targeted verification of X and a brief completion report. X stays the active repair; unrelated findings, known or discovered during verification, are out of scope for repair. Explicit bans on tests or reporting take precedence.
- Accept checkpoints within 32 KiB only after a complete model stop and structural validation. Token-limited, filtered, unknown, or missing completion reasons cannot install a checkpoint or enter repair. Completed nonempty drafts with size or structural problems get one bounded repair containing only the draft, validation problem and byte limit, not history. Repair cannot recover omitted facts from source. Empty text, incomplete generation, or failed repair ends the turn visibly and appends no compaction. Never fall back to the session model.
- Summarize older user requirements. Append at most two newest original user messages covered by compaction, whole and ordered, when their contiguous tail fits 8 KiB. Apply this across ancestry and repeated compactions; never copy partial messages.
- Keep the latest two user exchanges outside compaction when possible. Long exchanges may compact through completed tool batches, keeping the latest two batches whole. Never split a call from its result.
- Recheck each step; repeated compaction requires an advancing cutoff.
- Forks before the event inherit the full prefix; forks after inherit the summary.
- `:compact` appends the same event manually.

Each compaction inherently pays one prompt-cache miss.

Thinking-effort changes are session events and part of the provider transcript policy. Replay applies updates at their original positions in the active transcript. After ARC's summary replacement, replay the active prefix and add a fresh update after the summary to establish the effective effort; do not claim this is provider-side compaction. OpenAI documents that `configuration_update` cannot be combined with automatic compaction/truncation or standalone `/responses/compact`; its `compaction_trigger` flow requires a fresh update afterward. ARC does not use those mechanisms. Preserve this distinction and verify that update replay works across ARC compaction before implementation. Compaction still pays one prompt-cache miss.

### 4.5 Picture attachments

Pictures are durable message content, not file references. `MessageAppended` stores media type, display name, and bytes. Projection, forks, and provider transcripts carry them until compaction covers the message; summaries carry no stale attachment reference.

`:attach <path>` stages a validated local PNG, JPEG, or WebP and displays `[image: name]`; `:attach clear` clears it. Failed sends preserve pending pictures. Per-message bytes stay below the event cap. The daemon revalidates before append and refuses unsupported pinned providers before writing the turn.

Provider support is explicit. Codex sends `input_image` data URLs alongside `input_text`, omitting optional `detail` to match its Responses Lite builder. Other providers reject pictures until implemented. Inline previews, clipboard input, generated pictures, and model-side image reading are outside this slice.

**Session status.** The header shows the latest completed step's context reading. `ContextMeasured` durably records input tokens, window, and threshold for ARC-managed execution. Antigravity uses a separate typed backend-context event for reported current usage/window from `usage_update`, with no ARC compaction threshold. Do not reuse aggregate turn usage or silently substitute a configured window for the native reported window (§6.4). Forks start unmeasured; compaction invalidates old readings. Codex allowance is transient telemetry shared by credential, with short caching and bounded waits; stale/unknown stays explicit. Status refreshes independently of streaming; allowance failures never fail turns. Reset times and observation age appear in `:status`. Never log credentials or raw account responses.

### 4.6 Configuration is live

`arc.toml` says what ARC may do; the log says what it has done. The file is human-owned and authoritative: no event records it, no settings tool or event-backed settings store exists, and the daemon never rewrites it on its own. The ordinary file tools edit it like any other file when the human asks; that edit is the human's request, not autonomous configuration drift, and it reaches the daemon by the same reload path. arcd re-reads the file named at startup (`--config`, else the installed path, else `data/arc.toml`) while it runs, so changing models, projects, tool budget, or consolidation timing is a file edit that takes effect without a restart. Startup and reload share one preparation path; the boundaries below decide when a prepared bundle is used. arcd owns the file, the reload loop, and the published snapshot; `arc-core` keeps taking the runner, tools, and project spec it is handed and never reads `arc.toml` itself.

**Detection.** arcd polls that path about once a second and compares content, not timestamps. Edits inside half a second collapse into one attempt, so one editor save is one reload. A missing file is not a reload to defaults: keep the last good configuration and warn once per absence, because editors replace files by rename and a transient absence must not reset roles. When valid content returns, the next attempt reloads normally; only an explicit process restart adopts the defaults. Each attempt is traced as a `config.reload` span with its outcome and published generation; traces record changed key names, never secret values.

**Validate first, publish atomically.** One attempt reads and parses the whole file, validates it, and builds the entire derived bundle: provider clients and role menus, tool registry and schemas, project map and list, memory namespaces, result budget, compaction fraction, consolidation settings. Only a complete bundle is published, by swapping one shared snapshot that readers clone at a boundary. Any failure before the swap — invalid TOML, a choice naming a missing preset, a relative project root, a missing default credential — leaves the previous snapshot serving and logs one line per distinct content: a safe category, the config location, and the offending key names. Never the parser or provider message, the source text, an endpoint, a URL, or any value that could carry a credential; reload failures are not a secret leak path. A running daemon never falls back to defaults or to a partly valid file. The daemon log is the required observable; no new client message is needed for correctness.

**Restart-only settings.** The config path, `data_dir`, `bind`, every `[llama]` setting, and the Antigravity executable/profile settings are fixed when the process starts. Everything else is live: roles, models, projects, `allowed_origins` for new handshakes, `max_tool_result_bytes`, `[compaction]`, and `[consolidation]`. An attempt that changes a restart-only setting publishes nothing, including its otherwise live edits, and warns that a restart is required: one file is one bundle, never half-applied. Reload never starts or stops `llama-server`, and a bundle that would need a sidecar this process did not start fails preparation. Identity is read at startup only; provider clients are rebuilt with each published bundle, so rotating a key file needs a config change or a restart. Antigravity processes and session bindings belong to the daemon supervisor, not the reload bundle; publishing model or project changes never replaces a live native conversation.

**Boundaries.** A turn begins from one published snapshot and keeps it until the turn ends: provider client, pinned model, effective thinking level, editing interface, tool schemas and result budget, project context and working directory, and the archivist runners and thresholds compaction may use. Reload never rewrites a recorded pin (§6.1): provider, model, preset name, thinking snapshot, and editing interface stay as recorded, and changing models stays an explicit fork. New sessions, forks, dispatches, continuations, and standalone background passes — titling, consolidation — take the snapshot current when they start; an active turn's model and tool calls keep theirs.

**Lists and validation.** Session choices, `ListModels`, `ListProjects`, the dispatch tool's project enum, and the memory tools' namespace enum all come from the published snapshot. Clients refetch both lists on `ModelsChanged`; one additive `ProjectsChanged` notification is the expected companion signal, not a correctness requirement. A schema is a hint, not authority: a call naming a project or namespace the serving snapshot lacks is refused with an ERROR naming it, never redirected to another project or created under a stale name. Memory records keep the namespace they were written in; removing a project stops new writes to its namespace and leaves reads, search, history, and provenance intact.

**Existing sessions.** A bound session keeps the working directory recorded at creation, and grants for an already-created session come from that recorded directory rather than from fresh project configuration. Editing a project's root therefore does not move an existing or running session; its next turn keeps the recorded directory and gains the current name and description. Removing a project leaves its sessions usable in that directory without project context. New sessions and local launches use current roots only.

**Pins that no longer resolve.** A session whose recorded preset was removed, or now resolves to a different provider or model, fails explicitly on its next turn with the recorded-model error; there is no fallback, silent re-pin, or model swap. The same rule covers a daemon restart, because the log records the pin and never the preset definition. The remedy is restoring the preset or forking under a configured one. A durable role selection is not a pin: when its choice disappears, new sessions use the first configured choice (§6.1) and arcd warns once that the selection names no configured preset.

**Notices.** A published change appends at most one concise SYSTEM message to an affected session immediately before that session's next model call: the start of its next turn, never inside a turn still using the older snapshot, and never starting a turn by itself. Coalesce everything published since that session's last boundary into one net message; when the net effect is nothing, send nothing, and never repeat a change a boundary already reported.

A notice names the net changes that alter what the session's next turn can do:

- its own project renamed, re-rooted, or removed, and the loss of a memory namespace it was configured to write;
- projects that its dispatch tool can now choose, and projects it can no longer choose, with additions and removals by name;
- changed project descriptions, which become dispatch context;
- changes to the model menu and default of a role the session can start work under — new sessions and dispatches it makes, its own role's default, and the archivist used for its compaction.

Scope each notice to what that session can actually do: jobs cannot dispatch, so project-list and description changes never reach them; a session without the memory tools is never told about namespaces. Menus and pickers a client refreshes are not model context and are not a notice. A session's own pin, effort, and editing interface never change by reload, so they never appear; the tool result budget comes from the current snapshot at each turn boundary and needs no notice either. The message is ordinary durable session state: no config dump, no key, endpoint, or secret, no prompt-prefix rewrite, and no instructions inside it. A notice lost to a restart leaves a session correct but uninformed.

**Not durable.** No config event, snapshot, or generation enters the log, projection, or backup: replay never reads the file, so rebuilding an index under a different configuration still reproduces the same sessions. Reload's durable traces are only its ordinary effects — system notices, and sessions created afterwards under the new configuration.


## 5. Memory

### 5.1 Identity

`data/identity.md` is small, human-owned, exempt from event-sourcing, and backed up beside the log. ARC may propose edits in output but never writes it; `IdentityEvent` remains reserved.

Load identity wherever the user is present: interactive sessions and user follow-ups inside finished jobs. Dispatched jobs get no personality preamble. Presence, not role, is the boundary.

The voice is direct: answer first, no enthusiasm scaffolding, plain disagreement, warmth through attention rather than adjectives. Tool-coupled operational rules belong in harness preambles, not identity.

### 5.2 Distilled tier

Flat records use kind, namespace, title, one-line summary, Markdown body, links, and provenance. `arc-proto` owns their schema.

`MemoryEvent`s project current state. Context carries only ACTIVE records' namespace, kind, title, and summary; bodies require tool reads. Superseding preserves history. A user-requested DELETED event removes a record from browsable/searchable memory, not the append-only log. A separate replayed deletion-feedback projection retains its id, namespace, title, summary, and deletion sequence/time, not its body. This feedback is not active memory and is never returned as a remembered fact.

Client removal applies to active records; historical deletion events still replay unchanged. An explicit user undo restores an active record removed by a particular deletion. The daemon checks the id is still absent and the deletion sequence is still current, recovers the exact prior active record from the log, then appends `MemoryRecordCreated` with the same id and original provenance, source USER. It accepts no replacement content from clients. Repeated or stale undo appends nothing. Restoration starts a new active interval and re-enters review; it does not reconstruct purged as-of history. Historical deletion feedback remains, including after a restored record is superseded; a restored record is an explicit user re-learning, not background resurrection. Only a currently absent id can be created again.

Every fact must point to the sessions where it was learned.

### 5.3 Archive tier

SQLite (`data/index.db`, bundled rusqlite) projects the session tree, messages, and FTS5 content index. Distilled memory answers what ARC knows; the archive answers what was said.

Embeddings via sqlite-vec wait until FTS proves insufficient and can be added by replay.

### 5.4 Write pipeline (consolidation)

The conversational model uses memory tools when the human states a clear durable preference, correction, or decision, without requiring “remember this.” Save information likely to change future assistance, preserve scope, and supersede the relevant existing record rather than adding a sibling. Do not save task/deployment status, possibilities, assistant proposals, model/system handbacks, recalled facts, or repository rules. If the evidence is ambiguous, leave it in the archive. Describe a save only after the tool succeeds; clients provide the durable write notice.

These are stable harness instructions, not a per-turn classifier or another model pass. Dispatched briefs and continuation checkpoints are not fresh human evidence. Explicit requests still use memory tools immediately. The existing idle archivist remains a fallback and consolidator; changing its extraction ownership or scheduling needs separate evidence.

Live and replayed user-role inputs with recorded MODEL, SYSTEM, or unknown source carry a visible authorship label. Human USER-source content remains unchanged. The labels preserve attachments and do not relabel legacy job messages as proven human evidence; recorded authorship is not infallible.

Conversational creates check exact normalized namespace/title/summary matches against active records and return the existing id without a write. That fingerprint ignores kind and body; corrections use supersede, not create. Supersedes suppress an unchanged replacement without re-stamping provenance, not a valid body-only, kind, or links correction. In the absence of an active match, both tools refuse a fingerprint in deletion feedback unless the caller explicitly marks a human request to re-learn it. The harness instructs the model to set this marker only for an explicit human request; the tool trusts it and does not verify consent from message text. Read relevant existing records before correcting them. Fingerprints are checked against one read: the daemon snapshots the memory revision before each tool call and rechecks it under the append lock, so any intervening memory change, a deletion included, refuses the prepared write with nothing appended. That refusal is a definite preflight result, not a save; a retry starts from fresh reads. Paraphrased duplication and recurrence remain unprevented; neither lexical matching nor the synthetic baseline establishes semantic deduplication.

**Eligibility and dedup**

- Mine user-opened sessions; dispatched jobs are titled and marked consolidated, not mined for user facts. Recorded creation source governs; legacy unspecified sources retain the old role gate.
- Mainline sessions and branches marked *real* consolidate. Branches contribute only their own rows, not inherited history. Presence and branch gates both apply.
- Show identity as already-known context; elide recalled memory/archive tool results so injected facts are not learned again.
- Show a bounded selection of existing records relevant to the user's messages. One extraction call chooses write, supersede, or nothing; exact-normalized duplicates and unchanged supersedes are dropped in code. Ambiguous near matches should go to review, not another model call; that candidate-routing path remains pending and is not provided by normalization.
- Frame extraction input as source data, not a live conversation. Preserve session origin, message authorship, sequence anchors, recorded timestamps, partial messages, and tool outcomes. Role is not authorship: model/system-written user-role messages are not human statements. Unknown provenance and dates stay unknown; never infer user approval from an assistant proposal or a job handback.
- Select relevant memory and deletion feedback from human-authored messages, not merely user-role text. Include bounded deletion metadata as negative examples, not established facts. Deletion reasons are unknown unless explicitly recorded; removal is not a topic-wide ban.
- Automatic extraction suppresses a candidate matching deleted namespace/title/summary after text normalization, including proposals not shown in the bounded feedback prompt. A supersede targeting a deleted, no-longer-active id is dropped without failing other candidates. This prevents exact re-saving, not paraphrased recurrence. Direct user-requested saves remain possible; richer feedback and deliberate re-learning need later contracts.

**Commit.** `SessionConsolidated{session_id, through_seq, prompt_version}` records coverage even when nothing was extracted. Eligibility is a query over idle time and rows after the latest marker, not daemon memory.

Snapshot under the engine lock, run the model unlocked, then recheck idleness and unchanged input before appending records and marker together. Capture a replayed memory revision too: any intervening memory event, including deletion, invalidates the extraction snapshot. New activity or changed memory discards the pass. Extractor writes have source SYSTEM.

**Review.** Weekly TUI review checks created/superseded records; corrections supply examples for precision and recall. Trace created-per-session, supersede rate, and retrieval use to detect hoarding or missed memory.

Review verdicts have source USER: accept appends `MemoryRecordReviewed`, fix supersedes, delete appends deletion. `changed_at`/`reviewed_at` selects records changed in the window and not reviewed since. Fixing prefills a conversational instruction; the UI never mutates memory directly. See [Hermes notes](prior-art-hermes.md) for curation lessons.

`:memory` browses all currently active records, including reviewed and older ones, separately from the weekly `:review` queue. Its `dd` deletion uses the same confirmed, event-driven delete path; browsing does not mark records reviewed. The TUI browser groups records by their existing namespaces in a collapsible tree. Namespace strings remain unchanged; it introduces no synthetic `projects` or `bogdan` roots, branch records, or memory moves. Kinds are record metadata, not folders. Search covers all namespace branches and shows matching record paths. Current, Changes, and Review are separate views with direct command shortcuts; Changes remains chronological.

**Write visibility.** A replayed `memory_changes` projection records content changes, not review acceptance: event sequence/time/source, action, record id, superseded id, namespace, kind, title, and summary. Its removal entries retain kind and source in addition to the deletion-feedback fields in §5.2. It contains no body and is not remembered-fact search. A create of a previously deleted id is labelled restored. The read API returns at most the latest 20 changes, newest first, plus the current memory revision, from one read snapshot. Missing times and sources stay unknown; MODEL includes job tool writes and must not be labelled human authorship.

Both clients refresh this bounded history on connection and `ReviewChanged`, coalescing refreshes and rejecting replies from retired requests/connections. Each reply replaces the complete bounded snapshot, even if its revision is lower after state recovery. That notification remains a queue-count signal; it is not a durable change payload. No cursor-based notification replay is introduced. The first history reply after each connection is quiet. Web saved/updated notices open the affected active record without marking it reviewed; the TUI status notice points to the Current browser through `m`. The record view shows its complete scrollable body and provenance while active. Missing or superseded records are shown as no longer active, without historical body or provenance. Confirmed removal reuses `MemoryReviewDelete`; undo names the deletion sequence and uses the user-append path above. UI undo is limited to removals in the recent-history window whose newest known action remains removed and whose record is absent. Failed refusals and uncertain delivery remain distinct and visible, with no automatic retry. Historical deletion entries never become automatic restore requests.

**Quality evaluation.** The `testkit`-gated memory corpus and shadow runner call the production extractor without a `Store` or durable writes. Rubrics remain outside model input. Capture the raw text and measured/unmeasured completion status separately from accepted events so code-level suppression cannot hide poor model proposals. Do not retain reasoning or credentials. Scripted tests establish runner fidelity, not model quality. Characterize the current policy before changing capture; any later paired comparison must freeze the cases, rubric, model settings, and run plan first. See [memory evaluation](memory-evaluation.md).

### 5.5 Retrieval

Memory is tools, not silent RAG: `memory_read`, `memory_search`, `memory_write`, `memory_supersede`, `sessions_search`, and `session_read`. Only identity and the record index enter automatically as memory context.

Stable retrieval and capture instructions belong to the harness, after identity and before the record index. Keep their bytes stable while a turn is running. Use distilled memory for established preferences and decisions, live files or system observations for current local state, the archive for past discussions, and current external sources for changeable external facts. An assistant suggestion is not a user decision; an ACTIVE memory record is not proof that a fact is still current.

Archive search defaults to text relevance, with deterministic ties. Optional `sort: "newest"` orders matching messages by their event timestamps, then sequence; unknown timestamps sort last. Optional `after` (inclusive) and `before` (exclusive) filter matching message timestamps, not session start dates. Both accept RFC 3339 datetimes or dates meaning midnight UTC. Undated messages remain searchable without bounds but cannot satisfy a date filter. Results identify the matching message's role and timestamp; surrounding context, bookends, and range reads carry message timestamps too. Context can fall outside search bounds.

Archive replies include session `origin`: `kind` is `conversation` for recorded user-created sessions, `job` for model-created or explicitly dispatched sessions, and `unknown` otherwise; `dispatched_by` identifies the originating session when recorded. Message `source` is independent of transcript `role`: `user`, `model`, `system`, or `unknown`, from recorded message provenance. Sources not retained by the projection remain unknown. A `user` role can carry a model-written job brief or a system handback. Dispatched briefs and model-issued resume instructions are recorded as model-sourced; human follow-ups inside jobs remain user-sourced. Older job instructions were incorrectly user-sourced, so `source: user` inside a job requires a context check before human attribution. Preserve those historical tags; do not rewrite events or infer missing provenance from role.

For changeable facts retrieved from history, search for later updates on the same subject or verify the current source. Use known evidence timestamps for date bounds, or newest-first without a bound. Resolve relative dates against the system clock and the relevant timezone; do not guess dates. Report whether later evidence confirms, replaces, or contradicts the earlier statement. If no later evidence is found, current status remains unverified. Date and recency controls support this check; they do not automatically reconcile contradictions, expire records, or rank truth.

Search cheaply, then read targeted context. Archive ranges cap at 8 KiB of JSON and 20 messages. Continuations carry sequence and UTF-8 byte offset; preserve the original end sequence. Long messages paginate losslessly; search previews and bookends stay clipped. Stop once answered. Trace retrieval like any tool call.

## 6. Providers

Completion providers implement `Provider` in `arc-core`; ARC owns their tool loop. Antigravity uses a separate session backend at the supervised-turn boundary (§6.4). Normalize provider and backend differences in arc-core, not in clients.

### 6.1 Roles

| Role | Purpose |
| --- | --- |
| `assistant` | All direct user sessions: conversation and development. Persisted as the historical `chat` value. |
| `executor` | Delegated work; cost per completed task. |
| `archivist` | Extraction, classification, titling, compaction; quality and bulk cost. |

Routing is static configuration, not a difficulty classifier. Requests and spans carry the role.

**Menus and pins**

- `[models]` presets and role `choices` define allowed models. First choice is default until `RoleModelSelected` records another; removed defaults fall back to the first configured choice.
- Defaults affect new sessions and forks, never open sessions. Sessions record role, preset, provider or agent backend, and model. Missing presets/credentials or pin mismatches fail explicitly, without provider fallback. Live config edits follow §4.6 and never rewrite a recorded pin.
- Forks keep role but take an explicitly requested preset or the current default, paying one cache miss.
- A session snapshots its configured preset's initial thinking effort at creation. Its effective effort is the latest session thinking override, if any, otherwise that snapshot. Legacy sessions without recorded effort use the provider's established legacy behavior; do not guess a compatibility mapping.
- The per-session thinking picker offers only levels supported by the pinned model. Unsupported levels are disabled or hidden; never silently map a selected level to another level or to off. Changing effort appends a session event and affects the next user turn only; it cannot alter an active turn. It never changes the model. An explicit model-menu choice resets effort to that preset, even when the model is unchanged. A same-model fork without an explicit choice inherits the effective effort at its fork point; a fork under a different model uses its selected preset.
- New direct sessions use `assistant`; dispatch uses `executor`. Historical `code` events still decode, but those sessions cannot be opened or forked; the TUI shows an error in the conversation view. Their role number is reserved, not reused. Historical interactive executor sessions remain readable and resumable under their recorded pins.
- Legacy sessions without presets resolve by provider/model only when unambiguous. Sessions predating roles remain unpinned.

Cache reads dominate long sessions; model swaps would repay the prefix. Change models through a new session or fork. Add fallback policy only when outage/spend evidence requires it.

Thinking-level cache behavior is provider-specific and not guaranteed by this design. OpenAI documents `configuration_update` for the GPT-6 family in standard single-agent requests: preserve the original request-level effort and replay updates in their original positions, without adjacent updates. `response.reasoning.effort` reports the request-level value, not an updated value. ARC's Codex endpoint experiment accepted updates in two calls, but both reported `cached_tokens=0`; cache reuse remains unproven. Other providers may use top-level effort changes with explicit cache costs and limitations. Do not claim cache preservation without provider evidence. References: [reasoning guide](https://developers.openai.com/api/docs/guides/reasoning), [prompt caching guide](https://developers.openai.com/api/docs/guides/prompt-caching).

### 6.2 Transport and credentials

Local inference uses a supervised llama.cpp `llama-server` over OpenAI-compatible HTTP/SSE. Start it only when a configured role/choice uses local inference; omitted roles retain local defaults. Hosted-only configuration starts no sidecar. Idle sleep releases device memory. Other compatible servers use the same adapter by configuration.

Hosted providers use reqwest/rustls HTTP/SSE, never vendor SDKs. Auth is replaceable: API keys plus the single Codex OAuth exception in [provider principle 2](providers.md#1-principles). `arcd login codex` writes under `data/secrets/`; refresh updates credentials without logging them. Secret storage is mode 0700 and excluded from backups.

The Antigravity backend instead launches the unmodified official `agy acp` executable over stdio. The harness owns Google sign-in, credentials, refresh, and network requests. This is not permission for ARC to implement Google consumer OAuth or call Antigravity's private endpoints. No vendor SDK is introduced.

For completion providers, the log records the model that ran. For Antigravity, record the verified exposed model/effort selection and any reported change; this does not attest to unreported internal routing.

### 6.3 The concrete stack is dated

[providers.md](providers.md) holds dated configuration, measurements, and review triggers. Keep model prices and plan choices out of the architecture.

### 6.4 Antigravity session backend

**Approved design, not yet implemented.** ARC acts as an honestly identified ACP client of the real Antigravity harness. The [2026-11-26 probe](antigravity-probe.md) establishes capabilities and gaps; it is not a subscription-terms guarantee. Keep this backend distinct from direct API-key Gemini.

**Ownership and scope.** Antigravity owns its agent loop, native tools, permissions, and active context. ARC owns the conversation identity, user input, observed history, model pin, memory, and process supervision. A session adapter in arc-core drives ACP; arcd owns child processes and runtime handles. Existing completion providers and their loop remain unchanged. Do not build a generic external-agent framework before another backend needs one.

Initially the backend serves only direct, human-started interactive `assistant` sessions using explicitly configured Gemini models. Reject its use for `executor`, `archivist`, ARC-generated titles, extraction, compaction, scheduled turns, and automatic system-started turns. Do not expose ARC dispatch/continue/cancel tools through this backend. Background memory extraction and titling may still inspect its logged history using the existing allowed runners; that does not invoke Antigravity. This is rollout scope, not a claim that Google prohibits every other use.

**Process and configuration.** Launch one supervised ACP process per open native conversation, lazily, with the recorded working directory and a scrubbed environment. Do not pool conversations or share mutable protocol state. An idle process may close only at a settled turn boundary; later use resumes the same native session. Daemon shutdown terminates its process groups. Native profiles and session stores remain harness-owned, outside ARC's backed-up state; never parse credential files or native databases to implement continuation.

The executable and supported profile location are file configuration and restart-only (§4.6). Model presets and role choices remain live and pinned as usual. ARC identifies itself as ARC, not another editor. Select the harness's personal-account authentication method explicitly; do not inherit API-key or ADC environment variables. Offer no endpoint, credential-extraction, or impersonation override, and never use `--dangerously-skip-permissions`. Missing sign-in fails explicitly and points to official interactive login; it never selects API-key billing or another provider.

**Setup, context, and pins.** Negotiate capabilities before use. Configured model choices are an allow-list, not all models the account advertises. Set the configured model, discover its supported effort levels, apply the recorded effective effort and native `default` permission mode, and verify the returned state before every new or resumed turn. Fail on unsupported controls or a mismatch; native defaults never override an ARC pin. Unexpected model drift during a turn interrupts it and is reported, never silently accepted.

Supply ARC's identity, retrieval/capture rules, and initial distilled-record index through the negotiated system-append capability. At turn boundaries, use supported, source-labelled context blocks for index updates, project context, `AGENTS.md`, and durable notices without relabelling them as fresh human instructions. An updated index supersedes the earlier snapshot; memory tools still validate current state. Send the applicable instructions on creation and reattachment; refuse operation if they cannot be applied. Preserve authored sources in ARC's log. A successful request alone is not proof that the native prompt contains those instructions: creation and fresh-process resume require behavioral acceptance, repeated when relevant capabilities or versions change.

**Durable binding and submission.** Additive protobuf events record backend identity, native session binding, input submission, and native-run settlement. Append the binding before sending user input; append each user message and its submission intent before its ACP write. Each input retains its own `turn_id` and submission identity; the initiating input also identifies the supervised run to which steering belongs. Session bindings carry no message turn semantics. Native session identifiers are opaque references, not credentials. They may identify only an ARC-created conversation under the configured profile. Log replay reconstructs these references and ARC history without launching the harness or reading native state.

A run settles only after all submitted ACP prompt requests have terminal responses and its bridge calls have terminal results. Record completed, cancelled, or interrupted/uncertain settlement distinctly, together with input-response associations; do not infer settlement from text presence. A valid empty `end_turn` is durably completed; a lost response is uncertain. A native execution boundary is the harness's reported transition between work on submitted inputs, not an ARC-controlled tool step. Uncorrelated text/activity belongs to the run, not a guessed individual input.

A crash or broken transport after submission leaves delivery or outcome uncertain. Through the normal append path, close each unsettled native turn with one interruption/uncertainty record; retain partial observed text. Index rebuild appends nothing. Never resend input, restart a turn, re-execute tools, or invent a new native session automatically. A later explicit user turn may resume the recorded native session after the uncertainty is made visible and the previous process has ended. Missing or inaccessible native state leaves a readable, non-resumable archive; do not seed a replacement from a summary and call it a resume. Native history replay may help diagnose divergence, but is not appended as new messages or used to reconstruct missing ARC events or authorship.

An append failure stops forwarding input, bridge results, and permission approvals; cancel or terminate the native process. It may already have acted. Report the failure and retain uncertainty when the writer can append again; never imply rollback.

**Native activity is observation, not execution.** Persist bounded, validated ACP activity with backend ownership, native call identity, reported status, and explicit missing/truncated input or output. Cap retained details using the serving result budget; initial native observation details are not FTS-indexed. Represent them separately from `ToolCallIssued`/`ToolResultRecorded`; do not fabricate results, exact execution ordering, `changed_paths`, or a successful action from a notification. Native actions may precede observation and may have no observable result. Rebuild reproduces only recorded observations; it cannot reconstruct the full native transcript or workspace effects.

ARC's fsync-before-execution, result-budget, and orphan-closing guarantees still apply to every ARC-executed tool. They explicitly do not apply to Antigravity's native tools, hidden prompt material, result wrappers, or internal context changes. An interrupted native activity with no observed outcome stays unknown, not failed or safe to retry. This exception does not weaken §3.1 for other backends.

**ARC tools through MCP.** Expose only memory and archive tools through a private, session-bound stdio MCP bridge. A supervisor-issued private runtime registration, not a session identifier supplied on a command line, grants access to the live session/run. Keep registration credentials out of command arguments, durable configuration, and logs; no public MCP listener. This is process binding, not a sandbox against other code running as the same user. Reject calls without an eligible run. Reuse the registry's schema checks, namespace validation, result caps, source attribution, tracing, and append path: fsync `ToolCallIssued` before execution and `ToolResultRecorded` before returning the bounded result to the harness. Each MCP request is its own issuance batch, associated with the native run rather than an inferred native model step; native sessions never enter completion-transcript reconstruction. Never infer correspondence between an MCP request and an ACP activity by timing or tool name; correlate only when a reliable identity is available. Memory/archive retrieval has the same hosted-provider egress scope as ARC's existing tools, not permission to read credential stores or bypass output controls.

Bridge disconnects do not justify rerunning effects. A proven duplicate request on the same registered channel waits for or is refused alongside its in-flight original; a completed duplicate may return the durable result. A matching name/arguments or reused request id on a different channel proves nothing. On cancellation, disconnect, or process termination, stop admitting calls and quiesce existing bridge tasks before another run. Record exactly one terminal result for each issued call: its known result, or UNKNOWN if execution cannot be established. Late completions never overwrite a terminal result or reach a subsequent run. Make no exactly-once promise across native reconnects. The bridge records the exact result it supplied, not any timestamps or other wrappers Antigravity subsequently adds. Native activity observations and ARC bridge calls must not be counted as two executions.

**Permissions and interaction.** Native permission rules still govern native tools; some actions require no callback. Track each ACP permission request separately by native request identity, ARC session, and run, including concurrent requests. Surface it to capable clients and accept at most one allow-once or deny-once answer; stale, duplicate, cross-session, and ended-run answers are rejected. Persist the decision before replying; it records approval, not execution. No capable client, cancellation, or expiry of a bounded supervisor wait cancels/denies the request visibly. Never approve because a progress notification arrived. Do not rewrite native permission settings or let slow observers block ordinary execution/cancellation.

Keep one supervised native run per conversation. Persist steering before forwarding it, retain each input's turn/submission identity, and describe it as queued until a native boundary; it is not guaranteed to interrupt generation. Associate overlapping ACP prompt responses with that run without duplicating user messages, text, or usage. Do not infer which prompt caused an uncorrelated notification or treat the first completed prompt response as proof that the run ended. Cancellation ends only when ACP reports it or the supervisor terminates an unresponsive process and outstanding bridge calls are settled. Retained cut text uses `MessageAppended.partial`; forced termination also records uncertainty. An acknowledgement or timeout never proves that native side effects stopped or were undone. Empty `end_turn` after denied permission or a native command is a valid native outcome, not fabricated assistant text.

**History and context limits.** Initial support excludes forks, rewind, model-menu forks, cross-backend import, and ARC manual/automatic compaction. Reject these operations before appending a new branch or sending native input; clients disable those controls, including model changes on an existing native session, keep drafts, and explain how to start a separate conversation. These restrictions apply in either direction when a fork would involve native state. Do not simulate an exact fork by serializing history into a new user prompt. Advertised image or terminal-client capabilities remain disabled until their own end-to-end acceptance passes; the initial client supplies text context and the MCP bridge, not filesystem or terminal delegation.

Native context management remains native. Preserve observed activity or context readings without calling them `SessionCompacted` or claiming the full model context was archived. Show reported `usage_update` context separately from aggregate prompt-response usage. Missing counters, monetary cost, allowance, and reset times remain unknown. Retain usage with its reported scope; aggregate it only when disjoint calls or an authoritative cumulative reading are established. Otherwise combined usage stays unknown rather than summing potentially overlapping steering responses. Do not infer paid subscription consumption from successful sign-in or tier labels.

**Privacy, recovery, and clients.** Never copy raw ACP frames, native logs, stderr, credential responses, or native reasoning into ARC's durable state, traces, backups, or fixtures. Keep any required native log in private, disposable storage outside ARC's event log and backup paths. Select and bound safe display fields before logging; unknown payloads retain only a safe kind/status and an omission marker. Backend errors stay explicit and secret-safe. Pending native permission requests are client interaction, never instructions for ARC to execute a supplied command.

ARC backup/restore includes the log and identity, hence the binding and observed archive, but excludes the native profile, credentials, and native session store. Restoring ARC alone cannot promise native continuation. Clients show backend capabilities, observed activity, pending permissions, and interrupted/unavailable continuation distinctly. Disabled fork/compaction controls must not imply lost history. Existing wire messages must not misrepresent observations as ARC execution; define additive events and client messages in arc-proto before implementation.

**Acceptance before enabling a preset.** Test honest identity and personal-account auth; model/effort restoration after process restart; required context; a durable memory call through MCP; native reads/edits with absent results; permission denial and cancellation; client disconnect; process crashes around submission and bridge execution; replay with the native store absent; restore as a readable archive; rejected fork/import/compaction without side effects; usage with missing counters and steering; and secret-safe errors. Trace ACP lifecycle, turns, native observations, and bridge execution separately without logging payloads. Verify allowed subscription access and allowance reporting separately from protocol success; the probe did not establish billing.

## 7. Wire protocol and clients

`wire.proto` defines protobuf over localhost WebSocket. Remote access uses Tailscale. arcd accepts browser WebSocket handshakes only from explicitly configured exact origins; Origin-bearing requests are denied by default. Requests without Origin remain available to native clients. This is browser-origin protection, not authentication; network access must remain limited to trusted tailnet clients.

Send with empty session ID to create a session. Clients stream text/tool events and query history, metadata, jobs, and status. A local launch under a configured root starts a session in that project; elsewhere it starts an unscoped session. A local unmatched directory is recorded on session creation as its working directory and supplies `AGENTS.md` when present.

Backend capabilities constrain these controls. Antigravity sessions add native activity and permission presentation, and initially reject fork, rewind, existing-session model changes, import, and ARC compaction as specified in §6.4. Existing client descriptions below otherwise describe ARC-managed execution.

**Answer rendering.** The web/PWA typesets supported LaTeX math with locally bundled KaTeX; the TUI uses readable text notation. Math and citation rendering preserve code examples and never enable arbitrary HTML or unsafe links. Both clients show search queries and opened URLs when the provider supplies them, including actions that arrive only with the completed tool response.

Grounding metadata survives live delivery and history. Codex citation annotations retain every distinct span, including repeated URLs. History offsets address each recorded assistant message; turn-end metadata combines grounded messages with offsets into all text deltas in that turn. Clients resolve inline references only from supplied source metadata, never by guessing a URL from a reference's number. Missing source metadata is shown as unavailable; historical answers without saved URLs cannot acquire them during rendering.

Display delivery must not park execution or cancellation behind a client.
A saturated turn observer gets up to 10 ms to drain, then detaches. Its
connection closes rather than pretending the incomplete stream ended
successfully. A lagged notification
subscriber also loses its connection. Clients recover by reconnecting and
querying durable history and current status, never by automatically resending
input. Socket frame writes have a 30-second deadline. This is disconnect-based
recovery, not cursor-based notification replay.

**TUI**

- The TUI keeps browsing and pushed notifications responsive during a live turn. Turn streams use their own connection and carry session identity. Switching views retains an active stream's transcript in memory and keeps updating it; returning restores that view without merging live deltas with history. Sessions without a local stream load durable history.
- A dropped connection reconnects on its own, retrying from 250 ms and doubling to a 30 s cap. The status line shows only a quiet `reconnecting` state; the draft and scroll position stay put. A reconnect reloads durable history, status, models, jobs, and projects; it never replays input, and an unconfirmed send comes back to the composer for the reader to decide.
- Empty conversations have a masthead; work has a compact project/title/recorded-model header. Herdr sends the title as pane metadata and omits only that title from ARC's header.
- The session model menu selects presets for creation or forks under them. Role-default selection is separate and never relabels an open session. Selecting a new model resets that session's thinking effort to the selected preset.
- Pressing Tab in a conversation opens its per-session thinking picker. It lists only levels supported by the pinned model, shows the current effective level, and explains that a change applies on the next user turn. Before the first message, it uses the selected assistant preset; choosing a level creates the session and records the override before any send, without losing the draft. The picker is unavailable during a live turn. It does not change models.
- The session picker scopes to the current project when one is known; `a` shows all sessions. There is no chat/code switch; Tab is not a chat/code door.
- Ctrl-o toggles all thoughts/tools, including new blocks, in Insert/Normal/Visual modes. Job handbacks stay collapsed. No individual folding, inspector, or footer flag.
- At bottom, toggling follows bottom. Scrolled up, preserve the top visible block/offset; collapsing details anchors to their summary. Remember details per session until restart.
- Expanded tools separate readable inputs, retained output, and completion status. No second display truncation.
- Memory changes have a quiet status-line indication and a bounded recent-history view. In normal mode, `m` always opens Current, including when a save notice is present. Current, Changes, and Review share one fixed frame, tab position, and footer position at each terminal size; switching views or receiving rows never resizes the pane. The memory browser uses titles in its tree and namespace/kind metadata in its detail area. Wide terminals show the tree and selected-record preview side by side; Enter opens the complete scrollable record and provenance. Narrow terminals show the tree and use the same full-record drill-down. Arrow keys and `hjkl` navigate, Enter expands a namespace or opens a record, and `/` searches across branches. Expanded namespaces, filter, selection, conversation scroll, and draft survive a record drill-down and return. Removal remains confirmed and event-driven; review acceptance remains explicit and separate from browsing. Opening a change, search result, or tree leaf reuses the full active-record view and its stale-read validation. Deeper namespace hierarchy, replacement-history navigation, and source-message drill-down remain later work.

Acceptance: verify append-and-replay of effort overrides, legacy fallback, initial preset snapshot, and same-model fork inheritance at the fork point. Verify a different-model fork and model-menu change use the selected preset; unsupported levels never map silently; idle changes leave the current model and turn unchanged and affect only the next turn. Verify transcript replay preserves update order across compaction and forks. Check provider cache behavior as an observation, not a guaranteed outcome.

**Titles.** Background titling follows completed exchanges independently of memory's idle gate. Use bounded opening/recent conversation, excluding system handbacks, to name the concrete task. Retain saved titles; retry greetings after conversation advances. Deduplicate unchanged input, reject stale results, and notify clients on `SessionTitled`. Never change pins or memory eligibility.

`arc` exercises the protocol first; local UDS remains a desired transport. If voice resumes, `arc-voice` owns audio devices and wake/mute controls, not reasoning or durable state. Backend adapters belong in arc-core, credentials in arcd. Audio/control schemas would need their own design; the text wire is not assumed to support full-duplex audio unchanged.

**Web and mobile.** `arc-web` owns the desktop browser and touch-native PWA interface. Text conversations and jobs are implemented: browse/resume sessions, stream replies and tool activity, inspect job results, and recover after disconnection or app suspension. Show connection state; when the selected daemon is unreachable, ARC is unavailable. One host is active at a time; local interactions do not wait for the network. No second assistant, offline conversation store, replication, or automatic failover. Voice is not a prerequisite. Installed-iPhone keyboard, lifecycle, long-session performance, and app-update acceptance remain incomplete; desktop Chromium checks do not close them.

Remaining web controls and phone checks are recorded in [web development](../arc-web/docs/DEVELOPMENT.md).

**Web conversation controls.** The daemon's configured projects supply the session filter and new-conversation choices. Historical project names do not add options; their conversations remain accessible under All projects. Project context replaces the ARC label inside the composer toolbar, beside quiet model/effort controls without a separate settings row. Existing project context stays fixed. Selecting another model explicitly forks the conversation; it never changes the original pin or role defaults. Thinking lists only supported levels, applies on the next turn, and cannot change during a live turn. A recorded effort stays visible when the daemon offers no editable levels; that is read-only, not proof that the current effort is invalid. Preserve the draft through creation, effort updates, and forks.

The daemon reports session activity through status snapshots and start/stop notifications, independently of which client started work. Missing snapshots remain unknown, not proof of idle. The composer shows Cancel during work when the draft is empty; typing replaces it with Send for steering. Enter sends text, never cancellation. Echo sent steers immediately and reconcile them with durable history without duplicates or losing the original reply stream. Cancel cuts the selected turn gracefully, or stops the selected job through its supervisor. An acknowledgement is not completion: retain the working state until the stream ends or the daemon reports the session stopped. Disconnection stops observation, not execution, and never retries sends or cancellation automatically.

**Web status and jobs.** The existing plain host/connection line is clickable, not a glass pill. It shows only the host and connection state; connecting is neutral, not an error. Its details panel shows concise session context, model/effort, measured context usage, and available provider allowances with reset times and freshness. Missing readings remain unknown; stale readings stay explicit. Activity and refreshes never add temporary status rows. A local send waiting for its first text or tool activity shows a small three-dot indicator in the transcript, not the header. It disappears when output arrives or observation ends; it never implies knowledge of another client's live execution. Generic notices belong there, but unresolved-delivery recovery stays visible by the composer. Opening a job from a conversation offers a return path that restores that conversation's draft and reading position. Unrelated navigation and host switches clear that return path.

Memory notices belong in the transcript, not a new header/status row. A memory sheet exposes recent changes and full record detail, with confirmed remove and explicit undo. Memory state is host-scoped and cleared on a host switch; late replies from the previous host never enter the new view. Deploy an updated daemon before clients that use the new read/restore requests.

### 7.1 Replaceable voice backends

**Deferred indefinitely by Bogdan on October 30, 2026.** Voice is not active work or a Phase 4 exit requirement. No prototype, backend selection, or voice-schema work is scheduled. The notes below preserve the earlier design direction, not a current implementation plan.

Earlier intent: prefer natural full-duplex speech without giving the voice backend authority over ARC.

- `arc-voice` ↔ arcd voice adapter ↔ cloud/local speech backend. ARC sessions own reasoning, memory, tools, and dispatch.
- Backends handle listening, speaking, timing, and interruptions. They may acknowledge/pass requests, not execute tools, write memory, or promise unaccepted actions.
- Interrupting playback is not cancelling work. Voice begins unbound; the runner routes corrections.
- Requests, answers, corrections, and spoken wording must be durable. Define generated/played/interrupted speech before schemas; transcripts alone prove no playback. Audio retention is separate and undecided.
- Reconnect restores ARC history. Replacing voice backends never replaces the pinned reasoning model.
- Waiting runs local wake detection only. Wake/button opens audio with a cue; active follow-ups need no wake word. Stop/button/timeout closes audio; mute disables capture. Closing audio leaves sessions/jobs running; handbacks never reopen the mic. Timeout and extended-conversation mode remain prototype choices.

The earlier proposal named GPT-Live-1 as a cloud candidate, not a dependency or verified integration. Its proposed prototype would start a job, interrupt/correct it, close/reopen audio, and compare job state, speech, and history. Backend candidates and measurements would need fresh verification if voice resumes.

The earlier fallback was local ASR → ARC → local TTS if full-duplex could not preserve contracts, with whisper.cpp/Silero VAD and Kokoro as unverified starting candidates. Any future offline voice path must preserve session pins. This is deferred design, not implemented policy or a current exit requirement.

Choose the speaking voice through use, separately from writing voice. Record backend, voice ID/version/settings; local assets live under `data/`.

## 8. Observability: Perfetto

Trace LLM calls, tools, memory operations, consolidation, and jobs. Trace Antigravity process/session lifecycle, native turns and activity, and ARC MCP execution separately (§6.4); never present an observation span as proof that ARC executed an action. Role, job ID, latency, and token use diagnose live work. Richer cost attribution waits for trace evidence.

## 9. Robotics (future)

Phase 5 adds separate device MCP servers, first an ESP32 pan-tilt and later an arm. The LLM requests high-level actions; firmware owns limits, speed, and e-stop. No direct model motor control.

Design confirmation against the real actuator. UNKNOWN outcomes cannot be retried as failures (§3.1). No robotics code before Phase 5.

## 10. Security, backup, and running

- `arcd/arcd.service` is an always-on systemd user unit. SIGTERM stops cleanly; the control group kills sidecar and ACP children on any daemon exit.
- ARC-owned runtime state stays in one data directory: checkout `data/`, installed `~/.local/state/arc/`. Antigravity's harness-owned profile is external (§6.4). Installed config is `~/.config/arc/arc.toml`; arcd re-reads it while running (§4.6).
- Rustic backs up `log/` and `identity.md` with repository encryption. Exclude rebuildable index/traces, credentials, and Antigravity profiles/native state. Native sessions restore as archives unless their external continuation state remains available (§6.4).
- ARC-managed credentials use OS keychain or protected secrets storage under the data directory; Antigravity credentials stay in its harness-owned profile (§6.4). Never include credentials in log, traces, fixtures, or backups.
- Workspace tools inherit a scrubbed environment, not arcd's credentials. This does not sandbox Bash or prevent access to files the user can read (§4.3).
- Antigravity's native tools and permission rules are harness-owned (§6.4). Scrubbing its launch environment prevents daemon credential inheritance; it does not sandbox the harness or its native tools.
- WebSocket binds localhost; Tailscale supplies remote access. Configure browser origins with `allowed_origins` in `arc.toml`; the default is empty. Origin checks do not authenticate native clients.

## 11. Phases

ARC is in Phase 4. Text web/mobile access is deployed; backup/restore and installed-phone acceptance remain unfinished. Voice is deferred indefinitely.

The Antigravity backend (§6.4) is approved parallel work, not a new phase or a replacement for the remaining Phase 4 recovery and phone acceptance.

| Phase | Scope and exit |
| --- | --- |
| 0 — Scaffold | Done: crates, schemas, build/test/fmt/lint. |
| 1 — Walking skeleton | Done 2026-08-13: local chat, log/projection, streaming TUI, identity, traces; daily simple questions. |
| 2 — Memory | Done 2026-08-22: records, archive search, consolidation, review; both recall paths work on real history. |
| 3 — Development | Jobs, workspaces, roles, installation. Exit: a week of development and rebuild matching live state. |
| 3.5 — Tree | Fork, rewind, navigation. Exit: branching used naturally. |
| 3.6 — Quiet week | Done 2026-09-03. Relay failures motivated the direct door. |
| 3.7 — Direct sessions | Implemented: one runner, mid-turn messages, visible tools, event compaction, directory-selected project context, presence-gated memory. Acceptance: a week in unified sessions, real compaction without visible context loss. |
| **4 — Remote + recovery** | **Current.** Desktop web and phone PWA are built and deployed. Remaining: automated backup, restore drill, and installed-phone checks. Exit: phone session/job access and reconnect, verified restore. Voice (§7.1) is deferred indefinitely and does not gate this phase. |
| 5 — Devices | First MCP actuator and safety policy, then arm. Room satellites are clients, not device tools. Embeddings only when FTS falls short. |

## 12. Open questions

Decide when evidence or the relevant phase requires it:

### Potential memory curation and hierarchy

The [memory improvements proposal](memory-improvements.md) records the October 31,
2026 audit and approved staged direction: fixed `global`, `projects`, and `bogdan`
roots with model-managed branches, a small always-visible core, on-demand
project/personal detail, and a deeper viewer. Initial implementation covers the
extraction protections in §5.4. Proactive capture must ship with basic visibility
in both clients. Tree namespaces, branch operations, automatic context, and viewer
interaction contracts must be specified before their respective implementation.

### Potential durable tasks

A task could represent an intended outcome that survives conversations. Jobs would remain execution attempts; session checkpoints would remain temporary working context. This is a candidate for later work, not an approved subsystem or a Phase 4 requirement.

The narrow first version would use additive task events and a SQLite projection. Its fields would be title, status, optional project, notes, and links to originating sessions and jobs. Five tools would suffice: `task_create`, `task_list`, `task_read`, `task_update`, and `task_complete`. Only explicit tool calls would change tasks; the archivist would not infer them, and finishing a job would not complete one. Open tasks would stay out of automatic prompt context. Initial use would be conversational, without dedicated client UI.

Defer priorities, dependencies, recurrence, scheduling, reminders, and automatic task resumption. Keep this a personal work tracker, not the generic durable-task framework rejected by the [Pi Durable notes](prior-art-pi.md). If later evidence justifies the feature, amend the event, projection, tool, tracing, and client contracts before implementation.

### Other questions

The [Pi Durable notes](prior-art-pi.md) rank candidate improvements; they do not change current contracts.

- Consolidation timing: keep configurable idle timeout until traces justify close-triggered or continuous extraction.
- Role-specific timeouts/concurrency, especially titling vs extraction; dispatch model quality.
- Compaction threshold and summary quality on real work.
- Voice playback accounting, retention, delegation, activation timeout, pinned offline fallback, resource use (§7.1), only if voice is explicitly resumed.
- Logged identity edits only if human edits become a bottleneck.
- Embedding model if FTS proves insufficient.
- Multi-machine log sync after v1.
- Replay checkpoints when startup measurements justify them.
