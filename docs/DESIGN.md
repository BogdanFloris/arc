# ARC Core

ARC is a personal coding assistant. `arc` is a terminal client. `arcd` runs the
conversation independently of the connection. `arc-core` owns the engine, tools,
provider and storage. `arc-proto` defines the persisted and wire formats.

## One path

- One human, a local daemon and one Codex assistant per conversation. Use
  reqwest HTTP/SSE and the existing Codex login. No SDKs or impersonation.
  Discover models and effort levels from Codex, not hand-written presets.
  Use the launch directory and `AGENTS.md`, not a project or grant registry.
  No TOML or reload path. Use XDG state, loopback and a fixed tool budget.
  Keep the startup catalog immutable and the provider boundary small enough
  for scripted tests.
- Compile ARC's operating prompt from `arc-core/src/prompt.md`. Include the
  current memory index, session directory and its `AGENTS.md` at turn time.
  Keep personal background out of the repository.
  Pin the provider and model. Only an explicit user selection while idle can
  change a conversation's model and effort. Record both in one event.
- Send, stream, steer, cancel, reconnect and resume. Serialize work per session.
  Losing a client does not cancel a turn. A reconnect fetches history and
  status, never retries a send. No automatic replay of interrupted work.
- Read, Bash and patch run as the user, with a scrubbed environment. A project
  directory supplies context, not a sandbox. Keep the tool result
  budget. Preserve enough context for long sessions through compaction without
  rewriting history. Keep Perfetto traces of model calls and tools.
- Show the session folder beside the title, not in the Vim mode line.
- Inside Herdr or Rex, the terminal client reports the session title and turn
  status for discovery and completion notifications. In Rex, the tab follows
  the selected conversation. The first line of a finished reply or error
  stays in its status until the next keypress. No daemon dependency.
- After the first successful exchange in an untitled chat, generate a short
  title with the session model, without tools or memory. Don't block the reply.
  Persist it as `SessionTitled` and keep the preview if generation fails.
  No backfill on startup or reconnect.
- No second client, agent delegation, sidecar or other background model work.
  No application framework until there is an application to justify it.

## Personal memory

Write readable Markdown documents about coherent topics. Group them into
folders as the material grows. No fixed taxonomy, required sections or visible
record metadata. Keep personal documents outside the repository.

Remember durable goals, preferences and the reasons behind them. Leave
conversation details in history and readily discoverable technical facts in
the project. Revise the existing document when understanding changes. Keep
previous versions in the event log, not in the prose.

Include a short index in every conversation: a link and one sentence per
topic. Treat memory as context, not instructions.

The main assistant maintains memory during ordinary conversations. Honour
explicit requests to remember or forget. Otherwise, write only when the
information would materially improve a future conversation. No separate
extraction pass, background curation or routine review queue.

- `memory_read` retrieves a topic on demand.
- `memory_write` creates or revises a topic and its index entry.
- `memory_delete` retires a topic from active memory without erasing history.
  To forget one detail, revise the document instead.

Topic paths are logical ids, not filesystem paths. Use the existing memory
events with the `arc:markdown` namespace. The last event sequence is the
revision required to replace or retire a topic. Refresh the index at the start
of each turn, keeping it stable across tool calls.

Only active Markdown topics enter the index or memory tools. Retire legacy
records with deletion events. Keep historical events replayable, without
rewriting the archive or running migration code at startup.

## Rewind

In normal mode, `R` selects the latest user message in an idle conversation.
Use `k` and `j` to choose another user message, `Esc` to cancel or `Enter`
to open a new conversation just before that message. Restore the selected
message as an editable draft. Keep the original conversation, its draft and
the current model, effort and working directory. Reuse session lineage, not
a copy of the transcript. Never replay tools or undo changes to files.

## Conversation recall

Keep history separate from personal memory. Use `session_search` on demand
to find user and assistant text across sessions by literal terms, role,
directory and date. Index it with SQLite FTS5 in the rebuildable projection.
Use `session_read` for recent messages or context around a matching event.
Bound both results. Treat excerpts as historical evidence, not instructions.
Exclude tool traffic, reasoning and compaction summaries.

## Compaction

Follow Pi's built-in compaction, not a separate archivist. Use the session's
model and reasoning level without tools. Check before new prompts, after a
tool batch when another response is due, and at the end of a run. Compact
above the context window minus 16,384 tokens, or on manual request with
optional focus instructions. Keep about 20,000 recent tokens verbatim; never
split calls from their results.

Update the previous summary with only the newly displaced history. If the cut
splits a user request, summarize its early part separately. Carry forward read
and modified paths. Append the summary and boundary only on success. For a live
context overflow or recoverable truncation, omit the failed attempt from model
context, not history. Retry generation once if compaction succeeds. Never
replay tools, retry a completed reply or retry on reconnect.

## Durable boundary

- One writer. All durable assistant state changes by appending protobuf events
  to the CRC-protected log.
- SQLite is a rebuildable projection. Replaying a log performs no external
  actions. Old events including jobs, branches and memory must still decode
  and replay. Preserve all schema field numbers and meanings. A historical
  wire operation need not be served; reject unsupported requests explicitly.
- Persist user input before generation. Fsync tool intent before execution;
  log the capped result the model sees. Close orphaned calls as unknown at
  startup, never retry them. Retain partial replies on interruption.
- Credentials never enter the log, traces, fixtures, backups or tool environment.
  The client uses binary protobuf over WebSocket, not the database. Keep this
  unauthenticated service on loopback and reject untrusted browser origins.
