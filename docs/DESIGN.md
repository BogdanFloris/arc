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
- Compile ARC's operating prompt from `arc-core/src/prompt.md`. Append the
  read-only memory index at startup and the session directory and its
  `AGENTS.md` at turn time. Keep personal background out of the repository.
  Pin the provider and model. Only an explicit user selection while idle can
  change a conversation's model and effort. Record both in one event.
- Send, stream, steer, cancel, reconnect and resume. Serialize work per session.
  Losing a client does not cancel a turn. A reconnect fetches history and
  status, never retries a send. No automatic replay of interrupted work.
- Read, Bash and patch run as the user, with a scrubbed environment. A project
  directory supplies context, not a sandbox. Keep the tool result
  budget. Preserve enough context for long sessions through compaction without
  rewriting history. Keep Perfetto traces of model calls and tools.
- Inside Herdr, the terminal client reports its pane, session title and turn
  status for discovery and completion notifications. No daemon dependency.
- No second client, agent delegation, sidecar,
  automatic titles, memory curation or background model work. No new memory
  format or migration. Only the active record index enters the prompt;
  `memory_read` retrieves a record by id. The archive stays intact. No application
  framework until there is an application to justify it.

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
