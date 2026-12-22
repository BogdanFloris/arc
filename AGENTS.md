# ARC

`docs/DESIGN.md` is authoritative. Raise conflicts and update the design first.
Keep the core small. Write plain English and explain only non-obvious decisions.

- `arc-proto` owns protobuf formats. Changes must be additive. Never reuse tags.
- `arc-core` owns the log, projections, sessions, tools and Codex HTTP/SSE.
- `arcd` wires the engine to a loopback WebSocket and supervises live turns.
- `arc` is the terminal client. It talks to the daemon, never SQLite.

Durable changes are events. Preserve deterministic, side-effect-free replay of
old logs. Test replay with synthetic data. Never edit the identity file. Keep
credentials out of logs, traces, tools, backups and fixtures. Trace model calls,
tools and memory operations. Never silently change a session's provider or model.

Use `nix develop` and `just build`, `just fmt`, `just lint`, `just test`.
Keep lint clean. Prefer focused end-to-end checks over adding unit tests.
Test summaries point to full logs under `target/test-logs/`.
For UI changes inspect a rendered `App` with `rendered` and `plain_text` in
`arc/src/ui.rs` tests and show the affected frame. Use
`ARC_TEST_PASSTHROUGH=1 just test -p arc <filter> -- --nocapture`.

Use `jj`, never Git write commands. The working copy is shared. Only commit
when asked, and only the relevant paths. Keep schema commits separate. Do not
install, deploy or restart the daemon without approval.
