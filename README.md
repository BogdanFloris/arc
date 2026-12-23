# ARC

A personal coding assistant for the terminal. `arcd` owns conversations and
runs tools. `arc` connects over loopback. Closing the terminal leaves the turn
running; reconnect to read the result.

## Run from source

```sh
nix develop
just build
target/debug/arcd login codex   # only if you haven't signed in
target/debug/arcd models        # verify discovery before starting or replacing the daemon
target/debug/arcd run
```

In another terminal, run `~/arc/target/debug/arc` from the directory you want
to work in. ARC reads that directory's `AGENTS.md`. Tools run as your user,
not in a sandbox. Run only one daemon per data directory.

Press Esc for normal mode, `?` for help, Ctrl-P for sessions and `Tab` or `:model`
to change models. Use `j/k` for model, `h/l` for thinking, Enter to apply.
New sessions use the last model you selected. The daemon loads models and reasoning levels
from Codex at startup. No project registry or model configuration is needed.

`arcd` reads no config file. It listens on `127.0.0.1:8787` and caps tool results
at 32 KiB. State lives in `$XDG_STATE_HOME/arc` or `~/.local/state/arc`. The event log
is authoritative. SQLite is a rebuildable index. ARC compiles its
[operating prompt](arc-core/src/prompt.md) into the binary.

ARC keeps personal memory as Markdown topics in the event log. Paths such as
`learning/music.md` name topics, not files on disk. Ask ARC to show, remember
or forget something. Forgetting removes it from active memory, not archive
history. Legacy records are read-only. See [the design](docs/DESIGN.md).
