# Providers

[DESIGN §6](DESIGN.md#6-providers) defines roles and session pinning.
This file records configuration and measurements, not a live price or terms feed.

## 1. Principles

1. **No vendor lock-in.** Completion providers sit behind `Provider`; the Antigravity agent has a separate session adapter (§6.4 of DESIGN). Voice backends are replaceable adapters.
2. **ToS-clean only.** Use API keys or subscriptions explicitly open to third-party tools. No whitelist workarounds or consumer OAuth by default.

   **Codex exception, decided 2026-09-06:** permit ChatGPT-plan OAuth through Codex, based on OpenAI's public endorsement of third-party harnesses and named support for pi, OpenCode, Cline, and OpenClaw. This decision does not extend to Anthropic or Google. Public endorsement is not a permanent terms guarantee: keep the exception revocable behind `Provider`, and review it when OpenAI's position changes.

   **Official Antigravity harness, decided 2026-11-26:** permit Gemini access by acting as an honestly identified ACP client of the unmodified official `agy acp` binary. The harness, not ARC, owns authentication and Google requests. This is not a Google consumer-OAuth exception for ARC, permission to extract tokens, a private-endpoint gateway, or permission to impersonate an allow-listed editor. Use Google's supported ACP path; do not wrap headless print mode. Initial scope is direct human-started Gemini conversations, not ARC workers or background passes. This is a rollout limit, not a blanket interpretation of Google's terms. Re-evaluate when supported access or terms change.
3. **Route by role, not difficulty.** Models are configured, not chosen by a runtime classifier.
4. **Keep prefixes stable.** Long sessions are dominated by cache reads. Pin models; render identity/index first and put volatile context after them.
5. **Measure cost per completed task**, not price per token.
6. **Allow-list models.** Unknown models fail closed.

## 2. Roles

| Role | Optimize for |
| --- | --- |
| assistant | All interactive sessions. |
| executor | Cost per completed delegated task. |
| archivist | Extraction/compaction quality and bulk cost. |

## 3. Recorded configuration — 2026-09-25

Live configuration is `~/.config/arc/arc.toml`. Durable role selections can override these configured defaults for new sessions; open sessions keep their pins.

| Role | Default preset | Access |
| --- | --- | --- |
| assistant | astra | Codex |
| executor | sol | Codex |
| archivist | luna | Codex |

Compaction uses the selected archivist. Only oversized summaries get one bounded shrink call; empty text or failed repair fails visibly, without fallback to the session model. See DESIGN §4.4.

The local llama.cpp configuration remains available but no configured role uses it, so this configuration starts no sidecar.

### Configuration rules

Interactive development and workers select independently. With presets already declared:

```toml
[roles.assistant]
choices = ["astra", "sol"]

[roles.executor]
choices = ["sol", "astra"]
```

First choice is default until a durable role selection overrides it. The session model menu creates/forks under a preset; changing the role default is a separate action. Historical code sessions cannot be opened or forked.

Codex defaults to `read`, `bash`, `apply_patch`; other completion providers to `read`, `bash`, `edit`, `write`. Presets and inline roles may override with `editing = "patch"` or `"replacement"`. The editing interface is pinned at creation too. Antigravity instead owns its native tools and permissions; its ARC bridge exposes only memory/archive tools, not another workspace toolset.

## 4. Provider-specific operation

**Completion integrity.** OpenAI-compatible endpoints must report a finish
reason. `[DONE]` alone is incomplete: text is partial and that completion's
tool requests never run. All providers must report a completed stop before
compaction, memory extraction or titling can accept their output.

**Codex.** `provider = "codex"`; `key` names the credential under `data/secrets/`. Run `arcd login codex` for device-code login, then restart the daemon after a fresh login. Refresh updates the credential in place. Responses use `store: false`; encrypted reasoning is preserved in tool-call roundtrip bytes. Requests carry ARC's session ID in `session-id`, the header codex-rs uses for the ChatGPT backend's prompt-cache affinity, and in `thread-id`, which codex-rs populates from its own thread identity. `thinking` maps to reasoning effort with `low` as floor; `default` omits it. Usage-limit errors report reset times. The plan meters rolling allowance windows, not token dollars.

```toml
[roles.executor]
provider       = "codex"
model          = "gpt-5.6-sol"
key            = "codex"
thinking       = "medium"
context_window = 272000
```

**OpenAI-compatible / OpenCode Go.** Configure the base endpoint without `/v1`; arcd appends `/v1/chat/completions`. Go uses bare model IDs. From the 2026-09-06 integration, requests carry ARC's session ID as `x-opencode-session` and identify as `arc/<version>`. Turns, compaction, titles, and extraction keep the source session ID stable across calls/restarts; probes supply their own conversation ID. DeepSeek's seed range is `[0, 2^63)`, so serialization masks the unsigned seed's top bit. The exact `https://opencode.ai/zen/go` endpoint also fetches plan allowance from `/zen/go/v1/usage`; the rolling, weekly, and monthly windows appear in session status. Other OpenAI-compatible endpoints do not fetch account allowance. This is Go plan usage, not Zen prepaid balance.

The thinking picker offers `default`, `low`, `medium`, and `high` for every OpenAI-compatible model. Measured 2026-10-06 against Go's models: `low`, `medium`, and `high` are accepted everywhere, while `none` is rejected by GLM-5.3, GLM-5.2, Kimi K2.7 Code, and Space Bunny, and GLM-5.3-Flash sometimes ignored it, thought anyway, or answered 400; `minimal` is rejected by GLM and MiMo-V2.6-Pro, and `xhigh`/`max` by MiMo and Qwen3.7 Plus. `default` omits `reasoning_effort`, which leaves the model's own default in place — thinking on, near `medium`, for the Go models measured. A `[models.*]` preset may still set `thinking` to a level outside the offered list; the picker then shows that level as current without offering it.

**Shared web fallback.** Non-archivist OpenCode Go sessions get `web_search` and `web_fetch`, backed by Exa's MCP endpoint with keyless, rate-limited access. Codex and Gemini keep their existing provider-native search paths without shared tools. Requests send ARC's `User-Agent`, a search `objective` alongside `query`, and `urls` for fetch. See [Exa MCP](https://exa.ai/docs/get-started/exa-mcp).

Go spillover can use prepaid Zen credit; keep auto-reload off to preserve a hard spending ceiling. Recheck caps and retention before returning to it as the default. The earlier configuration excluded Muse Spark for training on traffic and Grok/Luna for 30-day retention; that was a dated plan policy, not a current provider-wide claim.

**Gemini direct API.** Direct API key. This remains separate from Antigravity and never serves as its silent fallback. The August measurements below informed the old chat choice; do not assume those capabilities or rates apply to another model.

**Antigravity — approved design, not implemented.** Use the genuine official ACP harness under [DESIGN §6.4](DESIGN.md#64-antigravity-session-backend). ARC owns the archive and model pin; the harness owns native execution and active context. Native tool notifications do not satisfy ARC's fsync-before-execution guarantee, and native continuation cannot be rebuilt from ARC's log alone. Initial support excludes jobs, automatic native turns, fork/rewind/import, and ARC compaction. ARC-owned MCP tools retain the ordinary durable execution guarantees.

The [2026-11-26 probe](antigravity-probe.md) used `agy 1.5.13` with ARC's own client identity and cached personal-account sign-in. Gemini replies, model/effort controls, system append, MCP, cancellation, and resume worked. Resume reset the selected model/effort to native defaults: reapply and verify both before generation. The probe did not establish paid allowance consumption or remaining quota. Models and effort choices must come from the live capability/configuration responses intersected with ARC's configured allow-list, not this dated report.

Antigravity executable/profile settings are restart-only; model menus remain live without replacing native processes. Credentials and native session stores remain harness-owned and excluded from ARC backups. Sign in through the official CLI; ARC never reads or refreshes the credentials itself. Missing native state leaves a readable archive, not permission to silently start a replacement conversation.

## 5. Historical measurements

The earlier budget target was under $50/month: Go workers, Gemini chat, local Qwen archivist. That stack is no longer the recorded configuration above.

Measured 2026-08-26–28, from durable turn usage (archivist from spans). Two days included an unusual 31-minute arena turn; this is calibration, not a steady-state monthly forecast.

| Role/model then | Turns/calls | Input | Output | Latency avg/max |
| --- | --- | --- | --- | --- |
| Executor, GLM-5.3-Flash on Go | 28 | 13.4M | 211k | 244s / 1837s |
| Chat, Gemini 3.6 Flash minimal | 45 | 228k | 7.0k | 3.1s / 7.5s |
| Archivist, local Qwen3-8B | 34 on August 28 | 24.3k | 214 | unmeasured here |

Executor steps showed about 99% cached input in spans/journal; the projection totals did not store the cached share. Provider dashboards remain the authority for actual charges. The old Claude workload was about 4.4M input, 19M output, and 640M cache-read tokens/month; extrapolating that output volume to ARC proved too high.

**Gemini probe, 2026-08-24:** five runs gave 28–33 output tokens on 3.6 `minimal`, 31–337 on 3.7 `low`, and 334–410 on 3.6 `low`. `minimal` was unsupported on 3.7 in the tested paths. Thinking was billed but not streamed; use `total_tokens - prompt_tokens`, not just `completion_tokens`, when accounting for it. These results supported low-latency chat, not a blanket recommendation for today's model lineup.

**Codex cache affinity, 2026-10-17:** one 11-call `gpt-6.1-sol` session after `session-id`/`thread-id` were added cached 0.547 of its billed input (median 0.523, retention ≥0.9 on 3 of 10 calls). The 30-day baseline before the headers was 0.540 aggregate, 0.600 median, retention ≥0.9 on 34% of calls. The two are not distinguishable; affinity headers alone are not a demonstrated fix, and a larger sample is needed to rule out a moderate gain. `cached_tokens` still recurs at 3712 and plateaus near 29k on prompts up to 56k. Re-measure once a few days of ordinary sessions accumulate, then revert the headers if the aggregate stays near 0.54. The split by provider matters — the codex and openai lines differ by more than 0.4 and blending them once produced a wrong number:

```sh
journalctl --user -u arcd --since "-7 days" --no-pager | grep "prompt cache hit" \
  | sed -E 's/.*provider::([a-z]+)::stream.*cached_tokens=([0-9]+) counter.prompt_tokens=([0-9]+)/\1 \2 \3/' \
  | awk '{by[$1]+=$2; tot[$1]+=$3} END {for (p in by) print p, by[p]/tot[p]}'
```

## 6. Rejected options

Revisit when the reason changes, not because the old price table looks attractive.

| Option | Reason |
| --- | --- |
| Claude/Gemini consumer OAuth implemented by ARC | No approved exception under principle 2. Official Antigravity-owned sign-in is distinct. |
| Antigravity private-endpoint gateway or app impersonation | Still rejected. Official ACP driving the real harness is the approved alternative. |
| Approved-tool-only coding plans outside a supported client path | No whitelist workarounds. Use an explicitly supported integration, not a fake client identity. |
| Unexplained flat-rate resellers | Trust, retention, and quantization uncertainty. |
| Kimi as the old Go default | Measured/planned token consumption exceeded that budget; escalation only. |
| Reproducing the old Claude subscription at API rates | Subscription subsidy made the price comparison unrealistic. |

The former blanket rejection of speech-to-speech was superseded by the design notes in DESIGN §7.1. Voice was deferred indefinitely on October 30, 2026; no prototype or provider selection is active.

## 7. Review triggers

- Any change to ChatGPT-plan third-party harness permission: re-evaluate principle 2.
- Any change to official Antigravity ACP access, subscription terms, native context behavior, or the probed system-append extension; rerun the relevant acceptance checks before enabling a changed harness.
- Provider terms, retention, pricing, or allowance changes; first rate-limit/spend problem on a real task.
- Reusing Go/DeepSeek: the recorded zero-retention agreement expired August 31, 2026; successor terms are not established by this file.
- The previously recorded Gemini price change on January 1, 2027, if Gemini returns to the stack; verify rather than rely on the old estimate.
- A representative week of completed-task measurements, or a GPU upgrade that makes local workers worth retesting.

## 8. Implementation boundaries

Role labels, stable prefixes, model allow-lists, explicit provider failures, and pinned sessions are current requirements. Do not revive old plans for automatic model failover or model-authored job budgets: DESIGN governs those decisions.
