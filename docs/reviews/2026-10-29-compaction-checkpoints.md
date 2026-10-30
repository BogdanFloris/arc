# ARC continuation checkpoints

## Control sheet

| Field | Value |
| --- | --- |
| Document | ARC-TR-2026-10-29-02 |
| Revision | A |
| Date | October 29, 2026 |
| Baseline | `c27ff5c7`, the first reliability batch closeout |
| Parent review | [Compaction continuation-quality review](2026-10-27-compaction-review.md) |
| Authority | `docs/DESIGN.md` §4.4 |
| Scope | Request framing, checkpoint structure and updating, synthetic evaluation corpus |
| Status | Live smoke passed; October 30 paired comparison completed, quality bar failed; slice remains open |
| Format | NASA-inspired technical closeout, not an official NASA assessment |

**The contract is implemented; the paired comparison now shows better
retention but unresolved continuation loss.** See the
[October 30 evaluation](2026-10-30-compaction-evaluation.md) for results.
The implementation checks below establish request shape, validation, bounded
repair and deterministic replay, not semantic preservation.

## Disposition register

| Item | Implemented | Still open |
| --- | --- | --- |
| CP-01 | Serialized source, explicit final checkpoint task, provenance labels, paired continuation results | Answer-side selection and exact-diagnostic accuracy |
| CP-02 | Seven sections, prior-checkpoint update instructions, validation, bounded repair, real chained outputs | Older constraints and rejections lost in the October 30 second chain |
| CP-10 | Three synthetic cases, scoring protocol, executed paired driver, safe credential route and scored outputs | Measurement performed; parent slice stays open because its quality bar failed |
| CP-03 | Existing complete-stop requirement retained for draft and repair | No new closeout claimed; covered by the first batch |

The archivist choice, thinking effort, source cutoff, recent-context retention,
32 KiB stored cap and 8 KiB literal-user-tail budget are unchanged. No fallback
model, background compaction, provider retry policy, or serialized schema was
added.

## Acceptance contract

The selected prefix becomes one serialized JSON source message followed by a
direct checkpoint task. It is not sent as an ordinary conversation to continue.
The source includes sequence/session anchors, roles, recorded message sources,
session origins, tool outcomes, truncation and partial markers. Recorded source
does not by itself establish human authorship.

For an image-capable archivist, the source message carries the images too.
Zero-based indices connect each image to its source row in flattened prefix
order. A text-only archivist receives explicit unavailable-content metadata.
The checkpoint must distinguish observed image content from missing pixels.
There is no model switch to accommodate an attachment.

The checkpoint has seven ordered, nonempty sections:

1. Goal and current request.
2. Constraints and corrections.
3. Decisions, distinguishing approved, proposed and rejected.
4. Work state, distinguishing completed, active and blocked.
5. Evidence, distinguishing verified, reported and untested.
6. Next actions.
7. Files, jobs and archive anchors.

An earlier checkpoint is separate source data, with its covered sequence and
model provenance. Update instructions retain valid constraints and rejected
decisions, apply corrections and remove completed items from next actions.
Provider replay labels both old and new checkpoints as model-generated context.
Historical checkpoint bodies are not revalidated, regenerated or rewritten.

The projection now uses an explicit in-memory `MessageRow::Checkpoint` variant.
This avoids identifying a summary by an empty turn id and model source, which
could also describe an ordinary model-written message. It does not change the
log, SQLite schema or client history formats.

Only a completed, nonempty draft can enter the single repair. Repair receives
the bounded UTF-8 draft, validation problem and remaining byte limit; never the
source transcript or images. An invalid repair appends no compaction. Repair
can arrange or shorten existing facts; it cannot recover omitted evidence.

## Verification sheet

| Scenario | Evidence |
| --- | --- |
| Source versus instructions | Serialized JSON preserves embedded quotes/instructions; final task remains separate; no live tool calls |
| Provenance | Roles, model/system sources, job origin and unknown values remain distinct |
| Image forwarding | Fake capable archivist receives ordered bytes from non-adjacent source rows; text-only provider gets unavailable metadata |
| Checkpoint update | Prior summary is a separate block; repeated engine compaction feeds its own stored checkpoint forward |
| Structure | Missing, empty, reordered, duplicated and extra sections fail; a fluent status report is not a checkpoint |
| Byte cap | Complete stored checkpoint, including the literal user tail, counts toward 32 KiB |
| Bounded repair | Structural and size problems get at most one draft-only repair; images and source text are not resent |
| Incomplete generation | Existing measured/unmeasured stop and stream-cut tests continue to reject draft and repair |
| Failure isolation | Empty draft or invalid repair leaves live and reopened contexts unchanged; no `SessionCompacted` |
| Historical compatibility | Unstructured old summary still replays and enters the prior-checkpoint block |
| Forks and thinking | Before/after forks choose the correct summary; Codex effort-update positions survive replay |
| Original user tail | Whole original messages retained; partial and model/system-source rows excluded |

Final integration checks:

| Command | Result |
| --- | --- |
| `nix develop --offline -c just fmt` | Passed |
| `nix develop --offline -c just lint` | Passed; no Rust warnings |
| `nix develop --offline -c just test` | Passed, 719 tests |

Breakdown: TUI 133, core 469, protocol 21, daemon 96. Full test log:
`target/test-logs/20261029T172236Z-4r_qwhqx.log`. Nix's dirty-tree notice is not
a compiler warning.

An independent read-only review checked the production request, image routing,
repair, fork/replay and thinking-update paths. No code blockers remain.
The synthetic corpus also checks exact provenance quotes; those checks do not
prove the associated semantic claims.

## Commit register

| Commit | Purpose |
| --- | --- |
| `f91791c2` | Amend the continuation-checkpoint contract |
| `d318112a` | Implement v4 framing, validation, replay and regression corpus |

## Evaluation and operational limits at initial closeout

The [evaluation protocol](../compaction-evaluation.md) describes the fixed
synthetic sources, same-model pairing and factual continuation rubric. It does
not contain a runnable provider driver. The `v3` system prompt remains available
for that comparison; its baseline transcript shaping must mirror the historical
baseline, not the new checkpoint wrapper.

No live evaluation calls were made. Config inspection found archivist choices
`luna` (Codex, `gpt-6-luna`, high thinking) and `deepseek-flash`
(OpenAI-compatible). This is configuration, not verification of the live
daemon's event-selected choice. No selection was changed.

Codex's token store refreshes and writes credentials. Running a second process
against that store may race the daemon and invalidate its refresh credential.
The evaluation needs a verified read-only access-token route or a deliberately
stopped daemon; neither was introduced here. Switching to the keyed alternative
would not constitute a production-archivist comparison.

No daemon restart, installation, production checkpoint rewrite, live compatibility
check or latency/retention measurement was performed. Do not close CP-01/02/10
on section headings and scripted summaries alone.

Source metadata adds prompt overhead; its token and latency costs are unmeasured.
This slice does not add a token-budgeted cutoff or overflow recovery.

## October 29 live follow-up and client-history fix

After deployment, one synthetic abandoned branch passed two v4 compactions and
a continuation probe. The active archivist was `deepseek-v4.1-flash`, not the
configured Codex alternative; continuation used the session's pinned
`gpt-6.1-sol`. Neither selection changed. The probe retained the early constraint,
rejected proposal, corrected path, exact error, unverified repair, active job,
later completion update and next action. The old facts were absent from the
literal user tail. This is a text-only smoke test, not a paired v3/v4 comparison.
Artifacts: `target/compact-smoke/20261029/report.json`.

The smoke test also exposed a missed pre-existing defect:
`Reader::transcript`, used by `FetchHistory`, returned compacted model context.
The original message events were intact, but client history replaced covered
turns with the checkpoint. The prior review did not test this reader path.

Client history now reads original lineage without applying compactions.
Model context still uses the compacted lineage. No schema change, index rebuild,
or history migration is needed. Existing covered turns become visible when
clients refetch history after deploying the fix.

The new regression failed before the fix and passes after it. It checks original
messages, image markers, tool calls/results and sequence numbers across parent
and child compactions, forks before/after a checkpoint, fresh replay and reopening.
It separately checks that model context still uses the appropriate checkpoint.

For this fix, `just fmt`, warning-free `just lint` and all **720 Rust tests**
passed under `nix develop --offline`. Breakdown: TUI 133, core 470, protocol 21,
daemon 96. Full log: `target/test-logs/20261029T181649Z-jiyjqgs2.log`.
The history fix has not been installed or verified against a restarted daemon.
