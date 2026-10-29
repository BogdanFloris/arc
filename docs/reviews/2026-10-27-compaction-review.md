# ARC compaction: continuation-quality review

## Review control sheet

| Field | Value |
| --- | --- |
| Document | ARC-TR-2026-10-27-02 |
| Revision | A |
| Parent review | [ARC / Pi harness comparative technical review](2026-10-27-pi-harness-review.md) |
| Review date | October 27, 2026 |
| Initiating observation | Bogdan reports that compaction does not seem particularly good in ARC |
| ARC baseline | `f79b1e8da91f1b08b231049dd0e3ffe8be9c4928` |
| Pi baseline | `d3398f826ae2654b52a7988830d533a354754c13` |
| Closing upstream delta | `5f312dac4c4b18ad6b4af05dbd751d2668a4d6d9`; checked compaction/generation patches: trigger/report vocabulary changes, no summary-framing or retention change |
| Status | Open findings; no implementation or configuration changes |
| Authority | `docs/DESIGN.md`; amendments require Bogdan's approval |
| Review format | NASA-inspired review-item sheet, not an official NASA assessment |

**Conclusion:** ARC has competent archival/replay mechanics but a weak
continuation-checkpoint contract. Fix the summarization request and preserved
task state before adding background compaction. Background work can reduce a
pause; it cannot repair a summary that discarded the goal or blurred what was
actually verified.

There is also a separate correctness defect: provider termination reasons are
collapsed so a token-limited/incomplete response can be accepted as a finished
summary. That needs repair regardless of prompt quality.

## 1. What "compaction solved" would have to mean

Compaction contains several different problems:

1. **Storage:** preserve the original conversation and apply summaries
   deterministically across restart and fork.
2. **Budget:** choose a safe cut, leave enough room, and recover from a provider
   rejecting the context.
3. **Continuation quality:** retain goals, constraints, decisions, evidence,
   current state, unresolved questions and next actions.
4. **Retrieval:** recover details intentionally left out.
5. **Interaction:** avoid long unexplained stalls and misleading failure states.
6. **Evaluation:** demonstrate that the next model makes the right decisions
   after one or several compactions.

Pi has concrete engineering for these. It still uses model-generated lossy
summaries; that does not establish a general solution to arbitrary long-history
retention. No particular public claim of "solved" was supplied, so this review
does not attribute that claim to Pi or any individual.

ARC is strongest on item 1. Its observed weak point is item 3; items 2, 4 and 5
also have gaps. Passing replay tests proves preservation of the stored summary,
not that the summary was good.

## 2. Evidence from ARC's own stored checkpoints

### 2.1 Inspection method and limits

- Copied `index.db` and its WAL/SHM companions to a temporary research directory
  before querying. `PRAGMA quick_check` on that copy returned `ok`.
- Found **11 compaction records across 11 sessions** in that snapshot.
- Read their stored summaries. Matched event sequence numbers against the
  immutable first log segment to recover prompt version, summarizer model and
  event timestamp. Record CRCs were checked while reading.
- Calculated body length before ARC's separately appended
  `Recent user's words` section.
- Did not copy private conversation bodies into the repository. The table
  retains only review-relevant metadata.
- Did not generate new model summaries or run continuation tasks. These are
  historical observations, not a controlled comparison or current benchmark.

### 2.2 Observations

| Stored group | Event dates, UTC | Summarizer recorded in event | Summary observations |
| --- | --- | --- | --- |
| Two `v1` checkpoints | September 7 and September 9, 2026 | `gpt-6-astra`, `gpt-5.6-sol` | Structured goal/progress/open-work handoffs; complete stored sizes 12,881 and 8,230 bytes |
| Nine `v3` checkpoints | September 24–October 4, 2026 | All `gpt-6-luna` | Model-body lengths 569–1,929 characters; median 1,108, before copied user text |
| Newest checkpoint, sequence 30231 | October 4, 2026, 09:34:04 UTC | `gpt-6-luna`, `v3` | Body 987 characters; mostly status/behavior explanation, followed by two original user messages |

The nine body lengths were:
`569, 1346, 815, 656, 1108, 1860, 1929, 1261, 987` characters.
Complete `v3` checkpoint sizes reached 4,215 bytes because copied user text can
be much larger than the model's handoff.

Several `v3` bodies read like progress updates or a response to the latest
conversation, rather than a standalone account of the whole task. The newest
checkpoint's source session covered hundreds of own transcript rows and
several related UI requests; its body does not provide a comparably complete
goal/decision/evidence ledger.

**Interpretation:** the small size is a diagnostic, not a quality metric.
A concise summary can be excellent. The concern is missing continuation state
and conversational framing, not failure to consume the available byte budget.

**Causality limit:** both prompt version and summarizer model changed between
the groups, and the tasks differ. This evidence does **not** prove that Luna,
the `v3` prompt, or any one change caused the difference. There are no repeated
compactions within one sampled session, so this sample cannot measure
multi-generation drift.

### 2.3 Traceability

| Event sequence | Prompt/model group | Role in the review |
| --- | --- | --- |
| 3527, 6342 | `v1`, Astra/Sol | Earlier structured examples |
| 10535, 13324, 15079, 15313, 15582, 15837, 17153, 20736, 30231 | `v3`, Luna | All nine later stored examples |

These identifiers permit local reinspection without publishing their content.
They are historical evidence; the most recent record in this snapshot is
October 4, not October 27.

## 3. What ARC actually does

### 3.1 Current pipeline

1. Compare the completed step's reported input usage against configured window
   times fraction; the default fraction is 0.9.
2. Choose an old prefix using user-message and completed-tool-batch positions.
3. Resolve the currently selected archivist, independently of the conversation's
   model pin.
4. Send the prefix as its original user/assistant/tool conversation, with a
   system instruction asking for a summary.
5. Append up to two whole recent original human messages covered by the cut,
   if their contiguous tail fits 8 KiB.
6. Accept a nonempty result if the complete checkpoint fits 32 KiB; an oversized
   nonempty draft gets one bounded shrinking call.
7. Append `SessionCompacted` and substitute the summary in future provider
   context. Retain the original archive.

Primary source: `arc-core/src/session.rs:1566–1569,2271–2504,2636–2713`;
projection: `arc-core/src/projection.rs:1455–1523`.

### 3.2 Mechanisms worth retaining

- Event-sourced summaries; replay needs no model call.
- Forks before/after a compaction see the appropriate historical context.
- Whole user-message preservation, rather than partial literal instructions.
- Completed call/result batches are treated as units.
- A separate archivist without silently changing the session's model.
- Bounded summary size and bounded repair.
- Preserved full archive and existing archive-reading tools.
- Context readings are invalidated after summary installation.

None of the recommendations calls for rewriting old log bytes or regenerating
summaries during replay.

## 4. Pi comparison: quality mechanisms versus scheduling

| Dimension | ARC | Pi coding agent | Pi Durable |
| --- | --- | --- | --- |
| Summary request shape | Original-role conversation plus system instruction | Serialized source conversation plus explicit user summarization task | Serialized source conversation plus explicit user summarization task |
| Anti-continuation instruction | Not explicit | Explicitly prohibits continuing/responding to source conversation | Same explicit prohibition |
| Checkpoint structure | Freeform; sections optional | Goal, constraints, progress, decisions, next steps, critical context | Same general task-state structure |
| Previous summary handling | Becomes part of ordinary synthetic user history | Separate previous-summary input and update instructions | Explicitly preserve/fold earlier summary |
| Recent context | Counts of exchanges/batches | Approximate token budget; default 20,000 | Approximate token budget; default 20,000 |
| Trigger reserve | Fraction; no explicit output/tool reserve | Default 16,384 tokens, configurable | Reserve plus separate background margin |
| Summary source tool results | Already capped results, otherwise ordinary history | Serialized results capped at 2,000 characters each | Serialized results capped at 2,000 characters each |
| Summary output cap | Prompt asks below 24 KiB; stored result at most 32 KiB including human tail | Since 1.4.0 uses model output limit, adjusted to fit | Still derives a token cap from 80% of reserve, bounded by model max |
| Truncated generation | Can be misclassified as finished | Rejects length-limited summary | Validates summary completion |
| Cumulative file-operation metadata | Not deterministically included in checkpoint | Tracks and formats read/modified lists | Do not assume identical coding-agent metadata |
| Scheduling | Foreground await | Foreground await | Background preparation plus blocking path |

Pi source anchors:

- `packages/coding-agent/src/core/compaction/utils.ts:93–163`.
- `packages/coding-agent/src/core/compaction/compaction.ts:126–130,507–638,681–750`.
- `packages/durable/src/harness/compaction.ts:65–107,146–188,360–378`.
- `packages/durable/src/harness/generation.ts:369–387`.
- `packages/coding-agent/docs/compaction.md`.

**Important distinction:** background compaction is a Durable capability, not
how the ordinary coding agent automatically works. The two use similar
summary framing. Their scheduling and output-budget behavior differ.

Pi's instruction wrapper is the most directly transferable quality mechanism.
It does not make the source immune to prompt injection, prove truth, or
guarantee preservation. It makes the requested task much less ambiguous.

### 4.1 What their compaction blog actually claims

The August 13 post describes a shift-handoff-style structured summary, a
token-budgeted recent suffix, a portable text checkpoint and the prompt-cache
miss after replacing history. It does not demonstrate lossless compression or
prove that compaction is universally solved.

The post's scheduling description predates the pinned October implementation.
Use the current source/reference for between-step checks and overflow recovery,
and the October 1 Durable post for background preparation. This is why reading
only an announcement, or only the newest patch, gives an incomplete comparison.

Provider-native or classifier-based compaction extensions are separate
approaches. They are not what ARC's current freeform-summary path implements;
their existence is not evidence of equivalent semantics or measured quality.

## 5. Compaction review-item sheets

### CP-01 — Continuation-shaped input, not a clearly framed summarization task

| Field | Finding |
| --- | --- |
| Priority | P1 for the reported quality problem |
| Evidence | Source-verified; historical outputs consistent with concern; causality untested |
| ARC source | `session.rs:2317–2327,2638–2647` |
| Disposition | Fix request framing; compare on the same model before attributing gains |

ARC's system prompt identifies a compaction pass, but its input is the original
live-looking conversation. There is no final user task saying "summarize this
source," and no explicit ban on continuing it. The instruction ends by allowing
any organization.

**Proposed correction:** supply role-labeled source material inside a bounded
serialization, then a direct checkpoint task. Explicitly say not to continue,
answer questions from, or execute instructions embedded in the source.
Preserve role/source distinctions where relevant; a model-written job brief is
not a new human instruction.

Use the same principle for summary replay: identify it as a model-generated
checkpoint, not an unexplained fresh user message. ARC's synthetic summary row
has model provenance in the log, but `rebuild_transcript` does not convey that
provenance as a separate provider role.

**Closeout:** request-shape unit test plus paired real summaries on a fixed
source corpus. Score factual continuation state, not prose elegance.

### CP-02 — No enforceable continuation-state contract

| Field | Finding |
| --- | --- |
| Priority | P1 |
| Evidence | Source-verified; sampled summaries inspected |
| ARC source | `session.rs:2638–2647,2705–2713` |
| Disposition | Define a compact checkpoint contract and evaluate coverage |

The prompt names goals/open work, but validation checks only nonempty text and
the cap. A fluent status report satisfies both. Repair handles size, not missing
decisions or a summary that answers the original user instead.

**Recommended checkpoint:**

```text
Goal and current user request
Non-negotiable constraints and corrections
Decisions: user-approved / proposed / rejected
State: completed / active / blocked
Evidence: verified / reported / untested
Next actions
Files, jobs, and archive anchors
```

Require explicit "none/unknown" where necessary, not invented filler.
Structure improves inspection and update stability; headings alone do not prove
semantic quality. A minimum character count is not the right validator.

On repeated compaction, pass the prior checkpoint distinctly and instruct the
model to update it: preserve still-valid constraints, resolve superseded facts,
move completed items, and remove genuinely stale state. Do not ask it merely
to summarize a summary as if it were another user turn.

**Design impact:** section 4.4 currently makes headings optional. Amend the
contract before requiring a fixed format.

### CP-03 — A partial summary can be installed as complete

| Field | Finding |
| --- | --- |
| Priority | P1 correctness |
| Evidence | Source-verified; no claim that it caused the sampled short bodies |
| ARC source | `provider/mod.rs:179–182`; `openai/stream.rs:115–126`; `gemini/stream.rs:31–36`; `codex/stream.rs:160–205`; `session.rs:2480–2504` |
| Disposition | Preserve stop reason and reject incomplete checkpoints |

The common `Stop` enum represents only end-turn or tool-calls:

- OpenAI-compatible `length` is collapsed to end-turn when there are no calls.
- Gemini treats a present finish reason as finished without distinguishing
  token exhaustion.
- Codex groups `response.incomplete` with completed/done.

The compaction consumer accepts end-turn plus nonempty text. A token-exhausted
summary under the byte cap can therefore pass validation.

The same collapse makes ordinary incomplete replies persist with
`partial = false` through `Ending::Done(_)` at `session.rs:1613–1622`.
Preserving the provider reason needs to reach both consumers.

**Action:** propagate length/incomplete/refusal distinctions. Install only a
completed summary; retain the original context on failure. Preserve diagnostic
partial text separately if useful, not as an authoritative checkpoint.

The existing repair call shrinks oversized drafts; provider failures bypass it.
If an incomplete generation gets one bounded retry, resubmit the intact source,
not the short draft. Do not retry a safety refusal automatically.

**Impact limit:** this damages the active checkpoint and future inference, not
the immutable source archive. Recovery can reconstruct from original history;
summarizing the defective checkpoint again would not recover omitted facts.
Complete sentence endings in the 11 sampled bodies neither prove nor disprove
provider truncation. The stored evidence does not establish this as their cause.

**Closeout:** provider fixtures for length/incomplete and summary integration
tests proving no `SessionCompacted` is appended. Include long reasoning with
little visible output. Test each supported provider path.

### CP-04 — Retention is count-based and can sacrifice recent exchanges early

| Field | Finding |
| --- | --- |
| Priority | P2 after checkpoint semantics |
| Evidence | Source-verified; task-quality effect unmeasured |
| ARC source | `session.rs:2412–2448` |
| Disposition | Choose a budgeted safe boundary, not a universal count |

The user cutoff normally keeps two own user exchanges. The batch cutoff is the
third-from-last completed batch, so compaction through it retains the last
**two** batches. `max(exchange_cutoff, batch_cutoff)` selects the later boundary.

With batch ends `[10,20,30,40]`, the batch cutoff is `20`, leaving `30,40`.
It is not "retain three batches."

The later-boundary rule can compact one of the recent user exchanges even if
two exchanges would fit after removing older history. There is no token-budget
comparison deciding whether that sacrifice is necessary. Branch-local user
counts and inherited history further complicate the policy.

**Action:** keep a measured/estimated recent-token budget with indivisible tool
batches, plus explicit current-task anchors. Budget includes the checkpoint,
instructions, next output and tool-result reserve. Do not blindly replace
`max` with `min`; a huge exchange still needs an advancing cut.

**Closeout:** two short recent exchanges following huge old history; one huge
exchange; large tool batch; forked history; repeated compaction. Verify exact
retention as well as protocol-valid call/result pairs.

### CP-05 — Task/file evidence is delegated entirely to prose

**Priority:** P2. **Source:** compaction request at `session.rs:2286–2327`;
existing durable file-operation evidence in tool results/footprints.

Add a bounded deterministic ledger where evidence exists: successful changed
paths, known child IDs/statuses and archive ranges. Keep successful operation
evidence separate from "tool was called" or "model says tests passed."
Bash/external writes are not covered by changed-path footprints.

Pi's cumulative file lists are useful navigation hints, but derive mostly from
tool calls; they are not proof of successful mutation or exclusive authorship.
ARC should preserve its stronger distinctions rather than copy the labels
uncritically.

**Closeout:** failed edit, partial patch, Bash write, external writer, cancelled
job and unverified model claim. A checkpoint must not upgrade a claim into fact.

### CP-06 — No complete input/output budget or reactive overflow policy

**Priority:** P1/P2. **Source:** `session.rs:1566–1569,1686–1695,2317–2327`;
configuration at `arcd/src/config.rs:213–221`.

The main model's reported usage triggers compaction after a completed step.
There is no whole-request estimate when usage is missing, no reserve for the
next tool output, and no preflight fit check against a different archivist's
context window. There is no compact-and-retry on actual overflow.

The current 24 KiB instruction and 32 KiB storage limit are byte budgets, not a
model output-token budget. The shrinking repair can fix excess size; it cannot
recover omitted facts or a truncated generation.

**Action:** account for the actual next request and summarizer limits; classify
overflow; permit one advancing recovery. Preserve the existing cutoff-progress
guard. Do not infer current account limits from model names or Pi's catalog.

### CP-07 — Completion, failure and cancellation need separate semantics

**Priority:** P1 for misleading outcomes; P2 for interaction.

- A final answer can be durable before awaited compaction fails and returns a
  turn error (`session.rs:1686–1700`).
- `compaction_completion` has no cancellation receiver or explicit inference
  deadline (`session.rs:2454–2504`).
- Manual compaction checks idleness then calls the engine directly
  (`arcd/src/server.rs:585–601`); it is not a first-class supervised operation
  with its own progress/abort state.

**Action:** distinguish required compaction, optional preparation and
post-answer maintenance. Thread cancellation/deadline policy through the
summary request and repair. Recheck snapshot/lineage before installation if
work can arrive concurrently.

Section 4.4 deliberately makes current compaction failure terminal. Change the
design before changing that behavior. Do not let cancellation append a partially
finished checkpoint.

**Closeout:** cancel during request/repair, completed answer plus failed summary,
manual compact racing a send, daemon shutdown and stale prepared draft.

### CP-08 — Recovery references are missing from the checkpoint contract

**Priority:** P2. **Source:** `COMPACTION_PROMPT_V3` says omitted content is
"gone," although the archive remains.

Add a compact provenance/retrieval map: session ID, covered range, important
decision/test/tool anchors and instructions for when to retrieve them.
Facts absent from working context are not deleted history. Conversely,
"available in the archive" is not the same as automatically present in the
next inference.

Do not require full-history recall for every response. Make recovery targeted,
bounded and testable. Durable memory is not a replacement for session-local
task state.

### CP-09 — Background compaction is a latency project, not the first quality fix

**Priority:** P2, measure first.

Pi Durable starts background work before a hard reserve and installs summaries
through its submission/placement rules. The ordinary coding agent still awaits
compaction. ARC can adopt preparation later, but needs snapshot validity,
lineage rechecking, bounded concurrent summaries and explicit optional-failure
semantics.

A stale summary must not cover new messages. Preparing a high-quality summary
earlier is useful; preparing the same inadequate checkpoint earlier is not the
solution to the observed content problem.

### CP-10 — Tests establish replay, not semantic preservation

**Priority:** P2, required to judge a proposed quality fix.

Existing tests cover repeated compaction, user-tail preservation, tool pairing,
archivist selection, repair and replay. For example,
`session.rs:6727–6808` feeds canned summaries. Those tests cannot determine
whether a real model retained the user's actual constraints.

Add a small fixed continuation corpus. Include an early constraint, later
correction, a rejected proposal, failed verification, unresolved question,
active job, image-dependent context and exact error/path. Test after zero, one
and several checkpoints.

**Scoring:** constraint retention, factual state, no false completion,
decision provenance, useful next action and successful targeted retrieval.
Report latency, tokens, spend/allowance and variation across repeated runs.
Do not use prettiness, length or self-rated confidence as the quality score.

## 6. Recommended repair sequence

| Order | Work | What it establishes |
| --- | --- | --- |
| 1 | CP-03: preserve incomplete/length stop reasons and reject partial checkpoints | Closes the correctness defect before accepting more authoritative checkpoints |
| 2 | CP-01 and CP-02: explicit summarization task and inspectable continuation checkpoint | Addresses the actual content-quality concern |
| 3 | CP-05/08: bounded deterministic evidence and archive anchors | Reduces avoidable loss and makes omission recoverable |
| 4 | CP-04/06/07: retention budget, overflow, failure/cancel semantics | Makes context transitions reliable under real limits |
| 5 | CP-09: background preparation, only after measured foreground wait | Improves latency without confusing it with quality |

Run CP-10 evaluation while doing the first steps. Compare request/prompt variants
on the same model, then compare candidate archivists with the same input and
checkpoint contract. Otherwise model and prompt effects remain confounded,
as they are in the historical sample.

There is no recommendation to increase all budgets or switch models blindly.
The 32 KiB cap is not why the sampled model bodies were short.

**October 29 follow-up:** the [first reliability batch](2026-10-29-reliability-batch-1.md)
implements the CP-03 completion checks. The
[continuation-checkpoint slice](2026-10-29-compaction-checkpoints.md) implements
CP-01/02 framing and structure, with a synthetic CP-10 corpus. Real-model quality
acceptance remains open; neither slice is deployed. The evidence and source
descriptions above remain the October 27 baseline, not the amended pipeline.

## 7. Closeout criteria and limits

The compaction work is not closed until:

1. A real checkpoint preserves task state on a reviewed sample, not just its
   formatting headings.
2. Partial/token-limited summaries never install as finished checkpoints.
3. A failed optional summary does not erase or mislabel a successful answer,
   under an approved design policy.
4. Retention and cancellation obey explicit, regression-tested semantics.
5. Continuation results are compared across repeated compactions.

**Performed in this review:** source inspection, stored-summary inspection,
metadata/CRC checks, safe copied-index integrity check.

**Existing tests:** `nix develop --offline -c just test -p arc-core compact`
passed all 10 selected tests. Nine concern compaction; the substring filter
also selected a compact-memory-search result test. Full log:
`target/test-logs/20261027T204051Z-7ojtdbv6.log`.
These are baseline mechanical checks, not a real-model quality experiment.

**Not performed:** controlled LLM A/B comparison, semantic continuation
benchmark, token accounting benchmark, network-fault reproduction or live
compaction. No performance gain or model superiority is established.

## 8. Primary references

- [Pi coding-agent compaction reference](https://github.com/earendil-works/pi/blob/d3398f826ae2654b52a7988830d533a354754c13/packages/coding-agent/docs/compaction.md).
- [Coding-agent compaction implementation](https://github.com/earendil-works/pi/blob/d3398f826ae2654b52a7988830d533a354754c13/packages/coding-agent/src/core/compaction/compaction.ts).
- [Serialization, file operations and anti-continuation prompt](https://github.com/earendil-works/pi/blob/d3398f826ae2654b52a7988830d533a354754c13/packages/coding-agent/src/core/compaction/utils.ts).
- [Durable compaction](https://github.com/earendil-works/pi/blob/d3398f826ae2654b52a7988830d533a354754c13/packages/durable/src/harness/compaction.ts).
- [Durable thresholds](https://github.com/earendil-works/pi/blob/d3398f826ae2654b52a7988830d533a354754c13/packages/durable/src/harness/generation.ts).
- [Durable specification](https://github.com/earendil-works/pi/blob/d3398f826ae2654b52a7988830d533a354754c13/packages/durable/docs/spec.md).
- [Pi Durable announcement](https://earendil.com/posts/pi-durable/).
- [How Compaction Works in Pi](https://earendil.com/posts/compaction-in-pi/), August 13, 2026.
- [Prompt Caching In Agents](https://earendil.com/posts/prompt-caching/), July 22, 2026.
- [Closing upstream delta](https://github.com/earendil-works/pi/commit/5f312dac4c4b18ad6b4af05dbd751d2668a4d6d9), October 27, 2026; details in the parent review.
- ARC `docs/DESIGN.md` section 4.4, `docs/prior-art-pi.md` section 1, and the pinned local source references above.
