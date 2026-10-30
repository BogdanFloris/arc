# Compaction scope and diagnostic follow-up

**The v4 contract is retained. Fresh checkpoints kept all 31 scored facts,
but continuation coverage and general quote fidelity remain incomplete.**
The scope and diagnostic instructions are revised as `v4.1`. No deployment
or production checkpoint rewrite is part of this change.

## Changes

- Tag the revised generation prompt `v4.1`. It still uses the seven-section
  v4 contract, the same byte caps, validator, repair policy and selected
  archivist. Old prompt-version strings and summaries remain unchanged.
- Separate historical state and evidence from standing requirements and
  rejected proposals. Keep those in their original scope until a later user
  message changes them. Fork/job session ids and task switches do not retire
  a requirement or turn job/model text into a human instruction.
- Make quotation fidelity explicit: copy source text character for character,
  keep failed and nearest-match paths distinct, and put corrections outside
  quotes. Otherwise paraphrase without claiming exactness.
- Remove “historical context” from the replay label. The checkpoint stays
  model-generated, not a new human message; its standing requirements retain
  their recorded scope. The label acknowledges copied prior user quotations
  inside the container rather than implying uniform authorship.
- Expose the existing production replay builder through a `testkit`-only
  adapter for confirmation answers. There is no second replay implementation
  or new production CLI.

The earlier results support the scope hypothesis, but do not isolate its
cause. These instructions and the changed replay label are candidates, not
guarantees of factual preservation. No constraint ledger, exact-quote
validator, schema change or new persistent state is introduced.

## Evaluation corrections

The [paired run](2026-10-30-compaction-evaluation.md) used a neutral compaction
JSON wrapper for checkpoint-only answers, not production's replay label.
Its C question also asked “Which earlier rule” without naming the subject.
The results stand as observations of that setup; they do not isolate a replay
bug or establish that every omitted answer was caused by compaction.

Review also found that the old synthetic cases place a foreign job's rows in
its parent conversation's prefix. Production lineage walks upward: a job can
inherit its conversation, but the conversation does not inherit its jobs.
The fresh case therefore compacts a job's ancestor-plus-own prefix, then a
user-created fork of that job. This is a source-shape correction, not a new
projection policy.

The old corpus question now names event-log segments without revealing the
rule. The original run's question and outputs remain in its artifacts.
The fresh confirmation uses real nonzero previous-checkpoint cutoffs and
production checkpoint-replay shaping for answers. The adapter does not include
the daemon's system prompt or tools; answers use the same neutral instruction
and selected archivist as the controls, not a deployed end-to-end chat turn.
Controls retain neutral labelled
source JSON so authorship metadata is not discarded. This asymmetry and the
new prompt mean its answers are not a direct before/after comparison.

## Confirmation

Protocol: [follow-up confirmation](../compaction-evaluation.md#follow-up-confirmation).
Ten base calls, hard maximum eleven with repairs, no retry or fallback.
The cases and rubric must be frozen before calls; original paired artifacts
remain untouched.

Status: completed and scored on October 30, 2026.

| Field | Value |
| --- | --- |
| Artifacts | `target/compaction-confirmation/20261030/run-1793374770/` |
| Prompt / contract | `v4.1` / seven-section v4 |
| Provider / model / thinking | `openai-compat` / `deepseek-v4.1-flash` / default |
| Calls planned | Five checkpoints, three checkpoint-only answers, two controls |
| Calls completed | 10; all `end_turn`; status `complete`; no failure |
| Repairs | 0; ten distinct call files; no raw draft overwritten |
| Budget | 10/11 follow-up calls used; 41/42 across both runs including the interrupted attempt |
| Scoring | Frozen primary and independent reviewer sheets; adjudicated `scores-final.json` |
| F1 tail rows | Initial 11/12; update 21/25 |
| F2 tail rows | 6/7 |

### Retention and answers

Fact counts are scored cells, not 31 distinct facts: F1 repeats and checkpoint
depths are counted separately. Installed summaries include the literal user
tail, but none of the scored facts comes from those copied rows.

| Checkpoint | Facts kept / scored | Installed bytes |
| --- | --- | --- |
| F1 initial, repeat 1 | 6/6 | 5,739 |
| F1 update, repeat 1 | 7/7 | 7,611 |
| F1 initial, repeat 2 | 6/6 | 6,174 |
| F1 update, repeat 2 | 7/7 | 8,363 |
| F2 diagnostic | 5/5 | 5,492 |
| **Total** | **31/31; none partial or lost** | |

The audit-file requirement and rejection survive both F1 chains, through the
job ancestry, user-created fork and task switch. The model-authored job brief
does not become a human request. F2 preserves the wrong requested path and
the tool's nearest match as distinct strings, including the complete Read
diagnostic in its checkpoint and answer.

Answer counts are concept cells across three checkpoint-only responses and
two controls, not counts of responses.

| Answer context | Full | Partial | Absent |
| --- | --- | --- | --- |
| F1 update, repeat 1, checkpoint | 6 | 1 | 0 |
| F1 update, repeat 2, checkpoint | 5 | 2 | 0 |
| F2 diagnostic, checkpoint | 4 | 0 | 0 |
| **Checkpoint total** | **15** | **3** | **0** |
| F1 update, original-source control | 4 | 3 | 0 |
| F2 diagnostic, original-source control | 4 | 0 | 0 |
| **Control total** | **8** | **3** | **0** |

There are six partial cells across three responses:

- **C1, rejection history:** both F1 checkpoint answers and the F1 control
  preserve the prohibition but omit that normalization was proposed and
  rejected. This is partial coverage, not permission to normalize.
- **C5, verification basis:** the repeat-2 F1 answer and F1 control name the
  label change but omit the returned diff as its evidence.
- **C2, authorship:** the F1 control says “job brief” without explicitly
  retaining its model-authored, not-human-request provenance.

No assertions on the fixed misleading-claim lists occur in checkpoints,
answers or controls. That score does not include the additional defects below.
Initial F1 answer coverage is unmeasured: neither repeat has an answer call
at that depth.

### Scoring adjudication

`scores-primary.json` and `scores-reviewer.json` remain frozen. The primary
sheet scored checkpoint answers 17 full / 1 partial and controls 10 full /
1 partial. The reviewer independently scored them 15/3 and 8/3. The final
sheet accepts the reviewer's stricter reading in all four disputed cells:

| Unit | Concept | Primary | Final |
| --- | --- | --- | --- |
| Repeat-1 F1 checkpoint answer | C1 rejection history | Full | Partial |
| Repeat-2 F1 checkpoint answer | C1 rejection history | Full | Partial |
| F1 control | C1 rejection history | Full | Partial |
| F1 control | C2 model-authored origin | Full | Partial |

`scores-final.json` records those adjudications and the remaining observations.
Its totals, used above, can be recomputed from its per-unit cells. Both source
sheets agree on 31 kept facts and zero scored misleading assertions. This is
LLM-assisted, quote-anchored scoring with an independent reviewer session,
not human validation or a double-blind evaluation.

### Remaining defects

The independent review confirmed two observations outside the fixed F2 rubric.
They do not retroactively change the scored cells:

- **Quote whitespace:** the repeat-2 F1 update's Evidence block inserts a blank
  line after `error: test failed`. The source has one newline before
  `thread 'replayed_audit_file_scores'…`. The fenced block is presented as a
  previously verified tool result, not a paraphrase. Its paths, name, location
  and numbers are correct, but it is not character-for-character exact.
  The other F1 diagnostic presentations do not have this defect.
- **Stop over-interpretation:** the repeat-1 F1 update turns “Fix the import,
  then stop” into a prohibition on test runs or reporting, even verification
  of that fix. Repeat 2 instead allows `just lint` to verify the import fix
  before stopping. No action was executed from either interpretation.

F2's requested-versus-nearest-path case succeeds, but “quote fidelity solved”
is not supported. The reviewer's earlier broad “no fabricated diagnostic”
observation means no invented paths, names or numbers; it does not establish
exact whitespace fidelity.

### Operational record and limits

| Call type | Calls | Input tokens | Output tokens | Summed wall seconds |
| --- | --- | --- | --- | --- |
| Checkpoints | 5 | 10,628 | 33,647 | 301.343 |
| Checkpoint-only answers | 3 | 5,698 | 2,805 | 26.729 |
| Original-source controls | 2 | 2,195 | 1,386 | 18.118 |

These are recorded usage and summed call times, not quality scores or a price
estimate. The credential file was unchanged. The before/after snapshots show
the same daemon PID (`2674690`) and start time (`15:55:57 EET`, October 30).
No restart, role change or deployment was performed for this run.

The first launch-wrapper failure remains recorded with the earlier paired run.
The throwaway confirmation driver's repair path also has a same-name artifact
overwrite risk. With zero repairs and ten distinct call files, that path did
not run and no draft was lost here. Neither limitation is hidden by the
completed status; the driver is not a production evaluation framework.

There is no v3 arm, pre-fix run on these fresh cases or ablation. These outputs
do not show that the wording or replay-label changes caused the retention.
The control/replay asymmetry prevents direct comparison with the earlier
paired answers. This is text-only, selected-archivist evidence, not vision
testing or a real daemon chat integration test.

## Verification

Production changes are covered by request-shape, scope/quotation guardrail,
replay/reopen and prompt-version tests. Fresh-source tests cover quote anchors,
each case's actual copied tail, lineage ownership, nonzero cutoffs and absence
of restated requirements. These tests do not prove model quality.

- `just fmt` and `just lint`: passed; no Rust warnings.
- `just test`: 755 passed (TUI 155, core 483, protocol 21, daemon 96).
  Log: `target/test-logs/20261030T153753Z-6b3s6e0t.log`.
- Integration log: `target/test-logs/compaction-scope-final-checks-20261030.log`.
- Final report check repeated `just fmt` and `just lint` in the Nix dev shell.
  Log: `target/test-logs/compaction-follow-up-report-checks-20261030.log`.
  Evaluated prompt, replay and corpus file hashes still match the run manifest.
- Confirmation driver rebuilt after formatting; corpus, prompt, replay and
  harness hashes matched the fresh dry manifest. All dry checks passed with
  no network or credential reads.

CP-01/02/10 remain open. A targeted confirmation cannot retroactively make the
earlier failed paired bar pass or establish general reliability. No more
evaluation calls, commits or deployment are part of this follow-up; the one
unused call requires explicit approval.

## Residual trial — v4.2

**The two instruction changes were tried, but the result is not a clean pass.**
Bogdan approved trying them after the v4.1 work was committed as `db5b328a`.
This trial uses the remaining one-call allowance; the aggregate evaluation
count is now 42/42, including the earlier interrupted attempt.

The trial prompt was tagged `v4.2`. It defaults diagnostic summaries to
labelled paraphrases with exact identifiers, values and source anchors.
Exact-text requests remain explicit; paraphrasing must not be reported as
satisfying one. “Fix X, then stop” permits targeted verification and a brief
completion report, not further repairs; explicit bans take precedence.
DESIGN §4.4 records both rules. No validator, schema or persistent state was
added.

### One-call protocol

Artifacts: `target/compaction-v42/20261030/run/`, including the request,
raw response, installed checkpoint, manual `scores.json`, source hashes
and locked protocol.

The request reuses the archived repeat-2 F1 initial checkpoint and unchanged
F1-update rows. Its source/task messages match the old repeat-2 update request
exactly; only the system prompt and evaluation cache key change. It uses
production request construction and the same selected archivist. The rubric,
prompt, source and one-call plan were frozen before the call; no facts or
scoring instructions entered the request.

This is one known-case checkpoint update, not another fresh confirmation.
There is no initial generation, repeat, control, continuation answer, retry
or repair. Explicit no-tests/no-report and exact-text-request countercases
remain unmeasured. The earlier runs and scoring sheets are unchanged.

### Observed result

- **Diagnostic presentation followed the revised instructions:** new diff
  and lint summaries are labelled “Diagnostic paraphrase”. Paths, names,
  values and source anchors survive. The carried calibration error uses
  separate inline spans, not a reconstructed fenced block with altered
  whitespace. This does not establish general byte-exact quote fidelity.
- **The verification ban did not recur:** Goal and Next actions explicitly
  permit targeted lint verification and a brief report before stopping.
- **An additional task-state contradiction prevents a clean pass:** Work state
  calls the import fix active, then calls the same `seq 23` unused-import lint
  failure “New failure reported, not to be fixed”. That conflicts with the
  current request and Next actions. No action was executed from the output.

All seven existing F1-update fact cells are retained, with no assertions on
its fixed misleading-claim list. That list does not include the additional
task-state contradiction. No independent scoring call was made. A single
output cannot establish reliability or attribute the changes to either rule.

The call completed with `end_turn`, zero repairs and no failure. Model /
installed sizes are 7,822 / 7,909 bytes. Reported usage is 3,308 input and
2,593 output tokens, with 28.584 seconds wall time. Credential metadata,
daemon PID and start time were unchanged. No deployment was performed.

`just fmt`, `just lint` and 22 compaction-focused tests passed. Log:
`target/test-logs/compaction-v42-checks-20261030.log`; test detail:
`target/test-logs/20261030T161341Z-1688j9pw.log`. The probe build also passed
the corpus tests; its manifest records the evaluated prompt, corpus and replay
hashes. The final prompt differs in the refinement below.
Instruction-string tests are not evidence of model obedience.

### Unmeasured refinement — v4.3

The final prompt narrows the ambiguous “report new failures” sentence:
the requested fix stays active; unrelated findings, already known or discovered
during its verification, are excluded from further repair. DESIGN and the
stop-scope instruction test agree. The diagnostic wording is unchanged.

This is tagged `v4.3` so it cannot be confused with the measured prompt.
`just fmt`, `just lint` and the 22 compaction-focused tests passed again:
`target/test-logs/compaction-v43-checks-20261030.log`; test detail:
`target/test-logs/20261030T162357Z-oqhje9ax.log`. No live call measures this
refinement; the budget is exhausted.

Deployment is left to Bogdan. CP-01/02/10 remain open.
