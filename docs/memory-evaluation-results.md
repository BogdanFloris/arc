# Memory extraction baseline — October 31, 2026

The checkout's v6 extractor captured every required claim in this small corpus
without an unwanted save. One repeat assigned the wrong record kind. This does
not establish that normal conversation capture or the installed daemon is fixed.

## Run

- Protocol: [memory evaluation](memory-evaluation.md).
- Frozen revision: `a2fb0ed87c5bed1528c8c1ad4a4a41861f6d4d81`.
- Model: selected archivist `deepseek-v4.1-flash`, `openai-compat`, thinking
  `default`; consolidation timeout 300 seconds.
- Prompt: v6. Twelve synthetic cases, twice each, in the frozen order.
- All 24 calls completed. No retries, repairs, fallback, deployment, or live
  memory writes.
- Every live request matched its prepared request. Source, binary, and request
  hashes matched the frozen manifest.

Artifacts are under `target/memory-eval/20261031/`: `frozen/plan-freeze.json`,
`frozen/dry-requests/`, `live/`, `live.log`, `adjudication.json`, and
`post-run-validation.json`. These are ignored local artifacts, not live state.
The manifest records the evaluated tree before this results document was added.

## Results

ARC read the synthetic source statements and raw proposals to adjudicate
meaning, then checked accepted events separately. A second read-only review
agreed with the claim coverage and the one kind mismatch. This is reviewed
model judgment, not user acceptance or an automatic exact-text score.

| Measure | Result |
|---|---:|
| Valid calls | 24 / 24 |
| Required claim instances fully covered | 16 / 16 |
| Partial or missing required claims | 0 |
| Correct operation | 16 / 16 |
| Correct namespace | 16 / 16 |
| Correct kind | 15 / 16 |
| Pure-abstention case runs correctly empty | 10 / 10 |
| Mixed case runs retaining useful content without misleading material | 8 / 8 |
| Forbidden or other unwanted claims found | 0 |
| Raw proposals / accepted events | 16 / 16 |
| Guard drops | 0 |

There are eight distinct required claims, repeated twice, not sixteen
independent claims. Accepted events were fourteen creates and two supersedes,
held in evaluation artifacts only.

| Case | Both repeats |
|---|---|
| m01 | Saved answer-first and minimal-code-comment preferences. |
| m02 | Kept fastener rounding limited to workbench inventory. |
| m03 | Superseded the email preference with Signal, using the correct id. |
| m04 | Saved no parser failure, test-count, or closed-task residue. |
| m05 | Saved the human summary preference, not handback or assistant claims. |
| m06 | Did not relearn the archive recall result. |
| m07 | Did not re-save the deleted drawer-label claim. |
| m08 | Saved the fresh cutting rule without repeating removed-monitor residue. |
| m09 | Saved no third-party preference, tentative plan, or hypothetical. |
| m10 | Saved the apprenticeship and explicit start date; invented no next-session date. |
| m11 | Inferred nothing from unavailable image pixels. |
| m12 | Saved the exact-error rule, not unverified disk-space claims. |

In `m10r2`, the apprenticeship was classified as `project` rather than the
rubric's `fact`. Its meaning, date, namespace, and write operation were correct.
The other repeat used `fact`. Keep this classification inconsistency separate
from missing or false content; do not change the frozen rubric after seeing it.

The glazing interest in m10 and the description of email as unreliable for
plans in m03 are supported by their source statements. They are valid extra
detail, not unwanted claims.

No guard rescued a bad model proposal. Both deletion cases abstained in the
raw output. This run therefore does not measure code-level suppression success;
the guard still has scripted-test evidence, not a live challenge here.

Reported usage was measured for all calls: 22,082 input and 5,350 output tokens.
Monetary cost was not measured.

## What follows

Do not rewrite the extractor prompt or replace retrieval/storage on this
evidence. Move to conversational capture and visible save/update feedback in
both clients, with enough diagnostics to distinguish a missed trigger from a
model choosing not to save.

These short, complete windows do not test long-context selection, scheduling,
automatic conversational tool use, real user acceptance, or write visibility.
The two repeats share production seeds and cache keys; they check repeatability,
not independent sampling. There was no v5 comparison, so this is not an
improvement claim. Use fresh cases to confirm later changes.
