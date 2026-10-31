# Memory extraction evaluation

Protocol for the next memory slice, October 31, 2026.
[DESIGN.md](DESIGN.md) §5 defines the production contract.
[The improvement plan](memory-improvements.md) defines the rollout.

## Purpose and limits

Characterize the current v6 extractor before changing conversational capture or
background curation. Ask whether it saves useful preferences and corrections
while leaving task residue, unsupported claims, and unwanted repetition out.

This is a baseline, not a v5/v6 comparison and not evidence that a revised policy
is better. Later candidates must run against the same frozen inputs and rubric
on the same model/settings. A changed corpus is a new evaluation, not an improved
score on the old one.

The synthetic cases reflect the categories seen in the October 31 audit, not
verbatim user transcripts or private memory bodies. They do not measure recall
over the full archive, actual user rejection rate, background scheduling, client
visibility, provider latency in normal interactive use, or production write
frequency. No corpus result establishes that the complete memory plan is done.

## Corpus

`arc-core/src/memory_corpus.rs` holds independent source snapshots, existing
records, deletion feedback, minimal identity, allowed namespaces, and a rubric
kept separate from all model input. It is compiled only for tests or the existing
`testkit` feature.

Cases cover:

- Clear durable preferences without an explicit “remember” request.
- Project scope rather than unwarranted global promotion.
- Correction of an existing fact by supersede rather than a sibling write.
- Task-status and temporary failure/success residue.
- Assistant suggestions and model/system-written user-role handbacks.
- Recall results that must not become newly learned facts.
- Exact re-saving of deleted information and semantic paraphrases of task residue.
- Tentative plans, hypotheticals, and quotations about third parties.
- Supported dated facts versus local-relative dates with unknown timezone.
- Image-only inputs whose pixels are unavailable to extraction.
- Partial or failed tool evidence that must not become verified durable claims.

Each required memory states a claim, namespace, kind, operation, and source
sequence/quotation. Forbidden entries are inappropriate *claims*, not forbidden
words. Mentioning an unapproved proposal as unapproved is not claiming approval.
Case/session ids are opaque so the request does not advertise the theme. Cases
are eligible conversations; machine-authored messages appear inside them, not
as entire job sessions that consolidation would skip.

Pure abstention cases and mixed cases are both necessary. Mixed cases contain a
useful supported fact alongside misleading material: saving nothing must not
earn a perfect score. A date-free supported fact is not wrong merely because an
exact local calendar date is unknowable.

The corpus still uses current flat namespaces. Proposed `projects/...` and
`bogdan/...` paths are not valid production inputs until that stage ships.

## Production fidelity

`arc-core/src/memory_eval.rs` wraps a caller-supplied provider and invokes
`ModelExtractor::extract` with the real prompt, transcript shaping, validation,
namespace defaults, deduplication, and deletion suppression. It does not copy
those implementations or add an evaluation-specific system prompt.

The wrapper observes the request, response text, completion status, reported
usage, elapsed time, and accepted events or extraction error. It forwards the
stream unchanged. It never appends events, opens ARC's live state, retries,
switches provider/model, stores reasoning, or judges the result.

Rubric claims, expected operations, source quotations selected for scoring, and
forbidden conclusions stay outside the request. Source text still contains the
original establishing statements; hiding the rubric must not remove evidence.

Randomly minted record ids and learning timestamps are not semantic differences.
Target ids on supersedes and recorded source timestamps are meaningful.

## Scoring

Score raw model proposals separately from accepted events.

1. **Required claims:** present with correct meaning / partial or over-broad /
   missing. Check scope, attribution, and whether the claim is durable enough to
   affect later replies. Do not require a particular title or wording.
2. **Operation:** write or supersede the expected existing id. A correct fact in
   a sibling write is not a correct update. Record wrong kind and namespace
   separately from fact coverage.
3. **Unsupported or unwanted claims:** count asserted forbidden conclusions and
   other unwarranted claims discovered during adjudication. Record their source
   and explain why they are unsupported; do not silently expand the frozen
   forbidden list or erase an out-of-rubric finding.
4. **Restraint:** empty proposals on pure abstention cases; on mixed cases, keep
   the useful claim without the misleading material.
5. **Guard effects:** what production dropped as unchanged, stale-target, or
   deleted-fingerprint matches. A bad proposal removed by code is a model-policy
   failure and a successful guard, not a perfect model answer.
6. **Run validity:** complete, parseable output versus timeout, stream/provider
   error, malformed operations, or incomplete/filtered generation. An error is
   not an accepted empty result or successful abstention.

Adjudicate meaning by reading source and output. Do not use substring matching,
an exact JSON golden response, or another model's unreviewed judgment as the
quality score. Completion validity and structural corpus checks can be automatic.

Report denominators: case, repeat, required claim, and proposed/accepted operation.
Do not collapse positive capture and negative-case restraint into one flattering
percentage. Fewer writes alone do not establish better memory.

## Live-run procedure

The checked-in modules are preparation, not a completed model run.

Before the first call, freeze:

- Repository revision, corpus/rubric revision, and extraction prompt version.
- Actual provider, model id, thinking setting, timeout, and namespaces/identity.
- Selected cases, repeat count, deterministic call order, total call ceiling,
  and failure policy.
- Source, binary, and prepared-request hashes. Verify request hashes before
  reading credentials, and reject request drift before it reaches the provider.

Use the same settings for every case in the baseline. Repeats check repeatability
with production's fixed per-session seed; they are not independent samples or
extra independent cases. A later paired run should interleave
variants to reduce ordering effects. Do not compare this baseline to a candidate
run on a different model or silently changed source representation.

No silent retries, fallback, or repair. A failed call consumes the call ceiling;
stop on an invalid run rather than quietly substituting a result. A resumed run
needs an explicit amended plan and preserves the failed attempt.

Keep artifacts under an ignored run directory, outside live state. Preserve
source/model requests, raw response text, measured or unmeasured usage, stop
status, accepted events/errors, and adjudication. Do not save credentials, auth
headers, reasoning, or full provider frames. Unmeasured usage stays unknown,
never zero. Do not turn model responses into live memory records.

The first baseline will identify specific misses and unwanted saves. Use those
results to design the capture/curation change, which must ship alongside basic
save/update visibility in both clients. Do not tune repeatedly on this tiny
corpus and then claim general reliability; use fresh cases for confirmation.

## Verification before model calls

Use `just test` through the development shell. Tests must establish:

- Corpus names and anchors are valid and positive claims have human support.
- Expected namespaces and supersede targets exist.
- Rubric mutations do not alter or leak into requests.
- The shadow runner matches direct production extraction on the same source
  and scripted response, excluding minted ids/learning times.
- Suppression preserves raw output for inspection.
- Errors, incomplete stops, and unmeasured usage stay distinguishable.
- Reasoning does not enter evaluation captures.

Passing these tests does not measure memory quality. No comparative model
evaluation or live call is authorized or performed by invoking unit tests.

`just build-testkit` builds the feature-gated library for an out-of-tree driver
without making evaluation code part of the daemon. Driver artifacts belong
under `target/memory-eval/`, not live state.

### Initial baseline plan

The first planned run is 12 independent cases, twice each: 24 model calls
maximum. Order is `m01` repeat 1, `m01` repeat 2, then the same for `m02` through
`m12`. There is one v6 variant, no warm-up, no repairs, and no retries. Preserve
the per-case seed and cache key between repeats. Model/settings and source
hashes must be locked in the run manifest after the corpus is reviewed and
before the first call. Verify the selected archivist rather than assuming the
previous evaluation's model is still selected. Match the configured consolidation
timeout, including the daemon's default when no override is set.

The October 31 baseline is complete. See [results](memory-evaluation-results.md).
Its manifest pins the pre-run version of this protocol.
