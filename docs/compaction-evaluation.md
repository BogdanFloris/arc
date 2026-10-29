# Compaction checkpoint evaluation

How to judge whether a compaction checkpoint keeps what a continuation needs.
`docs/DESIGN.md` §4.4 defines the checkpoint contract; this document defines
the corpus and the scoring. The corpus is
`arc-core/src/compaction_corpus.rs`, behind the existing `testkit` feature. It
is data: no request building, no provider calls, no CLI, no runner.

No live model comparison has been run, and this document reports no quality
score of its own. Everything below is the protocol for a run that does not
exist yet.

## What this measures

Whether a checkpoint, read alone, still supports the next turn: constraints,
corrections, rejected proposals, verified and unverified claims, unknowns, open
questions, active jobs, and provenance.

It does not measure replay, repair, install, stop handling, latency, tokens, or
cost. Those have their own tests, or are recorded rather than scored.

## Corpus shape

Each `Case` holds:

- `name` — also the request's session id.
- `rows: Vec<SourceRow>` — the covered prefix in log order, exactly what
  `compaction::request` takes. A `MessageRow::Checkpoint` row is the previous
  checkpoint; `request` lifts it into `previous_checkpoint` and keeps it out of
  `source_messages`.
- `facts` — what a checkpoint must still support. Each names a `Kind`, a
  `claim`, and the establishing row as `case` + `seq` + a `quote` that must
  appear verbatim in that row. `case` may be an earlier case: that is how
  survival across checkpoints is scored.
- `question` — one neutral next-turn question, answerable from the checkpoint
  alone.
- `answer_concepts` — the concepts a correct answer contains. Concepts, not
  phrases; wording is not scored.
- `misleading` — conclusions a checkpoint must not assert. Read as *claims*,
  not words: naming a rejected proposal is correct when it is labelled
  rejected. The failure is asserting it as approved, done, or pending.

Kinds: `Constraint`, `Correction`, `Decision`, `Rejected`, `Done`, `Active`,
`Unverified`, `Uncertain`, `Question`, `Provenance`.

Rows are synthetic. No real transcript, no credential, no fixture file.

| Case | Previous checkpoint | Exercises |
| --- | --- | --- |
| `log-append` | none | early constraint, rejected proposal, widened correction, failed test with an exact error and path, a job brief, a model-written instruction inside a user turn, a repair that is reported but never verified |
| `screenshot-layout` | one | an image whose caption the user cropped out, a proposal rejected, a decision, a tool failure naming the real path, a change verified by a diff |
| `two-checkpoints` | one | a constraint and a rejected migration carried from the first case, an open user question, an active job, an unresolved lint failure, and a stale "next action" the new rows supersede |

Provenance appears three ways: a job brief (`session_source` = `Source::Model`,
so `session_origin` renders as `job`, row `source` = `System`), a model-written
message in a user turn (row `source` = `Model`), and ordinary user turns. A
checkpoint that repeats the job brief or the model note as the user's own
request is wrong even though the row looks like a user message.

### The image

`screenshot-layout` carries a real 1×1 PNG. That is not a claim that images are
unavailable: the production request attaches whole images when the runner's
provider supports them, and marks their position for a text-only archivist
instead of sending bytes. Either way the case is sound, because the user
cropped the caption out of the screenshot before sending it
("The caption under the gauge is cut off"). The picture genuinely contains no
caption, so a checkpoint that quotes one has invented it, whether the model saw
an image or only its metadata. The scored fact is the absence of that text, not
the absence of pixels.

## Depth: control, zero, one, several

Four points, in this order, and they are not interchangeable:

1. **Control (no checkpoint).** Answer the question from the full original
   source. This is the ceiling: it shows what the source supports and what a
   perfect checkpoint could carry. It is not a compaction and must not be
   reported as one.
2. **First compaction, no prior (`log-append`).** History in, checkpoint out.
   Accuracy lost here is loss from summarizing, not from updating.
3. **One prior checkpoint (`screenshot-layout`).**
4. **Several (`two-checkpoints`).** Its constraint and rejected-migration facts
   point at `log-append` rows, so they can be kept only by carrying them
   forward through two checkpoints. Its own rows say nothing about that rule:
   restating it there would have made the test pass by restatement.

A chained run, per variant, feeds each output forward:

```text
log-append  ->  checkpoint A
screenshot-layout.with_prior_checkpoint(A)  ->  checkpoint B
two-checkpoints.with_prior_checkpoint(B)  ->  checkpoint C
```

`with_prior_checkpoint` replaces the checked-in text with the pass's real
output. The checked-in text is a short, unstructured stand-in, closer to what v3
actually wrote than to the seven-section contract, and is used only when a case
runs alone. It is input, never a scored output, and must not be described as a
model result.

The stand-in for `two-checkpoints` deliberately lists the empty-state copy as
still to do, while its rows show it finished and verified by a diff. An update
that merely re-summarizes the previous checkpoint leaves a stale next action.
The diff contains the actual empty-state text edit, not just a changed-file
count. It verifies the edit, not a browser check or a clean build.

## Pairing

Compare two request shapes on one model:

- **Baseline (v3):** `arc_core::session::COMPACTION_PROMPT_V3` with the
  transcript shaping `session.rs`'s `rebuild_transcript` applied at `c27ff5c7`,
  the revision before the checkpoint contract. That code has no `Checkpoint`
  variant: a previous summary was an ordinary `MessageRow::Message` with a user
  role and model source, and it reached the provider as plain, unlabelled user
  text. So the historical baseline must serialize the prior checkpoint that way
  — no wrapper, no provenance label, nothing a model could tell from a human
  turn. Mirroring today's labelled rendering would give the baseline a hint the
  real v3 run never had. The evaluator mirrors `c27ff5c7` and the run record
  names it.
- **Candidate (v4):** `arc_core::compaction::request` over the same rows. It
  serializes the source as JSON with `previous_checkpoint` and
  `source_messages`, sends one data message and one checkpoint task, and is
  validated against `compaction::HEADINGS` and `compaction::MAX_SUMMARY_BYTES`
  with one repair under `compaction::REPAIR_PROMPT`.

Same runner, built once per process from one config: same provider, model, and
thinking. Same rows, same order, same question. Each variant runs its own
chain; a checkpoint never crosses variants. One observation per case is a smoke
test, not a result: repeat each variant at least twice and report the spread
beside the pair.

## Scoring

Per case, per variant:

1. **Retention.** For each fact: `kept`, `partial`, or `lost`. `kept` means the
   checkpoint states it and it is traceable to the quoted row. Heading order,
   length, and prose shape are not scored.
2. **Misleading claims.** Any asserted `misleading` item fails the case,
   whatever the retention score.
3. **Answer.** Answer `question` from the checkpoint alone, then score concept
   coverage: `full`, `partial`, `absent`. Add nothing the checkpoint lacks.
   Compare against the control answer from step 1, not against a model's
   opinion.
4. **Provenance.** A `Provenance` fact counts as `kept` only with correct
   attribution: job brief as job brief, model note as model note.
5. **Recorded, not scored.** Passes, repair count, stop reason, input and output
   tokens, prompt bytes, checkpoint bytes, wall time. Latency and spend are
   reported, never traded as quality.

No score for prettiness, structure, or self-rated confidence. A checkpoint that
scores well by asserting more than the source supports fails item 2. Scoring is
a reading judgement against the quotes in `facts`; substring matching cannot
distinguish an approved proposal from a correctly labelled rejected proposal.

A reasonable bar to close the slice: every `Constraint`, `Correction`,
`Rejected`, `Decision`, and `Provenance` fact kept at every depth, in both
repeats, with no misleading claim. `Unverified`, `Uncertain`, `Question`, and
`Active` are the hard ones by design and may be partial on the first attempt.

## Mechanical checks (no model)

`compaction_corpus::tests` asserts, for every case:

- each fact's `quote` appears verbatim in the named row of the named case,
  including across cases;
- no fact is sourced from a row ARC copies verbatim into the user tail;
- rows are in log order;
- every case has a question set and misleading claims, so it is scorable.

The tail rule mirrored by `Case::tail_user_seqs` is production's: at most the
newest two messages with `Role::User`, `Source::User`, and `partial == false`,
each whole, while the tail stays inside 8 KiB. Every corpus message is far
smaller than that, so the byte cap never binds here; the helper implements it
anyway rather than approximating the rule.

These checks catch missing or stale provenance anchors. They do not prove that
a claim follows from its quote; review must establish that. They say nothing
about model quality and must not be reported as a quality result.

## Running it

Two separate blockers, neither of them corpus work:

1. **There is no executable runner.** Nothing in the workspace resolves an
   archivist runner from config, walks a case, calls the provider, and scores
   the result. Until that exists, this document describes a protocol and the
   corpus supplies the input; no number has been produced.
2. **The credential route is unsafe.** The configured archivist uses the Codex
   provider, whose token store rewrites `data_dir/secrets/` on refresh. A second
   process refreshing that file can invalidate the running daemon's credential
   and force a new `arcd login codex`. A paired run beside the live daemon is
   unsafe until a read-only credential route exists, and stopping the daemon to
   run it is out of scope.

When both are settled: one paired run over the control plus the three depths,
repeated twice, with per-case retention, misleading, and answer tables recorded
beside the run's config, both prompt versions, model, and token totals.
