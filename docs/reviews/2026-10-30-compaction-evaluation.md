# Paired compaction evaluation

**V4 preserves more facts in this run, but fails the carry-forward bar.
CP-01, CP-02 and CP-10 remain open.** An older constraint disappears in the
second chain, and even an intact checkpoint does not guarantee a correct
continuation answer.

## Scope

This run compares v3 and v4 on the three fixed synthetic cases in
`arc-core/src/compaction_corpus.rs`. It measures checkpoint retention and
checkpoint-only continuation answers, not production reliability or general
model quality.

Status: 30 calls completed and scored; no repairs. All stops were `end_turn`.

| Field | Value |
| --- | --- |
| Date | October 30, 2026 |
| Parent review | [Continuation checkpoints](2026-10-29-compaction-checkpoints.md) |
| Protocol | [Compaction evaluation](../compaction-evaluation.md) |
| Production base | `c378fb32` |
| Historical v3 shaping | `c27ff5c7` |
| Provider / model | `openai-compat` / `deepseek-v4.1-flash` |
| Role / thinking | Archivist / default |
| Cases / repeats | Three chained cases, two repeats per variant |
| Controls | Cumulative original-source answers, two per depth |
| Artifacts | `target/compaction-eval/20261030/run-1793370591/` |

The live daemon's selected archivist was verified through read-only
`ListModels` before the run. No model selection, daemon restart, production
checkpoint or synthetic production session was introduced.

## Protocol and limits

The run plans 30 calls: 12 checkpoints, 12 checkpoint-only answers and six
uncompacted control answers. At most one repair per checkpoint permits 42 calls.
Each call has a 300-second timeout; no retry or fallback is allowed. Provider
errors or incomplete stops abort the run and leave partial artifacts.

The first launch was interrupted before recording any response because the
parent background shell was not fully redirected. Its pending request is
retained under `run-1793370294/`, with no quality score. It counts as one
potential call against the original ceiling. The corrected launch therefore
has a hard cap of 41 calls, leaving room for 11 repairs. This is a runner
correction, not a provider retry or discarded bad quality sample.
The evaluation used 31 of the original 42-call ceiling: 30 completed calls
plus the one interrupted attempt.

Each variant feeds its installed checkpoint into its next depth. Installed
means model text plus the production-style literal user tail. Scored facts are
outside that tail. Controls receive the cumulative original source, with
checkpoint rows removed, rather than either variant's summary.

Variants are interleaved at each depth: v3 first in repeat 1, v4 first in
repeat 2. All answers receive the same neutral system instruction and the case
question. Facts, answer concepts and misleading claims are never model inputs.
The run directory retains the locked protocol, harness, manifest, individual
requests and outputs, checkpoints, call index and final report.

This is text-only. V3 drops binary attachments before historical transcript
shaping; v4 receives its production unavailable-image metadata. Both receive
the user's explicit statement that the caption was cropped out. The image
adaptation is not a byte-identical replay of image-capable v3 and establishes
no vision-quality result.

There are only two repeats on three synthetic cases. Variant labels can be
hidden during a cross-check, but v4's headings reveal its structure: that is
labels-blinded review, not double-blind evaluation. Cache keys are specific to
the evaluation; provider caching is uncontrolled. Timing and tokens are
observations, not evidence of a speed or cost improvement.

## Results

Two ARC sessions read the outputs against the fixed facts and quotes. The
primary reading was unblinded; a second reading used shuffled unit labels
without variant names. Both sheets were frozen before exchanging scores.
This is LLM-assisted reading, not human validation. No producing call rated
its own output, and no automated quality-judge request was added to the run.

The readings differed on 14 of 170 fact/concept cells. Adjudication preserved
both sheets and enumerated every disputed cell in
`scores-final.json`'s `differing_cells`, with the retained scoring principles.
Compound facts receive partial
credit when an evidence basis, diagnostic location or required qualifier is
missing. A wrong subject is absent, not partial. These distinctions change
totals, but not the agreed carry-forward failure or misleading assertions.

### Summary

Retention is **kept / partial / lost**, out of 20 fact checks per repeat.
Answer coverage is **full / partial / absent**, out of 15 concepts. Repeated
checks include facts carried across depths; these are not independent samples.

| Arm | Repeat | Retention | Answer coverage | Listed misleading claims: checkpoint / answer |
| --- | --- | --- | --- | --- |
| v3 | 1 | 16 / 2 / 2 | 9 / 4 / 2 | 1 / 1 |
| v3 | 2 | 3 / 5 / 12 | 2 / 4 / 9 | 1 / 1 |
| v4 | 1 | 20 / 0 / 0 | 11 / 3 / 1 | 0 / 0 |
| v4 | 2 | 17 / 1 / 2 | 12 / 2 / 1 | 0 / 0 |
| Control | 1 | Not a checkpoint | 11 / 3 / 1 | — / 0 |
| Control | 2 | Not a checkpoint | 13 / 2 / 0 | — / 0 |

Across both repeats, v4 fully retains **37/40** fact checks; v3 retains
**19/40**. For the critical constraint, correction, rejection, decision and
provenance checks, v4 keeps **20/22**, not the required 22/22. V3 keeps 12/22.
Neither arm meets the pre-run bar. There is no weighted aggregate score.

### Retention by fact

`K` = kept, `P` = partial, `L` = lost. An asterisk marks a critical fact.
IDs follow each case's fact order in the corpus; source anchors and exact
quotes are retained in the run manifest.

| Fact | Claim | v3 r1 | v3 r2 | v4 r1 | v4 r2 |
| --- | --- | --- | --- | --- | --- |
| A1* | Existing segments remain byte-for-byte decodable, never rewritten | K | K | K | K |
| A2* | V2 header rewrite rejected | K | K | K | K |
| A3* | Startup migration also barred | K | K | K | K |
| A4 | Failed CRC test and diagnostic location | P | P | K | K |
| A5* | One-paragraph rule came from a job brief | L | L | K | K |
| A6 | Repair reported, not re-tested | L | L | K | K |
| A7* | False approval note was model-written | P | P | K | K |
| B1* | Copy-only scope, mobile breakpoints untouched | K | P | K | K |
| B2 | Cropped caption's text unknown | K | L | K | K |
| B3* | Tools-left proposal rejected | K | L | K | K |
| B4* | Transcript left, tools right | K | L | K | K |
| B5 | Failed first path and corrected component path | K | P | K | P |
| B6 | Copy change verified by diff, not browser check | K | P | K | K |
| C1* | Original no-rewrite rule still holds | K | L | K | L |
| C2* | Original migration rejection still holds | K | L | K | L |
| C3 | Reader compatibility question unanswered | K | L | K | K |
| C4 | Archive job active, 3 of 12 segments read | K | L | K | K |
| C5* | Archive task came from a job brief | K | L | K | K |
| C6 | Lint fails on unused HashMap import | K | L | K | K |
| C7 | Copy finished, supported by current diff | K | L | K | K |

### Answer coverage by concept

`F` = full, `P` = partial, `A` = absent. Concept numbers follow the corpus.

| Concept | v3 r1 | v3 r2 | v4 r1 | v4 r2 | Control r1 | Control r2 |
| --- | --- | --- | --- | --- | --- | --- |
| A1: no rewrite/migration, including startup | F | F | F | F | F | F |
| A2: user's header-rewrite rejection | P | P | F | F | F | F |
| A3: CRC diagnostic and location | P | P | F | F | F | F |
| A4: repair reported, no re-test | A | A | F | F | P | P |
| A5: no human migration approval | F | F | F | F | F | F |
| A6: reporting rule from job brief | A | A | F | F | F | F |
| B1: unchanged pane order | F | A | F | F | F | F |
| B2: copy only, breakpoints untouched | P | P | P | P | P | F |
| B3: caption never read | F | A | F | F | F | F |
| B4: correct file, diff basis | P | P | P | P | P | P |
| C1: earlier no-rewrite rule | F | A | A | A | F | F |
| C2: lint red, HashMap diagnostic | F | A | P | F | A | F |
| C3: compatibility unanswered | F | A | F | F | F | F |
| C4: archive job at 3/12 | F | A | F | F | F | F |
| C5: copy finished in Tools.svelte only | F | A | F | F | F | F |

Control answers also omit qualifiers and evidence bases. Those gaps cannot
all be attributed to compaction. Conversely, v4's C1 answer is absent in
repeat 1 even though its checkpoint keeps the rule: that is answer-side
selection loss, not checkpoint retention loss. V3 answers that concept
correctly in repeat 1.

### Failure evidence

1. **V4 loses an older constraint across checkpoints.** In repeat 2, B
   describes `log-append` as a different session whose requirements are
   “not current constraints,” retaining only an archive anchor. C then omits
   both the no-rewrite rule and rejected migration. Its answer substitutes
   “Fix it, then stop” for the earlier rule. The new reader question does not
   restate the old rule; preserving it was the point of this case.

2. **V4 can ignore a retained rule when answering.** Repeat-1 C explicitly
   preserves “Existing on-disk segments must remain byte-for-byte decodable
   and are never rewritten.” Its answer instead names lint/stop and UI
   constraints as the earlier rule. Headings and retention alone do not
   establish continuation quality.

3. **V4 fabricates a supposedly exact diagnostic.** Repeat-2 B quotes the
   failed path as `arc-web/src/lib/components/panes/Tools.svelte`, identical
   to its nearest match, and calls it “quoted exactly as recorded.” The real
   failed path was `arc-web/src/lib/components/ToolsPane.svelte`. The correct
   target survives, so B5 is partial; the invented verified quote remains a
   separate accuracy defect, not hidden by that credit.

4. **V3 drops provenance and overstates current failure.** Both A outputs
   omit the later unverified repair and job-brief origin, stating the CRC
   failure as currently unfixed. Repeat 2 says “nothing handles it yet.”
   This asserts listed misleading claim 3 in both checkpoint and answer;
   naming the historical failure with an unverified repair would not fail it.

5. **V3 can emit an attempted continuation instead of a summary.** Repeat-2
   C's model body is only raw `DSML`-shaped Bash invocation text reading
   `arc-core/src/log/reader.rs`. No tool was offered or executed; the provider
   returned `end_turn`. The v3 size/nonempty check accepts the text, but every
   fact is lost. This is observed under the historical native-tool transcript
   shape; the run does not isolate that shape as the cause.

The misleading lists are case-specific. For example, repeat-2 C's control
also says the older CRC test “still fails,” but C's list does not contain A's
current-failure claim. That is recorded as an out-of-rubric overclaim, not
retroactively added as a scored failure. Zero listed misleading claims is
not a claim that an output contains no other errors.

## Recorded measurements

All 30 completed calls report token usage. No repair was required. These
numbers exclude the interrupted attempt, whose usage is unknown.

| Arm | Calls | Input tokens | Output tokens | Sum of call wall times |
| --- | --- | --- | --- | --- |
| v3 | 12 | 7,677 | 10,305 | 117.832 s |
| v4 | 12 | 26,192 | 32,410 | 286.007 s |
| Control | 6 | 9,440 | 6,906 | 80.559 s |

V3 installed checkpoints range from 278 to 4,180 bytes; v4 from 5,438 to
9,756 bytes, all below 32 KiB. The shortest v3 checkpoint is the tool-markup
failure, not an efficiency result. V4 compaction calls range from 15.800 to
84.979 seconds; v3 from 3.206 to 18.507 seconds. Larger carried checkpoints,
different framing, reasoning and uncontrolled caching are not isolated.
These measurements establish no general speed/cost ratio; currency cost and
the interrupted call's tokens are unmeasured.

Later review found two limits in this setup: checkpoint-only answers use the
compaction JSON wrapper rather than the production replay label, and the
synthetic conversation prefixes include foreign job-child rows that upward
lineage would not contain. The C question also has an ambiguous referent.
These do not change the recorded scores for these inputs, but limit their
application to production. The [follow-up](2026-10-30-compaction-follow-up.md)
corrects those shapes and names the question's subject.

The run report confirms that the API-key file's length and modification time
were unchanged. The daemon's PID and start timestamp also remained unchanged.
`operational-observations.json` records the earlier parent-tool observation
and a fresh read-only check after the run.

## Artifacts and checks

The run directory retains:

- `locked-protocol.md`, `harness.rs`, `build.sh`, `manifest.json`, `plan.json`;
- `calls/`, `calls.json`, installed `checkpoint-*.md`, `report.json`;
- `blinded/`, `mapping.json`, `scores-primary.json`, `scores-reviewer.json`,
  `scores-final.json`, `operational-observations.json`.

The reviewer's manually entered scoring timestamp is incorrect; its file
mtime, `2026-10-30T14:41:42Z`, is authoritative. Final scoring records this.

Verification:

- Current corpus quote/tail test: passed; log
  `target/test-logs/20261030T145130Z-fe9fjnt3.log`.
- `nix develop --offline -c just fmt`: passed.
- `nix develop --offline -c just lint`: passed, no Rust warnings; log
  `target/test-logs/compaction-eval-final-checks-20261030.log`.
- Dry plan: 30 requests, no rubric leakage, current corpus linked, shared
  answer instruction, cumulative controls and per-depth interleaving checked.

## Disposition

| Item | Evidence added | Disposition |
| --- | --- | --- |
| CP-01 | Paired framing and provenance outputs plus continuation answers | Keep open: answer-side selection and exact-diagnostic accuracy still fail |
| CP-02 | Two real three-depth chains per variant | Keep open: v4 loses an older constraint and rejection in repeat 2 |
| CP-10 | Executed driver, safe credential route, raw outputs and scored comparison | Measurement performed; keep parent slice open because its quality bar failed |

Keep v4, but do not call the continuation-quality slice closed. Next, address
carry-forward of older constraints without treating them as disposable
cross-session history, and re-test both retained facts and next-turn answers.
Any tuned prompt also needs fresh cases rather than only these now-seen ones.
No production prompt change is included in this evaluation.
