# Memory: curation and progressive disclosure

Research and proposal, October 31, 2026. [DESIGN.md](DESIGN.md) remains the
architectural authority. Bogdan authorized staged implementation on October 31;
the first slice is extraction provenance and deletion feedback under DESIGN §5.
Broader capture, hierarchy, and viewer contracts must be specified before their
respective implementation.

Bogdan agrees with the diagnosis below and wants ARC to handle routine memory
maintenance. The agreed direction is a small always-visible core, short briefs
for other segments, and a tree with fixed roots and model-managed branches.
Basic save/update visibility must arrive alongside better writing. Bogdan also
wants a more useful viewer, especially in the TUI, with easy access to depth.
Detailed loading, interaction, and event contracts below remain proposals.

## 1. Conclusion

Improve writing, feedback, and visibility before replacing retrieval or storage.
Keep durable records and the searchable archive. Let the conversational model
capture clear preferences and corrections; make the background archivist curate
existing knowledge rather than mainly collect new facts. Human review should be
an escape hatch, not recurring housekeeping.

A shallow namespace tree should replace the flat, always-loaded record index
as the navigation model. Keep stable record ids, separate kinds, and plain titles.
Use slash-delimited namespace paths to represent the tree, not to encode types
in titles. This is a proposal, not current behavior.

## 2. Evidence from ARC

The read-only audit used the event log and temporary copies of the index.
Memory events span August 28, 2026, 16:02 UTC through October 30, 2026, 17:04 UTC.
The independently verified index snapshot was October 31, 2026, 11:50 UTC.
Temporary copies were removed; the audit did not change durable state.

| Writer | New records | Replacement records |
| --- | ---: | ---: |
| Conversational model tools | 31 | 17 |
| Background extractor | 69 | 6 |
| Total | 100 | 23 |

Each supersede creates a replacement record. Of all 123 records, 82 were
subsequently deleted; 41 remained, comprising 21 active and 20 superseded.
There were 47 accept events. Delete and accept counts concern distinct records,
but a record can have been accepted before deletion.

In October, 48 records were written: 10 by model tools and 38 by the extractor.
There were 40 deletions and 8 accepts. Since October 24 at 00:00 UTC, 9 records
were written and 8 deleted; those 8 were created within the same window.

These are not rejection rates. The log cannot distinguish rejecting an unwanted
memory from deleting an obsolete or previously accepted one. It also cannot
distinguish deletion in the review queue from deletion in the full memory list.
There are no recorded reasons. Counts alone do not establish why quality changed.

Deleted titles included “ARC phase status,” “WoW reservation monitor removed,”
and “Compaction prompt v4.3 committed, awaiting deployment.” These illustrate
task-history leakage. Preferences were also deleted, so task residue does not
explain every deletion.

### Implementation findings

| Finding | Source at audit time |
| --- | --- |
| The always-present memory rules teach retrieval, not proactive capture. Writing relies on the tool description. | `arc-core/src/session.rs:33`; `arc-core/src/tool/builtin/memory.rs:254` |
| Extraction renders message role and content, omitting authorship and timestamps. A system handback in an eligible conversation can appear as `user: ...`. | `arc-core/src/consolidation/extract.rs:315–418`; `arc-core/src/session.rs:1068–1086` |
| Extraction receives existing active records, but no review or rejection examples. Deletion removes the projected record and its FTS entry. | `arc-core/src/store.rs:88–115`; `arc-core/src/projection.rs:2309–2320` |
| Later consolidation passes read the session again, bounded to a transcript window. Active-record deduplication does not guard against re-saving deleted facts. | `arc-core/src/store.rs:98`; `arc-core/src/consolidation/extract.rs:315–378,516–534` |
| The web client has no memory surface and ignores `ReviewChanged` notifications. | `arc-web/src/lib/workspace.svelte.ts:647–671`; `arcd/src/daemon.rs:396–407` |
| The automatic index is capped at 8,000 characters and cuts the tail of a fixed namespace/kind/title ordering, not the least useful records. | `arc-core/src/memory.rs:3–27`; `arc-core/src/projection.rs:987–993` |

The design promises review feedback that improves extraction, but the
implementation does not supply it. It also says ambiguous near matches go to
review; current deduplication does not implement a separate candidate path.
Resolve these mismatches before expanding automation.

Missing provenance is a demonstrated input defect, not proof that it caused
each unwanted record. Re-saving unwanted information is not mechanically
prevented. A same-title write after deletion was observed once, but that alone
does not prove unwanted resurrection or establish a recurrence rate.

## 3. Proposed ownership and write policy

- **Conversational capture:** save a clear durable preference, correction, or
  decision when learned, without waiting for “remember this” or asking permission
  for every ordinary save. Update an existing record instead of creating siblings.
- **Background curation:** reconcile missed changes, consolidate related records,
  and correct superseded information. Do not turn implementation results,
  deployment status, transient failures, or assistant suggestions into user facts.
- **Uncertainty:** leave ambiguous information in the searchable archive rather
  than converting it into a permanent claim. A possibility is not a decision.
- **Evidence:** retain authorship, source-message anchors, and dates. Resolve
  relative dates from recorded evidence, not a guessed clock.
- **Feedback:** preserve relevant rejection evidence and use it during later
  capture and consolidation. Distinguish wrong, obsolete, duplicate, and unwanted
  when known; an optional reason or conversational correction should suffice.
  Do not require Bogdan to label every deletion.
- **Scope:** a deletion is not automatically a topic-wide prohibition.
  “Do not retain this topic” needs stronger treatment than removing one stale
  record. Projection removal also does not erase source events from the log.
- **Visibility:** show concise saved/updated notices with details and a reversible,
  event-driven removal action in both clients alongside the writing improvements.
  Notices should open the affected record. Provide quiet background change
  history; do not make approval a prerequisite for every save or wait for the
  full tree viewer before making writes visible.

The current extractor prompt already asks for durable facts that change future
replies. Repeating that instruction more forcefully is not a substitute for
better evidence, personalized feedback, or clear ownership.

## 4. Proposed tree

```text
memory
├── global
├── projects
│   ├── arc
│   ├── homelab
│   ├── esp32dev
│   ├── computer-enhance
│   └── ...
└── bogdan
    ├── learning
    ├── guitar
    ├── fitness
    └── career
```

These are example branches, not a request to create empty folders. Records can
live directly in a branch. Add another level only when actual contents need it;
do not mirror repository directories or build a taxonomy of every conversation.

The three roots are fixed. ARC manages placement, sub-branch creation, merges,
splits, and renames below them without routine human approval. Root changes
require a proposal supported by actual records that do not fit. Structural
autonomy does not authorize broadening a preference's scope or expanding the
always-visible core without evidence of cross-session relevance.

### Placement

| Branch | Meaning | Examples |
| --- | --- | --- |
| `global` | Small, deliberately curated working preferences that should affect almost every interaction. Not a default bucket for unclassified facts. | Reply style, collaboration boundaries, cross-project workflow preferences. |
| `projects/<name>` | Durable knowledge and preferences specific to that project. A project is an effort, not necessarily a configured repository. | One canonical CAD model per homelab design. |
| `bogdan/<topic>` | Personal background, goals, interests, equipment, and domain-specific preferences. | Guitar gear, training constraints, learning goals. |

The distinction is **how ARC should work with Bogdan everywhere** versus
**what ARC knows about Bogdan in a particular domain**. Personal importance alone
does not make a fact always relevant.

Use one canonical home for each record. Cross-cutting records can link to related
records without copying facts into several branches. A scoped project preference
must not become global unless Bogdan generalizes it. Moving a record or promoting
it into the core must preserve its provenance and original scope.

Human-owned identity remains separate. Do not copy its contents into memory or
use automatic curation to rewrite it. Repository rules and architecture remain
in `AGENTS.md` and project documentation, not duplicate memory records.

### Paths, kinds, and titles

Use both a tree and slash-delimited paths: they are two representations of the
same hierarchy. Keep record type independent from location.

```text
namespace: projects/homelab
kind:      preference
title:     One canonical CAD model
id:        <stable record id>
```

The current `global/preference` index display combines namespace and kind.
It is not a hierarchical title. Do not turn kinds such as `fact`, `decision`,
or `preference` into the top-level folders, or put paths into titles.

Store a namespace path rather than introducing a separate parent-pointer tree
for every record. A UI can render `projects/homelab` as a tree. Record ids remain
stable when placement changes; links must not depend on a title or path.

## 5. Progressive disclosure

Always visible:

1. Human-owned identity and harness rules, as today.
2. Concise summaries of the curated `global` core. A summary must carry enough
   of the preference to use it without reading the body.
3. A bounded directory of branch names and short scope briefs, not every record
   title across every project and personal topic.
4. The selected project's brief, when a configured project supplies that context.
   This does not automatically load all its memories.

On demand:

- Opening a branch returns its brief, immediate child branches, and a bounded,
  paginated index of its own records.
- Reading a record returns its full body and evidence.
- Search continues to work across the entire tree. A model need not traverse
  several folders when it already knows the subject or record id.
- Browsing and searching may cross project branches; context is not permission.

For example, a directory entry might say:

```text
projects/homelab — homelab design choices and CAD workflow preferences
bogdan/guitar   — instruments, amp, and playing interests
```

Briefs describe what can be found, not another source of independently maintained
facts. Derive directories deterministically where practical. If an LLM generates
durable briefs, persist their results and source references through events;
replay must not call a model to reconstruct them.

Both the core and directory need explicit budgets and visible overflow. Do not
silently drop later-alphabet branches or automatically promote every cross-project
fact into `global`. Initial budgets and depth limits need replay measurements,
not arbitrary performance claims.

Keep the automatic prefix stable during a session. Writes become visible through
tool results or explicit memory-change context, not repeated rewriting of the
system prefix. Define snapshot refresh behavior before implementation.

This changes DESIGN §5.2/§5.5: the automatic all-record index would become core
summaries plus a directory. It remains explicit tool-driven retrieval for detail,
not silent per-turn semantic retrieval. Namespace validation, branch browsing,
brief ownership, and event-driven moves require contracts before code changes.
Existing records must not be moved by rewriting historical events or editing
SQLite directly.

## 6. Viewer and change visibility

Treat browsing as a way to inspect what ARC believes and why, not just a queue
for accepting or deleting records. The TUI needs a real drill-down path, not
only a larger version of the current popup.

The capture-and-visibility slice added full-record drill-down, including the
body and provenance. Its browse layout still shared a flat popup
with `:review`. A preview cap is reasonable when the full record is reachable;
current memory should not otherwise feel like a review queue.

The TUI browser now groups existing namespaces in a shallow, collapsible tree,
with title-first records and a selected-record pane on wide terminals. Search
crosses branches and shows record paths. Narrow terminals retain full-record
drill-down. Current, Changes, and Review remain separate views; the existing
commands open them directly. This does not introduce the deeper namespace
hierarchy, move records, or change automatic context.

`m` opens Current. `1`/`2`/`3` select Current/Changes/Review; Tab cycles through
them without changing the pane's frame, tab row, or footer position. `/` edits the
cross-branch filter and `c` clears it. Removal remains confirmed with `dd`;
opening a record still exposes the complete body and provenance.

Proposed interaction:

- Browse the tree with branch briefs and record counts. Show the current path
  and distinguish the always-visible core from on-demand memory.
- Search across all branches or within the current branch. Search results and
  save/update notices should open the same record detail view.
- Open a record into a scrollable full-detail view. Show its complete body,
  namespace, kind, dates, and status; do not silently truncate long records.
- Follow related records and replacement history, including the previous and
  current versions of a changed fact.
- Open source conversations at the relevant message anchors. Label human,
  model, and system evidence accurately; show missing provenance as unknown.
- Return from a source, related record, or detail view without losing the
  previous path, search, selection, or scroll position.
- Correct a record conversationally or remove it through the event-driven
  confirmed removal path. Browsing must not count as acceptance.

Keep recent changes separate from the complete browser. Basic notices and a
way to inspect the changed record belong in the writing phase; the full tree,
history navigation, and source drill-down can follow. Support the same memory
semantics in web and TUI without requiring identical layouts or fixed keybindings.
Viewer reads must not need a model call.

## 7. External lessons

Primary sources checked on October 31, 2026:

| Source | Useful lesson; limit |
| --- | --- |
| Hermes, *Persistent Memory* — `https://hermes-agent.nousresearch.com/docs/user-guide/features/memory` | Agent-managed bounded notes and a frozen session-start snapshot. Borrow curation ownership and bounded context, not filesystem state as ARC's authority. |
| Letta, *Memory & dreaming* — `https://docs.letta.com/configuration/memory` | Direct updates plus background consolidation, with optional agent review rather than human approval. Another model pass costs tokens and needs evaluation. |
| Mastra, *Observational Memory* — `https://mastra.ai/research/observational-memory` | Separate observation from consolidation. Its context-history replacement is not a drop-in durable personal-memory policy; do not import task state wholesale. |
| LongMemEval — `https://arxiv.org/abs/2410.10813` | Evaluate extraction, multi-session reasoning, temporal reasoning, updates, and abstention. Benchmark recall does not measure Bogdan's maintenance burden. |
| PersonaMem-v3 — `https://arxiv.org/abs/2608.21381` | Evaluate restraint when personalization is outdated or unnecessary. Its broader profiling tasks are not a reason to infer more personal traits in ARC. |

These sources motivate experiments; they do not establish that the proposed tree
or write policy improves ARC. No comparative model evaluation was run.

## 8. Sequence and acceptance

The first code slice implements source-labelled, dated extraction input,
metadata-only deletion feedback rebuilt from events, exact deleted-fingerprint
suppression, and a memory-revision check before consolidation commits. The
projection schema is now version 26; event/protobuf schemas are unchanged.

The protection slice has not been deployed. It did not change conversational
capture, the automatic memory index, tree namespaces, or either viewer. The
[v6 baseline](memory-evaluation-results.md) subsequently covered all eight
required synthetic claims in both repeats, with no unwanted saves and one kind
mismatch. It did not test normal conversation capture or scheduling. Deletion
reasons, semantic recurrence, and ambiguous near-match routing remain unfinished.

Unknown-source legacy messages deliberately do not select relevant records or
feedback: missing provenance must not become human authorship. Normal daemon
startup rebuilds an older index from the log. The existing `arc rebuild` verifier
can still fail on a pre-26 index when it queries a table absent from that schema;
clearer cross-version diagnostics are outside this slice.

1. Amend DESIGN §5 for agreed ownership, feedback, context, and hierarchy contracts.
2. Repair extraction provenance and make rejection evidence available to writers.
3. Replay representative conversations before increasing automatic writes:
   accepted and deleted records, missed preferences, changed decisions, system
   handbacks, scoped requests, and conversations that should produce nothing.
4. Add deliberate conversational capture and background curation together with
   basic save/update visibility and record inspection in TUI and web. Compare
   against the current policy with the same model before blaming models.
5. Add core/directory disclosure and the deeper viewer: tree navigation, full
   record detail, related records, history, and source drill-down. Verify branch
   discovery, direct search, bounded context, and cache stability on the same
   replay set.

Measure unwanted saves, missed corrections, duplication, resurrection after
rejection, user effort, retrieval success, prompt size, model cost, and delay
between learning and saving. Do not optimize for number of records created.
Track deletion separately from known rejection reasons.

Projection changes need deterministic replay tests. Extraction needs tests for
source-labelled input, dates, scope, and later passes after rejection. Hierarchy
needs tests for moves, stable ids, cross-branch search, pagination, and overflow.
UI changes need removal/undo and notification coverage, complete reading of long
records, source/history navigation, and preservation of location on return.
Render TUI frames in tests, including long records and narrow terminals.

Do not add embeddings, a knowledge graph, or an external memory service without
evidence that the revised explicit retrieval path is insufficient. Do not
introduce automatic destructive deletion or an unbounded always-loaded core as
an incidental part of this work.

## 9. Conversational capture and visibility slice

DESIGN §5/§7 specifies the implemented bounded contract:

- Stable harness instructions make clear human preferences, corrections, and
  decisions eligible for immediate conversational tool writes. No new classifier
  or model pass, tree namespaces, or context assembly.
- Recorded nonhuman and unknown user-role inputs get visible authorship labels
  in live delivery and replay. Actual human text and attachments are preserved.
- Conversational creates avoid exact active duplicates. Unchanged supersedes
  are no-ops; body-only corrections remain possible. Deleted fingerprints
  require an explicit human re-learning request. These are lexical protections,
  not semantic recurrence detection.
- The daemon checks the pre-dispatch memory revision under the append lock.
  An intervening memory change refuses the prepared write, including when
  another turn saves the same fingerprint or deletes it during the tool call.
- A schema-27 projection exposes the latest 20 content changes, with recorded
  source and optional time, but no bodies. `ReviewChanged` triggers a refetch;
  reconnects recover history without notification replay.
- Both clients offer quiet save/update visibility, full scrollable active-record
  detail and provenance, confirmed removal, and explicit undo. No inferred
  authorship, historical-body preview of deleted records, or fake message anchor.
- Undo names an id and deletion sequence. The daemon checks current state and
  recovers the original active record from the append-only log before appending
  a user-origin create with the same id. It trusts no client-supplied body and
  never retries uncertain actions. Original provenance and historical deletion
  feedback remain.

Verified October 31, 2026: 865 Rust tests, 132 web unit tests, and 82 Chromium
browser tests passed. Workspace formatting, lint, web type checks, and the
production web build passed. The slice is not deployed; installed-phone
acceptance remains untested.

These scripted tests do not establish that the conversational model captures
more useful preferences in practice. That needs a separate observed comparison
on fresh cases before tree or context-assembly changes.
