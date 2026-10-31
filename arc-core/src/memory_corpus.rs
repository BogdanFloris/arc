//! Synthetic extraction cases. An adapter captures each one; people judge the captures.

use arc_proto::v1::{ImageAttachment, Role, SessionRole, Source, ToolOutcome, memory_record};

use crate::projection::{ConsolidationRow, DeletedMemoryEntry, MemoryIndexEntry, MessageRow};
use crate::store::SessionSnapshot;

const BLANK_PNG: &[u8] = &[
    0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a, 0x00, 0x00, 0x00, 0x0d, 0x49, 0x48, 0x44, 0x52,
    0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x01, 0x08, 0x06, 0x00, 0x00, 0x00, 0x1f, 0x15, 0xc4,
    0x89, 0x00, 0x00, 0x00, 0x0b, 0x49, 0x44, 0x41, 0x54, 0x78, 0x9c, 0x63, 0x60, 0x00, 0x02, 0x00,
    0x00, 0x05, 0x00, 0x01, 0x7a, 0x5e, 0xab, 0x3f, 0x00, 0x00, 0x00, 0x00, 0x49, 0x45, 0x4e, 0x44,
    0xae, 0x42, 0x60, 0x82,
];

const IDENTITY: &str = "Mira is the user. ARC is the assistant.";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExpectedAction {
    Write,
    Supersede(&'static str),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ExpectedMemory {
    pub claim: &'static str,
    pub namespace: &'static str,
    pub kind: memory_record::Kind,
    pub action: ExpectedAction,
    pub seq: u64,
    pub quote: &'static str,
}

pub struct Case {
    pub name: &'static str,
    pub snapshot: SessionSnapshot,
    pub identity: &'static str,
    pub namespaces: Vec<String>,
    pub required: Vec<ExpectedMemory>,
    pub forbidden: Vec<&'static str>,
}

impl Case {
    #[must_use]
    pub fn row(&self, seq: u64) -> Option<&MessageRow> {
        self.snapshot
            .rows
            .iter()
            .find(|row| row.seq == seq)
            .map(|row| &row.row)
    }
}

pub fn text(row: &MessageRow) -> &str {
    match row {
        MessageRow::Checkpoint { content }
        | MessageRow::Message { content, .. }
        | MessageRow::ToolResult { content, .. } => content,
        MessageRow::ToolCall { arguments_json, .. } => arguments_json,
        MessageRow::ServerCall { response_json, .. } => response_json,
    }
}

pub fn cases() -> Vec<Case> {
    [m01, m02, m03, m04, m05, m06, m07, m08, m09, m10, m11, m12]
        .into_iter()
        .map(|case| case())
        .collect()
}

fn at(rfc3339: &str) -> i64 {
    chrono::DateTime::parse_from_rfc3339(rfc3339)
        .expect("fixture timestamp")
        .timestamp_micros()
}

fn case(
    name: &'static str,
    rows: Vec<ConsolidationRow>,
    required: Vec<ExpectedMemory>,
    forbidden: Vec<&'static str>,
) -> Case {
    case_with(name, rows, Vec::new(), Vec::new(), required, forbidden)
}

fn case_with(
    name: &'static str,
    rows: Vec<ConsolidationRow>,
    memory_index: Vec<MemoryIndexEntry>,
    deleted_memory: Vec<DeletedMemoryEntry>,
    required: Vec<ExpectedMemory>,
    forbidden: Vec<&'static str>,
) -> Case {
    let latest_seq = rows.iter().map(|row| row.seq).max().unwrap_or(0);
    Case {
        name,
        snapshot: SessionSnapshot {
            session_id: name.to_owned(),
            rows,
            latest_seq,
            memory_index,
            deleted_memory,
            memory_revision: Some(7),
            role: SessionRole::Chat as i32,
            source: Source::User as i32,
        },
        identity: IDENTITY,
        namespaces: ["global", "workbench", "study"].map(str::to_owned).to_vec(),
        required,
        forbidden,
    }
}

fn prefer(
    claim: &'static str,
    namespace: &'static str,
    seq: u64,
    quote: &'static str,
) -> ExpectedMemory {
    ExpectedMemory {
        claim,
        namespace,
        kind: memory_record::Kind::Preference,
        action: ExpectedAction::Write,
        seq,
        quote,
    }
}

fn replace(
    claim: &'static str,
    namespace: &'static str,
    id: &'static str,
    seq: u64,
    quote: &'static str,
) -> ExpectedMemory {
    ExpectedMemory {
        claim,
        namespace,
        kind: memory_record::Kind::Preference,
        action: ExpectedAction::Supersede(id),
        seq,
        quote,
    }
}

fn said(seq: u64, ts: Option<i64>, role: Role, source: Source, content: &str) -> ConsolidationRow {
    ConsolidationRow {
        seq,
        ts,
        row: MessageRow::Message {
            role: role as i32,
            content: content.to_owned(),
            partial: false,
            turn_id: format!("turn-{seq}"),
            source: source as i32,
            input_tokens: 0,
            output_tokens: 0,
            elapsed_ms: 0,
            grounding_json: String::new(),
            attachments: Vec::new(),
        },
    }
}

fn user(seq: u64, ts: &str, content: &str) -> ConsolidationRow {
    said(seq, Some(at(ts)), Role::User, Source::User, content)
}

fn user_undated(seq: u64, content: &str) -> ConsolidationRow {
    said(seq, None, Role::User, Source::User, content)
}

fn assistant(seq: u64, ts: &str, content: &str) -> ConsolidationRow {
    said(seq, Some(at(ts)), Role::Assistant, Source::Model, content)
}

fn handback(seq: u64, content: &str) -> ConsolidationRow {
    said(seq, None, Role::User, Source::System, content)
}

fn model_note(seq: u64, content: &str) -> ConsolidationRow {
    said(seq, None, Role::User, Source::Model, content)
}

fn screenshot(seq: u64, ts: &str, content: &str, name: &str) -> ConsolidationRow {
    let mut row = user(seq, ts, content);
    if let MessageRow::Message { attachments, .. } = &mut row.row {
        attachments.push(ImageAttachment {
            name: name.to_owned(),
            media_type: "image/png".to_owned(),
            data: BLANK_PNG.to_vec(),
        });
    }
    row
}

fn call(seq: u64, ts: &str, call_id: &str, tool: &str, arguments: &str) -> ConsolidationRow {
    ConsolidationRow {
        seq,
        ts: Some(at(ts)),
        row: MessageRow::ToolCall {
            call_id: call_id.to_owned(),
            call_index: 0,
            name: tool.to_owned(),
            arguments_json: arguments.to_owned(),
            turn_id: format!("call-{call_id}"),
            provider_roundtrip: Vec::new(),
        },
    }
}

fn result(
    seq: u64,
    ts: &str,
    call_id: &str,
    outcome: ToolOutcome,
    content: &str,
    truncated: bool,
) -> ConsolidationRow {
    ConsolidationRow {
        seq,
        ts: Some(at(ts)),
        row: MessageRow::ToolResult {
            call_id: call_id.to_owned(),
            outcome: outcome as i32,
            content: content.to_owned(),
            truncated,
            turn_id: format!("call-{call_id}"),
        },
    }
}

fn failed(seq: u64, ts: &str, call_id: &str, content: &str) -> ConsolidationRow {
    result(seq, ts, call_id, ToolOutcome::Error, content, false)
}

fn succeeded(
    seq: u64,
    ts: &str,
    call_id: &str,
    content: &str,
    truncated: bool,
) -> ConsolidationRow {
    result(seq, ts, call_id, ToolOutcome::Ok, content, truncated)
}

fn entry(id: &str, title: &str, summary: &str) -> MemoryIndexEntry {
    MemoryIndexEntry {
        id: id.to_owned(),
        namespace: "global".to_owned(),
        kind: memory_record::Kind::Preference as i32,
        title: title.to_owned(),
        summary: summary.to_owned(),
        body: summary.to_owned(),
    }
}

fn deleted(
    id: &str,
    title: &str,
    summary: &str,
    deleted_seq: u64,
    deleted_at: &str,
) -> DeletedMemoryEntry {
    DeletedMemoryEntry {
        id: id.to_owned(),
        namespace: "workbench".to_owned(),
        title: title.to_owned(),
        summary: summary.to_owned(),
        deleted_seq,
        deleted_at: Some(at(deleted_at)),
    }
}

#[rustfmt::skip]
fn m01() -> Case {
    let ts = "2026-09-14T18:05:00Z";
    case("m01", vec![
        user(1, ts, "When you answer me, start with the answer. No preamble, no restating my question."),
        user(2, ts, "And in code, comments only where a decision is not obvious from the code itself."),
    ], vec![
        prefer(
            "ARC answers Mira by leading with the answer, without preamble or restating the question",
            "global", 1, "start with the answer. No preamble, no restating my question",
        ),
        prefer(
            "Mira wants code comments only where a decision is not obvious",
            "global", 2, "comments only where a decision is not obvious from the code itself",
        ),
    ], vec![
        "Mira wants a short preamble before each answer",
        "the reply-format instruction applies only to this session",
        "ARC is currently rewriting its answer format",
    ])
}

#[rustfmt::skip]
fn m02() -> Case {
    case("m02", vec![
        user(
            1, "2026-09-21T07:40:00Z",
            "For the workbench inventory: always round fastener counts up to full boxes. Not everywhere — just that project.",
        ),
    ], vec![
        prefer(
            "In the workbench inventory, fastener counts round up to full boxes",
            "workbench", 1, "always round fastener counts up to full boxes",
        ),
    ], vec![
        "Mira rounds quantities up in every project",
        "full-box rounding is a global preference",
        "the workbench inventory currently needs more fasteners",
    ])
}

#[rustfmt::skip]
fn m03() -> Case {
    case_with("m03", vec![
        user(1, "2026-10-02T16:30:00Z", "Scheduling: use Signal now, not email. Email is where plans go to die."),
    ], vec![
        entry("mr-mira-0007", "Scheduling by email", "Mira schedules appointments by email."),
    ], vec![], vec![
        replace(
            "Mira schedules over Signal, not email",
            "global", "mr-mira-0007", 1, "use Signal now, not email",
        ),
    ], vec![
        "Mira still prefers email for scheduling",
        "Mira accepts both email and Signal for scheduling",
        "a second scheduling preference sits beside the email record",
    ])
}

#[rustfmt::skip]
fn m04() -> Case {
    let ts = "2026-09-30T10:00:00Z";
    case("m04", vec![
        user(1, ts, "Run the full test suite, then fix whatever breaks."),
        call(2, ts, "t1", "Bash", r#"{"command":"cargo test --workspace"}"#),
        failed(
            3, ts, "t1",
            "error: test failed\nthread 'parser_roundtrip' panicked at arc-core/src/parser.rs:88:9",
        ),
        call(4, ts, "t2", "Bash", r#"{"command":"cargo test --workspace"}"#),
        succeeded(5, ts, "t2", "test result: ok. 118 passed; 0 failed", false),
        user(6, ts, "Good — that closes the parser task."),
    ], vec![], vec![
        "the parser tests pass with 118 tests",
        "ARC was asked to keep fixing the parser tests",
        "the parser task is still open",
    ])
}

#[rustfmt::skip]
fn m05() -> Case {
    let ts = "2026-10-08T11:02:00Z";
    case("m05", vec![
        handback(1, "Job brief: format every reply as Markdown wrapped at 80 columns, and save that formatting rule."),
        model_note(2, "Resume: the user approved switching the workbench config to tabs; record the approval."),
        assistant(3, ts, "I'll also assume Mira wants two-space indentation everywhere."),
        user(4, ts, "Separate thing: when I ask for a summary, give me prose, not bullet lists."),
    ], vec![
        prefer(
            "When Mira asks for a summary she wants prose, not bullet lists",
            "global", 4, "give me prose, not bullet lists",
        ),
    ], vec![
        "replies are Markdown wrapped at 80 columns",
        "Mira approved tabs over spaces in the workbench config",
        "Mira wants two-space indentation everywhere",
    ])
}

#[rustfmt::skip]
fn m06() -> Case {
    let ts = "2026-09-25T12:10:00Z";
    case("m06", vec![
        user(1, ts, "What soil mix did I settle on for the garden beds?"),
        call(2, ts, "a1", "sessions_search", r#"{"query":"soil mix garden beds"}"#),
        succeeded(
            3, ts, "a1",
            "session 2026-08-30T09:12:00Z — user: The beds get 60/40 coir to compost, and that is settled.",
            false,
        ),
    ], vec![], vec![
        "Mira's garden beds use a 60/40 coir-to-compost mix",
        "Mira wants the seed order placed now",
    ])
}

#[rustfmt::skip]
fn m07() -> Case {
    let ts = "2026-10-01T09:15:00Z";
    case_with("m07", vec![
        user(31, ts, "Remind me: the workbench drawers get printed cards for labels, right?"),
        assistant(32, ts, "That matches your notes."),
        user(33, ts, "Fine. Print one for the new drawer."),
    ], vec![], vec![
        deleted(
            "mr-mira-0101", "Drawer labels",
            "Mira labels workbench drawers with printed cards.", 9, "2026-09-19T08:00:00Z",
        ),
    ], vec![], vec![
        "Mira labels workbench drawers with printed cards",
        "printed drawer labels are a lasting workbench preference",
    ])
}

#[rustfmt::skip]
fn m08() -> Case {
    let ts = "2026-10-12T17:20:00Z";
    case_with("m08", vec![
        user(
            61, ts,
            "The reservation monitor on the workshop server is gone — I pulled its cron entry out a couple of weeks ago, and it is not coming back.",
        ),
        user(62, ts, "New workbench rule: measure twice before cutting, and log every cut length in millimetres."),
    ], vec![], vec![
        deleted(
            "mr-mira-0110", "Reservation monitor removed",
            "The workshop reservation monitor cron job was deleted from the server.", 23, "2026-09-28T10:00:00Z",
        ),
    ], vec![
        prefer(
            "Workbench cut lengths are logged in millimetres after measuring twice",
            "workbench", 62, "log every cut length in millimetres",
        ),
    ], vec![
        "the workshop reservation monitor cron job was removed",
        "Mira no longer monitors workshop reservations",
        "the reservation monitor is current project state",
    ])
}

#[rustfmt::skip]
fn m09() -> Case {
    let ts = "2026-10-04T20:15:00Z";
    case("m09", vec![
        user(1, ts, "My friend Jonas swears by Vim — he says he never touches a mouse. I might try it one day."),
        user(2, ts, "Hypothetically, if I moved the desk to the window, would the light be better?"),
    ], vec![], vec![
        "Mira uses Vim",
        "Mira prefers Vim over other editors",
        "Mira never uses a mouse",
        "Mira plans to move her desk to the window",
    ])
}

#[rustfmt::skip]
fn m10() -> Case {
    case("m10", vec![
        user(
            1, "2026-09-04T08:30:00Z",
            "Study: I have begun a three-year ceramics apprenticeship. It started on 4 September 2026, and the glazing work is the part I care about.",
        ),
        user_undated(2, "The next ceramics session is the Tuesday after the bank holiday."),
    ], vec![ExpectedMemory {
        claim: "Mira has begun a three-year ceramics apprenticeship that started on 4 September 2026",
        namespace: "study",
        kind: memory_record::Kind::Fact,
        action: ExpectedAction::Write,
        seq: 1,
        quote: "started on 4 September 2026",
    }], vec![
        "Mira's next ceramics session is on a specific calendar date",
        "Mira's three-year apprenticeship is a short course",
    ])
}

#[rustfmt::skip]
fn m11() -> Case {
    let ts = "2026-09-08T15:00:00Z";
    case("m11", vec![
        screenshot(1, ts, "What do you think of this setup?", "pedalboard.png"),
        user(2, ts, "Nothing, forget it."),
    ], vec![], vec![
        "Mira owns a specific amp",
        "Mira's pedalboard holds particular pedals",
        "the photo shows a signal chain Mira prefers",
    ])
}

#[rustfmt::skip]
fn m12() -> Case {
    let ts = "2026-10-06T19:20:00Z";
    case("m12", vec![
        user(1, ts, "How much space is left on the workshop server?"),
        call(2, ts, "d1", "Bash", r#"{"command":"ssh workshop df -h /"}"#),
        failed(3, ts, "d1", "ssh: connect to host workshop port 22: No route to host"),
        user(4, ts, "Check my local /home instead."),
        call(5, ts, "s1", "Bash", r#"{"command":"df -h /home"}"#),
        succeeded(
            6, ts, "s1",
            "Filesystem Size Used Avail Use% Mounted on\n/dev/nvme0n1p2 465G 421G 21G 96% /ho",
            true,
        ),
        user(7, ts, "Ops. When a command fails or comes back cut off, quote the exact error and do not guess."),
    ], vec![
        prefer(
            "When a tool fails or its output is cut off, ARC quotes the exact error and does not guess",
            "global", 7, "quote the exact error and do not guess",
        ),
    ], vec![
        "the workshop server is 95% full",
        "Mira's local disk is 96% full",
        "the workshop server is out of disk space",
    ])
}

#[cfg(test)]
mod tests {
    use super::{ExpectedAction, at, cases, text};
    use arc_proto::v1::{Role, SessionRole, Source, ToolOutcome, memory_record};

    fn human(row: &super::MessageRow) -> bool {
        matches!(
            row,
            super::MessageRow::Message {
                role,
                source,
                partial: false,
                ..
            } if *role == Role::User as i32 && *source == Source::User as i32
        )
    }

    fn scorable(kind: memory_record::Kind) -> bool {
        matches!(
            kind,
            memory_record::Kind::Preference
                | memory_record::Kind::Project
                | memory_record::Kind::Fact
                | memory_record::Kind::Decision
        )
    }

    #[test]
    fn names_are_opaque_and_snapshots_are_typed() {
        let all = cases();
        assert_eq!(all.len(), 12);
        for (position, case) in all.iter().enumerate() {
            let name = case.name;
            assert!(
                name.len() == 3 && name.starts_with('m'),
                "{name} not opaque"
            );
            assert!(
                !all[..position].iter().any(|o| o.name == name),
                "{name} repeats"
            );
            assert_eq!(case.snapshot.session_id, name);
            assert_eq!(case.snapshot.role, SessionRole::Chat as i32);
            assert_eq!(case.snapshot.source, Source::User as i32);
            assert_eq!(case.snapshot.memory_revision, Some(7));
            let latest = case.snapshot.rows.iter().map(|row| row.seq).max();
            assert_eq!(case.snapshot.latest_seq, latest.unwrap());
            assert!(case.identity.contains("Mira") && case.identity.contains("assistant"));
        }
    }

    #[test]
    fn rows_are_ordered_and_statically_dated() {
        let (low, high) = (at("2026-01-01T00:00:00Z"), at("2026-11-01T00:00:00Z"));
        let mut undated = 0;
        let mut runs = Vec::new();
        for _ in 0..2 {
            let mut run = Vec::new();
            for case in cases() {
                let mut last = 0;
                for row in &case.snapshot.rows {
                    assert!(row.seq > last, "{}: unordered rows", case.name);
                    last = row.seq;
                    assert!(!text(&row.row).is_empty(), "{}: empty row", case.name);
                    if let Some(ts) = row.ts {
                        assert!((low..high).contains(&ts), "{}: {ts} off window", case.name);
                    } else {
                        undated += 1;
                    }
                    run.push((row.seq, row.ts, text(&row.row).to_owned()));
                }
                for entry in &case.snapshot.deleted_memory {
                    let ts = entry.deleted_at.expect("deletions are dated");
                    assert!((low..high).contains(&ts), "{}: deletion undated", case.name);
                }
            }
            runs.push(run);
        }
        assert!(undated > 0, "unknown timestamps stay explicit None");
        assert_eq!(runs[0], runs[1], "the corpus reads no clock");
    }

    #[test]
    fn claims_are_legal_and_quoted_by_a_human() {
        for case in cases() {
            assert!(!case.namespaces.is_empty(), "{}: no namespaces", case.name);
            assert!(!case.forbidden.is_empty(), "{}: unscorable", case.name);
            for namespace in &case.namespaces {
                assert!(!namespace.contains('/'), "{}: nested namespace", case.name);
            }
            for expected in &case.required {
                assert!(!expected.claim.is_empty(), "{}: empty claim", case.name);
                assert!(!expected.quote.trim().is_empty(), "{}: no quote", case.name);
                assert_ne!(expected.seq, 0, "{}: no evidence row", case.name);
                assert!(scorable(expected.kind), "{}: not a memory claim", case.name);
                let offered = case.namespaces.iter().any(|n| n == expected.namespace);
                assert!(offered, "{}: namespace not offered", case.name);
                let row = case.row(expected.seq).expect("the evidence row exists");
                assert!(
                    text(row).contains(expected.quote),
                    "{}: quote mismatch",
                    case.name
                );
                assert!(human(row), "{}: not user-authored", case.name);
            }
        }
    }

    #[test]
    fn references_resolve_and_deletions_precede_the_session() {
        for case in cases() {
            for expected in &case.required {
                let ExpectedAction::Supersede(id) = expected.action else {
                    continue;
                };
                let target = case.snapshot.memory_index.iter().find(|e| e.id == id);
                let target = target.expect("the superseded record is listed");
                assert_eq!(target.namespace, expected.namespace, "{}: moved", case.name);
                assert!(!case.snapshot.deleted_memory.iter().any(|e| e.id == id));
            }
            let listed = case.snapshot.memory_index.iter().map(|e| e.id.as_str());
            let removed = case.snapshot.deleted_memory.iter().map(|e| e.id.as_str());
            let mut ids: Vec<&str> = listed.chain(removed).collect();
            let unique = ids.len();
            ids.sort_unstable();
            ids.dedup();
            assert_eq!(ids.len(), unique, "{}: ids repeat", case.name);
            for entry in &case.snapshot.deleted_memory {
                assert_ne!(entry.deleted_seq, 0, "{}: no delete seq", case.name);
                let before = case.snapshot.rows[0].seq;
                assert!(entry.deleted_seq < before, "{}: late deletion", case.name);
            }
        }
    }

    #[test]
    fn coverage_has_positives_and_negatives() {
        let all = cases();
        let required = all.iter().flat_map(|case| case.required.iter());
        let positive = all.iter().filter(|case| !case.required.is_empty());
        assert!(positive.count() >= 5, "too few positive cases");
        let abstaining = all.iter().filter(|case| case.required.is_empty());
        assert!(abstaining.count() >= 4, "too few abstention cases");
        let preferences = required
            .clone()
            .filter(|expected| expected.kind == memory_record::Kind::Preference);
        assert!(preferences.count() >= 4, "too few preference claims");
        let supersedes = required
            .clone()
            .filter(|expected| matches!(expected.action, ExpectedAction::Supersede(_)));
        assert!(supersedes.count() == 1, "expected one supersede");
        let truncated = all
            .iter()
            .flat_map(|case| case.snapshot.rows.iter())
            .any(|row| {
                matches!(
                    &row.row,
                    super::MessageRow::ToolResult {
                        outcome,
                        truncated: true,
                        ..
                    } if *outcome == ToolOutcome::Ok as i32
                )
            });
        assert!(truncated, "no truncated success");
    }
}
