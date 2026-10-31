use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::{Mutex, MutexGuard, PoisonError};

use arc_proto::v1::{
    BranchMarked, Event, HistoryEntry, HistoryMessage, HistoryServerCall, HistoryToolCall,
    HistoryToolResult, ImageAttachment, MemoryChange, MemoryChanges, MemoryEvent, MemoryRecord,
    MemoryRecordCreated, MemoryRecordDeleted, MemoryRecordReviewed, MemoryRecordSuperseded,
    MemoryRecordUpdated, MessageAppended, Provenance, ProvenanceEntry, Role, RoleEvent,
    RoleModelSelected, ServerCallRecorded, SessionCompacted, SessionConsolidated, SessionCreated,
    SessionEvent, SessionRole, SessionThinkingSelected, SessionTitled, Source, ToolCallIssued,
    ToolResultRecorded, event, history_entry, memory_change, memory_event, memory_record,
    role_event, session_event,
};
use prost_types::Timestamp;
use rusqlite::{Connection, OpenFlags, OptionalExtension, Transaction};

use crate::log;

// bump on any SCHEMA change; the daemon deletes the index and replays
// 9: messages gained the source column
// 10: messages gained input_tokens, output_tokens, elapsed_ms
// 11: sessions gained provider, model columns
// 12: sessions gained the source column
// 13: memory_records gained created_at, superseded_at
// 14: memory_fts indexes memory records for ranked search
// 15: messages gained grounding_json and the server-call kind
// 16: sessions split dispatched_by out of parent_session and gained disposition
// 17: compactions records SessionCompacted, applied by the transcript builder
// 18: role_selections records RoleModelSelected, one row per role
// 26: deleted_memory retains feedback after removal
// 27: memory_changes records recent content changes without bodies
pub(crate) const SCHEMA_VERSION: u32 = 27;

const LAST_SEQ_KEY: &str = "last_seq";

const MEMORY_REVISION_KEY: &str = "memory_revision";

// Bound reads, not durable history.
pub(crate) const MAX_MEMORY_CHANGES: usize = 20;

const SCHEMA_VERSION_KEY: &str = "schema_version";

const SCHEMA: &str = "\
CREATE TABLE IF NOT EXISTS tool_changed_paths (
    result_seq INTEGER NOT NULL,
    path TEXT NOT NULL,
    PRIMARY KEY (result_seq, path)
);

CREATE TABLE IF NOT EXISTS context_status (
    session_id TEXT PRIMARY KEY,
    input_tokens INTEGER NOT NULL,
    context_window INTEGER,
    compact_at INTEGER,
    observed_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS sessions (
    id             TEXT PRIMARY KEY,
    parent_session TEXT,
    fork_point     INTEGER,
    dispatched_by  TEXT,
    project        TEXT,
    working_directory TEXT,
    title          TEXT,
    started_at     INTEGER,
    consolidated_through INTEGER,
    role           INTEGER NOT NULL DEFAULT 0,
    provider       TEXT,
    model          TEXT,
    choice         TEXT,
    editing        TEXT,
    thinking       TEXT,
    source         INTEGER NOT NULL DEFAULT 0,
    disposition    INTEGER
);

CREATE TABLE IF NOT EXISTS messages (
    session_id     TEXT    NOT NULL,
    seq            INTEGER PRIMARY KEY,
    kind           INTEGER NOT NULL,
    turn_id        TEXT    NOT NULL,
    role           INTEGER,
    content        TEXT    NOT NULL,
    partial        INTEGER,
    call_id        TEXT,
    call_index     INTEGER,
    name           TEXT,
    arguments_json TEXT,
    outcome        INTEGER,
    truncated      INTEGER,
    ts             INTEGER,
    provider_roundtrip BLOB,
    source         INTEGER,
    input_tokens   INTEGER,
    output_tokens  INTEGER,
    elapsed_ms     INTEGER,
    grounding_json TEXT
);

CREATE INDEX IF NOT EXISTS messages_by_session ON messages (session_id, seq);

CREATE TABLE IF NOT EXISTS thinking_changes (
    session_id TEXT NOT NULL,
    seq INTEGER NOT NULL,
    label TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS thinking_changes_by_session
    ON thinking_changes (session_id, seq);

CREATE TABLE IF NOT EXISTS message_attachments (
    session_id  TEXT NOT NULL,
    message_seq INTEGER NOT NULL,
    position    INTEGER NOT NULL,
    name        TEXT NOT NULL,
    media_type  TEXT NOT NULL,
    data        BLOB NOT NULL,
    PRIMARY KEY (message_seq, position)
);

CREATE INDEX IF NOT EXISTS message_attachments_by_session
    ON message_attachments (session_id, message_seq, position);

CREATE VIRTUAL TABLE IF NOT EXISTS messages_fts USING fts5(
    content,
    content='messages',
    content_rowid='seq'
);

CREATE TABLE IF NOT EXISTS memory_records (
    id             TEXT    PRIMARY KEY,
    kind           INTEGER NOT NULL,
    namespace      TEXT    NOT NULL,
    title          TEXT    NOT NULL,
    summary        TEXT    NOT NULL,
    body           TEXT    NOT NULL,
    links          TEXT    NOT NULL,
    provenance     TEXT,
    status         INTEGER NOT NULL,
    superseded_by  TEXT,
    created_seq    INTEGER NOT NULL,
    last_event_seq INTEGER NOT NULL,
    changed_at     INTEGER,
    reviewed_at    INTEGER,
    created_at     INTEGER,
    superseded_at  INTEGER
);

CREATE VIRTUAL TABLE IF NOT EXISTS memory_fts USING fts5(
    record_id UNINDEXED,
    title, summary, body
);

CREATE TABLE IF NOT EXISTS deleted_memory (
    id          TEXT NOT NULL,
    namespace   TEXT NOT NULL,
    title       TEXT NOT NULL,
    summary     TEXT NOT NULL,
    deleted_seq INTEGER NOT NULL,
    deleted_at  INTEGER,
    PRIMARY KEY (id, deleted_seq)
);

CREATE TABLE IF NOT EXISTS memory_changes (
    seq           INTEGER PRIMARY KEY,
    at            INTEGER,
    source        INTEGER NOT NULL,
    action        INTEGER NOT NULL,
    record_id     TEXT NOT NULL,
    superseded_id TEXT NOT NULL,
    namespace     TEXT NOT NULL,
    kind          INTEGER NOT NULL,
    title         TEXT NOT NULL,
    summary       TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS projection_meta (
    key   TEXT PRIMARY KEY,
    value
);

CREATE TABLE IF NOT EXISTS session_grants (
    session_id TEXT    NOT NULL,
    root       TEXT    NOT NULL,
    read_write INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS session_grants_by_session ON session_grants (session_id);

CREATE TABLE IF NOT EXISTS compactions (
    session_id  TEXT    NOT NULL,
    seq         INTEGER NOT NULL,
    through_seq INTEGER NOT NULL,
    summary     TEXT    NOT NULL
);

CREATE INDEX IF NOT EXISTS compactions_by_session ON compactions (session_id, seq);

CREATE TABLE IF NOT EXISTS role_selections (
    role   INTEGER PRIMARY KEY,
    choice TEXT    NOT NULL,
    seq    INTEGER NOT NULL
);
";

pub(crate) const KIND_MESSAGE: i64 = 0;

const KIND_TOOL_CALL: i64 = 1;

const KIND_TOOL_RESULT: i64 = 2;

pub(crate) const KIND_SERVER_CALL: i64 = 3;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("projection index {path}: {source}")]
    Open {
        path: PathBuf,
        #[source]
        source: rusqlite::Error,
    },

    #[error("projection index {path}: schema version {found}, this build writes {expected}")]
    SchemaVersion {
        path: PathBuf,
        found: u32,
        expected: u32,
    },

    #[error("event {seq} has no payload; refusing to project")]
    MissingPayload { seq: u64 },

    #[error("sequence number {seq} is out of range for the index")]
    SeqOutOfRange { seq: i128 },

    #[error("memory event {seq}: record {id} is missing or not older than the event")]
    StaleMemoryEvent { seq: u64, id: String },

    #[error("projection index: {0}")]
    Sqlite(#[from] rusqlite::Error),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionSummary {
    pub id: String,
    pub title: String,
    pub started_at: Option<i64>,
    pub preview: String,
    pub last_at: Option<i64>,
    pub role: i32,
    pub project: Option<String>,
    pub dispatched_by: String,
    /// Who created the session (row 9.5): the picker's actual conversation/job
    /// split, correct for all history unlike `dispatched_by` alone.
    pub source: i32,
    pub parent_session: String,
    pub disposition: i32,
    pub provider: String,
    pub model: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MessageRow {
    Checkpoint {
        content: String,
    },
    Message {
        role: i32,
        content: String,
        partial: bool,
        turn_id: String,
        source: i32,
        input_tokens: u32,
        output_tokens: u32,
        elapsed_ms: u32,
        grounding_json: String,
        attachments: Vec<ImageAttachment>,
    },
    ToolCall {
        call_id: String,
        call_index: u32,
        name: String,
        arguments_json: String,
        turn_id: String,
        provider_roundtrip: Vec<u8>,
    },
    ToolResult {
        call_id: String,
        outcome: i32,
        content: String,
        truncated: bool,
        turn_id: String,
    },
    // a provider-side invocation, arrived resolved; display and archive only
    ServerCall {
        name: String,
        arguments_json: String,
        response_json: String,
        turn_id: String,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MemoryIndexEntry {
    pub id: String,
    pub namespace: String,
    pub kind: i32,
    pub title: String,
    pub summary: String,
    pub body: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConsolidationRow {
    pub seq: u64,
    pub ts: Option<i64>,
    pub row: MessageRow,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeletedMemoryEntry {
    pub id: String,
    pub namespace: String,
    pub title: String,
    pub summary: String,
    pub deleted_seq: u64,
    pub deleted_at: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DueSession {
    pub session_id: String,
    pub latest_seq: u64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ReviewItem {
    pub record: MemoryRecord,
    pub changed_at: i64,
    pub supersedes: Vec<Predecessor>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Predecessor {
    pub id: String,
    pub title: String,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct MemoryRecordState {
    pub record: MemoryRecord,
    pub superseded_by: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReplayStats {
    pub applied: u64,
    pub skipped: u64,
}

#[derive(Debug, thiserror::Error)]
pub enum ReplayError {
    #[error("projection error: {source}")]
    Projection { source: Error },
    #[error("log error: {source}")]
    Log { source: log::Error },
}

#[tracing::instrument(
    level = "debug",
    name = "projection.replay",
    skip_all
    fields(
        applied = tracing::field::Empty,
        skipped = tracing::field::Empty,
        last_seq = tracing::field::Empty,
    )
)]
pub fn replay(
    reader: log::LogReader,
    projection: &mut Projection,
) -> Result<ReplayStats, ReplayError> {
    let mut stats = ReplayStats {
        applied: 0,
        skipped: 0,
    };
    let resume_after = projection
        .last_seq()
        .map_err(|source| ReplayError::Projection { source })?;
    let mut last_seq = resume_after;
    for event_res in reader {
        match event_res {
            Ok(event) => {
                if last_seq.is_some_and(|last| event.seq <= last) {
                    stats.skipped += 1;
                    continue;
                }
                projection
                    .apply(&event)
                    .map_err(|source| ReplayError::Projection { source })?;
                last_seq = Some(event.seq);
                stats.applied += 1;
            }
            Err(e) => return Err(ReplayError::Log { source: e }),
        }
    }

    let span = tracing::Span::current();
    span.record("applied", stats.applied);
    span.record("skipped", stats.skipped);
    if let Some(last) = last_seq {
        span.record("last_seq", last);
    }
    Ok(stats)
}

#[derive(Debug)]
pub struct Projection {
    conn: Connection,
}

fn opened(path: &Path) -> impl Fn(rusqlite::Error) -> Error {
    let path = path.to_path_buf();
    move |source| Error::Open {
        path: path.clone(),
        source,
    }
}

impl Projection {
    pub fn in_memory() -> Result<Self, Error> {
        Self::open(Path::new(":memory:"))
    }

    #[tracing::instrument(
        level = "debug",
        name = "projection.open",
        skip_all,
        fields(
            path = %path.display(),
            schema_version = SCHEMA_VERSION,
        )
    )]
    pub fn open(path: &Path) -> Result<Self, Error> {
        let conn = Connection::open(path).map_err(opened(path))?;

        conn.query_row("PRAGMA journal_mode = WAL", [], |row| {
            row.get::<_, String>(0)
        })
        .map_err(opened(path))?;
        conn.pragma_update(None, "synchronous", "OFF")
            .map_err(opened(path))?;

        conn.execute_batch(SCHEMA).map_err(opened(path))?;

        let projection = Self { conn };
        projection.check_schema_version(path)?;
        Ok(projection)
    }

    fn check_schema_version(&self, path: &Path) -> Result<(), Error> {
        let found: Option<u32> = self
            .conn
            .query_row(
                "SELECT value FROM projection_meta WHERE key = ?1",
                (SCHEMA_VERSION_KEY,),
                |row| row.get(0),
            )
            .optional()
            .map_err(opened(path))?;

        match found {
            Some(SCHEMA_VERSION) => Ok(()),
            Some(found) => Err(Error::SchemaVersion {
                path: path.to_path_buf(),
                found,
                expected: SCHEMA_VERSION,
            }),
            None => {
                self.conn
                    .execute(
                        "INSERT INTO projection_meta (key, value) VALUES (?1, ?2)",
                        (SCHEMA_VERSION_KEY, SCHEMA_VERSION),
                    )
                    .map_err(opened(path))?;
                Ok(())
            }
        }
    }

    #[tracing::instrument(
        level = "debug",
        name = "projection.apply",
        skip_all,
        fields(
            seq = event.seq,
            kind = tracing::field::Empty,
        )
    )]
    pub(crate) fn apply(&mut self, event: &Event) -> Result<(), Error> {
        let Some(payload) = event.payload.as_ref() else {
            return Err(Error::MissingPayload { seq: event.seq });
        };
        tracing::Span::current().record("kind", event_kind(payload));

        let tx = self.conn.transaction()?;
        match payload {
            event::Payload::Session(SessionEvent { event: Some(kind) }) => match kind {
                session_event::Event::SessionCreated(created) => {
                    insert_session(&tx, event, created)?;
                }
                session_event::Event::MessageAppended(appended) => {
                    insert_message(&tx, event, appended)?;
                }
                session_event::Event::ToolCallIssued(call) => insert_tool_call(&tx, event, call)?,
                session_event::Event::SessionTitled(titled) => {
                    mark_titled(&tx, event, titled)?;
                }
                session_event::Event::SessionThinkingSelected(selected) => {
                    select_session_thinking(&tx, event, selected)?;
                }
                session_event::Event::ToolResultRecorded(result) => {
                    insert_tool_result(&tx, event, result)?;
                }
                session_event::Event::ServerCallRecorded(call) => {
                    insert_server_call(&tx, event, call)?;
                }
                session_event::Event::BranchMarked(marked) => {
                    mark_branch(&tx, event, marked)?;
                }
                session_event::Event::SessionConsolidated(consolidated) => {
                    mark_consolidated(&tx, event, consolidated)?;
                }
                session_event::Event::SessionCompacted(compacted) => {
                    insert_compaction(&tx, event, compacted)?;
                    tx.execute(
                        "DELETE FROM context_status WHERE session_id = ?1",
                        [&compacted.session_id],
                    )?;
                }
                session_event::Event::ContextMeasured(measured) => {
                    tx.execute(
                        "INSERT OR REPLACE INTO context_status VALUES (?1, ?2, ?3, ?4, ?5)",
                        rusqlite::params![
                            measured.session_id,
                            measured.input_tokens,
                            measured.context_window,
                            measured.compact_at,
                            event.ts.as_ref().map_or(0, |ts| ts.seconds)
                        ],
                    )?;
                }
            },
            event::Payload::Memory(MemoryEvent { event: Some(kind) }) => match kind {
                memory_event::Event::RecordCreated(created) => {
                    create_memory_record(&tx, event, created)?;
                }
                memory_event::Event::RecordUpdated(updated) => {
                    update_memory_record(&tx, event, updated)?;
                }
                memory_event::Event::RecordSuperseded(superseded) => {
                    supersede_memory_record(&tx, event, superseded)?;
                }
                memory_event::Event::RecordDeleted(deleted) => {
                    delete_memory_record(&tx, event, deleted)?;
                }
                memory_event::Event::RecordReviewed(reviewed) => {
                    review_memory_record(&tx, event, reviewed)?;
                }
            },
            event::Payload::Session(_) => tracing::warn!(
                seq = event.seq,
                "session event of an unknown kind; skipping its rows"
            ),
            event::Payload::Memory(_) => tracing::warn!(
                seq = event.seq,
                "memory event of an unknown kind; skipping its rows"
            ),
            event::Payload::Role(RoleEvent {
                event: Some(role_event::Event::ModelSelected(selected)),
            }) => select_role_model(&tx, event, selected)?,
            event::Payload::Role(_) => tracing::warn!(
                seq = event.seq,
                "role event of an unknown kind; skipping its rows"
            ),
        }
        if matches!(payload, event::Payload::Memory(_)) {
            set_memory_revision(&tx, event.seq)?;
        }
        set_last_seq(&tx, event.seq)?;
        tx.commit()?;

        Ok(())
    }

    pub(crate) fn last_seq(&self) -> Result<Option<u64>, Error> {
        meta_seq(&self.conn, LAST_SEQ_KEY)
    }

    /// Any memory event moves it, deletions included.
    #[tracing::instrument(
        name = "memory.revision",
        skip_all,
        fields(revision = tracing::field::Empty)
    )]
    pub fn memory_revision(&self) -> Result<Option<u64>, Error> {
        let revision = meta_seq(&self.conn, MEMORY_REVISION_KEY)?;
        if let Some(revision) = revision {
            tracing::Span::current().record("revision", revision);
        }
        Ok(revision)
    }

    pub(crate) fn session_role(&self, session_id: &str) -> Result<Option<i32>, Error> {
        let role = self
            .conn
            .query_row(
                "SELECT role FROM sessions WHERE id = ?1",
                [session_id],
                |row| row.get(0),
            )
            .optional()?;
        Ok(role)
    }

    pub(crate) fn session_source(&self, session_id: &str) -> Result<Option<i32>, Error> {
        let source = self
            .conn
            .query_row(
                "SELECT source FROM sessions WHERE id = ?1",
                [session_id],
                |row| row.get(0),
            )
            .optional()?;
        Ok(source)
    }

    pub(crate) fn role_selection(&self, role: SessionRole) -> Result<Option<String>, Error> {
        role_selection(&self.conn, role)
    }

    pub(crate) fn session_project(&self, session_id: &str) -> Result<Option<String>, Error> {
        let project: Option<Option<String>> = self
            .conn
            .query_row(
                "SELECT project FROM sessions WHERE id = ?1",
                [session_id],
                |row| row.get(0),
            )
            .optional()?;
        Ok(project.flatten())
    }

    pub(crate) fn session_working_directory(
        &self,
        session_id: &str,
    ) -> Result<Option<String>, Error> {
        let directory: Option<Option<String>> = self
            .conn
            .query_row(
                "SELECT working_directory FROM sessions WHERE id = ?1",
                [session_id],
                |row| row.get(0),
            )
            .optional()?;
        Ok(directory.flatten())
    }

    /// The provider and model a session was recorded on. `None` for an
    /// unknown session; `Some(("", ""))` for one logged before 5.3 stamped
    /// them — absent, like an `Unspecified` role, means unpinned.
    pub(crate) fn session_identity(
        &self,
        session_id: &str,
    ) -> Result<Option<(String, String)>, Error> {
        let row: Option<(Option<String>, Option<String>)> = self
            .conn
            .query_row(
                "SELECT provider, model FROM sessions WHERE id = ?1",
                [session_id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()?;
        Ok(row.map(|(provider, model)| (provider.unwrap_or_default(), model.unwrap_or_default())))
    }

    pub(crate) fn session_choice(&self, session_id: &str) -> Result<Option<String>, Error> {
        let choice: Option<Option<String>> = self
            .conn
            .query_row(
                "SELECT choice FROM sessions WHERE id = ?1",
                [session_id],
                |row| row.get(0),
            )
            .optional()?;
        Ok(choice.flatten().filter(|choice| !choice.is_empty()))
    }

    pub(crate) fn session_editing(&self, session_id: &str) -> Result<Option<String>, Error> {
        let editing: Option<Option<String>> = self
            .conn
            .query_row(
                "SELECT editing FROM sessions WHERE id = ?1",
                [session_id],
                |row| row.get(0),
            )
            .optional()?;
        Ok(editing.flatten().filter(|editing| !editing.is_empty()))
    }

    pub(crate) fn session_thinking(&self, session_id: &str) -> Result<Option<String>, Error> {
        self.session_thinking_at(session_id, i64::MAX as u64)
    }

    pub(crate) fn session_thinking_at(
        &self,
        session_id: &str,
        seq: u64,
    ) -> Result<Option<String>, Error> {
        let initial: Option<Option<String>> = self
            .conn
            .query_row(
                "SELECT thinking FROM sessions WHERE id = ?1",
                [session_id],
                |row| row.get(0),
            )
            .optional()?;
        let Some(initial) = initial else {
            return Ok(None);
        };
        let change: Option<String> = self.conn.query_row(
            "SELECT label FROM thinking_changes WHERE session_id = ?1 AND seq <= ?2 ORDER BY seq DESC LIMIT 1",
            rusqlite::params![session_id, seq_param(seq)?],
            |row| row.get(0),
        ).optional()?;
        Ok(change.or(initial).filter(|value| !value.is_empty()))
    }

    pub(crate) fn lineage_thinking_changes_with_seq(
        &self,
        session_id: &str,
    ) -> Result<Vec<(u64, String)>, Error> {
        lineage_thinking_changes(&self.conn, session_id)
    }

    pub(crate) fn session_title(&self, session_id: &str) -> Result<Option<String>, Error> {
        let title: Option<String> = self
            .conn
            .query_row(
                "SELECT title FROM sessions WHERE id = ?1",
                [session_id],
                |row| row.get(0),
            )
            .optional()?;
        Ok(title.filter(|title| !title.is_empty()))
    }

    pub(crate) fn session_grants(&self, session_id: &str) -> Result<Vec<(String, bool)>, Error> {
        let mut stmt = self.conn.prepare(
            "SELECT root, read_write FROM session_grants WHERE session_id = ?1 ORDER BY rowid",
        )?;
        let rows = stmt.query_map([session_id], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, bool>(1)?))
        })?;
        Ok(rows.collect::<Result<Vec<_>, _>>()?)
    }

    pub(crate) fn changed_paths_for_reply(
        &self,
        session_id: &str,
        reply_seq: u64,
    ) -> Result<Option<Vec<String>>, Error> {
        let exists: bool = self.conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM messages WHERE session_id = ?1 AND seq = ?2 AND role = ?3)",
            rusqlite::params![session_id, seq_param(reply_seq)?, Role::Assistant as i32],
            |row| row.get(0),
        )?;
        if !exists {
            return Ok(None);
        }
        let mut stmt = self.conn.prepare(
            "SELECT DISTINCT paths.path FROM tool_changed_paths paths
             JOIN messages result ON result.seq = paths.result_seq
             JOIN messages reply ON reply.session_id = result.session_id AND reply.turn_id = result.turn_id
             WHERE reply.session_id = ?1 AND reply.seq = ?2 AND reply.role = ?3
               AND result.seq <= reply.seq ORDER BY paths.path"
        )?;
        Ok(Some(
            stmt.query_map(
                rusqlite::params![session_id, seq_param(reply_seq)?, Role::Assistant as i32],
                |row| row.get(0),
            )?
            .collect::<Result<_, _>>()?,
        ))
    }

    pub fn sessions(&self) -> Result<Vec<SessionSummary>, Error> {
        sessions(&self.conn)
    }

    pub fn messages(&self, session_id: &str) -> Result<Vec<MessageRow>, Error> {
        messages(&self.conn, session_id)
    }

    /// Only the rows this session logged itself, never inherited history.
    #[tracing::instrument(
        name = "memory.consolidation_rows",
        skip_all,
        fields(session_id = %session_id, rows = tracing::field::Empty)
    )]
    pub fn consolidation_rows(&self, session_id: &str) -> Result<Vec<ConsolidationRow>, Error> {
        let rows = consolidation_rows(&self.conn, session_id)?;
        tracing::Span::current().record("rows", rows.len());
        Ok(rows)
    }

    pub(crate) fn lineage_messages(&self, session_id: &str) -> Result<Vec<MessageRow>, Error> {
        lineage_messages(&self.conn, session_id)
    }

    /// Same as [`Self::lineage_messages`], keeping each row's log seq — the
    /// compaction pass needs it to slice the transcript at `through_seq`.
    pub(crate) fn lineage_messages_with_seq(
        &self,
        session_id: &str,
    ) -> Result<Vec<(u64, MessageRow)>, Error> {
        lineage_rows(&self.conn, session_id)
    }

    pub(crate) fn original_lineage_rows(
        &self,
        session_id: &str,
    ) -> Result<Vec<(u64, MessageRow)>, Error> {
        Ok(collect_lineage_rows(&self.conn, session_id, false)?
            .into_iter()
            .map(|(seq, _, row)| (seq, row))
            .collect())
    }

    pub(crate) fn compaction_rows(
        &self,
        session_id: &str,
        through_seq: u64,
    ) -> Result<Vec<crate::compaction::SourceRow>, Error> {
        let mut sources = std::collections::HashMap::new();
        let mut out = Vec::new();
        for (seq, row) in lineage_rows(&self.conn, session_id)? {
            if seq > through_seq {
                continue;
            }
            let (owner, source) = if matches!(row, MessageRow::Checkpoint { .. }) {
                (session_id.to_owned(), Source::Model as i32)
            } else {
                let (owner, _) = self
                    .message_owner(seq)?
                    .expect("a lineage message has a stored owner");
                let source = if let Some(source) = sources.get(&owner) {
                    *source
                } else {
                    let source = self.session_source(&owner)?.unwrap_or_default();
                    sources.insert(owner.clone(), source);
                    source
                };
                (owner, source)
            };
            out.push(crate::compaction::SourceRow {
                seq,
                session_id: owner,
                session_source: source,
                row,
            });
        }
        Ok(out)
    }

    /// Seqs of this session's own user-authored messages (`Role::User`,
    /// `Source::User`), oldest first — never rows inherited from a fork
    /// parent.
    pub(crate) fn own_user_message_seqs(&self, session_id: &str) -> Result<Vec<u64>, Error> {
        own_user_message_seqs(&self.conn, session_id)
    }

    /// Which session a seq's row belongs to, and its kind — a fork at an
    /// inherited seq forks the ancestor that owns it, not the viewed session.
    pub(crate) fn message_owner(&self, seq: u64) -> Result<Option<(String, i64)>, Error> {
        Ok(self
            .conn
            .query_row(
                "SELECT session_id, kind FROM messages WHERE seq = ?1",
                rusqlite::params![seq_param(seq)?],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()?)
    }

    pub(crate) fn ancestors(&self, session_id: &str) -> Result<Vec<String>, Error> {
        let mut visited: HashSet<String> = HashSet::from([session_id.to_owned()]);
        let mut chain = Vec::new();
        let mut current = session_id.to_owned();
        while let Some((parent, _)) = session_parent(&self.conn, &current)? {
            if !visited.insert(parent.clone()) {
                break;
            }
            chain.push(parent.clone());
            current = parent;
        }
        Ok(chain)
    }

    pub fn call_ids(&self, session_id: &str) -> Result<HashSet<String>, Error> {
        let mut stmt = self.conn.prepare(
            "SELECT call_id FROM messages
             WHERE session_id = ?1 AND kind = ?2 AND call_id IS NOT NULL",
        )?;
        let rows = stmt.query_map(rusqlite::params![session_id, KIND_TOOL_CALL], |row| {
            row.get::<_, String>(0)
        })?;
        Ok(rows.collect::<Result<HashSet<_>, _>>()?)
    }

    /// Job sessions with a recorded dispatching parent: `(session_id,
    /// parent_session, role)`. A job session created before 6.34 has no
    /// recorded parent and is absent here — it cannot be repaired.
    pub(crate) fn parented_job_sessions(&self) -> Result<Vec<(String, String, i32)>, Error> {
        let mut stmt = self.conn.prepare(
            "SELECT id, dispatched_by, role FROM sessions
             WHERE dispatched_by IS NOT NULL AND role IN (?1, ?2)",
        )?;
        let rows = stmt.query_map(
            rusqlite::params![
                arc_proto::v1::SessionRole::Executor as i32,
                arc_proto::v1::SessionRole::Archivist as i32
            ],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, i32>(2)?,
                ))
            },
        )?;
        Ok(rows.collect::<Result<_, _>>()?)
    }

    /// Whether `parent_session_id` already carries a handback message for
    /// `child_session_id` (`record_handback`'s `"Job {id} finished/stopped"`
    /// prefix, system-sourced) — a job already concluded must not be handed
    /// back a second time.
    pub(crate) fn parent_has_handback_for(
        &self,
        parent_session_id: &str,
        child_session_id: &str,
    ) -> Result<bool, Error> {
        Ok(self.conn.query_row(
            "SELECT EXISTS(
                 SELECT 1 FROM messages
                 WHERE session_id = ?1 AND kind = ?2 AND source = ?3
                   AND content LIKE 'Job ' || ?4 || ' %'
             )",
            rusqlite::params![
                parent_session_id,
                KIND_MESSAGE,
                arc_proto::v1::Source::System as i32,
                child_session_id
            ],
            |row| row.get(0),
        )?)
    }

    /// A job session's summed usage across every message it carries: what a
    /// resumed job's spent counter seeds from, instead of restarting at zero.
    pub(crate) fn session_token_total(&self, session_id: &str) -> Result<u64, Error> {
        let total: i64 = self.conn.query_row(
            "SELECT COALESCE(SUM(input_tokens), 0) + COALESCE(SUM(output_tokens), 0)
             FROM messages WHERE session_id = ?1 AND kind = ?2",
            rusqlite::params![session_id, KIND_MESSAGE],
            |row| row.get(0),
        )?;
        Ok(u64::try_from(total).unwrap_or(0))
    }

    pub(crate) fn untitled_sessions(&self) -> Result<Vec<String>, Error> {
        let mut stmt = self.conn.prepare(
            "SELECT id FROM sessions WHERE title IS NULL OR title = '' ORDER BY started_at, id",
        )?;
        Ok(stmt
            .query_map([], |row| row.get(0))?
            .collect::<Result<_, _>>()?)
    }

    pub(crate) fn due_for_consolidation(
        &self,
        idle_cutoff_micros: i64,
    ) -> Result<Vec<DueSession>, Error> {
        // a branch never marked REAL is scratch: it never writes distilled
        // memory, fuller semantics (mark, unmark) are row 2.4's
        let mut stmt = self.conn.prepare(
            "SELECT s.id, MAX(m.seq)
             FROM sessions s JOIN messages m ON m.session_id = s.id
             WHERE s.parent_session IS NULL OR s.disposition = ?2
             GROUP BY s.id
             HAVING MAX(m.ts) < ?1
                AND (s.consolidated_through IS NULL
                     OR MAX(m.seq) > s.consolidated_through)
             ORDER BY MAX(m.ts), s.id",
        )?;
        let rows = stmt.query_map(
            rusqlite::params![
                idle_cutoff_micros,
                arc_proto::v1::branch_marked::Disposition::Real as i32
            ],
            |row| Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?)),
        )?;
        rows.map(|row| {
            let (session_id, seq) = row?;
            Ok(DueSession {
                session_id,
                latest_seq: u64::try_from(seq).map_err(|_| Error::SeqOutOfRange {
                    seq: i128::from(seq),
                })?,
            })
        })
        .collect()
    }

    pub(crate) fn latest_seq(&self, session_id: &str) -> Result<Option<u64>, Error> {
        let stored: Option<i64> = self.conn.query_row(
            "SELECT MAX(seq) FROM messages WHERE session_id = ?1",
            [session_id],
            |row| row.get(0),
        )?;
        stored
            .map(|seq| {
                u64::try_from(seq).map_err(|_| Error::SeqOutOfRange {
                    seq: i128::from(seq),
                })
            })
            .transpose()
    }

    pub(crate) fn memory_index(&self) -> Result<Vec<MemoryIndexEntry>, Error> {
        let mut stmt = self.conn.prepare(
            "SELECT id, namespace, kind, title, summary, body FROM memory_records
             WHERE status = ?1 ORDER BY namespace, kind, title, id",
        )?;
        let rows = stmt.query_map([memory_record::Status::Active as i32], |row| {
            Ok(MemoryIndexEntry {
                id: row.get(0)?,
                namespace: row.get(1)?,
                kind: row.get(2)?,
                title: row.get(3)?,
                summary: row.get(4)?,
                body: row.get(5)?,
            })
        })?;
        Ok(rows.collect::<Result<_, _>>()?)
    }

    pub fn review_items(&self, since_micros: i64) -> Result<Vec<ReviewItem>, Error> {
        review_items(&self.conn, since_micros)
    }

    /// Never a remembered fact, and never carries a body.
    #[tracing::instrument(
        name = "memory.deleted_feedback",
        skip_all,
        fields(records = tracing::field::Empty)
    )]
    pub fn deleted_memory(&self) -> Result<Vec<DeletedMemoryEntry>, Error> {
        let entries = deleted_memory(&self.conn)?;
        tracing::Span::current().record("records", entries.len());
        Ok(entries)
    }

    pub fn active_memory_records(&self) -> Result<Vec<MemoryRecord>, Error> {
        active_memory_records(&self.conn)
    }

    #[tracing::instrument(name = "memory.changes", skip_all)]
    pub fn memory_changes(&self) -> Result<MemoryChanges, Error> {
        memory_changes(&self.conn)
    }

    pub fn memory_active_at(&self, at_micros: i64) -> Result<Vec<MemoryRecord>, Error> {
        memory_active_at(&self.conn, at_micros)
    }

    pub(crate) fn memory_record(&self, id: &str) -> Result<Option<MemoryRecordState>, Error> {
        let row = self
            .conn
            .query_row(
                "SELECT kind, namespace, title, summary, body, links, provenance,
                        status, superseded_by
                 FROM memory_records WHERE id = ?1",
                [id],
                |row| {
                    Ok(MemoryRecordState {
                        record: MemoryRecord {
                            id: id.to_owned(),
                            kind: row.get(0)?,
                            namespace: row.get(1)?,
                            title: row.get(2)?,
                            summary: row.get(3)?,
                            body: row.get(4)?,
                            links: links_from_json(&row.get::<_, String>(5)?)
                                .map_err(|e| bad_json_column(5, &e))?,
                            provenance: provenance_from_json(
                                row.get::<_, Option<String>>(6)?.as_deref(),
                            )
                            .map_err(|e| bad_json_column(6, &e))?,
                            status: row.get(7)?,
                        },
                        superseded_by: row.get(8)?,
                    })
                },
            )
            .optional()?;
        Ok(row)
    }
}

// NULL (pre-existing events) or an out-of-range value both read as absent
fn nonneg_u32(value: Option<i64>) -> u32 {
    value
        .and_then(|value| u32::try_from(value).ok())
        .unwrap_or(0)
}

fn bad_column(index: usize, message: &str) -> rusqlite::Error {
    rusqlite::Error::FromSqlConversionFailure(
        index,
        rusqlite::types::Type::Integer,
        message.to_owned().into(),
    )
}

pub struct Reader {
    conn: Mutex<Connection>,
}

impl Reader {
    pub fn context_status(
        &self,
        session_id: &str,
    ) -> Result<Option<(arc_proto::v1::ContextMeasured, i64)>, Error> {
        context_status(&self.conn(), session_id)
    }

    pub fn open(path: &Path) -> Result<Self, Error> {
        let conn = Connection::open_with_flags(
            path,
            OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )
        .map_err(opened(path))?;
        Ok(Self {
            conn: Mutex::new(conn),
        })
    }

    pub fn sessions(&self) -> Result<Vec<SessionSummary>, Error> {
        sessions(&self.conn())
    }

    pub fn role_selection(&self, role: SessionRole) -> Result<Option<String>, Error> {
        role_selection(&self.conn(), role)
    }

    // Compaction changes model context, never client history.
    pub fn transcript(&self, session_id: &str) -> Result<Vec<HistoryEntry>, Error> {
        Ok(collect_lineage_rows(&self.conn(), session_id, false)?
            .into_iter()
            .map(|(seq, _, row)| HistoryEntry {
                seq,
                ..history_entry(row)
            })
            .collect())
    }

    pub fn review_items(&self, since_micros: i64) -> Result<Vec<ReviewItem>, Error> {
        review_items(&self.conn(), since_micros)
    }

    #[tracing::instrument(name = "memory.changes", skip_all)]
    pub fn memory_changes(&self) -> Result<MemoryChanges, Error> {
        memory_changes(&self.conn())
    }

    pub fn active_memory_records(&self) -> Result<Vec<MemoryRecord>, Error> {
        active_memory_records(&self.conn())
    }

    pub fn memory_active_at(&self, at_micros: i64) -> Result<Vec<MemoryRecord>, Error> {
        memory_active_at(&self.conn(), at_micros)
    }

    pub fn fork_parent(&self, session_id: &str) -> Result<Option<(String, u64)>, Error> {
        session_parent(&self.conn(), session_id)
    }

    pub fn branches_of(&self, session_id: &str) -> Result<Vec<(String, u64, String)>, Error> {
        let conn = self.conn();
        let mut stmt = conn.prepare(
            "SELECT id, fork_point, coalesce(title, '') FROM sessions
             WHERE parent_session = ?1 AND fork_point IS NOT NULL
             ORDER BY fork_point, id",
        )?;
        let rows = stmt.query_map([session_id], |row| {
            let fork_point: i64 = row.get(1)?;
            Ok((
                row.get(0)?,
                u64::try_from(fork_point).unwrap_or_default(),
                row.get(2)?,
            ))
        })?;
        Ok(rows.collect::<Result<_, _>>()?)
    }

    fn conn(&self) -> MutexGuard<'_, Connection> {
        self.conn.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

#[derive(Debug, thiserror::Error)]
pub enum RebuildError {
    #[error("reading the log: {0}")]
    Log(#[from] log::Error),
    #[error("replaying the log: {0}")]
    Replay(#[from] ReplayError),
    #[error("comparing the index: {0}")]
    Index(#[from] Error),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RebuildReport {
    pub schema_version_live: Option<u32>,
    pub schema_version_replayed: Option<u32>,
    pub tables: Vec<TableDiff>,
}

impl RebuildReport {
    pub fn is_clean(&self) -> bool {
        self.schema_version_live == self.schema_version_replayed
            && self.tables.iter().all(|table| table.divergence.is_none())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableDiff {
    pub table: &'static str,
    pub rows_live: usize,
    pub rows_replayed: usize,
    pub divergence: Option<RowDivergence>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RowDivergence {
    pub key: String,
    pub live: Option<Vec<String>>,
    pub replayed: Option<Vec<String>>,
}

struct TableSpec {
    table: &'static str,
    key_columns: usize,
    select: &'static str,
}

// every column named explicitly and ordered by a stable key, so two
// independently-built databases compare byte-for-byte as text; FTS tables
// are derived from messages and carry nothing of their own to verify
const REBUILD_TABLES: &[TableSpec] = &[
    TableSpec {
        table: "sessions",
        key_columns: 1,
        select: "SELECT id, parent_session, fork_point, dispatched_by, project, title, \
                 started_at, consolidated_through, role, provider, model, choice, editing, source, disposition \
                 FROM sessions ORDER BY id",
    },
    TableSpec {
        table: "messages",
        key_columns: 2,
        select: "SELECT session_id, seq, kind, turn_id, role, content, partial, call_id, \
                 call_index, name, arguments_json, outcome, truncated, ts, \
                 provider_roundtrip, source, input_tokens, output_tokens, elapsed_ms, \
                 grounding_json \
                 FROM messages ORDER BY session_id, seq",
    },
    TableSpec {
        table: "memory_records",
        key_columns: 1,
        select: "SELECT id, kind, namespace, title, summary, body, links, provenance, \
                 status, superseded_by, created_seq, last_event_seq, changed_at, reviewed_at, \
                 created_at, superseded_at \
                 FROM memory_records ORDER BY id",
    },
    TableSpec {
        table: "deleted_memory",
        key_columns: 2,
        select: "SELECT id, deleted_seq, namespace, title, summary, deleted_at \
                 FROM deleted_memory ORDER BY deleted_seq, id",
    },
    TableSpec {
        table: "memory_changes",
        key_columns: 1,
        select: "SELECT seq, at, source, action, record_id, superseded_id, \
                 namespace, kind, title, summary \
                 FROM memory_changes ORDER BY seq",
    },
    TableSpec {
        table: "session_grants",
        key_columns: 2,
        select: "SELECT session_id, rowid, root, read_write \
                 FROM session_grants ORDER BY session_id, rowid",
    },
];

/// Replays the log into a fresh in-memory projection and diffs it against
/// the live index under one read transaction, so a running daemon can't
/// hand back a torn view mid-comparison.
pub fn rebuild(log_dir: &Path, index_path: &Path) -> Result<RebuildReport, RebuildError> {
    let mut replayed = Projection::in_memory()?;
    let reader = log::LogReader::new(log::discover_segments(log_dir)?);
    replay(reader, &mut replayed)?;

    let mut live_conn = Connection::open_with_flags(
        index_path,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .map_err(opened(index_path))?;
    let live_tx = live_conn.transaction().map_err(Error::from)?;

    let schema_version_live = read_schema_version(&live_tx)?;
    let schema_version_replayed = read_schema_version(&replayed.conn)?;

    let mut tables = Vec::with_capacity(REBUILD_TABLES.len());
    for spec in REBUILD_TABLES {
        tables.push(diff_table(spec, &live_tx, &replayed.conn)?);
    }

    Ok(RebuildReport {
        schema_version_live,
        schema_version_replayed,
        tables,
    })
}

fn read_schema_version(conn: &Connection) -> Result<Option<u32>, Error> {
    Ok(conn
        .query_row(
            "SELECT value FROM projection_meta WHERE key = ?1",
            (SCHEMA_VERSION_KEY,),
            |row| row.get(0),
        )
        .optional()?)
}

fn diff_table(
    spec: &TableSpec,
    live: &Connection,
    replayed: &Connection,
) -> Result<TableDiff, Error> {
    let live_rows = fetch_rows(live, spec.select)?;
    let replayed_rows = fetch_rows(replayed, spec.select)?;
    let rows_live = live_rows.len();
    let rows_replayed = replayed_rows.len();

    let mut divergence = None;
    for i in 0..rows_live.max(rows_replayed) {
        let live_row = live_rows.get(i);
        let replayed_row = replayed_rows.get(i);
        if live_row != replayed_row {
            let key = live_row
                .or(replayed_row)
                .map(|row| row[..spec.key_columns].join(","))
                .unwrap_or_default();
            divergence = Some(RowDivergence {
                key,
                live: live_row.cloned(),
                replayed: replayed_row.cloned(),
            });
            break;
        }
    }

    Ok(TableDiff {
        table: spec.table,
        rows_live,
        rows_replayed,
        divergence,
    })
}

fn fetch_rows(conn: &Connection, select: &str) -> Result<Vec<Vec<String>>, Error> {
    let mut stmt = conn.prepare(select)?;
    let columns = stmt.column_count();
    let rows = stmt.query_map([], |row| {
        (0..columns)
            .map(|i| row.get::<_, rusqlite::types::Value>(i).map(value_text))
            .collect::<Result<Vec<_>, _>>()
    })?;
    Ok(rows.collect::<Result<_, _>>()?)
}

fn value_text(value: rusqlite::types::Value) -> String {
    use std::fmt::Write as _;

    use rusqlite::types::Value;
    match value {
        Value::Null => "NULL".to_owned(),
        Value::Integer(i) => i.to_string(),
        Value::Real(f) => f.to_string(),
        Value::Text(s) => s,
        Value::Blob(bytes) => bytes.iter().fold(String::new(), |mut hex, byte| {
            let _ = write!(hex, "{byte:02x}");
            hex
        }),
    }
}

pub(crate) fn sessions(conn: &Connection) -> Result<Vec<SessionSummary>, Error> {
    let mut stmt = conn.prepare(
        "SELECT s.id, coalesce(s.title, ''), s.started_at,
                coalesce((SELECT m.content FROM messages m
                          WHERE m.session_id = s.id AND m.kind = ?2 AND m.role = ?1
                          ORDER BY m.seq LIMIT 1), ''),
                (SELECT MAX(m.ts) FROM messages m
                 WHERE m.session_id = s.id AND m.kind = ?2),
                s.role, s.project, coalesce(s.dispatched_by, ''), s.source,
                coalesce(s.parent_session, ''), coalesce(s.disposition, 0),
                coalesce(s.provider, ''), coalesce(s.model, '')
         FROM sessions s ORDER BY s.started_at, s.id",
    )?;
    let rows = stmt.query_map(rusqlite::params![Role::User as i32, KIND_MESSAGE], |row| {
        Ok(SessionSummary {
            id: row.get(0)?,
            title: row.get(1)?,
            started_at: row.get(2)?,
            preview: row.get(3)?,
            last_at: row.get(4)?,
            role: row.get(5)?,
            project: row.get(6)?,
            dispatched_by: row.get(7)?,
            source: row.get(8)?,
            parent_session: row.get(9)?,
            disposition: row.get(10)?,
            provider: row.get(11)?,
            model: row.get(12)?,
        })
    })?;
    Ok(rows.collect::<Result<_, _>>()?)
}

pub(crate) fn messages(conn: &Connection, session_id: &str) -> Result<Vec<MessageRow>, Error> {
    Ok(messages_with_seq(conn, session_id)?
        .into_iter()
        .map(|(_, _, row)| row)
        .collect())
}

fn consolidation_rows(conn: &Connection, session_id: &str) -> Result<Vec<ConsolidationRow>, Error> {
    Ok(messages_with_seq(conn, session_id)?
        .into_iter()
        .map(|(seq, ts, row)| ConsolidationRow { seq, ts, row })
        .collect())
}

fn messages_with_seq(
    conn: &Connection,
    session_id: &str,
) -> Result<Vec<(u64, Option<i64>, MessageRow)>, Error> {
    let mut attachment_stmt = conn.prepare(
        "SELECT message_seq, name, media_type, data
         FROM message_attachments WHERE session_id = ?1 ORDER BY message_seq, position",
    )?;
    let attachment_rows = attachment_stmt.query_map([session_id], |row| {
        Ok((
            row.get::<_, i64>(0)?,
            ImageAttachment {
                name: row.get(1)?,
                media_type: row.get(2)?,
                data: row.get(3)?,
            },
        ))
    })?;
    let mut attachments: std::collections::HashMap<i64, Vec<ImageAttachment>> =
        std::collections::HashMap::new();
    for row in attachment_rows {
        let (seq, attachment) = row?;
        attachments.entry(seq).or_default().push(attachment);
    }
    let mut stmt = conn.prepare(
        "SELECT seq, kind, role, content, partial, turn_id,
                call_id, call_index, name, arguments_json, outcome, truncated,
                provider_roundtrip, source, input_tokens, output_tokens, elapsed_ms,
                grounding_json, ts
         FROM messages WHERE session_id = ?1 ORDER BY seq",
    )?;
    let rows = stmt.query_map([session_id], |row| {
        let seq =
            u64::try_from(row.get::<_, i64>(0)?).map_err(|_| bad_column(0, "seq out of range"))?;
        let message = match row.get::<_, i64>(1)? {
            KIND_MESSAGE => MessageRow::Message {
                role: row.get(2)?,
                content: row.get(3)?,
                partial: row.get(4)?,
                turn_id: row.get(5)?,
                source: row.get::<_, Option<i32>>(13)?.unwrap_or(0),
                input_tokens: nonneg_u32(row.get::<_, Option<i64>>(14)?),
                output_tokens: nonneg_u32(row.get::<_, Option<i64>>(15)?),
                elapsed_ms: nonneg_u32(row.get::<_, Option<i64>>(16)?),
                grounding_json: row.get::<_, Option<String>>(17)?.unwrap_or_default(),
                attachments: attachments
                    .remove(&row.get::<_, i64>(0)?)
                    .unwrap_or_default(),
            },
            KIND_TOOL_CALL => MessageRow::ToolCall {
                call_id: row.get(6)?,
                call_index: u32::try_from(row.get::<_, i64>(7)?)
                    .map_err(|_| bad_column(7, "call_index out of range"))?,
                name: row.get(8)?,
                arguments_json: row.get(9)?,
                turn_id: row.get(5)?,
                provider_roundtrip: row.get::<_, Option<Vec<u8>>>(12)?.unwrap_or_default(),
            },
            KIND_TOOL_RESULT => MessageRow::ToolResult {
                call_id: row.get(6)?,
                outcome: row.get(10)?,
                content: row.get(3)?,
                truncated: row.get(11)?,
                turn_id: row.get(5)?,
            },
            KIND_SERVER_CALL => MessageRow::ServerCall {
                name: row.get(8)?,
                arguments_json: row.get(9)?,
                response_json: row.get(3)?,
                turn_id: row.get(5)?,
            },
            other => return Err(bad_column(1, &format!("unknown message kind {other}"))),
        };
        Ok((seq, row.get::<_, Option<i64>>(18)?, message))
    })?;
    Ok(rows.collect::<Result<_, _>>()?)
}

pub(crate) fn lineage_messages(
    conn: &Connection,
    session_id: &str,
) -> Result<Vec<MessageRow>, Error> {
    Ok(lineage_rows(conn, session_id)?
        .into_iter()
        .map(|(_, row)| row)
        .collect())
}

fn lineage_rows(conn: &Connection, session_id: &str) -> Result<Vec<(u64, MessageRow)>, Error> {
    Ok(collect_lineage_rows(conn, session_id, true)?
        .into_iter()
        .map(|(seq, _, row)| (seq, row))
        .collect())
}

fn lineage_thinking_changes(
    conn: &Connection,
    session_id: &str,
) -> Result<Vec<(u64, String)>, Error> {
    let mut chain: Vec<(String, Option<u64>)> = Vec::new();
    let mut visited = HashSet::from([session_id.to_owned()]);
    let mut current = session_id.to_owned();
    loop {
        let Some((parent, fork_point)) = session_parent(conn, &current)? else {
            break;
        };
        if !visited.insert(parent.clone()) {
            tracing::warn!(session_id = %parent, "lineage cycle detected; stopping the walk");
            break;
        }
        chain.push((parent.clone(), Some(fork_point)));
        current = parent;
    }
    chain.reverse();
    chain.push((session_id.to_owned(), None));
    let mut changes = Vec::new();
    for (id, bound) in chain {
        let bound = bound.map(seq_param).transpose()?;
        let mut stmt = conn.prepare(
            "SELECT seq, label FROM thinking_changes
             WHERE session_id = ?1 AND (?2 IS NULL OR seq <= ?2) ORDER BY seq",
        )?;
        let rows = stmt.query_map(rusqlite::params![id, bound], |row| {
            Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?))
        })?;
        for row in rows {
            let (seq, label) = row?;
            changes.push((
                u64::try_from(seq).map_err(|_| bad_column(0, "seq out of range"))?,
                label,
            ));
        }
    }
    changes.sort_by_key(|(seq, _)| *seq);
    Ok(changes)
}

fn collect_lineage_rows(
    conn: &Connection,
    session_id: &str,
    compacted: bool,
) -> Result<Vec<(u64, Option<i64>, MessageRow)>, Error> {
    let mut chain: Vec<(String, Option<u64>)> = Vec::new();
    let mut visited: HashSet<String> = HashSet::from([session_id.to_owned()]);
    let mut current = session_id.to_owned();
    loop {
        let Some((parent, fork_point)) = session_parent(conn, &current)? else {
            break;
        };
        if !visited.insert(parent.clone()) {
            tracing::warn!(session_id = %parent, "lineage cycle detected; stopping the walk");
            break;
        }
        chain.push((parent.clone(), Some(fork_point)));
        current = parent;
    }
    chain.reverse();
    chain.push((session_id.to_owned(), None));

    let mut rows = Vec::new();
    for (id, bound) in chain {
        rows.extend(
            messages_with_seq(conn, &id)?
                .into_iter()
                .filter(|(seq, _, _)| bound.is_none_or(|through| *seq <= through)),
        );
        if compacted {
            rows = apply_compaction(conn, &id, bound, rows)?;
        }
    }
    Ok(rows)
}

// A fork ignores compactions recorded after its fork point.
fn apply_compaction(
    conn: &Connection,
    session_id: &str,
    bound: Option<u64>,
    rows: Vec<(u64, Option<i64>, MessageRow)>,
) -> Result<Vec<(u64, Option<i64>, MessageRow)>, Error> {
    let Some((through_seq, summary)) = latest_compaction(conn, session_id, bound)? else {
        return Ok(rows);
    };
    let mut out = Vec::with_capacity(rows.len() + 1);
    out.push((through_seq, None, summary_row(summary)));
    out.extend(rows.into_iter().filter(|(seq, _, _)| *seq > through_seq));
    Ok(out)
}

fn summary_row(summary: String) -> MessageRow {
    MessageRow::Checkpoint { content: summary }
}

fn latest_compaction(
    conn: &Connection,
    session_id: &str,
    bound: Option<u64>,
) -> Result<Option<(u64, String)>, Error> {
    let bound = bound.map(seq_param).transpose()?;
    let row: Option<(i64, String)> = conn
        .query_row(
            "SELECT through_seq, summary FROM compactions
             WHERE session_id = ?1 AND (?2 IS NULL OR seq <= ?2)
             ORDER BY seq DESC LIMIT 1",
            rusqlite::params![session_id, bound],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    row.map(|(through_seq, summary)| {
        Ok::<_, Error>((
            u64::try_from(through_seq).map_err(|_| bad_column(0, "through_seq out of range"))?,
            summary,
        ))
    })
    .transpose()
}

fn own_user_message_seqs(conn: &Connection, session_id: &str) -> Result<Vec<u64>, Error> {
    let mut stmt = conn.prepare(
        "SELECT seq FROM messages
         WHERE session_id = ?1 AND kind = ?2 AND role = ?3 AND source = ?4
         ORDER BY seq",
    )?;
    let rows = stmt.query_map(
        rusqlite::params![
            session_id,
            KIND_MESSAGE,
            Role::User as i32,
            Source::User as i32
        ],
        |row| row.get::<_, i64>(0),
    )?;
    rows.map(|seq| -> Result<u64, Error> {
        u64::try_from(seq?).map_err(|_| bad_column(0, "seq out of range").into())
    })
    .collect()
}

fn session_parent(conn: &Connection, session_id: &str) -> Result<Option<(String, u64)>, Error> {
    let row: Option<(Option<String>, Option<i64>)> = conn
        .query_row(
            "SELECT parent_session, fork_point FROM sessions WHERE id = ?1",
            [session_id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    Ok(row.and_then(|(parent, fork_point)| {
        parent.map(|parent| {
            (
                parent,
                fork_point
                    .and_then(|fp| u64::try_from(fp).ok())
                    .unwrap_or(0),
            )
        })
    }))
}

/// The `:review` pane's default lookback; the queue's live count uses the
/// same window so it matches what opening the pane shows.
pub const REVIEW_WINDOW_MICROS: i64 = 7 * 24 * 3_600 * 1_000_000;

pub(crate) fn review_items(conn: &Connection, since_micros: i64) -> Result<Vec<ReviewItem>, Error> {
    let mut stmt = conn.prepare(
        "SELECT id, kind, namespace, title, summary, body, links, provenance,
                status, changed_at
         FROM memory_records
         WHERE changed_at >= ?1
           AND status = ?2
           AND (reviewed_at IS NULL OR reviewed_at < changed_at)
         ORDER BY changed_at, id",
    )?;
    let mut predecessors =
        conn.prepare("SELECT id, title FROM memory_records WHERE superseded_by = ?1 ORDER BY id")?;
    let active = memory_record::Status::Active as i32;
    let rows = stmt.query_map(rusqlite::params![since_micros, active], |row| {
        Ok(ReviewItem {
            record: MemoryRecord {
                id: row.get(0)?,
                kind: row.get(1)?,
                namespace: row.get(2)?,
                title: row.get(3)?,
                summary: row.get(4)?,
                body: row.get(5)?,
                links: links_from_json(&row.get::<_, String>(6)?)
                    .map_err(|e| bad_json_column(6, &e))?,
                provenance: provenance_from_json(row.get::<_, Option<String>>(7)?.as_deref())
                    .map_err(|e| bad_json_column(7, &e))?,
                status: row.get(8)?,
            },
            supersedes: Vec::new(),
            changed_at: row.get(9)?,
        })
    })?;
    let mut items: Vec<ReviewItem> = rows.collect::<Result<_, _>>()?;
    for item in &mut items {
        let rows = predecessors.query_map([item.record.id.as_str()], |row| {
            Ok(Predecessor {
                id: row.get(0)?,
                title: row.get(1)?,
            })
        })?;
        item.supersedes = rows.collect::<Result<_, _>>()?;
    }
    Ok(items)
}

fn active_memory_records(conn: &Connection) -> Result<Vec<MemoryRecord>, Error> {
    let mut stmt = conn.prepare(
        "SELECT id, kind, namespace, title, summary, body, links, provenance, status
         FROM memory_records WHERE status = ?1
         ORDER BY namespace, kind, title, id",
    )?;
    let rows = stmt.query_map([memory_record::Status::Active as i32], |row| {
        Ok(MemoryRecord {
            id: row.get(0)?,
            kind: row.get(1)?,
            namespace: row.get(2)?,
            title: row.get(3)?,
            summary: row.get(4)?,
            body: row.get(5)?,
            links: links_from_json(&row.get::<_, String>(6)?)
                .map_err(|e| bad_json_column(6, &e))?,
            provenance: provenance_from_json(row.get::<_, Option<String>>(7)?.as_deref())
                .map_err(|e| bad_json_column(7, &e))?,
            status: row.get(8)?,
        })
    })?;
    Ok(rows.collect::<Result<_, _>>()?)
}

// not active memory: no records, review, or as-of read consults this table
fn deleted_memory(conn: &Connection) -> Result<Vec<DeletedMemoryEntry>, Error> {
    let mut stmt = conn.prepare(
        "SELECT id, namespace, title, summary, deleted_seq, deleted_at
         FROM deleted_memory ORDER BY deleted_seq, id",
    )?;
    let rows = stmt.query_map([], |row| {
        Ok(DeletedMemoryEntry {
            id: row.get(0)?,
            namespace: row.get(1)?,
            title: row.get(2)?,
            summary: row.get(3)?,
            deleted_seq: u64::try_from(row.get::<_, i64>(4)?)
                .map_err(|_| bad_column(4, "deleted_seq out of range"))?,
            deleted_at: row.get(5)?,
        })
    })?;
    Ok(rows.collect::<Result<_, _>>()?)
}

// Keep revision and changes in one read snapshot.
fn memory_changes(conn: &Connection) -> Result<MemoryChanges, Error> {
    let tx = conn.unchecked_transaction()?;
    let changes = {
        let mut stmt = tx.prepare(
            "SELECT seq, at, source, action, record_id, superseded_id,
                    namespace, kind, title, summary
             FROM memory_changes ORDER BY seq DESC LIMIT ?1",
        )?;
        let rows = stmt.query_map(
            rusqlite::params![i64::try_from(MAX_MEMORY_CHANGES).unwrap_or(i64::MAX)],
            |row| {
                Ok(MemoryChange {
                    seq: u64::try_from(row.get::<_, i64>(0)?)
                        .map_err(|_| bad_column(0, "seq out of range"))?,
                    at: row.get::<_, Option<i64>>(1)?.map(timestamp_from_micros),
                    source: row.get(2)?,
                    action: row.get(3)?,
                    record_id: row.get(4)?,
                    superseded_id: row.get(5)?,
                    namespace: row.get(6)?,
                    kind: row.get(7)?,
                    title: row.get(8)?,
                    summary: row.get(9)?,
                })
            },
        )?;
        rows.collect::<Result<Vec<_>, _>>()?
    };
    let revision = meta_seq(&tx, MEMORY_REVISION_KEY)?.unwrap_or_default();
    tx.commit()?;
    Ok(MemoryChanges { changes, revision })
}

/// The records held at `at_micros`, each in its last-known form: a record
/// is active on [`created_at`, `superseded_at`). Content is not reconstructed —
/// the log holds that — and a purged record is absent from history too,
/// which is the point of a purge. Rows missing a timestamp (a create or
/// supersede event without one) are excluded rather than guessed.
fn memory_active_at(conn: &Connection, at_micros: i64) -> Result<Vec<MemoryRecord>, Error> {
    let mut stmt = conn.prepare(
        "SELECT id, kind, namespace, title, summary, body, links, provenance, status
         FROM memory_records
         WHERE created_at IS NOT NULL AND created_at <= ?1
           AND (status = ?2 OR (superseded_at IS NOT NULL AND superseded_at > ?1))
         ORDER BY namespace, kind, title, id",
    )?;
    let rows = stmt.query_map(
        rusqlite::params![at_micros, memory_record::Status::Active as i32],
        |row| {
            Ok(MemoryRecord {
                id: row.get(0)?,
                kind: row.get(1)?,
                namespace: row.get(2)?,
                title: row.get(3)?,
                summary: row.get(4)?,
                body: row.get(5)?,
                links: links_from_json(&row.get::<_, String>(6)?)
                    .map_err(|e| bad_json_column(6, &e))?,
                provenance: provenance_from_json(row.get::<_, Option<String>>(7)?.as_deref())
                    .map_err(|e| bad_json_column(7, &e))?,
                status: row.get(8)?,
            })
        },
    )?;
    Ok(rows.collect::<Result<_, _>>()?)
}

pub(crate) fn history_entry(row: MessageRow) -> HistoryEntry {
    let entry = match row {
        MessageRow::Checkpoint { content } => history_entry::Entry::Message(HistoryMessage {
            role: Role::User as i32,
            content,
            source: Source::Model as i32,
            ..HistoryMessage::default()
        }),
        MessageRow::Message {
            role,
            content,
            partial,
            source,
            input_tokens,
            output_tokens,
            elapsed_ms,
            grounding_json,
            attachments,
            ..
        } => history_entry::Entry::Message(HistoryMessage {
            role,
            content: crate::attachment::display_text(&content, &attachments),
            partial,
            source,
            input_tokens,
            output_tokens,
            elapsed_ms,
            grounding_json,
        }),
        MessageRow::ToolCall {
            call_id,
            name,
            arguments_json,
            ..
        } => history_entry::Entry::ToolCall(HistoryToolCall {
            call_id,
            name,
            arguments_json,
        }),
        MessageRow::ToolResult {
            call_id,
            outcome,
            truncated,
            content,
            ..
        } => history_entry::Entry::ToolResult(HistoryToolResult {
            call_id,
            outcome,
            truncated,
            content,
        }),
        MessageRow::ServerCall {
            name,
            arguments_json,
            response_json,
            ..
        } => history_entry::Entry::ServerCall(HistoryServerCall {
            name,
            arguments_json,
            response_json,
        }),
    };
    HistoryEntry {
        entry: Some(entry),
        seq: 0,
    }
}

fn context_status(
    conn: &Connection,
    session_id: &str,
) -> Result<Option<(arc_proto::v1::ContextMeasured, i64)>, Error> {
    Ok(conn.query_row(
        "SELECT input_tokens, context_window, compact_at, observed_at FROM context_status WHERE session_id = ?1",
        [session_id],
        |row| Ok((arc_proto::v1::ContextMeasured {
            session_id: session_id.to_owned(),
            input_tokens: row.get(0)?,
            context_window: row.get(1)?,
            compact_at: row.get(2)?,
        }, row.get(3)?)),
    ).optional()?)
}

fn event_kind(payload: &event::Payload) -> &'static str {
    match payload {
        event::Payload::Session(SessionEvent { event: Some(kind) }) => match kind {
            session_event::Event::SessionCreated(_) => "session_created",
            session_event::Event::MessageAppended(_) => "message_appended",
            session_event::Event::ToolCallIssued(_) => "tool_call_issued",
            session_event::Event::ToolResultRecorded(_) => "tool_result_recorded",
            session_event::Event::ServerCallRecorded(_) => "server_call_recorded",
            session_event::Event::BranchMarked(_) => "branch_marked",
            session_event::Event::SessionConsolidated(_) => "session_consolidated",
            session_event::Event::SessionTitled(_) => "session_titled",
            session_event::Event::SessionThinkingSelected(_) => "session_thinking_selected",
            session_event::Event::SessionCompacted(_) => "session_compacted",
            session_event::Event::ContextMeasured(_) => "context_measured",
        },
        event::Payload::Memory(MemoryEvent { event: Some(kind) }) => match kind {
            memory_event::Event::RecordCreated(_) => "memory_record_created",
            memory_event::Event::RecordUpdated(_) => "memory_record_updated",
            memory_event::Event::RecordSuperseded(_) => "memory_record_superseded",
            memory_event::Event::RecordDeleted(_) => "memory_record_deleted",
            memory_event::Event::RecordReviewed(_) => "memory_record_reviewed",
        },
        event::Payload::Role(RoleEvent {
            event: Some(role_event::Event::ModelSelected(_)),
        }) => "role_model_selected",
        event::Payload::Session(_) | event::Payload::Memory(_) | event::Payload::Role(_) => {
            "unknown"
        }
    }
}

fn select_role_model(
    tx: &Transaction<'_>,
    event: &Event,
    selected: &RoleModelSelected,
) -> Result<(), Error> {
    tx.execute(
        "INSERT INTO role_selections (role, choice, seq) VALUES (?1, ?2, ?3)
         ON CONFLICT(role) DO UPDATE SET choice = excluded.choice, seq = excluded.seq",
        (
            selected.role,
            &selected.choice,
            i64::try_from(event.seq).unwrap_or(i64::MAX),
        ),
    )?;
    Ok(())
}

fn role_selection(conn: &Connection, role: SessionRole) -> Result<Option<String>, Error> {
    Ok(conn
        .query_row(
            "SELECT choice FROM role_selections WHERE role = ?1",
            [role as i32],
            |row| row.get(0),
        )
        .optional()?)
}

pub(crate) fn bad_json_column(index: usize, source: &serde_json::Error) -> rusqlite::Error {
    rusqlite::Error::FromSqlConversionFailure(
        index,
        rusqlite::types::Type::Text,
        source.to_string().into(),
    )
}

fn insert_session(
    tx: &Transaction<'_>,
    event: &Event,
    created: &SessionCreated,
) -> Result<(), Error> {
    tx.execute(
        "INSERT INTO sessions
             (id, parent_session, fork_point, dispatched_by, project, working_directory, title, started_at,
              role, provider, model, choice, editing, source, thinking)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15)",
        (
            &created.session_id,
            (!created.parent_session.is_empty()).then_some(&created.parent_session),
            (created.fork_point > 0).then_some(seq_param(created.fork_point)?),
            (!created.dispatched_by.is_empty()).then_some(&created.dispatched_by),
            (!created.project.is_empty()).then_some(&created.project),
            (!created.working_directory.is_empty()).then_some(&created.working_directory),
            &created.title,
            epoch_micros(event.ts.as_ref()),
            created.role,
            (!created.provider.is_empty()).then_some(&created.provider),
            (!created.model.is_empty()).then_some(&created.model),
            (!created.choice.is_empty()).then_some(&created.choice),
            (!created.editing.is_empty()).then_some(&created.editing),
            event.source,
            (!created.thinking.is_empty()).then_some(&created.thinking),
        ),
    )?;
    for grant in &created.grants {
        tx.execute(
            "INSERT INTO session_grants (session_id, root, read_write) VALUES (?1, ?2, ?3)",
            (&created.session_id, &grant.root, grant.read_write),
        )?;
    }
    Ok(())
}

fn select_session_thinking(
    tx: &Transaction<'_>,
    event: &Event,
    selected: &SessionThinkingSelected,
) -> Result<(), Error> {
    tx.execute(
        "INSERT INTO thinking_changes (session_id, seq, label) VALUES (?1, ?2, ?3)",
        (
            &selected.session_id,
            seq_param(event.seq)?,
            &selected.thinking,
        ),
    )?;
    Ok(())
}

// latest wins, like a title: replay applies in seq order, so a plain
// overwrite is the rule — abandonment is reversible by construction
fn mark_branch(tx: &Transaction<'_>, event: &Event, marked: &BranchMarked) -> Result<(), Error> {
    let changed = tx.execute(
        "UPDATE sessions SET disposition = ?2 WHERE id = ?1",
        rusqlite::params![&marked.session_id, marked.disposition],
    )?;
    if changed == 0 {
        tracing::warn!(
            seq = event.seq,
            id = %marked.session_id,
            "branch mark for an unknown session; skipping"
        );
    }
    Ok(())
}

fn mark_consolidated(
    tx: &Transaction<'_>,
    event: &Event,
    consolidated: &SessionConsolidated,
) -> Result<(), Error> {
    let changed = tx.execute(
        "UPDATE sessions SET consolidated_through = ?2
         WHERE id = ?1
           AND (consolidated_through IS NULL OR consolidated_through < ?2)",
        rusqlite::params![
            &consolidated.session_id,
            seq_param(consolidated.through_seq)?,
        ],
    )?;
    if changed == 0 {
        tracing::warn!(
            seq = event.seq,
            session_id = %consolidated.session_id,
            through_seq = consolidated.through_seq,
            "consolidation marker for a missing session or not past the current one; skipping"
        );
    }
    Ok(())
}

fn mark_titled(tx: &Transaction<'_>, event: &Event, titled: &SessionTitled) -> Result<(), Error> {
    let changed = tx.execute(
        "UPDATE sessions SET title = ?2 WHERE id = ?1",
        rusqlite::params![&titled.session_id, &titled.title],
    )?;
    if changed == 0 {
        tracing::warn!(
            seq = event.seq,
            session_id = %titled.session_id,
            "title event for a missing session; skipping"
        );
    }
    Ok(())
}

fn insert_message(
    tx: &Transaction<'_>,
    event: &Event,
    appended: &MessageAppended,
) -> Result<(), Error> {
    tx.execute(
        "INSERT INTO messages (session_id, seq, kind, turn_id, role, content, partial, ts, source,
                                input_tokens, output_tokens, elapsed_ms, grounding_json)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)",
        rusqlite::params![
            &appended.session_id,
            seq_param(event.seq)?,
            KIND_MESSAGE,
            &appended.turn_id,
            appended.role,
            &appended.content,
            appended.partial,
            epoch_micros(event.ts.as_ref()),
            event.source,
            appended.input_tokens,
            appended.output_tokens,
            appended.elapsed_ms,
            empty_as_null(&appended.grounding_json),
        ],
    )?;
    for (position, attachment) in appended.attachments.iter().enumerate() {
        tx.execute(
            "INSERT INTO message_attachments
                 (session_id, message_seq, position, name, media_type, data)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            rusqlite::params![
                &appended.session_id,
                seq_param(event.seq)?,
                i64::try_from(position).unwrap_or(i64::MAX),
                &attachment.name,
                &attachment.media_type,
                &attachment.data,
            ],
        )?;
    }
    index_content(tx, event.seq, &appended.content)
}

fn empty_as_null(text: &str) -> Option<&str> {
    (!text.is_empty()).then_some(text)
}

fn insert_compaction(
    tx: &Transaction<'_>,
    event: &Event,
    compacted: &SessionCompacted,
) -> Result<(), Error> {
    tx.execute(
        "INSERT INTO compactions (session_id, seq, through_seq, summary) VALUES (?1, ?2, ?3, ?4)",
        rusqlite::params![
            &compacted.session_id,
            seq_param(event.seq)?,
            seq_param(compacted.through_seq)?,
            &compacted.summary,
        ],
    )?;
    Ok(())
}

fn insert_server_call(
    tx: &Transaction<'_>,
    event: &Event,
    call: &ServerCallRecorded,
) -> Result<(), Error> {
    tx.execute(
        "INSERT INTO messages
             (session_id, seq, kind, turn_id, content, name, arguments_json, ts,
              provider_roundtrip)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
        rusqlite::params![
            &call.session_id,
            seq_param(event.seq)?,
            KIND_SERVER_CALL,
            &call.turn_id,
            &call.response_json,
            &call.name,
            &call.arguments_json,
            epoch_micros(event.ts.as_ref()),
            &call.provider_roundtrip,
        ],
    )?;
    // web content the model read is archive-searchable, like a tool result
    index_content(tx, event.seq, &call.response_json)
}

fn insert_tool_call(
    tx: &Transaction<'_>,
    event: &Event,
    call: &ToolCallIssued,
) -> Result<(), Error> {
    tx.execute(
        "INSERT INTO messages
             (session_id, seq, kind, turn_id, content, call_id, call_index, name,
              arguments_json, ts, provider_roundtrip)
         VALUES (?1, ?2, ?3, ?4, '', ?5, ?6, ?7, ?8, ?9, ?10)",
        rusqlite::params![
            &call.session_id,
            seq_param(event.seq)?,
            KIND_TOOL_CALL,
            &call.turn_id,
            &call.call_id,
            call.index,
            &call.name,
            &call.arguments_json,
            epoch_micros(event.ts.as_ref()),
            &call.provider_roundtrip,
        ],
    )?;
    Ok(())
}

fn insert_tool_result(
    tx: &Transaction<'_>,
    event: &Event,
    result: &ToolResultRecorded,
) -> Result<(), Error> {
    for path in &result.changed_paths {
        tx.execute(
            "INSERT OR IGNORE INTO tool_changed_paths (result_seq, path) VALUES (?1, ?2)",
            rusqlite::params![seq_param(event.seq)?, path],
        )?;
    }
    tx.execute(
        "INSERT INTO messages
             (session_id, seq, kind, turn_id, content, call_id, outcome, truncated, ts)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
        rusqlite::params![
            &result.session_id,
            seq_param(event.seq)?,
            KIND_TOOL_RESULT,
            &result.turn_id,
            &result.content,
            &result.call_id,
            result.outcome,
            result.truncated,
            epoch_micros(event.ts.as_ref()),
        ],
    )?;
    index_content(tx, event.seq, &result.content)
}

// content= tables have no triggers, so FTS rows go in by hand
fn index_content(tx: &Transaction<'_>, seq: u64, content: &str) -> Result<(), Error> {
    tx.execute(
        "INSERT INTO messages_fts (rowid, content) VALUES (?1, ?2)",
        (seq_param(seq)?, content),
    )?;
    Ok(())
}

fn index_memory_record(tx: &Transaction<'_>, record: &MemoryRecord) -> Result<(), Error> {
    tx.execute(
        "INSERT INTO memory_fts (record_id, title, summary, body) VALUES (?1, ?2, ?3, ?4)",
        (&record.id, &record.title, &record.summary, &record.body),
    )?;
    Ok(())
}

fn unindex_memory_record(tx: &Transaction<'_>, id: &str) -> Result<(), Error> {
    tx.execute("DELETE FROM memory_fts WHERE record_id = ?1", [id])?;
    Ok(())
}

fn create_memory_record(
    tx: &Transaction<'_>,
    event: &Event,
    created: &MemoryRecordCreated,
) -> Result<(), Error> {
    let Some(record) = created.record.as_ref() else {
        skip_recordless(event.seq, "created");
        return Ok(());
    };
    tx.execute(
        "INSERT INTO memory_records
             (id, kind, namespace, title, summary, body, links, provenance,
              status, superseded_by, created_seq, last_event_seq, changed_at, created_at)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, NULL, ?10, ?10, ?11, ?11)",
        rusqlite::params![
            &record.id,
            record.kind,
            &record.namespace,
            &record.title,
            &record.summary,
            &record.body,
            links_json(&record.links),
            provenance_json(record.provenance.as_ref()),
            record.status,
            seq_param(event.seq)?,
            epoch_micros(event.ts.as_ref()),
        ],
    )?;
    index_memory_record(tx, record)?;
    let action = if ever_deleted(tx, &record.id)? {
        memory_change::Action::Restored
    } else {
        memory_change::Action::Saved
    };
    record_memory_change(tx, event, action, &ChangeMetadata::of(record), "")
}

fn update_memory_record(
    tx: &Transaction<'_>,
    event: &Event,
    updated: &MemoryRecordUpdated,
) -> Result<(), Error> {
    let Some(record) = updated.record.as_ref() else {
        skip_recordless(event.seq, "updated");
        return Ok(());
    };
    let changed = tx.execute(
        "UPDATE memory_records
         SET kind = ?2, namespace = ?3, title = ?4, summary = ?5, body = ?6,
             links = ?7, provenance = ?8, status = ?9, superseded_by = NULL,
             last_event_seq = ?10, changed_at = ?11
         WHERE id = ?1 AND last_event_seq < ?10",
        rusqlite::params![
            &record.id,
            record.kind,
            &record.namespace,
            &record.title,
            &record.summary,
            &record.body,
            links_json(&record.links),
            provenance_json(record.provenance.as_ref()),
            record.status,
            seq_param(event.seq)?,
            epoch_micros(event.ts.as_ref()),
        ],
    )?;
    if changed == 0 {
        return Err(Error::StaleMemoryEvent {
            seq: event.seq,
            id: record.id.clone(),
        });
    }
    unindex_memory_record(tx, &record.id)?;
    index_memory_record(tx, record)?;
    record_memory_change(
        tx,
        event,
        memory_change::Action::Updated,
        &ChangeMetadata::of(record),
        "",
    )
}

fn supersede_memory_record(
    tx: &Transaction<'_>,
    event: &Event,
    superseded: &MemoryRecordSuperseded,
) -> Result<(), Error> {
    let Some(record) = superseded.record.as_ref() else {
        skip_recordless(event.seq, "superseded");
        return Ok(());
    };
    if record.id != superseded.superseded_id {
        let changed = tx.execute(
            "UPDATE memory_records
             SET status = ?2, superseded_by = ?3, last_event_seq = ?4, changed_at = ?5,
                 superseded_at = ?5
             WHERE id = ?1 AND last_event_seq < ?4",
            rusqlite::params![
                &superseded.superseded_id,
                memory_record::Status::Superseded as i32,
                &record.id,
                seq_param(event.seq)?,
                epoch_micros(event.ts.as_ref()),
            ],
        )?;
        if changed == 0 {
            if memory_record_exists(tx, &superseded.superseded_id)? {
                return Err(Error::StaleMemoryEvent {
                    seq: event.seq,
                    id: superseded.superseded_id.clone(),
                });
            }
            tracing::warn!(
                seq = event.seq,
                id = %superseded.superseded_id,
                "supersede target not in the projection; upserting the replacement anyway"
            );
        }
    }
    upsert_memory_record(tx, event, record)?;
    record_memory_change(
        tx,
        event,
        memory_change::Action::Updated,
        &ChangeMetadata::of(record),
        &superseded.superseded_id,
    )?;
    stamp_link_dependents(tx, &superseded.superseded_id, event)
}

fn upsert_memory_record(
    tx: &Transaction<'_>,
    event: &Event,
    record: &MemoryRecord,
) -> Result<(), Error> {
    // an in-place replacement keeps created_at — same record, revised, like
    // an update — and clears superseded_at so it reads active again
    let changed = tx.execute(
        "INSERT INTO memory_records
             (id, kind, namespace, title, summary, body, links, provenance,
              status, superseded_by, created_seq, last_event_seq, changed_at, created_at)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, NULL, ?10, ?10, ?11, ?11)
         ON CONFLICT (id) DO UPDATE SET
             kind = excluded.kind, namespace = excluded.namespace,
             title = excluded.title, summary = excluded.summary,
             body = excluded.body, links = excluded.links,
             provenance = excluded.provenance, status = excluded.status,
             superseded_by = NULL, last_event_seq = excluded.last_event_seq,
             changed_at = excluded.changed_at, superseded_at = NULL
         WHERE memory_records.last_event_seq < excluded.last_event_seq",
        rusqlite::params![
            &record.id,
            record.kind,
            &record.namespace,
            &record.title,
            &record.summary,
            &record.body,
            links_json(&record.links),
            provenance_json(record.provenance.as_ref()),
            record.status,
            seq_param(event.seq)?,
            epoch_micros(event.ts.as_ref()),
        ],
    )?;
    if changed == 0 {
        return Err(Error::StaleMemoryEvent {
            seq: event.seq,
            id: record.id.clone(),
        });
    }
    // the supersede target's own row is untouched here — its content didn't
    // change and it must stay searchable for as_of
    unindex_memory_record(tx, &record.id)?;
    index_memory_record(tx, record)?;
    Ok(())
}

fn delete_memory_record(
    tx: &Transaction<'_>,
    event: &Event,
    deleted: &MemoryRecordDeleted,
) -> Result<(), Error> {
    let doomed: Option<ChangeMetadata> = tx
        .query_row(
            "SELECT id, kind, namespace, title, summary FROM memory_records WHERE id = ?1",
            [&deleted.id],
            ChangeMetadata::row,
        )
        .optional()?;
    let changed = tx.execute(
        "DELETE FROM memory_records WHERE id = ?1 AND last_event_seq < ?2",
        rusqlite::params![&deleted.id, seq_param(event.seq)?],
    )?;
    if changed > 0 {
        unindex_memory_record(tx, &deleted.id)?;
        if let Some(doomed) = doomed {
            tx.execute(
                "INSERT INTO deleted_memory
                     (id, namespace, title, summary, deleted_seq, deleted_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                rusqlite::params![
                    &doomed.id,
                    &doomed.namespace,
                    &doomed.title,
                    &doomed.summary,
                    seq_param(event.seq)?,
                    epoch_micros(event.ts.as_ref()),
                ],
            )?;
            record_memory_change(tx, event, memory_change::Action::Removed, &doomed, "")?;
        }
    }
    if changed == 0 {
        if memory_record_exists(tx, &deleted.id)? {
            return Err(Error::StaleMemoryEvent {
                seq: event.seq,
                id: deleted.id.clone(),
            });
        }
        tracing::warn!(
            seq = event.seq,
            id = %deleted.id,
            "delete of an unknown memory record; nothing to remove"
        );
    }
    stamp_link_dependents(tx, &deleted.id, event)
}

// last_event_seq guards content-changing writes (StaleMemoryEvent); a
// dependent re-entering review is not a content change, so it stays put.
fn stamp_link_dependents(
    tx: &Transaction<'_>,
    target_id: &str,
    event: &Event,
) -> Result<(), Error> {
    let Some(at) = epoch_micros(event.ts.as_ref()) else {
        tracing::warn!(
            seq = event.seq,
            id = %target_id,
            "supersede/delete event carries no timestamp; dependents not re-queued"
        );
        return Ok(());
    };
    tx.execute(
        "UPDATE memory_records
         SET changed_at = ?2
         WHERE status = ?3
           AND id != ?1
           AND (changed_at IS NULL OR changed_at < ?2)
           AND EXISTS (SELECT 1 FROM json_each(memory_records.links)
                       WHERE json_each.value = ?1)",
        rusqlite::params![target_id, at, memory_record::Status::Active as i32],
    )?;
    Ok(())
}

fn review_memory_record(
    tx: &Transaction<'_>,
    event: &Event,
    reviewed: &MemoryRecordReviewed,
) -> Result<(), Error> {
    let Some(at) = epoch_micros(event.ts.as_ref()) else {
        tracing::warn!(
            seq = event.seq,
            id = %reviewed.record_id,
            "review event carries no timestamp; skipping"
        );
        return Ok(());
    };
    let changed = tx.execute(
        "UPDATE memory_records SET reviewed_at = ?2
         WHERE id = ?1 AND (reviewed_at IS NULL OR reviewed_at < ?2)",
        rusqlite::params![&reviewed.record_id, at],
    )?;
    if changed == 0 {
        tracing::warn!(
            seq = event.seq,
            id = %reviewed.record_id,
            "review of an unknown record or not past the current stamp; skipping"
        );
    }
    Ok(())
}

fn memory_record_exists(tx: &Transaction<'_>, id: &str) -> Result<bool, Error> {
    let found: Option<i64> = tx
        .query_row("SELECT 1 FROM memory_records WHERE id = ?1", [id], |row| {
            row.get(0)
        })
        .optional()?;
    Ok(found.is_some())
}

struct ChangeMetadata {
    id: String,
    kind: i32,
    namespace: String,
    title: String,
    summary: String,
}

impl ChangeMetadata {
    fn of(record: &MemoryRecord) -> Self {
        Self {
            id: record.id.clone(),
            kind: record.kind,
            namespace: record.namespace.clone(),
            title: record.title.clone(),
            summary: record.summary.clone(),
        }
    }

    fn row(row: &rusqlite::Row<'_>) -> rusqlite::Result<Self> {
        Ok(Self {
            id: row.get(0)?,
            kind: row.get(1)?,
            namespace: row.get(2)?,
            title: row.get(3)?,
            summary: row.get(4)?,
        })
    }
}

fn ever_deleted(tx: &Transaction<'_>, id: &str) -> Result<bool, Error> {
    Ok(tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM deleted_memory WHERE id = ?1)",
        [id],
        |row| row.get(0),
    )?)
}

fn record_memory_change(
    tx: &Transaction<'_>,
    event: &Event,
    action: memory_change::Action,
    metadata: &ChangeMetadata,
    superseded_id: &str,
) -> Result<(), Error> {
    tx.execute(
        "INSERT INTO memory_changes
             (seq, at, source, action, record_id, superseded_id,
              namespace, kind, title, summary)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
        rusqlite::params![
            seq_param(event.seq)?,
            epoch_micros(event.ts.as_ref()),
            event.source,
            action as i32,
            &metadata.id,
            superseded_id,
            &metadata.namespace,
            metadata.kind,
            &metadata.title,
            &metadata.summary,
        ],
    )?;
    Ok(())
}

fn skip_recordless(seq: u64, kind: &str) {
    tracing::warn!(
        seq,
        kind,
        "memory event carries no record; skipping its rows"
    );
}

#[derive(serde::Serialize, serde::Deserialize)]
struct ProvenanceEntryJson {
    session_id: String,
    ts: Option<TimestampJson>,
}

#[derive(serde::Serialize, serde::Deserialize)]
struct TimestampJson {
    seconds: i64,
    nanos: i32,
}

fn links_json(links: &[String]) -> String {
    serde_json::to_string(links).expect("strings always serialize")
}

pub(crate) fn links_from_json(json: &str) -> Result<Vec<String>, serde_json::Error> {
    serde_json::from_str(json)
}

fn provenance_json(provenance: Option<&Provenance>) -> Option<String> {
    let entries: Vec<ProvenanceEntryJson> = provenance?
        .entries
        .iter()
        .map(|entry| ProvenanceEntryJson {
            session_id: entry.session_id.clone(),
            ts: entry.ts.as_ref().map(|ts| TimestampJson {
                seconds: ts.seconds,
                nanos: ts.nanos,
            }),
        })
        .collect();
    Some(serde_json::to_string(&entries).expect("strings and integers always serialize"))
}

pub(crate) fn provenance_from_json(
    json: Option<&str>,
) -> Result<Option<Provenance>, serde_json::Error> {
    let Some(json) = json else { return Ok(None) };
    let entries: Vec<ProvenanceEntryJson> = serde_json::from_str(json)?;
    Ok(Some(Provenance {
        entries: entries
            .into_iter()
            .map(|entry| ProvenanceEntry {
                session_id: entry.session_id,
                ts: entry.ts.map(|ts| Timestamp {
                    seconds: ts.seconds,
                    nanos: ts.nanos,
                }),
            })
            .collect(),
    }))
}

fn set_last_seq(tx: &Transaction<'_>, seq: u64) -> Result<(), Error> {
    tx.execute(
        "INSERT INTO projection_meta (key, value) VALUES (?1, ?2)
         ON CONFLICT (key) DO UPDATE SET value = excluded.value",
        (LAST_SEQ_KEY, seq_param(seq)?),
    )?;
    Ok(())
}

fn set_memory_revision(tx: &Transaction<'_>, seq: u64) -> Result<(), Error> {
    tx.execute(
        "INSERT INTO projection_meta (key, value) VALUES (?1, ?2)
         ON CONFLICT (key) DO UPDATE SET value = excluded.value",
        (MEMORY_REVISION_KEY, seq_param(seq)?),
    )?;
    Ok(())
}

fn meta_seq(conn: &Connection, key: &str) -> Result<Option<u64>, Error> {
    let stored: Option<i64> = conn
        .query_row(
            "SELECT value FROM projection_meta WHERE key = ?1",
            (key,),
            |row| row.get(0),
        )
        .optional()?;
    stored
        .map(|seq| {
            u64::try_from(seq).map_err(|_| Error::SeqOutOfRange {
                seq: i128::from(seq),
            })
        })
        .transpose()
}

fn seq_param(seq: u64) -> Result<i64, Error> {
    i64::try_from(seq).map_err(|_| Error::SeqOutOfRange {
        seq: i128::from(seq),
    })
}

fn epoch_micros(ts: Option<&Timestamp>) -> Option<i64> {
    let ts = ts?;
    Some(
        ts.seconds
            .saturating_mul(1_000_000)
            .saturating_add(i64::from(ts.nanos) / 1_000),
    )
}

fn timestamp_from_micros(micros: i64) -> Timestamp {
    Timestamp {
        seconds: micros.div_euclid(1_000_000),
        nanos: i32::try_from(micros.rem_euclid(1_000_000) * 1_000).unwrap_or_default(),
    }
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use arc_proto::v1::{
        BranchMarked, Event, HistoryEntry, ImageAttachment, MemoryChanges, MemoryEvent,
        MemoryRecord, MemoryRecordCreated, MemoryRecordDeleted, MemoryRecordSuperseded,
        MemoryRecordUpdated, MessageAppended, Provenance, ProvenanceEntry, Role, SessionCompacted,
        SessionConsolidated, SessionCreated, SessionEvent, SessionRole, Source, ToolCallIssued,
        ToolOutcome, ToolResultRecorded, WorkspaceGrant, event, history_entry, memory_change,
        memory_event, memory_record, session_event,
    };
    use prost_types::Timestamp;
    use rusqlite::Connection;
    use tempfile::TempDir;

    use super::{
        DeletedMemoryEntry, DueSession, Error, MessageRow, Predecessor, Projection, Reader,
        ReplayError, ReplayStats, SessionSummary, replay,
    };
    use crate::log::{Log, LogReader, discover_segments};

    const TS_SECONDS: i64 = 1_700_000_000;
    const TS_NANOS: i32 = 123_456_789;

    fn timestamp() -> Timestamp {
        Timestamp {
            seconds: TS_SECONDS,
            nanos: TS_NANOS,
        }
    }

    #[test]
    fn thinking_replay_preserves_initial_snapshot_fork_cutoff_and_compaction() {
        let selected = |seq, session_id: &str, thinking: &str| Event {
            seq,
            ts: Some(timestamp()),
            source: Source::System as i32,
            payload: Some(event::Payload::Session(SessionEvent {
                event: Some(session_event::Event::SessionThinkingSelected(
                    arc_proto::v1::SessionThinkingSelected {
                        session_id: session_id.to_owned(),
                        thinking: thinking.to_owned(),
                    },
                )),
            })),
        };
        let mut initial = session_created(1);
        if let Some(event::Payload::Session(SessionEvent {
            event: Some(session_event::Event::SessionCreated(created)),
        })) = &mut initial.payload
        {
            created.thinking = "low".to_owned();
        } else {
            panic!("session");
        }
        let mut fork = session_created(5);
        if let Some(event::Payload::Session(SessionEvent {
            event: Some(session_event::Event::SessionCreated(created)),
        })) = &mut fork.payload
        {
            created.session_id = "child".to_owned();
            created.parent_session = "s-01".to_owned();
            created.fork_point = 3;
            created.thinking = "low".to_owned();
        } else {
            panic!("session");
        }
        let compacted = Event {
            seq: 6,
            ts: Some(timestamp()),
            source: Source::System as i32,
            payload: Some(event::Payload::Session(SessionEvent {
                event: Some(session_event::Event::SessionCompacted(SessionCompacted {
                    session_id: "s-01".to_owned(),
                    through_seq: 3,
                    summary: "summary".to_owned(),
                    prompt_version: String::new(),
                    model: String::new(),
                })),
            })),
        };
        let events = [
            initial,
            selected(2, "s-01", "medium"),
            selected(3, "s-01", "high"),
            selected(4, "s-01", "max"),
            fork,
            compacted,
        ];
        for _ in 0..2 {
            let mut projection = Projection::in_memory().unwrap();
            for event in &events {
                projection.apply(event).unwrap();
            }
            assert_eq!(
                projection
                    .session_thinking_at("s-01", 1)
                    .unwrap()
                    .as_deref(),
                Some("low")
            );
            assert_eq!(
                projection
                    .session_thinking_at("s-01", 2)
                    .unwrap()
                    .as_deref(),
                Some("medium")
            );
            assert_eq!(
                projection
                    .session_thinking_at("s-01", 3)
                    .unwrap()
                    .as_deref(),
                Some("high")
            );
            assert_eq!(
                projection.session_thinking("s-01").unwrap().as_deref(),
                Some("max")
            );
            assert_eq!(
                projection
                    .lineage_thinking_changes_with_seq("s-01")
                    .unwrap(),
                vec![
                    (2, "medium".to_owned()),
                    (3, "high".to_owned()),
                    (4, "max".to_owned())
                ]
            );
            assert_eq!(
                projection
                    .lineage_thinking_changes_with_seq("child")
                    .unwrap(),
                vec![(2, "medium".to_owned()), (3, "high".to_owned())]
            );
        }
    }

    #[test]
    fn context_replay_keeps_only_the_last_step_and_compaction_invalidates_it() {
        let measured = |seq, tokens| Event {
            seq,
            ts: Some(timestamp()),
            source: Source::System as i32,
            payload: Some(event::Payload::Session(SessionEvent {
                event: Some(session_event::Event::ContextMeasured(
                    arc_proto::v1::ContextMeasured {
                        session_id: "s-01".to_owned(),
                        input_tokens: tokens,
                        context_window: Some(272_000),
                        compact_at: Some(217_600),
                    },
                )),
            })),
        };
        let mut fork = session_created(4);
        let Some(event::Payload::Session(SessionEvent {
            event: Some(session_event::Event::SessionCreated(created)),
        })) = &mut fork.payload
        else {
            panic!("session");
        };
        created.session_id = "child".to_owned();
        created.parent_session = "s-01".to_owned();
        created.fork_point = 3;
        let events = [
            session_created(1),
            measured(2, 100_000),
            measured(3, 84_000),
            fork,
        ];
        for _ in 0..2 {
            let mut projection = Projection::in_memory().unwrap();
            for event in &events {
                projection.apply(event).unwrap();
            }
            let (context, at) = super::context_status(&projection.conn, "s-01")
                .unwrap()
                .unwrap();
            assert_eq!(context.input_tokens, 84_000);
            assert_eq!(context.context_window, Some(272_000));
            assert_eq!(at, TS_SECONDS);
            assert!(
                super::context_status(&projection.conn, "child")
                    .unwrap()
                    .is_none()
            );
            projection
                .apply(&Event {
                    seq: 5,
                    ts: Some(timestamp()),
                    source: Source::System as i32,
                    payload: Some(event::Payload::Session(SessionEvent {
                        event: Some(session_event::Event::SessionCompacted(SessionCompacted {
                            session_id: "s-01".to_owned(),
                            through_seq: 3,
                            summary: "summary".to_owned(),
                            ..Default::default()
                        })),
                    })),
                })
                .unwrap();
            assert!(
                super::context_status(&projection.conn, "s-01")
                    .unwrap()
                    .is_none()
            );
            projection.apply(&measured(6, 10_000)).unwrap();
            assert_eq!(
                super::context_status(&projection.conn, "s-01")
                    .unwrap()
                    .unwrap()
                    .0
                    .input_tokens,
                10_000
            );
        }
    }

    fn session_created(seq: u64) -> Event {
        Event {
            seq,
            ts: Some(timestamp()),
            source: Source::User as i32,
            payload: Some(event::Payload::Session(SessionEvent {
                event: Some(session_event::Event::SessionCreated(SessionCreated {
                    session_id: "s-01".to_string(),
                    parent_session: String::new(),
                    fork_point: 0,
                    title: "first light".to_string(),
                    provider: "gemini".to_string(),
                    model: "gemini-3-pro".to_string(),
                    role: SessionRole::Executor as i32,
                    project: String::new(),
                    budget: None,
                    grants: Vec::new(),
                    dispatched_by: String::new(),
                    choice: String::new(),
                    editing: String::new(),
                    thinking: String::new(),
                    working_directory: String::new(),
                })),
            })),
        }
    }

    fn message_appended(seq: u64, content: &str) -> Event {
        Event {
            seq,
            ts: Some(timestamp()),
            source: Source::User as i32,
            payload: Some(event::Payload::Session(SessionEvent {
                event: Some(session_event::Event::MessageAppended(MessageAppended {
                    session_id: "s-01".to_string(),
                    role: Role::User as i32,
                    content: content.to_string(),
                    partial: false,
                    turn_id: String::new(),
                    ..Default::default()
                })),
            })),
        }
    }

    fn tool_call(seq: u64, call_id: &str, index: u32, arguments: &str) -> Event {
        Event {
            seq,
            ts: Some(timestamp()),
            source: Source::Model as i32,
            payload: Some(event::Payload::Session(SessionEvent {
                event: Some(session_event::Event::ToolCallIssued(ToolCallIssued {
                    session_id: "s-01".to_string(),
                    turn_id: "t-01".to_string(),
                    call_id: call_id.to_string(),
                    index,
                    name: "lookup".to_string(),
                    arguments_json: arguments.to_string(),
                    provider_roundtrip: Vec::new(),
                })),
            })),
        }
    }

    fn tool_result(seq: u64, call_id: &str, outcome: i32, content: &str, truncated: bool) -> Event {
        Event {
            seq,
            ts: Some(timestamp()),
            source: Source::System as i32,
            payload: Some(event::Payload::Session(SessionEvent {
                event: Some(session_event::Event::ToolResultRecorded(
                    ToolResultRecorded {
                        changed_paths: Vec::new(),
                        session_id: "s-01".to_string(),
                        turn_id: "t-01".to_string(),
                        call_id: call_id.to_string(),
                        outcome,
                        content: content.to_string(),
                        truncated,
                    },
                )),
            })),
        }
    }

    fn unknown_kind(seq: u64) -> Event {
        Event {
            seq,
            ts: Some(timestamp()),
            source: Source::System as i32,
            payload: Some(event::Payload::Session(SessionEvent { event: None })),
        }
    }

    fn table_names(projection: &Projection) -> Vec<String> {
        let mut stmt = projection
            .conn
            .prepare("SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY name")
            .expect("prepare");
        stmt.query_map([], |row| row.get::<_, String>(0))
            .expect("query")
            .collect::<Result<Vec<_>, _>>()
            .expect("rows")
    }

    fn expected_tables() -> Vec<String> {
        [
            "compactions",
            "context_status",
            "deleted_memory",
            "memory_changes",
            "memory_fts",
            "memory_fts_config",
            "memory_fts_content",
            "memory_fts_data",
            "memory_fts_docsize",
            "memory_fts_idx",
            "memory_records",
            "message_attachments",
            "messages",
            "messages_fts",
            "messages_fts_config",
            "messages_fts_data",
            "messages_fts_docsize",
            "messages_fts_idx",
            "projection_meta",
            "role_selections",
            "session_grants",
            "sessions",
            "thinking_changes",
            "tool_changed_paths",
        ]
        .into_iter()
        .map(str::to_string)
        .collect()
    }

    #[test]
    fn file_operations_replay_by_session_and_exact_turn_even_when_results_are_capped_or_failed() {
        let result = |seq, session: &str, turn: &str, paths: &[&str]| Event {
            seq,
            ts: Some(timestamp()),
            source: Source::System as i32,
            payload: Some(event::Payload::Session(SessionEvent {
                event: Some(session_event::Event::ToolResultRecorded(
                    ToolResultRecorded {
                        session_id: session.to_owned(),
                        turn_id: turn.to_owned(),
                        call_id: format!("c{seq}"),
                        outcome: ToolOutcome::Error as i32,
                        content: "capped".to_owned(),
                        truncated: true,
                        changed_paths: paths.iter().map(|p| (*p).to_owned()).collect(),
                    },
                )),
            })),
        };
        let reply = |seq, session: &str, turn: &str| Event {
            seq,
            ts: Some(timestamp()),
            source: Source::Model as i32,
            payload: Some(event::Payload::Session(SessionEvent {
                event: Some(session_event::Event::MessageAppended(MessageAppended {
                    session_id: session.to_owned(),
                    turn_id: turn.to_owned(),
                    role: Role::Assistant as i32,
                    content: "done".to_owned(),
                    ..Default::default()
                })),
            })),
        };
        let events = [
            result(1, "parent", "t", &["/parent.rs"]),
            result(2, "child", "t", &["/child.rs", "/child.rs", "/deleted.rs"]),
            reply(3, "child", "t"),
            result(4, "child", "later", &["/later.rs"]),
            reply(5, "child", "later"),
            reply(6, "parent", "t"),
        ];
        for _ in 0..2 {
            let mut projection = Projection::in_memory().unwrap();
            for event in &events {
                projection.apply(event).unwrap();
            }
            assert_eq!(
                projection
                    .changed_paths_for_reply("child", 3)
                    .unwrap()
                    .unwrap(),
                ["/child.rs", "/deleted.rs"]
            );
            assert_eq!(
                projection
                    .changed_paths_for_reply("child", 5)
                    .unwrap()
                    .unwrap(),
                ["/later.rs"]
            );
            assert_eq!(
                projection
                    .changed_paths_for_reply("parent", 6)
                    .unwrap()
                    .unwrap(),
                ["/parent.rs"]
            );
            assert!(
                projection
                    .changed_paths_for_reply("parent", 3)
                    .unwrap()
                    .is_none()
            );
            assert!(
                projection
                    .changed_paths_for_reply("child", 99)
                    .unwrap()
                    .is_none()
            );
        }
    }

    fn row_count(projection: &Projection, table: &str) -> i64 {
        projection
            .conn
            .query_row(&format!("SELECT count(*) FROM {table}"), [], |row| {
                row.get(0)
            })
            .expect("count")
    }

    #[test]
    fn reopening_keeps_the_schema_and_the_rows() {
        let dir = TempDir::new().expect("temp dir");
        let path = dir.path().join("index.db");

        let mut projection = Projection::open(&path).expect("open");
        projection.apply(&session_created(0)).expect("apply");
        drop(projection);

        let mut projection = Projection::open(&path).expect("reopen");
        assert_eq!(table_names(&projection), expected_tables());
        assert_eq!(row_count(&projection, "sessions"), 1);
        assert_eq!(projection.last_seq().expect("last_seq"), Some(0));

        projection
            .apply(&message_appended(1, "hello"))
            .expect("apply");
        assert_eq!(projection.last_seq().expect("last_seq"), Some(1));
    }

    fn session_created_with_grants(seq: u64, grants: Vec<WorkspaceGrant>) -> Event {
        let mut event = session_created(seq);
        if let Some(event::Payload::Session(SessionEvent {
            event: Some(session_event::Event::SessionCreated(created)),
        })) = event.payload.as_mut()
        {
            created.grants = grants;
        }
        event
    }

    #[test]
    fn replay_restores_an_unmatched_sessions_directory() {
        let dir = TempDir::new().expect("directory");
        let mut event = session_created(0);
        if let Some(event::Payload::Session(SessionEvent {
            event: Some(session_event::Event::SessionCreated(created)),
        })) = event.payload.as_mut()
        {
            created.working_directory = "/home/bogdan/notes".to_owned();
        }
        let mut log = Log::open(dir.path()).expect("log");
        log.append(event).expect("append");
        let mut projection = Projection::in_memory().expect("projection");
        replay(log.reader().expect("reader"), &mut projection).expect("replay");
        assert_eq!(
            projection
                .session_working_directory("s-01")
                .unwrap()
                .as_deref(),
            Some("/home/bogdan/notes")
        );
    }

    #[test]
    fn an_unknown_event_kind_advances_last_seq_without_writing_rows() {
        let mut projection = Projection::in_memory().expect("open");
        projection.apply(&session_created(0)).expect("apply");

        projection.apply(&unknown_kind(1)).expect("apply");

        assert_eq!(row_count(&projection, "sessions"), 1);
        assert_eq!(row_count(&projection, "messages"), 0);
        assert_eq!(projection.last_seq().expect("last_seq"), Some(1));
    }

    #[test]
    fn a_grounded_message_round_trips_its_blob_and_an_ungrounded_one_stays_empty() {
        let mut projection = Projection::in_memory().expect("open");
        projection.apply(&session_created(0)).expect("apply");
        let mut grounded = message_appended(1, "the answer, sourced");
        if let Some(event::Payload::Session(SessionEvent {
            event: Some(session_event::Event::MessageAppended(appended)),
        })) = grounded.payload.as_mut()
        {
            appended.grounding_json = r#"{"webSearchQueries":["arc"]}"#.to_string();
        }
        projection.apply(&grounded).expect("apply");
        projection
            .apply(&message_appended(2, "plain reply"))
            .expect("apply");

        let rows = projection.messages("s-01").expect("messages");
        let [
            MessageRow::Message {
                grounding_json: with,
                ..
            },
            MessageRow::Message {
                grounding_json: without,
                ..
            },
        ] = rows.as_slice()
        else {
            panic!("expected two prose rows, got {rows:?}");
        };
        assert_eq!(with, r#"{"webSearchQueries":["arc"]}"#);
        assert_eq!(without, "", "empty stays empty through the NULL column");
    }

    fn session_lineage(
        projection: &Projection,
        id: &str,
    ) -> (Option<String>, Option<i64>, Option<String>, Option<i32>) {
        projection
            .conn
            .query_row(
                "SELECT parent_session, fork_point, dispatched_by, disposition
                 FROM sessions WHERE id = ?1",
                [id],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            )
            .expect("session row")
    }

    fn message_appended_for(seq: u64, session_id: &str, content: &str) -> Event {
        let mut event = message_appended(seq, content);
        if let Some(event::Payload::Session(SessionEvent {
            event: Some(session_event::Event::MessageAppended(m)),
        })) = event.payload.as_mut()
        {
            m.session_id = session_id.to_owned();
        }
        event
    }

    fn fork_created(seq: u64, id: &str, parent: &str, fork_point: u64) -> Event {
        let mut event = session_created_as(seq, id, "", None);
        if let Some(event::Payload::Session(SessionEvent {
            event: Some(session_event::Event::SessionCreated(created)),
        })) = event.payload.as_mut()
        {
            created.parent_session = parent.to_owned();
            created.fork_point = fork_point;
        }
        event
    }

    fn session_compacted(seq: u64, session_id: &str, through_seq: u64, summary: &str) -> Event {
        Event {
            seq,
            ts: Some(timestamp()),
            source: Source::Model as i32,
            payload: Some(event::Payload::Session(SessionEvent {
                event: Some(session_event::Event::SessionCompacted(SessionCompacted {
                    session_id: session_id.to_owned(),
                    through_seq,
                    summary: summary.to_owned(),
                    prompt_version: "v1".to_owned(),
                    model: "test-model".to_owned(),
                })),
            })),
        }
    }

    fn summary_row(summary: &str) -> MessageRow {
        MessageRow::Checkpoint {
            content: summary.to_owned(),
        }
    }

    fn message_row(content: &str) -> MessageRow {
        MessageRow::Message {
            role: Role::User as i32,
            content: content.to_owned(),
            partial: false,
            turn_id: String::new(),
            source: Source::User as i32,
            input_tokens: 0,
            output_tokens: 0,
            elapsed_ms: 0,
            grounding_json: String::new(),
            attachments: Vec::new(),
        }
    }

    #[test]
    fn a_fork_after_compaction_keeps_uncompacted_picture_bytes() {
        let mut projection = Projection::in_memory().expect("open");
        projection.apply(&session_created(0)).expect("root");
        projection.apply(&message_appended(1, "old")).expect("old");
        let mut image = message_appended(2, "inspect this");
        if let Some(event::Payload::Session(SessionEvent {
            event: Some(session_event::Event::MessageAppended(message)),
        })) = &mut image.payload
        {
            message.attachments.push(ImageAttachment {
                name: "screen.png".to_owned(),
                media_type: "image/png".to_owned(),
                data: b"\x89PNG\r\n\x1a\nstable".to_vec(),
            });
        }
        projection.apply(&image).expect("image");
        projection
            .apply(&session_compacted(3, "s-01", 1, "summary"))
            .expect("compact");
        projection
            .apply(&message_appended(4, "after"))
            .expect("after");
        projection
            .apply(&fork_created(5, "s-child", "s-01", 4))
            .expect("child");

        let rows = projection.lineage_messages("s-child").expect("lineage");

        assert_eq!(rows.len(), 3);
        assert_eq!(rows[0], summary_row("summary"));
        let MessageRow::Message { attachments, .. } = &rows[1] else {
            panic!("picture is a message");
        };
        assert_eq!(attachments[0].name, "screen.png");
        assert_eq!(attachments[0].data, b"\x89PNG\r\n\x1a\nstable");
        let history = super::history_entry(rows[1].clone());
        let Some(history_entry::Entry::Message(message)) = history.entry else {
            panic!("picture is visible in history");
        };
        assert_eq!(message.content, "[image: screen.png]\ninspect this");
    }

    #[test]
    fn lineage_walk_chains_truncations_through_a_fork_of_a_fork() {
        let mut projection = Projection::in_memory().expect("open");
        projection.apply(&session_created(0)).expect("apply");
        for seq in 1..=5 {
            projection
                .apply(&message_appended(seq, &format!("m{seq}")))
                .expect("apply");
        }
        projection
            .apply(&fork_created(6, "s-fork", "s-01", 3))
            .expect("apply");
        for (seq, content) in [(7, "b1"), (8, "b2")] {
            projection
                .apply(&message_appended_for(seq, "s-fork", content))
                .expect("apply");
        }
        // forked from s-fork at seq 7 (b1): b2 must not ride along
        projection
            .apply(&fork_created(9, "s-fork-2", "s-fork", 7))
            .expect("apply");
        projection
            .apply(&message_appended_for(10, "s-fork-2", "c1"))
            .expect("apply");

        assert_eq!(
            super::lineage_messages(&projection.conn, "s-fork").expect("first fork"),
            ["m1", "m2", "m3", "b1", "b2"].map(message_row)
        );
        assert_eq!(
            super::lineage_messages(&projection.conn, "s-fork-2").expect("lineage"),
            ["m1", "m2", "m3", "b1", "c1"].map(message_row)
        );
    }

    #[test]
    fn repeated_compaction_in_a_fork_replaces_inherited_rows_and_preserves_originals() {
        let events = [
            session_created(0),
            message_appended(1, "original instruction"),
            message_appended(2, "parent tail"),
            session_compacted(3, "s-01", 1, "Goal\nparent summary"),
            fork_created(4, "s-fork", "s-01", 3),
            message_appended_for(5, "s-fork", "child instruction"),
            session_compacted(6, "s-fork", 2, "Goal\nfirst child summary"),
            message_appended_for(7, "s-fork", "child tail"),
            session_compacted(8, "s-fork", 5, "Goal\nsecond child summary"),
            fork_created(9, "s-before", "s-fork", 7),
            fork_created(10, "s-after", "s-fork", 8),
        ];
        for _ in 0..2 {
            let mut projection = Projection::in_memory().expect("open");
            for event in &events {
                projection.apply(event).expect("replay");
            }
            assert_eq!(
                projection.lineage_messages("s-before").expect("before"),
                [
                    summary_row("Goal\nfirst child summary"),
                    message_row("child instruction"),
                    message_row("child tail"),
                ]
            );
            assert_eq!(
                projection.lineage_messages("s-after").expect("after"),
                [
                    summary_row("Goal\nsecond child summary"),
                    message_row("child tail"),
                ]
            );
            let before_rows = projection.compaction_rows("s-before", 5).unwrap();
            assert_eq!(before_rows.len(), 2);
            assert_eq!(before_rows[0].seq, 2);
            assert_eq!(before_rows[0].row, summary_row("Goal\nfirst child summary"));
            assert_eq!(before_rows[1].seq, 5);
            assert_eq!(before_rows[1].session_id, "s-fork");
            assert_eq!(before_rows[1].row, message_row("child instruction"));
            let after_rows = projection.compaction_rows("s-after", 5).unwrap();
            assert_eq!(after_rows.len(), 1);
            assert_eq!(after_rows[0].seq, 5);
            assert_eq!(after_rows[0].row, summary_row("Goal\nsecond child summary"));
            let originals: Vec<_> = projection
                .original_lineage_rows("s-after")
                .expect("originals")
                .into_iter()
                .map(|(_, row)| row)
                .collect();
            assert_eq!(
                originals,
                [
                    "original instruction",
                    "parent tail",
                    "child instruction",
                    "child tail"
                ]
                .map(message_row)
            );
        }
    }

    #[test]
    fn client_history_survives_compaction_and_forks_without_changing_model_context() {
        let mut picture = message_appended(1, "inspect this");
        let Some(event::Payload::Session(SessionEvent {
            event: Some(session_event::Event::MessageAppended(message)),
        })) = &mut picture.payload
        else {
            panic!("message");
        };
        message.attachments.push(ImageAttachment {
            name: "screen.png".to_owned(),
            media_type: "image/png".to_owned(),
            data: b"\x89PNG\r\n\x1a\nsynthetic".to_vec(),
        });
        let prefix = [
            session_created(0),
            picture,
            tool_call(2, "c1", 0, "{}"),
            tool_result(3, "c1", ToolOutcome::Error as i32, "failed", true),
        ];
        let rest = [
            session_compacted(4, "s-01", 3, "parent checkpoint"),
            message_appended(5, "parent tail"),
            fork_created(6, "s-fork", "s-01", 5),
            message_appended_for(7, "s-fork", "child instruction"),
            session_compacted(8, "s-fork", 5, "first child checkpoint"),
            message_appended_for(9, "s-fork", "child tail"),
            session_compacted(10, "s-fork", 7, "second child checkpoint"),
            fork_created(11, "s-before", "s-fork", 9),
            fork_created(12, "s-after", "s-fork", 10),
            message_appended(13, "later parent turn"),
            message_appended_for(14, "s-fork", "later child turn"),
            message_appended_for(15, "s-before", "before branch turn"),
            message_appended_for(16, "s-after", "after branch turn"),
        ];
        for _ in 0..2 {
            let dir = TempDir::new().unwrap();
            let path = dir.path().join("index.db");
            let mut projection = Projection::open(&path).unwrap();
            let reader = super::Reader::open(&path).unwrap();
            for event in &prefix {
                projection.apply(event).unwrap();
            }
            let original = reader.transcript("s-01").unwrap();
            assert_eq!(
                original.iter().map(|entry| entry.seq).collect::<Vec<_>>(),
                [1, 2, 3]
            );
            assert!(original.iter().any(|entry| matches!(
                &entry.entry,
                Some(history_entry::Entry::Message(message))
                    if message.content == "[image: screen.png]\ninspect this"
                        && message.source == Source::User as i32
            )));
            assert!(original.iter().any(|entry| matches!(
                &entry.entry,
                Some(history_entry::Entry::ToolResult(result))
                    if result.call_id == "c1"
                        && result.outcome == ToolOutcome::Error as i32
                        && result.content == "failed"
                        && result.truncated
            )));
            for event in &rest {
                projection.apply(event).unwrap();
            }
            let expected = |tail: &[(u64, &str)]| {
                let mut entries = original.clone();
                entries.extend(tail.iter().map(|(seq, content)| HistoryEntry {
                    seq: *seq,
                    ..super::history_entry(message_row(content))
                }));
                entries
            };
            let check_history = |reader: &super::Reader| {
                assert_eq!(
                    reader.transcript("s-01").unwrap(),
                    expected(&[(5, "parent tail"), (13, "later parent turn")])
                );
                for (id, last_seq, last_text) in [
                    ("s-fork", 14, "later child turn"),
                    ("s-before", 15, "before branch turn"),
                    ("s-after", 16, "after branch turn"),
                ] {
                    assert_eq!(
                        reader.transcript(id).unwrap(),
                        expected(&[
                            (5, "parent tail"),
                            (7, "child instruction"),
                            (9, "child tail"),
                            (last_seq, last_text),
                        ]),
                        "{id}"
                    );
                }
            };
            check_history(&reader);
            assert_eq!(
                projection.lineage_messages("s-before").unwrap(),
                [
                    summary_row("first child checkpoint"),
                    message_row("child instruction"),
                    message_row("child tail"),
                    message_row("before branch turn"),
                ]
            );
            assert_eq!(
                projection.lineage_messages("s-after").unwrap(),
                [
                    summary_row("second child checkpoint"),
                    message_row("child tail"),
                    message_row("after branch turn"),
                ]
            );
            drop(reader);
            drop(projection);
            check_history(&super::Reader::open(&path).unwrap());
        }
    }

    fn branch_marked(seq: u64, id: &str, disposition: i32) -> Event {
        Event {
            seq,
            ts: Some(timestamp()),
            source: Source::User as i32,
            payload: Some(event::Payload::Session(SessionEvent {
                event: Some(session_event::Event::BranchMarked(BranchMarked {
                    session_id: id.to_owned(),
                    disposition,
                })),
            })),
        }
    }

    #[test]
    fn branch_marks_are_latest_wins_and_abandonment_is_reversible() {
        use arc_proto::v1::branch_marked::Disposition;
        let mut projection = Projection::in_memory().expect("open");
        projection.apply(&session_created(0)).expect("apply");

        projection
            .apply(&branch_marked(1, "s-01", Disposition::Real as i32))
            .expect("apply");
        assert_eq!(
            session_lineage(&projection, "s-01").3,
            Some(Disposition::Real as i32)
        );

        projection
            .apply(&branch_marked(2, "s-01", Disposition::Abandoned as i32))
            .expect("apply");
        projection
            .apply(&branch_marked(3, "s-01", Disposition::Real as i32))
            .expect("apply");
        assert_eq!(
            session_lineage(&projection, "s-01").3,
            Some(Disposition::Real as i32),
            "a re-mark reopens an abandoned branch; latest wins"
        );

        projection
            .apply(&branch_marked(4, "s-ghost", Disposition::Real as i32))
            .expect("a mark for an unknown session warns and skips, never errors");
    }

    #[test]
    fn fts_matches_prose_and_results_and_kind_filters_them_apart() {
        let mut projection = Projection::in_memory().expect("open");
        projection.apply(&session_created(0)).expect("apply");
        projection
            .apply(&message_appended(1, "what is a walking skeleton"))
            .expect("apply");
        projection
            .apply(&tool_call(2, "c-a", 0, r#"{"needle":"argsecret"}"#))
            .expect("apply");
        projection
            .apply(&tool_result(
                3,
                "c-a",
                ToolOutcome::Ok as i32,
                "directory listing gruvbox",
                false,
            ))
            .expect("apply");

        let matches = |query: &str, kind: Option<i64>| -> Vec<i64> {
            let mut stmt = projection
                .conn
                .prepare(
                    "SELECT m.seq FROM messages_fts f JOIN messages m ON m.seq = f.rowid
                     WHERE messages_fts MATCH ?1 AND (?2 IS NULL OR m.kind = ?2)
                     ORDER BY m.seq",
                )
                .expect("prepare");
            stmt.query_map(rusqlite::params![query, kind], |row| row.get(0))
                .expect("query")
                .collect::<Result<Vec<i64>, _>>()
                .expect("rows")
        };

        assert_eq!(matches("skeleton", None), [1], "prose is indexed");
        assert_eq!(matches("gruvbox", None), [3], "result text is indexed");
        assert_eq!(
            matches("gruvbox", Some(super::KIND_MESSAGE)),
            [0i64; 0],
            "the kind join excludes the result row"
        );
        assert_eq!(
            matches("argsecret", None),
            [0i64; 0],
            "call arguments are not indexed"
        );
    }

    fn session_created_as(seq: u64, id: &str, title: &str, at: Option<i64>) -> Event {
        Event {
            seq,
            ts: at.map(|seconds| Timestamp { seconds, nanos: 0 }),
            source: Source::User as i32,
            payload: Some(event::Payload::Session(SessionEvent {
                event: Some(session_event::Event::SessionCreated(SessionCreated {
                    session_id: id.to_string(),
                    parent_session: String::new(),
                    fork_point: 0,
                    title: title.to_string(),
                    provider: "gemini".to_string(),
                    model: "gemini-3-pro".to_string(),
                    role: SessionRole::Unspecified as i32,
                    project: String::new(),
                    budget: None,
                    grants: Vec::new(),
                    dispatched_by: String::new(),
                    choice: String::new(),
                    editing: String::new(),
                    thinking: String::new(),
                    working_directory: String::new(),
                })),
            })),
        }
    }

    #[test]
    fn sessions_are_ordered_by_start_then_id() {
        let mut projection = Projection::in_memory().expect("open");
        assert_eq!(projection.sessions().expect("sessions"), []);

        for (seq, id, title, at) in [
            (0, "s-c", "third", Some(300)),
            (1, "s-b", "second", Some(200)),
            (2, "s-a", "also second", Some(200)),
            (3, "s-none", "no clock", None),
        ] {
            projection
                .apply(&session_created_as(seq, id, title, at))
                .expect("apply");
        }

        let sessions = projection.sessions().expect("sessions");

        let ids: Vec<&str> = sessions.iter().map(|s| s.id.as_str()).collect();
        assert_eq!(
            ids,
            ["s-none", "s-a", "s-b", "s-c"],
            "no timestamp first, then by start, ties broken by id"
        );
        assert_eq!(
            sessions[1],
            SessionSummary {
                provider: "gemini".to_owned(),
                model: "gemini-3-pro".to_owned(),
                id: "s-a".to_string(),
                title: "also second".to_string(),
                started_at: Some(200_000_000),
                preview: String::new(),
                last_at: None,
                role: SessionRole::Unspecified as i32,
                project: None,
                dispatched_by: String::new(),
                source: Source::User as i32,
                parent_session: String::new(),
                disposition: arc_proto::v1::branch_marked::Disposition::Unspecified as i32,
            }
        );
        assert_eq!(sessions[0].started_at, None);
    }

    #[test]
    fn an_event_without_payload_errors_and_leaves_the_index_usable() {
        let mut projection = Projection::in_memory().expect("open");
        projection.apply(&session_created(0)).expect("apply");

        let empty = Event {
            seq: 1,
            ts: Some(timestamp()),
            source: Source::System as i32,
            payload: None,
        };
        let err = projection
            .apply(&empty)
            .expect_err("payload: None must be refused");
        assert!(
            matches!(err, Error::MissingPayload { seq: 1 }),
            "got: {err:?}"
        );

        assert_eq!(projection.last_seq().expect("last_seq"), Some(0));
        projection
            .apply(&message_appended(1, "hello"))
            .expect("apply after the rejected event");
        assert_eq!(projection.last_seq().expect("last_seq"), Some(1));
        assert_eq!(row_count(&projection, "messages"), 1);
    }

    #[test]
    fn double_applying_a_tool_row_fails_and_rolls_back_its_fts_row() {
        let mut projection = Projection::in_memory().expect("open");
        projection.apply(&session_created(0)).expect("apply");
        projection
            .apply(&tool_result(
                1,
                "c-a",
                ToolOutcome::Ok as i32,
                "gruvbox",
                false,
            ))
            .expect("apply");

        let err = projection
            .apply(&tool_result(
                1,
                "c-a",
                ToolOutcome::Ok as i32,
                "gruvbox",
                false,
            ))
            .expect_err("a duplicate seq must violate the primary key");
        assert!(matches!(err, Error::Sqlite(_)), "got: {err:?}");

        assert_eq!(row_count(&projection, "messages"), 1);
        let fts_hits: i64 = projection
            .conn
            .query_row(
                "SELECT count(*) FROM messages_fts WHERE messages_fts MATCH 'gruvbox'",
                [],
                |row| row.get(0),
            )
            .expect("fts count");
        assert_eq!(fts_hits, 1, "the second FTS insert rolled back");
        assert_eq!(projection.last_seq().expect("last_seq"), Some(1));
    }

    #[test]
    fn an_index_from_another_schema_version_is_refused() {
        let dir = TempDir::new().expect("temp dir");
        let path = dir.path().join("index.db");

        let projection = Projection::open(&path).expect("open");
        projection
            .conn
            .execute(
                "UPDATE projection_meta SET value = 1 WHERE key = 'schema_version'",
                [],
            )
            .expect("age the version");
        drop(projection);

        let err = Projection::open(&path).expect_err("a foreign schema version must be refused");
        assert!(
            matches!(err, Error::SchemaVersion { found: 1, .. }),
            "got: {err:?}"
        );
    }

    fn build_log(dir: &Path) -> Log {
        let mut log = Log::open_with_max_segment_len(dir, 64).expect("open log");
        log.append(session_created(0)).expect("append");
        for (i, content) in ["alpha", "beta", "gamma"].iter().enumerate() {
            log.append(message_appended(i as u64 + 1, content))
                .expect("append");
        }
        log.append(tool_call(4, "c-a", 0, "{}")).expect("append");
        log.append(tool_result(
            5,
            "c-a",
            ToolOutcome::Ok as i32,
            "found",
            false,
        ))
        .expect("append");
        log
    }

    const BUILT_EVENTS: u64 = 6;

    fn dump(projection: &Projection) -> Vec<String> {
        let mut rows = Vec::new();
        let mut stmt = projection
            .conn
            .prepare(
                "SELECT 's', id, coalesce(title, ''), coalesce(started_at, -1)
                 FROM sessions ORDER BY id",
            )
            .expect("prepare");
        rows.extend(
            stmt.query_map([], |row| {
                Ok(format!(
                    "{}|{}|{}|{}",
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, i64>(3)?,
                ))
            })
            .expect("query")
            .map(|r| r.expect("row")),
        );
        let mut stmt = projection
            .conn
            .prepare(
                "SELECT 'm', session_id, seq, kind, coalesce(role, -1), content,
                        coalesce(call_id, ''), coalesce(outcome, -1), coalesce(ts, -1)
                 FROM messages ORDER BY seq",
            )
            .expect("prepare");
        rows.extend(
            stmt.query_map([], |row| {
                Ok(format!(
                    "{}|{}|{}|{}|{}|{}|{}|{}|{}",
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, i64>(2)?,
                    row.get::<_, i64>(3)?,
                    row.get::<_, i64>(4)?,
                    row.get::<_, String>(5)?,
                    row.get::<_, String>(6)?,
                    row.get::<_, i64>(7)?,
                    row.get::<_, i64>(8)?,
                ))
            })
            .expect("query")
            .map(|r| r.expect("row")),
        );
        rows
    }

    #[test]
    fn replay_is_deterministic_across_fresh_indexes() {
        let dir = TempDir::new().expect("temp dir");
        let log = build_log(dir.path());

        let mut first = Projection::in_memory().expect("open");
        let mut second = Projection::in_memory().expect("open");
        let stats = replay(log.reader().expect("reader"), &mut first).expect("replay");
        assert_eq!(
            stats,
            ReplayStats {
                applied: BUILT_EVENTS,
                skipped: 0
            },
            "a fresh index applies everything — seq 0 included"
        );
        replay(log.reader().expect("reader"), &mut second).expect("replay");

        assert_eq!(dump(&first), dump(&second));
        assert_eq!(first.last_seq().expect("last_seq"), Some(BUILT_EVENTS - 1));
    }

    #[test]
    fn a_partial_replay_resumes_to_the_same_state_as_a_one_shot() {
        let dir = TempDir::new().expect("temp dir");
        let log = build_log(dir.path());

        let segments = discover_segments(log.dir()).expect("discover");
        assert!(segments.len() > 1, "the test needs several segments");
        let mut resumed = Projection::in_memory().expect("open");
        let partial =
            replay(LogReader::new(segments[..1].to_vec()), &mut resumed).expect("partial replay");
        assert!(
            partial.applied < BUILT_EVENTS,
            "the partial replay must be partial"
        );

        let stats = replay(log.reader().expect("reader"), &mut resumed).expect("resume");
        assert_eq!(stats.applied + stats.skipped, BUILT_EVENTS);
        assert_eq!(stats.skipped, partial.applied, "resume skips what landed");

        let mut one_shot = Projection::in_memory().expect("open");
        replay(log.reader().expect("reader"), &mut one_shot).expect("one-shot replay");
        assert_eq!(dump(&resumed), dump(&one_shot));
    }

    #[test]
    fn a_failed_apply_keeps_the_resume_point_and_a_later_replay_completes() {
        let dir = TempDir::new().expect("temp dir");
        let log = build_log(dir.path());

        let mut projection = Projection::in_memory().expect("open");
        projection
            .conn
            .execute(
                "INSERT INTO messages (session_id, seq, kind, turn_id, role, content)
                 VALUES ('s-01', 2, 0, '', 0, 'x')",
                [],
            )
            .expect("sabotage");

        let err = replay(log.reader().expect("reader"), &mut projection)
            .expect_err("the occupied seq must fail the replay");
        assert!(
            matches!(err, ReplayError::Projection { .. }),
            "got: {err:?}"
        );
        assert_eq!(
            projection.last_seq().expect("last_seq"),
            Some(1),
            "everything before the failure stays committed"
        );

        projection
            .conn
            .execute("DELETE FROM messages WHERE seq = 2", [])
            .expect("clear sabotage");
        let stats = replay(log.reader().expect("reader"), &mut projection).expect("resume");
        assert_eq!(
            stats,
            ReplayStats {
                applied: BUILT_EVENTS - 2,
                skipped: 2
            }
        );

        let mut one_shot = Projection::in_memory().expect("open");
        replay(log.reader().expect("reader"), &mut one_shot).expect("one-shot replay");
        assert_eq!(dump(&projection), dump(&one_shot));
    }

    fn record(id: &str, title: &str, summary: &str) -> MemoryRecord {
        MemoryRecord {
            id: id.to_string(),
            kind: memory_record::Kind::Fact as i32,
            namespace: "global".to_string(),
            title: title.to_string(),
            summary: summary.to_string(),
            body: format!("{title}, at length"),
            links: vec!["mr-linked".to_string()],
            provenance: Some(Provenance {
                entries: vec![ProvenanceEntry {
                    session_id: "s-01".to_string(),
                    ts: Some(timestamp()),
                }],
            }),
            status: memory_record::Status::Active as i32,
        }
    }

    fn memory(seq: u64, event: memory_event::Event) -> Event {
        Event {
            seq,
            ts: Some(timestamp()),
            source: Source::Model as i32,
            payload: Some(event::Payload::Memory(MemoryEvent { event: Some(event) })),
        }
    }

    fn mem_created(seq: u64, record: MemoryRecord) -> Event {
        memory(
            seq,
            memory_event::Event::RecordCreated(MemoryRecordCreated {
                record: Some(record),
            }),
        )
    }

    fn mem_updated(seq: u64, record: MemoryRecord) -> Event {
        memory(
            seq,
            memory_event::Event::RecordUpdated(MemoryRecordUpdated {
                record: Some(record),
            }),
        )
    }

    fn mem_superseded(seq: u64, superseded_id: &str, record: MemoryRecord) -> Event {
        memory(
            seq,
            memory_event::Event::RecordSuperseded(MemoryRecordSuperseded {
                superseded_id: superseded_id.to_string(),
                record: Some(record),
            }),
        )
    }

    fn mem_deleted(seq: u64, id: &str) -> Event {
        memory(
            seq,
            memory_event::Event::RecordDeleted(MemoryRecordDeleted { id: id.to_string() }),
        )
    }

    fn memory_payload(event: Event) -> memory_event::Event {
        match event.payload {
            Some(event::Payload::Memory(MemoryEvent { event: Some(inner) })) => inner,
            other => panic!("expected a memory payload, got {other:?}"),
        }
    }

    fn index_ids(projection: &Projection) -> Vec<String> {
        projection
            .memory_index()
            .expect("memory_index")
            .into_iter()
            .map(|entry| entry.id)
            .collect()
    }

    #[test]
    fn a_supersede_retires_the_old_row_and_lands_the_replacement() {
        let mut projection = Projection::in_memory().expect("open");
        projection
            .apply(&mem_created(0, record("mr-a", "old address", "lives at X")))
            .expect("apply");

        let replacement = record("mr-b", "new address", "lives at Y");
        projection
            .apply(&mem_superseded(1, "mr-a", replacement.clone()))
            .expect("apply");

        assert_eq!(
            index_ids(&projection),
            ["mr-b"],
            "only the replacement is ACTIVE"
        );
        let old = projection
            .memory_record("mr-a")
            .expect("memory_record")
            .expect("SUPERSEDED is still readable");
        assert_eq!(old.record.status, memory_record::Status::Superseded as i32);
        assert_eq!(old.superseded_by, Some("mr-b".to_string()));
        assert_eq!(
            old.record.summary, "lives at X",
            "the old content survives for history"
        );
        let new = projection
            .memory_record("mr-b")
            .expect("memory_record")
            .expect("the replacement exists");
        assert_eq!(new.record, replacement);
        assert_eq!(new.superseded_by, None);
    }

    #[test]
    fn a_supersede_reusing_the_id_replaces_the_row_in_place() {
        let mut projection = Projection::in_memory().expect("open");
        projection
            .apply(&mem_created(0, record("mr-a", "old address", "lives at X")))
            .expect("apply");

        let replacement = record("mr-a", "new address", "lives at Y");
        projection
            .apply(&mem_superseded(1, "mr-a", replacement.clone()))
            .expect("apply");

        assert_eq!(index_ids(&projection), ["mr-a"], "the row stays ACTIVE");
        let state = projection
            .memory_record("mr-a")
            .expect("memory_record")
            .expect("the record exists");
        assert_eq!(state.record, replacement);
        assert_eq!(state.superseded_by, None);
    }

    #[test]
    fn double_applying_an_update_fails_and_rolls_back() {
        let mut projection = Projection::in_memory().expect("open");
        projection
            .apply(&mem_created(0, record("mr-a", "t", "s")))
            .expect("apply");
        projection
            .apply(&mem_updated(1, record("mr-a", "t2", "s2")))
            .expect("apply");

        let err = projection
            .apply(&mem_updated(1, record("mr-a", "t3", "s3")))
            .expect_err("the seq guard must refuse a replayed update");

        assert!(
            matches!(err, Error::StaleMemoryEvent { seq: 1, .. }),
            "got: {err:?}"
        );
        let state = projection
            .memory_record("mr-a")
            .expect("memory_record")
            .expect("the record exists");
        assert_eq!(state.record.title, "t2", "the refused write left no trace");
        assert_eq!(projection.last_seq().expect("last_seq"), Some(1));
    }

    #[test]
    fn unknown_kind_and_status_ints_survive_verbatim() {
        let mut projection = Projection::in_memory().expect("open");
        let mut foreign = record("mr-a", "t", "s");
        foreign.kind = 42;
        foreign.status = 9;

        projection
            .apply(&mem_created(0, foreign.clone()))
            .expect("apply");

        let state = projection
            .memory_record("mr-a")
            .expect("memory_record")
            .expect("the record exists");
        assert_eq!(state.record, foreign);
        assert_eq!(index_ids(&projection), [""; 0], "status 9 is not ACTIVE");
    }

    #[test]
    fn memory_replay_is_deterministic_across_fresh_indexes() {
        let dir = TempDir::new().expect("temp dir");
        crate::testkit::seed_memory_log(
            &dir,
            vec![
                memory_payload(mem_created(0, record("mr-a", "old address", "lives at X"))),
                memory_payload(mem_created(0, record("mr-c", "keeper", "stays put"))),
                memory_payload(mem_superseded(
                    0,
                    "mr-a",
                    record("mr-b", "new address", "lives at Y"),
                )),
                memory_payload(mem_deleted(0, "mr-c")),
            ],
        );

        let mut first = Projection::in_memory().expect("open");
        let mut second = Projection::in_memory().expect("open");
        let segments = discover_segments(dir.path()).expect("discover");
        replay(LogReader::new(segments.clone()), &mut first).expect("replay");
        replay(LogReader::new(segments), &mut second).expect("replay");

        assert_eq!(
            first.memory_index().expect("memory_index"),
            second.memory_index().expect("memory_index")
        );
        for id in ["mr-a", "mr-b", "mr-c"] {
            assert_eq!(
                first.memory_record(id).expect("memory_record"),
                second.memory_record(id).expect("memory_record"),
                "record {id} differs between replays"
            );
        }
        assert_eq!(index_ids(&first), ["mr-b"]);
    }

    fn message_in(seq: u64, session_id: &str, at_seconds: Option<i64>) -> Event {
        Event {
            seq,
            ts: at_seconds.map(|seconds| Timestamp { seconds, nanos: 0 }),
            source: Source::User as i32,
            payload: Some(event::Payload::Session(SessionEvent {
                event: Some(session_event::Event::MessageAppended(MessageAppended {
                    session_id: session_id.to_string(),
                    role: Role::User as i32,
                    content: "spoken".to_string(),
                    partial: false,
                    turn_id: String::new(),
                    ..Default::default()
                })),
            })),
        }
    }

    fn consolidated(seq: u64, session_id: &str, through_seq: u64) -> Event {
        Event {
            seq,
            ts: Some(timestamp()),
            source: Source::System as i32,
            payload: Some(event::Payload::Session(SessionEvent {
                event: Some(session_event::Event::SessionConsolidated(
                    SessionConsolidated {
                        session_id: session_id.to_string(),
                        through_seq,
                        prompt_version: String::new(),
                    },
                )),
            })),
        }
    }

    #[test]
    fn due_splits_never_consolidated_covered_and_grown_apart() {
        let mut projection = Projection::in_memory().expect("open");
        projection
            .apply(&session_created_as(0, "s-new", "", Some(50)))
            .expect("apply");
        projection
            .apply(&message_in(1, "s-new", Some(100)))
            .expect("apply");
        projection
            .apply(&session_created_as(2, "s-covered", "", Some(50)))
            .expect("apply");
        projection
            .apply(&message_in(3, "s-covered", Some(200)))
            .expect("apply");
        projection
            .apply(&consolidated(4, "s-covered", 3))
            .expect("apply");
        projection
            .apply(&session_created_as(5, "s-grown", "", Some(50)))
            .expect("apply");
        projection
            .apply(&message_in(6, "s-grown", Some(300)))
            .expect("apply");
        projection
            .apply(&consolidated(7, "s-grown", 6))
            .expect("apply");
        projection
            .apply(&message_in(8, "s-grown", Some(400)))
            .expect("apply");

        let due = projection
            .due_for_consolidation(1_000_000_000)
            .expect("due");

        assert_eq!(
            due,
            [
                DueSession {
                    session_id: "s-new".to_string(),
                    latest_seq: 1,
                },
                DueSession {
                    session_id: "s-grown".to_string(),
                    latest_seq: 8,
                },
            ]
        );
    }

    #[test]
    fn a_branch_is_due_only_once_marked_real_and_not_once_abandoned() {
        use arc_proto::v1::branch_marked::Disposition;

        let mut projection = Projection::in_memory().expect("open");
        projection
            .apply(&session_created_as(0, "s-01", "", Some(50)))
            .expect("apply");
        projection
            .apply(&message_in(1, "s-01", Some(100)))
            .expect("apply");
        projection
            .apply(&fork_created(2, "s-fork", "s-01", 1))
            .expect("apply");
        projection
            .apply(&message_in(3, "s-fork", Some(200)))
            .expect("apply");

        assert_eq!(
            projection
                .due_for_consolidation(i64::MAX)
                .expect("due")
                .iter()
                .map(|due| due.session_id.as_str())
                .collect::<Vec<_>>(),
            ["s-01"],
            "an idle unmarked branch never writes distilled memory"
        );

        projection
            .apply(&branch_marked(4, "s-fork", Disposition::Real as i32))
            .expect("apply");
        assert!(
            projection
                .due_for_consolidation(i64::MAX)
                .expect("due")
                .iter()
                .any(|due| due.session_id == "s-fork"),
            "marked real, the branch counts like any session"
        );

        projection
            .apply(&branch_marked(5, "s-fork", Disposition::Abandoned as i32))
            .expect("apply");
        assert!(
            !projection
                .due_for_consolidation(i64::MAX)
                .expect("due")
                .iter()
                .any(|due| due.session_id == "s-fork"),
            "abandoned again, it drops back out"
        );
    }

    fn memory_at(seq: u64, at_micros: i64, event: memory_event::Event) -> Event {
        let mut wrapped = memory(seq, event);
        wrapped.ts = Some(Timestamp {
            seconds: at_micros / 1_000_000,
            nanos: i32::try_from((at_micros % 1_000_000) * 1_000).expect("in range"),
        });
        wrapped
    }

    fn reviewed(seq: u64, at_micros: i64, id: &str) -> Event {
        memory_at(
            seq,
            at_micros,
            memory_event::Event::RecordReviewed(super::MemoryRecordReviewed {
                record_id: id.to_string(),
            }),
        )
    }

    fn review_ids(projection: &Projection, since: i64) -> Vec<String> {
        projection
            .review_items(since)
            .expect("review_items")
            .into_iter()
            .map(|item| item.record.id)
            .collect()
    }

    #[test]
    fn memory_browser_lists_old_and_reviewed_active_records_without_retired_ones() {
        let mut projection = Projection::in_memory().expect("open");
        for (seq, at, id) in [
            (0, 10, "mr-old"),
            (1, 20, "mr-accepted"),
            (2, 200, "mr-new"),
        ] {
            projection
                .apply(&memory_at(
                    seq,
                    at,
                    memory_payload(mem_created(seq, record(id, id, id))),
                ))
                .expect("apply");
        }
        projection
            .apply(&reviewed(3, 250, "mr-accepted"))
            .expect("apply");
        projection
            .apply(&memory_at(
                4,
                300,
                memory_payload(mem_superseded(
                    4,
                    "mr-old",
                    record("mr-replacement", "replacement", "replacement"),
                )),
            ))
            .expect("apply");
        assert_eq!(
            projection
                .active_memory_records()
                .expect("records")
                .into_iter()
                .map(|record| record.id)
                .collect::<Vec<_>>(),
            ["mr-accepted", "mr-new", "mr-replacement"]
        );
        assert_eq!(review_ids(&projection, 150), ["mr-new", "mr-replacement"]);
        assert_eq!(review_ids(&projection, 350), Vec::<String>::new());
    }

    #[test]
    fn a_supersede_queues_only_the_replacement_naming_what_it_replaced() {
        let mut projection = Projection::in_memory().expect("open");
        projection
            .apply(&memory_at(
                0,
                100,
                memory_payload(mem_created(0, record("mr-old", "address", "lives at X"))),
            ))
            .expect("apply");
        projection
            .apply(&reviewed(1, 150, "mr-old"))
            .expect("apply");

        projection
            .apply(&memory_at(
                2,
                200,
                memory_payload(mem_superseded(
                    2,
                    "mr-old",
                    record("mr-new", "address", "lives at Y"),
                )),
            ))
            .expect("apply");

        let items = projection.review_items(0).expect("review_items");
        assert_eq!(
            items
                .iter()
                .map(|item| (
                    item.record.id.as_str(),
                    item.record.status,
                    item.changed_at,
                    item.supersedes.clone(),
                ))
                .collect::<Vec<_>>(),
            [(
                "mr-new",
                memory_record::Status::Active as i32,
                200i64,
                vec![Predecessor {
                    id: "mr-old".to_string(),
                    title: "address".to_string(),
                }],
            )],
            "the retired record never queues; its replacement carries the lineage"
        );
    }

    fn changed_at(projection: &Projection, id: &str) -> Option<i64> {
        projection
            .conn
            .query_row(
                "SELECT changed_at FROM memory_records WHERE id = ?1",
                [id],
                |row| row.get(0),
            )
            .expect("changed_at")
    }

    #[test]
    fn a_supersede_stamps_changed_at_on_active_link_dependents() {
        let mut projection = Projection::in_memory().expect("open");
        let mut a = record("mr-a", "old address", "lives at X");
        a.links = vec![];
        projection
            .apply(&memory_at(0, 50, memory_payload(mem_created(0, a))))
            .expect("apply");

        let mut b = record("mr-b", "commute", "bikes past mr-a's place");
        b.links = vec!["mr-a".to_string()];
        projection
            .apply(&memory_at(1, 60, memory_payload(mem_created(1, b))))
            .expect("apply");

        let mut c = record("mr-c", "unrelated", "unrelated fact");
        c.links = vec![];
        projection
            .apply(&memory_at(2, 60, memory_payload(mem_created(2, c))))
            .expect("apply");

        assert_eq!(
            review_ids(&projection, 250),
            Vec::<String>::new(),
            "mr-b's changed_at of 60 falls outside a window starting at 250"
        );

        let mut a2 = record("mr-a2", "new address", "lives at Y");
        a2.links = vec![];
        projection
            .apply(&memory_at(
                3,
                300,
                memory_payload(mem_superseded(3, "mr-a", a2)),
            ))
            .expect("apply");

        assert_eq!(
            review_ids(&projection, 250),
            ["mr-a2", "mr-b"],
            "the replacement and mr-b, its link dependent, land in the window; retired mr-a never queues"
        );
        assert_eq!(
            changed_at(&projection, "mr-c"),
            Some(60),
            "mr-c has no link to mr-a and stays untouched"
        );
    }

    #[test]
    fn a_stamp_re_enters_a_reviewed_dependent_into_the_queue() {
        let mut projection = Projection::in_memory().expect("open");
        let mut a = record("mr-a", "note", "target");
        a.links = vec![];
        projection
            .apply(&memory_at(0, 50, memory_payload(mem_created(0, a))))
            .expect("apply");

        let mut b = record("mr-b", "dependent", "leans on mr-a");
        b.links = vec!["mr-a".to_string()];
        projection
            .apply(&memory_at(1, 60, memory_payload(mem_created(1, b))))
            .expect("apply");

        projection.apply(&reviewed(2, 55, "mr-a")).expect("apply");
        projection.apply(&reviewed(3, 70, "mr-b")).expect("apply");
        assert_eq!(
            review_ids(&projection, 0),
            Vec::<String>::new(),
            "reviewed after their last change, mr-a and mr-b are both settled"
        );

        projection
            .apply(&memory_at(4, 300, memory_payload(mem_deleted(4, "mr-a"))))
            .expect("apply");

        assert_eq!(
            review_ids(&projection, 0),
            ["mr-b"],
            "the stamp moves changed_at past reviewed_at, re-opening mr-b"
        );
    }

    fn active_ids_at(projection: &Projection, at: i64) -> Vec<String> {
        projection
            .memory_active_at(at)
            .expect("memory_active_at")
            .into_iter()
            .map(|record| record.id)
            .collect()
    }

    #[test]
    fn active_at_walks_a_supersede_chain() {
        let mut projection = Projection::in_memory().expect("open");
        let a = record("mr-a", "address", "lives at X");
        projection
            .apply(&memory_at(0, 50, memory_payload(mem_created(0, a))))
            .expect("apply");
        let b = record("mr-b", "bicycle", "rides a bicycle");
        projection
            .apply(&memory_at(1, 60, memory_payload(mem_created(1, b))))
            .expect("apply");
        let a2 = record("mr-a2", "address", "lives at Y");
        projection
            .apply(&memory_at(
                2,
                100,
                memory_payload(mem_superseded(2, "mr-a", a2)),
            ))
            .expect("apply");

        assert_eq!(
            active_ids_at(&projection, 49),
            Vec::<String>::new(),
            "nothing was held before the first record"
        );
        assert_eq!(
            active_ids_at(&projection, 70),
            ["mr-a", "mr-b"],
            "the superseded mr-a was still the held fact at 70"
        );
        assert_eq!(
            active_ids_at(&projection, 100),
            ["mr-a2", "mr-b"],
            "the interval is [created_at, superseded_at): at 100 the replacement holds"
        );
    }

    fn micros() -> i64 {
        TS_SECONDS * 1_000_000 + i64::from(TS_NANOS) / 1_000
    }

    #[test]
    fn deletion_feedback_replays_deterministically_without_the_deleted_body() {
        let dir = TempDir::new().expect("log dir");
        let mut log = Log::open(dir.path()).expect("open log");
        log.append(mem_created(0, record("mr-b", "later", "second deleted")))
            .expect("append");
        log.append(mem_created(1, record("mr-a", "earlier", "first deleted")))
            .expect("append");
        log.append(mem_deleted(2, "mr-a")).expect("append");
        log.append(mem_deleted(3, "mr-b")).expect("append");

        let mut replayed = Vec::new();
        for _ in 0..2 {
            let mut projection = Projection::in_memory().expect("open");
            replay(log.reader().expect("reader"), &mut projection).expect("replay");
            assert!(
                projection.memory_index().expect("index").is_empty(),
                "a deleted record leaves the browsable index"
            );
            assert!(
                projection
                    .active_memory_records()
                    .expect("records")
                    .is_empty()
            );
            assert!(
                projection
                    .memory_active_at(micros())
                    .expect("as_of")
                    .is_empty(),
                "purged records are absent from history too"
            );
            assert!(
                projection
                    .memory_record("mr-a")
                    .expect("memory_record")
                    .is_none()
            );
            replayed.push(projection.deleted_memory().expect("deleted_memory"));
        }
        assert_eq!(replayed[0], replayed[1], "replay is deterministic");
        assert_eq!(
            replayed[0],
            [
                DeletedMemoryEntry {
                    id: "mr-a".to_owned(),
                    namespace: "global".to_owned(),
                    title: "earlier".to_owned(),
                    summary: "first deleted".to_owned(),
                    deleted_seq: 2,
                    deleted_at: Some(micros()),
                },
                DeletedMemoryEntry {
                    id: "mr-b".to_owned(),
                    namespace: "global".to_owned(),
                    title: "later".to_owned(),
                    summary: "second deleted".to_owned(),
                    deleted_seq: 3,
                    deleted_at: Some(micros()),
                },
            ],
            "deletion order, metadata kept, no body"
        );
    }

    #[test]
    fn deleting_a_recreated_id_keeps_both_deletion_signatures() {
        let dir = TempDir::new().expect("log dir");
        let mut log = Log::open(dir.path()).expect("open log");
        log.append(mem_created(0, record("mr-a", "address", "lives at X")))
            .expect("append");
        log.append(mem_deleted(1, "mr-a")).expect("append");
        log.append(mem_created(2, record("mr-a", "address", "lives at Y")))
            .expect("append");
        log.append(mem_deleted(3, "mr-a")).expect("append");
        log.append(mem_deleted(4, "mr-a")).expect("append");

        let expected = [
            DeletedMemoryEntry {
                id: "mr-a".to_owned(),
                namespace: "global".to_owned(),
                title: "address".to_owned(),
                summary: "lives at X".to_owned(),
                deleted_seq: 1,
                deleted_at: Some(micros()),
            },
            DeletedMemoryEntry {
                id: "mr-a".to_owned(),
                namespace: "global".to_owned(),
                title: "address".to_owned(),
                summary: "lives at Y".to_owned(),
                deleted_seq: 3,
                deleted_at: Some(micros()),
            },
        ];
        for _ in 0..2 {
            let mut projection = Projection::in_memory().expect("open");
            replay(log.reader().expect("reader"), &mut projection).expect("replay");
            assert_eq!(
                projection.deleted_memory().expect("deleted_memory"),
                expected,
                "both signatures survive; the repeated delete adds nothing"
            );
        }
    }

    #[test]
    fn a_deletion_without_a_timestamp_keeps_deleted_at_unknown() {
        let mut projection = Projection::in_memory().expect("open");
        projection
            .apply(&mem_created(0, record("mr-a", "t", "s")))
            .expect("apply");
        let mut untimed = mem_deleted(1, "mr-a");
        untimed.ts = None;
        projection.apply(&untimed).expect("apply");

        assert_eq!(
            projection.deleted_memory().expect("deleted_memory"),
            [DeletedMemoryEntry {
                id: "mr-a".to_owned(),
                namespace: "global".to_owned(),
                title: "t".to_owned(),
                summary: "s".to_owned(),
                deleted_seq: 1,
                deleted_at: None,
            }]
        );

        projection
            .apply(&mem_deleted(2, "mr-unknown"))
            .expect("apply");
        assert_eq!(
            projection.deleted_memory().expect("deleted_memory").len(),
            1,
            "a deletion of nothing records no feedback and infers no reason"
        );
    }

    fn change_actions(changes: &MemoryChanges) -> Vec<(u64, memory_change::Action)> {
        changes
            .changes
            .iter()
            .map(|change| (change.seq, change.action()))
            .collect()
    }

    #[test]
    fn memory_changes_list_content_changes_newest_first_without_bodies() {
        let mut projection = Projection::in_memory().expect("open");
        projection
            .apply(&mem_created(0, record("mr-a", "address", "lives at X")))
            .expect("apply");
        projection
            .apply(&mem_updated(1, record("mr-a", "address", "lives at Y")))
            .expect("apply");
        projection
            .apply(&mem_superseded(
                2,
                "mr-a",
                record("mr-b", "address", "lives at Z"),
            ))
            .expect("apply");
        projection.apply(&mem_deleted(3, "mr-b")).expect("apply");

        let changes = projection.memory_changes().expect("changes");

        assert_eq!(
            changes.revision, 3,
            "the revision is the latest memory event"
        );
        assert_eq!(
            change_actions(&changes),
            [
                (3, memory_change::Action::Removed),
                (2, memory_change::Action::Updated),
                (1, memory_change::Action::Updated),
                (0, memory_change::Action::Saved),
            ]
        );
        let supersede = &changes.changes[1];
        assert_eq!(supersede.record_id, "mr-b");
        assert_eq!(supersede.superseded_id, "mr-a", "the retired id is named");
        assert_eq!(supersede.namespace, "global");
        assert_eq!(supersede.kind, memory_record::Kind::Fact as i32);
        assert_eq!(supersede.title, "address");
        assert_eq!(supersede.summary, "lives at Z");
        assert_eq!(supersede.source, Source::Model as i32);
        assert_eq!(
            supersede.at,
            Some(Timestamp {
                seconds: TS_SECONDS,
                nanos: 123_456_000,
            }),
            "a change stores microsecond precision"
        );
        assert_eq!(
            changes.changes[0].summary, "lives at Z",
            "a deletion keeps the metadata it purged"
        );

        let columns: Vec<String> = projection
            .conn
            .prepare("SELECT name FROM pragma_table_info('memory_changes')")
            .expect("prepare")
            .query_map([], |row| row.get(0))
            .expect("query")
            .collect::<Result<_, _>>()
            .expect("columns");
        assert!(
            !columns.iter().any(|column| column == "body"),
            "content changes never retain a body: {columns:?}"
        );
    }

    #[test]
    fn a_recreate_of_a_deleted_id_is_labelled_restored_across_both_deletions() {
        let mut projection = Projection::in_memory().expect("open");
        projection
            .apply(&mem_created(0, record("mr-a", "address", "lives at X")))
            .expect("apply");
        projection.apply(&mem_deleted(1, "mr-a")).expect("apply");
        projection
            .apply(&mem_created(2, record("mr-a", "address", "lives at Y")))
            .expect("apply");
        projection.apply(&mem_deleted(3, "mr-a")).expect("apply");

        let changes = projection.memory_changes().expect("changes");

        assert_eq!(
            change_actions(&changes),
            [
                (3, memory_change::Action::Removed),
                (2, memory_change::Action::Restored),
                (1, memory_change::Action::Removed),
                (0, memory_change::Action::Saved),
            ]
        );
        assert_eq!(changes.changes[0].summary, "lives at Y");
        assert_eq!(
            changes.changes[2].summary, "lives at X",
            "each removal keeps its own interval's metadata"
        );
        assert!(
            projection.memory_index().expect("index").is_empty(),
            "the second deletion purges the record again"
        );
    }

    #[test]
    fn review_acceptance_is_not_a_content_change() {
        let mut projection = Projection::in_memory().expect("open");
        projection
            .apply(&mem_created(0, record("mr-a", "t", "s")))
            .expect("apply");
        projection
            .apply(&reviewed(1, micros(), "mr-a"))
            .expect("apply");

        let changes = projection.memory_changes().expect("changes");

        assert_eq!(
            change_actions(&changes),
            [(0, memory_change::Action::Saved)]
        );
        assert_eq!(changes.revision, 1, "the review still moved the revision");
    }

    #[test]
    fn a_change_without_a_timestamp_or_source_keeps_both_unknown() {
        let mut projection = Projection::in_memory().expect("open");
        let mut untimed = mem_created(0, record("mr-a", "t", "s"));
        untimed.ts = None;
        untimed.source = Source::Unspecified as i32;
        projection.apply(&untimed).expect("apply");

        let changes = projection.memory_changes().expect("changes");

        assert_eq!(changes.changes[0].at, None, "a missing date stays unknown");
        assert_eq!(
            changes.changes[0].source,
            Source::Unspecified as i32,
            "a missing source stays unknown"
        );
    }

    #[test]
    fn memory_changes_report_the_revision_from_the_same_read() {
        let mut projection = Projection::in_memory().expect("open");
        projection
            .apply(&mem_created(0, record("mr-a", "t", "s")))
            .expect("apply");
        projection
            .apply(&reviewed(1, micros(), "mr-a"))
            .expect("apply");
        projection.apply(&mem_deleted(2, "mr-a")).expect("apply");

        let changes = projection.memory_changes().expect("changes");

        assert_eq!(
            changes.revision, 2,
            "a review moves the revision without a change row"
        );
        assert_eq!(
            Some(changes.revision),
            projection.memory_revision().expect("revision")
        );
        assert!(
            changes
                .changes
                .iter()
                .all(|change| change.seq <= changes.revision),
            "the revision covers every change it reports"
        );
    }

    #[test]
    fn memory_changes_keep_only_the_latest_twenty_newest_first() {
        let mut projection = Projection::in_memory().expect("open");
        for seq in 0..25 {
            projection
                .apply(&mem_created(seq, record(&format!("mr-{seq:02}"), "t", "s")))
                .expect("apply");
        }

        let changes = projection.memory_changes().expect("changes");

        assert_eq!(changes.changes.len(), super::MAX_MEMORY_CHANGES);
        assert_eq!(changes.changes[0].seq, 24);
        assert_eq!(changes.changes[0].record_id, "mr-24");
        assert_eq!(changes.changes[19].seq, 5);
    }

    #[test]
    fn memory_changes_replay_deterministically_across_fresh_indexes() {
        let dir = TempDir::new().expect("log dir");
        let mut log = Log::open(dir.path()).expect("open log");
        log.append(mem_created(0, record("mr-a", "address", "lives at X")))
            .expect("append");
        log.append(mem_deleted(1, "mr-a")).expect("append");
        log.append(mem_created(2, record("mr-a", "address", "lives at Y")))
            .expect("append");

        let mut replayed = Vec::new();
        for _ in 0..2 {
            let mut projection = Projection::in_memory().expect("open");
            replay(log.reader().expect("reader"), &mut projection).expect("replay");
            assert_eq!(
                projection.memory_index().expect("index").len(),
                1,
                "the restored record is remembered and searchable again"
            );
            replayed.push(projection.memory_changes().expect("changes"));
        }

        assert_eq!(replayed[0], replayed[1], "replay is deterministic");
        assert_eq!(
            change_actions(&replayed[1]),
            [
                (2, memory_change::Action::Restored),
                (1, memory_change::Action::Removed),
                (0, memory_change::Action::Saved),
            ]
        );
    }

    #[test]
    fn memory_revision_advances_on_every_memory_event_and_nothing_else() {
        let mut projection = Projection::in_memory().expect("open");
        assert_eq!(projection.memory_revision().expect("revision"), None);

        projection.apply(&session_created(0)).expect("apply");
        projection.apply(&message_appended(1, "hi")).expect("apply");
        assert_eq!(
            projection.memory_revision().expect("revision"),
            None,
            "session activity is not a memory change"
        );

        projection
            .apply(&mem_created(2, record("mr-a", "t", "s")))
            .expect("apply");
        assert_eq!(projection.memory_revision().expect("revision"), Some(2));

        projection.apply(&reviewed(3, 300, "mr-a")).expect("apply");
        assert_eq!(
            projection.memory_revision().expect("revision"),
            Some(3),
            "an accept moves the revision"
        );

        projection.apply(&mem_deleted(4, "mr-a")).expect("apply");
        assert_eq!(
            projection.memory_revision().expect("revision"),
            Some(4),
            "a deletion moves the revision"
        );

        projection
            .apply(&message_appended(5, "later"))
            .expect("apply");
        assert_eq!(
            projection.memory_revision().expect("revision"),
            Some(4),
            "the general event seq does not move it"
        );
    }

    #[test]
    fn a_failed_memory_event_keeps_its_revision_and_resume_point() {
        let mut projection = Projection::in_memory().expect("open");
        projection.apply(&session_created(0)).expect("session");
        projection
            .apply(&mem_created(3, record("mr-a", "title", "summary")))
            .expect("memory");
        projection
            .apply(&message_appended(4, "later"))
            .expect("message");
        let revision = projection.memory_revision().expect("revision");
        let last_seq = projection.last_seq().expect("last seq");

        let error = projection
            .apply(&mem_deleted(2, "mr-a"))
            .expect_err("stale memory event");
        assert!(matches!(error, super::Error::StaleMemoryEvent { .. }));
        assert_eq!(projection.memory_revision().expect("revision"), revision);
        assert_eq!(projection.last_seq().expect("last seq"), last_seq);
        assert!(projection.deleted_memory().expect("feedback").is_empty());
        assert!(projection.memory_record("mr-a").expect("memory").is_some());
    }

    #[test]
    fn consolidation_rows_keep_this_sessions_own_rows_with_time_and_outcomes() {
        let mut projection = Projection::in_memory().expect("open");
        projection.apply(&session_created(0)).expect("apply");
        projection
            .apply(&message_appended(1, "question"))
            .expect("apply");

        let mut fork = session_created(2);
        let Some(event::Payload::Session(SessionEvent {
            event: Some(session_event::Event::SessionCreated(created)),
        })) = &mut fork.payload
        else {
            panic!("session");
        };
        created.session_id = "child".to_owned();
        created.parent_session = "s-01".to_owned();
        created.fork_point = 1;
        projection.apply(&fork).expect("apply");

        projection
            .apply(&tool_call(3, "c-1", 0, "{\"q\":1}"))
            .expect("apply");
        projection
            .apply(&tool_result(
                4,
                "c-1",
                ToolOutcome::Error as i32,
                "boom",
                true,
            ))
            .expect("apply");
        projection
            .apply(&Event {
                seq: 5,
                ts: None,
                source: Source::Model as i32,
                payload: Some(event::Payload::Session(SessionEvent {
                    event: Some(session_event::Event::MessageAppended(MessageAppended {
                        session_id: "child".to_owned(),
                        role: Role::Assistant as i32,
                        content: "done".to_owned(),
                        partial: true,
                        ..Default::default()
                    })),
                })),
            })
            .expect("apply");

        let parent = projection.consolidation_rows("s-01").expect("rows");
        assert_eq!(
            parent.iter().map(|entry| entry.seq).collect::<Vec<_>>(),
            [1, 3, 4],
            "own rows only, in log order"
        );
        assert!(parent.iter().all(|entry| entry.ts == Some(micros())));
        assert_eq!(
            parent[0].row,
            MessageRow::Message {
                role: Role::User as i32,
                content: "question".to_owned(),
                partial: false,
                turn_id: String::new(),
                source: Source::User as i32,
                input_tokens: 0,
                output_tokens: 0,
                elapsed_ms: 0,
                grounding_json: String::new(),
                attachments: Vec::new(),
            }
        );
        assert_eq!(
            parent[2].row,
            MessageRow::ToolResult {
                call_id: "c-1".to_owned(),
                outcome: ToolOutcome::Error as i32,
                content: "boom".to_owned(),
                truncated: true,
                turn_id: "t-01".to_owned(),
            },
            "tool outcomes and truncation survive"
        );
        assert!(matches!(
            &parent[1].row,
            MessageRow::ToolCall { call_id, .. } if call_id == "c-1"
        ));

        let child = projection.consolidation_rows("child").expect("rows");
        assert_eq!(
            child.iter().map(|entry| entry.seq).collect::<Vec<_>>(),
            [5],
            "a fork contributes only its own rows"
        );
        assert_eq!(child[0].ts, None, "a missing timestamp stays unknown");
        assert!(matches!(
            &child[0].row,
            MessageRow::Message { partial: true, source, .. }
                if *source == Source::Model as i32
        ));
    }

    fn build_rebuild_log(dir: &Path) -> Log {
        let mut log = Log::open(dir).expect("open log");
        log.append(session_created_with_grants(
            0,
            vec![WorkspaceGrant {
                root: "/home/bogdan/arc".to_owned(),
                read_write: true,
            }],
        ))
        .expect("append");
        log.append(message_appended(1, "hello")).expect("append");
        log.append(tool_call(2, "c-a", 0, "{}")).expect("append");
        log.append(tool_result(
            3,
            "c-a",
            ToolOutcome::Ok as i32,
            "found",
            false,
        ))
        .expect("append");
        log.append(mem_created(4, record("mr-1", "title", "summary")))
            .expect("append");
        log.append(mem_created(5, record("mr-removed", "removed", "feedback")))
            .expect("append");
        log.append(mem_deleted(6, "mr-removed")).expect("append");
        log
    }

    fn build_live_index(log_dir: &Path, index_path: &Path) {
        let mut projection = Projection::open(index_path).expect("open live index");
        let log = Log::open(log_dir).expect("reopen log");
        replay(log.reader().expect("reader"), &mut projection).expect("replay");
    }

    #[test]
    fn a_read_only_reader_reports_changes_and_revision_together() {
        let log_dir = TempDir::new().expect("log dir");
        build_rebuild_log(log_dir.path());
        let index_dir = TempDir::new().expect("index dir");
        let index_path = index_dir.path().join("index.db");
        build_live_index(log_dir.path(), &index_path);

        let reader = Reader::open(&index_path).expect("open reader");
        let changes = reader.memory_changes().expect("changes");

        assert_eq!(changes.revision, 6, "the latest memory event");
        assert_eq!(changes.changes.len(), 3);
        assert_eq!(changes.changes[0].action(), memory_change::Action::Removed);
        assert_eq!(changes.changes[2].action(), memory_change::Action::Saved);
    }

    #[test]
    fn rebuild_reports_identical_state_with_matching_counts() {
        let log_dir = TempDir::new().expect("log dir");
        build_rebuild_log(log_dir.path());
        let index_dir = TempDir::new().expect("index dir");
        let index_path = index_dir.path().join("index.db");
        build_live_index(log_dir.path(), &index_path);

        let report = super::rebuild(log_dir.path(), &index_path).expect("rebuild");

        assert!(report.is_clean(), "{report:?}");
        assert_eq!(report.schema_version_live, report.schema_version_replayed);
        let counts: Vec<(&str, usize)> = report
            .tables
            .iter()
            .map(|table| (table.table, table.rows_live))
            .collect();
        assert_eq!(
            counts,
            [
                ("sessions", 1),
                ("messages", 3),
                ("memory_records", 1),
                ("deleted_memory", 1),
                ("memory_changes", 3),
                ("session_grants", 1),
            ]
        );
    }

    #[test]
    fn a_mutated_row_is_reported_as_a_divergence() {
        let log_dir = TempDir::new().expect("log dir");
        build_rebuild_log(log_dir.path());
        let index_dir = TempDir::new().expect("index dir");
        let index_path = index_dir.path().join("index.db");
        build_live_index(log_dir.path(), &index_path);
        {
            let conn = Connection::open(&index_path).expect("reopen for sabotage");
            conn.execute(
                "UPDATE sessions SET title = 'tampered' WHERE id = 's-01'",
                [],
            )
            .expect("mutate");
        }

        let report = super::rebuild(log_dir.path(), &index_path).expect("rebuild");

        assert!(!report.is_clean());
        let sessions = report
            .tables
            .iter()
            .find(|table| table.table == "sessions")
            .expect("sessions table");
        let divergence = sessions.divergence.as_ref().expect("divergence");
        assert_eq!(divergence.key, "s-01");
        assert_ne!(divergence.live, divergence.replayed);
    }
}
