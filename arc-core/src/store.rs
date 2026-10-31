use std::collections::HashSet;
use std::time::{SystemTime, UNIX_EPOCH};

use arc_proto::v1::{
    Event, MemoryEvent, MemoryRecord, MemoryRecordCreated, MemoryRecordDeleted,
    MemoryRecordReviewed, SessionConsolidated, SessionEvent, SessionRole, SessionTitled, Source,
    event, memory_event, memory_record, session_event,
};
use prost_types::Timestamp;
use tracing::info;

use crate::log::{self, Log, LogReader};
use crate::projection::{
    self, ConsolidationRow, DeletedMemoryEntry, MemoryIndexEntry, MessageRow, Projection,
};

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("store log: {0}")]
    Log(#[from] log::Error),

    #[error("store projection: {0}")]
    Projection(#[from] projection::Error),

    #[error("no memory record {id} to review")]
    UnknownRecord { id: String },

    #[error("memory record {id} already exists; only a deletion can be undone")]
    RecordActive { id: String },

    #[error("deletion {deleted_seq} is not the latest deletion of memory record {id}")]
    StaleDeletion { id: String, deleted_seq: u64 },

    #[error("memory record {id} was not active when deletion {deleted_seq} removed it")]
    IneligibleRestore { id: String, deleted_seq: u64 },

    #[error("the log holds no deletion {deleted_seq} of memory record {id}; nothing to restore")]
    UnrecoverableRecord { id: String, deleted_seq: u64 },

    #[error("memory record {id} already exists; update or supersede it instead")]
    RecordExists { id: String },

    #[error("no active memory record {id} to change; it was removed or superseded")]
    RecordNotActive { id: String },

    #[error("memory record {id} carries status {status}; a write must be active")]
    RecordStatus { id: String, status: i32 },

    #[error("memory changed since this write was prepared")]
    MemoryConflict {
        expected: Option<u64>,
        actual: Option<u64>,
    },
}

// the only writer: an append that does not project is a torn invariant, not a fast path
#[derive(Debug)]
pub struct Store {
    log: Log,
    projection: Projection,
}

pub struct SessionSnapshot {
    pub session_id: String,
    pub rows: Vec<ConsolidationRow>,
    pub latest_seq: u64,
    pub memory_index: Vec<MemoryIndexEntry>,
    pub deleted_memory: Vec<DeletedMemoryEntry>,
    pub memory_revision: Option<u64>,
    pub role: i32,
    pub source: i32,
}

impl Store {
    pub fn new(log: Log, projection: Projection) -> Self {
        Self { log, projection }
    }

    pub fn append(
        &mut self,
        source: Source,
        ts: Option<Timestamp>,
        payload: event::Payload,
    ) -> Result<u64, Error> {
        let mut event = Event {
            seq: 0,
            ts,
            source: source as i32,
            payload: Some(payload),
        };
        let seq = self.log.append(event.clone())?;
        event.seq = seq;
        self.projection.apply(&event)?;
        Ok(seq)
    }

    pub fn projection(&self) -> &Projection {
        &self.projection
    }

    pub fn next_seq(&self) -> u64 {
        self.log.next_seq()
    }

    pub fn reader(&self) -> Result<LogReader, log::Error> {
        self.log.reader()
    }

    pub(crate) fn due_for_consolidation(
        &self,
        idle_cutoff_micros: i64,
    ) -> Result<Vec<projection::DueSession>, Error> {
        Ok(self.projection.due_for_consolidation(idle_cutoff_micros)?)
    }

    pub(crate) fn session_title(&self, session_id: &str) -> Result<Option<String>, Error> {
        Ok(self.projection.session_title(session_id)?)
    }

    pub(crate) fn snapshot_for_consolidation(
        &self,
        idle_cutoff_micros: i64,
        skip: &HashSet<String>,
    ) -> Result<Option<SessionSnapshot>, Error> {
        let Some(first) = self
            .due_for_consolidation(idle_cutoff_micros)?
            .into_iter()
            .find(|due| !skip.contains(&due.session_id))
        else {
            return Ok(None);
        };
        let rows = self.projection.consolidation_rows(&first.session_id)?;
        let memory_index = self.projection.memory_index()?;
        let role = self
            .projection
            .session_role(&first.session_id)?
            .unwrap_or(SessionRole::Unspecified as i32);
        let source = self
            .projection
            .session_source(&first.session_id)?
            .unwrap_or(Source::Unspecified as i32);
        Ok(Some(SessionSnapshot {
            session_id: first.session_id,
            rows,
            latest_seq: first.latest_seq,
            memory_index,
            deleted_memory: self.projection.deleted_memory()?,
            memory_revision: self.projection.memory_revision()?,
            role,
            source,
        }))
    }

    pub(crate) fn snapshot_for_title(
        &self,
        session_id: &str,
    ) -> Result<Option<SessionSnapshot>, Error> {
        if self.session_title(session_id)?.is_some() {
            return Ok(None);
        }
        let Some(latest_seq) = self.projection.latest_seq(session_id)? else {
            return Ok(None);
        };
        let rows = self.projection.consolidation_rows(session_id)?;
        if !matches!(rows.iter().rev().find(|entry| !matches!(entry.row, MessageRow::ServerCall { .. })), Some(ConsolidationRow { row: MessageRow::Message { role, partial: false, .. }, .. })
            if *role == arc_proto::v1::Role::Assistant as i32)
        {
            return Ok(None);
        }
        Ok(Some(SessionSnapshot {
            session_id: session_id.to_owned(),
            rows,
            latest_seq,
            memory_index: Vec::new(),
            deleted_memory: Vec::new(),
            memory_revision: self.projection.memory_revision()?,
            role: self
                .projection
                .session_role(session_id)?
                .unwrap_or_default(),
            source: self
                .projection
                .session_source(session_id)?
                .unwrap_or_default(),
        }))
    }

    pub(crate) fn commit_consolidation(
        &mut self,
        snapshot: &SessionSnapshot,
        events: Vec<memory_event::Event>,
        prompt_version: &str,
    ) -> Result<bool, Error> {
        let latest = self.projection.latest_seq(&snapshot.session_id)?;
        if latest != Some(snapshot.latest_seq) {
            info!(
                session_id = %snapshot.session_id,
                snapshot_seq = snapshot.latest_seq,
                latest_seq = latest,
                "session grew during consolidation; discarding the pass"
            );
            return Ok(false);
        }
        let revision = self.projection.memory_revision()?;
        if revision != snapshot.memory_revision {
            info!(
                session_id = %snapshot.session_id,
                snapshot_revision = ?snapshot.memory_revision,
                memory_revision = ?revision,
                "memory changed during consolidation; discarding the pass"
            );
            return Ok(false);
        }
        for event in events {
            self.append_memory(Source::System, event)?;
        }
        self.append(
            Source::System,
            Some(now_ts()),
            event::Payload::Session(SessionEvent {
                event: Some(session_event::Event::SessionConsolidated(
                    SessionConsolidated {
                        session_id: snapshot.session_id.clone(),
                        through_seq: snapshot.latest_seq,
                        prompt_version: prompt_version.to_owned(),
                    },
                )),
            }),
        )?;
        Ok(true)
    }

    pub(crate) fn commit_title(
        &mut self,
        snapshot: &SessionSnapshot,
        title: &str,
    ) -> Result<bool, Error> {
        let latest = self.projection.latest_seq(&snapshot.session_id)?;
        if latest != Some(snapshot.latest_seq) {
            info!(
                session_id = %snapshot.session_id,
                snapshot_seq = snapshot.latest_seq,
                latest_seq = latest,
                "session grew before titling; discarding the title"
            );
            return Ok(false);
        }
        if self
            .projection
            .session_title(&snapshot.session_id)?
            .is_some()
        {
            info!(
                session_id = %snapshot.session_id,
                "session was titled by another pass; discarding the title"
            );
            return Ok(false);
        }
        self.append(
            Source::System,
            Some(now_ts()),
            event::Payload::Session(SessionEvent {
                event: Some(session_event::Event::SessionTitled(SessionTitled {
                    session_id: snapshot.session_id.clone(),
                    title: title.to_owned(),
                })),
            }),
        )?;
        Ok(true)
    }

    #[tracing::instrument(name = "memory.review_accept", skip(self), fields(record_id))]
    pub fn review_accept(&mut self, record_id: &str) -> Result<(), Error> {
        self.reviewable(record_id)?;
        self.append_memory(
            Source::User,
            memory_event::Event::RecordReviewed(MemoryRecordReviewed {
                record_id: record_id.to_owned(),
            }),
        )?;
        Ok(())
    }

    #[tracing::instrument(name = "memory.review_delete", skip(self), fields(record_id))]
    pub fn review_delete(&mut self, record_id: &str) -> Result<(), Error> {
        self.reviewable(record_id)?;
        self.current_active(record_id)?;
        self.append_memory(
            Source::User,
            memory_event::Event::RecordDeleted(MemoryRecordDeleted {
                id: record_id.to_owned(),
            }),
        )?;
        Ok(())
    }

    fn reviewable(&self, record_id: &str) -> Result<(), Error> {
        if self.projection.memory_record(record_id)?.is_none() {
            return Err(Error::UnknownRecord {
                id: record_id.to_owned(),
            });
        }
        Ok(())
    }

    // Recheck after the tool's unlocked read.
    #[tracing::instrument(name = "memory.conversational_append", skip_all)]
    pub(crate) fn append_conversational_memory(
        &mut self,
        event: memory_event::Event,
        expected_revision: Option<u64>,
    ) -> Result<u64, Error> {
        let revision = self.projection.memory_revision()?;
        if revision != expected_revision {
            return Err(Error::MemoryConflict {
                expected: expected_revision,
                actual: revision,
            });
        }
        self.check_current(&event)?;
        self.append_memory(Source::Model, event)
    }

    fn check_current(&self, event: &memory_event::Event) -> Result<(), Error> {
        match event {
            memory_event::Event::RecordCreated(created) => {
                let Some(record) = created.record.as_ref() else {
                    return Ok(());
                };
                written_active(record)?;
                if self.projection.memory_record(&record.id)?.is_some() {
                    return Err(Error::RecordExists {
                        id: record.id.clone(),
                    });
                }
            }
            memory_event::Event::RecordSuperseded(superseded) => {
                if let Some(record) = superseded.record.as_ref() {
                    written_active(record)?;
                }
                self.current_active(&superseded.superseded_id)?;
            }
            memory_event::Event::RecordUpdated(updated) => {
                let Some(record) = updated.record.as_ref() else {
                    return Ok(());
                };
                written_active(record)?;
                self.current_active(&record.id)?;
            }
            memory_event::Event::RecordDeleted(deleted) => {
                self.current_active(&deleted.id)?;
            }
            memory_event::Event::RecordReviewed(reviewed) => {
                self.current_active(&reviewed.record_id)?;
            }
        }
        Ok(())
    }

    fn current_active(&self, record_id: &str) -> Result<(), Error> {
        let active = self
            .projection
            .memory_record(record_id)?
            .is_some_and(|state| state.record.status == memory_record::Status::Active as i32);
        if !active {
            return Err(Error::RecordNotActive {
                id: record_id.to_owned(),
            });
        }
        Ok(())
    }

    #[tracing::instrument(
        name = "memory.review_restore",
        skip(self),
        fields(record_id, deleted_seq)
    )]
    pub fn review_restore(&mut self, record_id: &str, deleted_seq: u64) -> Result<(), Error> {
        let record = self.restorable(record_id, deleted_seq)?;
        self.append_memory(
            Source::User,
            memory_event::Event::RecordCreated(MemoryRecordCreated {
                record: Some(record),
            }),
        )?;
        Ok(())
    }

    fn restorable(&self, record_id: &str, deleted_seq: u64) -> Result<MemoryRecord, Error> {
        if self.projection.memory_record(record_id)?.is_some() {
            return Err(Error::RecordActive {
                id: record_id.to_owned(),
            });
        }
        let latest = self
            .projection
            .deleted_memory()?
            .into_iter()
            .filter(|entry| entry.id == record_id)
            .map(|entry| entry.deleted_seq)
            .max();
        match latest {
            Some(latest) if latest == deleted_seq => {}
            Some(_) => {
                return Err(Error::StaleDeletion {
                    id: record_id.to_owned(),
                    deleted_seq,
                });
            }
            None => {
                return Err(Error::UnrecoverableRecord {
                    id: record_id.to_owned(),
                    deleted_seq,
                });
            }
        }
        let Some((record, active)) =
            recover_deleted_record(self.reader()?, record_id, deleted_seq)?
        else {
            return Err(Error::UnrecoverableRecord {
                id: record_id.to_owned(),
                deleted_seq,
            });
        };
        if !active {
            return Err(Error::IneligibleRestore {
                id: record_id.to_owned(),
                deleted_seq,
            });
        }
        Ok(record)
    }

    fn append_memory(
        &mut self,
        source: Source,
        payload: memory_event::Event,
    ) -> Result<u64, Error> {
        let payload = event::Payload::Memory(MemoryEvent {
            event: Some(payload),
        });
        self.append(source, Some(now_ts()), payload)
    }
}

pub(crate) fn now_ts() -> Timestamp {
    let elapsed = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    Timestamp {
        seconds: i64::try_from(elapsed.as_secs()).unwrap_or(i64::MAX),
        nanos: i32::try_from(elapsed.subsec_nanos()).unwrap_or(0),
    }
}

fn recover_deleted_record(
    reader: LogReader,
    id: &str,
    deleted_seq: u64,
) -> Result<Option<(MemoryRecord, bool)>, Error> {
    let mut found: Option<(MemoryRecord, bool)> = None;
    for event in reader {
        let event = event?;
        if event.seq > deleted_seq {
            break;
        }
        let Some(event::Payload::Memory(MemoryEvent { event: Some(kind) })) = event.payload else {
            continue;
        };
        match kind {
            memory_event::Event::RecordCreated(created) => {
                if let Some(record) = created.record.filter(|record| record.id == id) {
                    found = Some(recorded(record));
                }
            }
            memory_event::Event::RecordUpdated(updated) => {
                if let Some(record) = updated.record.filter(|record| record.id == id) {
                    found = Some(recorded(record));
                }
            }
            memory_event::Event::RecordSuperseded(superseded) => {
                if let Some(record) = superseded.record.filter(|record| record.id == id) {
                    found = Some(recorded(record));
                } else if superseded.superseded_id == id {
                    if let Some((_, active)) = found.as_mut() {
                        *active = false;
                    }
                }
            }
            memory_event::Event::RecordDeleted(deleted) if deleted.id == id => {
                if event.seq == deleted_seq {
                    return Ok(found);
                }
                found = None;
            }
            memory_event::Event::RecordDeleted(_) | memory_event::Event::RecordReviewed(_) => {}
        }
    }
    Ok(None)
}

fn recorded(record: MemoryRecord) -> (MemoryRecord, bool) {
    let active = record.status == memory_record::Status::Active as i32;
    (record, active)
}

fn written_active(record: &MemoryRecord) -> Result<(), Error> {
    if record.status != memory_record::Status::Active as i32 {
        return Err(Error::RecordStatus {
            id: record.id.clone(),
            status: record.status,
        });
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use arc_proto::v1::{
        Event, MemoryEvent, MemoryRecord, MemoryRecordCreated, MemoryRecordDeleted,
        MemoryRecordSuperseded, Provenance, ProvenanceEntry, Source, event, memory_change,
        memory_event, memory_record,
    };
    use tempfile::TempDir;

    use super::{Error, Store};
    use crate::log::Log;
    use crate::projection::{self, Projection};

    fn record(id: &str, summary: &str) -> MemoryRecord {
        MemoryRecord {
            id: id.to_owned(),
            kind: memory_record::Kind::Fact as i32,
            namespace: "global".to_owned(),
            title: "address".to_owned(),
            summary: summary.to_owned(),
            body: format!("{summary}, at length"),
            links: Vec::new(),
            provenance: Some(Provenance {
                entries: vec![ProvenanceEntry {
                    session_id: "s-01".to_owned(),
                    ts: None,
                }],
            }),
            status: memory_record::Status::Active as i32,
        }
    }

    fn created(record: MemoryRecord) -> memory_event::Event {
        memory_event::Event::RecordCreated(MemoryRecordCreated {
            record: Some(record),
        })
    }

    fn superseded(target: &str, record: MemoryRecord) -> memory_event::Event {
        memory_event::Event::RecordSuperseded(MemoryRecordSuperseded {
            superseded_id: target.to_owned(),
            record: Some(record),
        })
    }

    fn logged_event(memory: memory_event::Event) -> Event {
        Event {
            seq: 0,
            ts: None,
            source: Source::Model as i32,
            payload: Some(event::Payload::Memory(MemoryEvent {
                event: Some(memory),
            })),
        }
    }

    fn store_with(dir: &TempDir) -> Store {
        Store::new(
            Log::open(dir.path()).expect("open log"),
            Projection::in_memory().expect("open projection"),
        )
    }

    fn prepared(store: &mut Store, event: memory_event::Event) -> Result<u64, Error> {
        let expected = store.projection().memory_revision().expect("revision");
        store.append_conversational_memory(event, expected)
    }

    fn logged(store: &Store) -> Vec<u64> {
        store
            .reader()
            .expect("reader")
            .map(|event| event.expect("replay").seq)
            .collect()
    }

    fn replayed(store: &Store) -> Projection {
        let mut projection = Projection::in_memory().expect("open projection");
        projection::replay(store.reader().expect("reader"), &mut projection).expect("replay");
        projection
    }

    #[test]
    fn a_conversational_write_lands_as_model_sourced_and_projects() {
        let dir = TempDir::new().expect("dir");
        let mut store = store_with(&dir);

        let seq = prepared(&mut store, created(record("mr-a", "lives at X"))).expect("append");

        assert_eq!(seq, 0);
        let events: Vec<_> = store
            .reader()
            .expect("reader")
            .map(|event| event.expect("replay"))
            .collect();
        assert_eq!(events[0].source, Source::Model as i32);
        assert_eq!(
            store
                .projection()
                .memory_record("mr-a")
                .expect("record")
                .expect("active")
                .record
                .summary,
            "lives at X"
        );
    }

    #[test]
    fn a_duplicate_conversational_create_appends_nothing() {
        let dir = TempDir::new().expect("dir");
        let mut store = store_with(&dir);
        prepared(&mut store, created(record("mr-a", "lives at X"))).expect("first");

        let error =
            prepared(&mut store, created(record("mr-a", "lives at Y"))).expect_err("duplicate id");

        assert!(matches!(error, Error::RecordExists { id } if id == "mr-a"));
        assert_eq!(logged(&store), [0], "nothing reached the log");
    }

    #[test]
    fn two_turns_prepared_from_one_revision_save_only_the_first() {
        let dir = TempDir::new().expect("dir");
        let mut store = store_with(&dir);
        prepared(&mut store, created(record("mr-a", "lives at X"))).expect("create");

        let shared = store.projection().memory_revision().expect("revision");
        store
            .append_conversational_memory(created(record("mr-b", "lives at Z")), shared)
            .expect("the first prepared turn lands");
        let second = store
            .append_conversational_memory(created(record("mr-c", "lives at Z")), shared)
            .expect_err("the second turn deduped before the first landed");

        assert!(matches!(second, Error::MemoryConflict { .. }));
        assert_eq!(
            logged(&store),
            [0, 1],
            "the second copy of the fingerprint never landed"
        );
    }

    #[test]
    fn a_deletion_between_check_and_append_refuses_the_prepared_create() {
        let dir = TempDir::new().expect("dir");
        let mut store = store_with(&dir);
        prepared(&mut store, created(record("mr-old", "lives at X"))).expect("learn it");
        let prepared_revision = store.projection().memory_revision().expect("revision");

        store
            .review_delete("mr-old")
            .expect("another turn deletes the fact");

        let error = store
            .append_conversational_memory(
                created(record("mr-new", "lives at X")),
                prepared_revision,
            )
            .expect_err("the deletion feedback came too late for the prepared turn");
        assert!(matches!(error, Error::MemoryConflict { .. }));
        assert_eq!(logged(&store), [0, 1], "only the learn and the delete");
        assert!(
            store
                .projection()
                .memory_record("mr-new")
                .expect("record")
                .is_none(),
            "the deleted fingerprint was not re-saved"
        );
    }

    #[test]
    fn a_supersede_of_a_deleted_target_appends_nothing() {
        let dir = TempDir::new().expect("dir");
        let mut store = store_with(&dir);
        prepared(&mut store, created(record("mr-a", "lives at X"))).expect("create");
        store.review_delete("mr-a").expect("delete");

        let error = prepared(&mut store, superseded("mr-a", record("mr-b", "lives at Y")))
            .expect_err("the target was removed after the tool's check");

        assert!(matches!(error, Error::RecordNotActive { id } if id == "mr-a"));
        assert_eq!(logged(&store), [0, 1], "only the create and the delete");
        assert!(
            store
                .projection()
                .memory_record("mr-b")
                .expect("record")
                .is_none(),
            "no replacement was projected"
        );
    }

    #[test]
    fn a_rejected_write_leaves_the_store_usable_and_replayable() {
        let dir = TempDir::new().expect("dir");
        let mut store = store_with(&dir);
        prepared(&mut store, created(record("mr-a", "lives at X"))).expect("create");
        store.review_delete("mr-a").expect("delete");
        prepared(&mut store, superseded("mr-a", record("mr-b", "lives at Y")))
            .expect_err("deleted target");

        prepared(&mut store, created(record("mr-c", "lives at Z")))
            .expect("a later valid write still lands");

        let replay = replayed(&store);
        assert_eq!(
            replay.memory_index().expect("index"),
            store.projection().memory_index().expect("index"),
            "the log replays to the live memory"
        );
        assert_eq!(
            replay.memory_changes().expect("changes"),
            store.projection().memory_changes().expect("changes"),
            "no unprojectable change reached the log"
        );
        let actions: Vec<_> = store
            .projection()
            .memory_changes()
            .expect("changes")
            .changes
            .into_iter()
            .map(|change| change.action())
            .collect();
        assert_eq!(
            actions,
            [
                memory_change::Action::Saved,
                memory_change::Action::Removed,
                memory_change::Action::Saved,
            ],
            "newest first, with no trace of the rejected write"
        );
    }

    #[test]
    fn a_supersede_of_a_superseded_target_appends_nothing() {
        let dir = TempDir::new().expect("dir");
        let mut store = store_with(&dir);
        prepared(&mut store, created(record("mr-a", "lives at X"))).expect("create");
        prepared(&mut store, superseded("mr-a", record("mr-b", "lives at Y"))).expect("supersede");

        let error = prepared(&mut store, superseded("mr-a", record("mr-d", "lives at W")))
            .expect_err("the target is no longer active");

        assert!(matches!(error, Error::RecordNotActive { id } if id == "mr-a"));
        assert_eq!(logged(&store), [0, 1], "no event for the stale target");
    }

    fn deleted_store(dir: &TempDir) -> (Store, u64) {
        let mut store = store_with(dir);
        prepared(&mut store, created(record("mr-a", "lives at X"))).expect("create");
        store.review_delete("mr-a").expect("delete");
        (store, 1)
    }

    #[test]
    fn restoring_a_deletion_recovers_the_logged_record_from_the_log() {
        let dir = TempDir::new().expect("dir");
        let (mut store, deleted_seq) = deleted_store(&dir);

        store.review_restore("mr-a", deleted_seq).expect("restore");

        let restored = store
            .projection()
            .memory_record("mr-a")
            .expect("record")
            .expect("active again");
        assert_eq!(
            restored.record,
            record("mr-a", "lives at X"),
            "id, provenance, and fields come from the log"
        );
        let events: Vec<_> = store
            .reader()
            .expect("reader")
            .map(|event| event.expect("replay"))
            .collect();
        assert_eq!(events[2].seq, 2);
        assert_eq!(events[2].source, Source::User as i32);
        assert!(events[2].ts.is_some(), "the new active interval starts now");
        let actions: Vec<_> = store
            .projection()
            .memory_changes()
            .expect("changes")
            .changes
            .into_iter()
            .map(|change| change.action())
            .collect();
        assert_eq!(
            actions,
            [
                memory_change::Action::Restored,
                memory_change::Action::Removed,
                memory_change::Action::Saved,
            ]
        );
    }

    #[test]
    fn a_repeated_restore_appends_nothing() {
        let dir = TempDir::new().expect("dir");
        let (mut store, deleted_seq) = deleted_store(&dir);
        store.review_restore("mr-a", deleted_seq).expect("restore");

        let error = store
            .review_restore("mr-a", deleted_seq)
            .expect_err("already restored");

        assert!(matches!(error, Error::RecordActive { id } if id == "mr-a"));
        assert_eq!(logged(&store), [0, 1, 2], "the repeat appended nothing");
    }

    #[test]
    fn a_stale_deletion_sequence_appends_nothing() {
        let dir = TempDir::new().expect("dir");
        let (mut store, first_deletion) = deleted_store(&dir);
        store
            .review_restore("mr-a", first_deletion)
            .expect("restore");
        store.review_delete("mr-a").expect("delete again");

        let error = store
            .review_restore("mr-a", first_deletion)
            .expect_err("the later deletion is current");

        assert!(matches!(
            error,
            Error::StaleDeletion { deleted_seq, .. } if deleted_seq == first_deletion
        ));
        assert_eq!(logged(&store), [0, 1, 2, 3], "nothing appended");

        store.review_restore("mr-a", 3).expect("the current one");
        assert_eq!(
            store.projection().deleted_memory().expect("feedback").len(),
            2,
            "both deletions keep their feedback"
        );
    }

    fn log_with(dir: &TempDir, events: Vec<memory_event::Event>) -> Store {
        let mut log = Log::open(dir.path()).expect("open log");
        for event in events {
            log.append(logged_event(event)).expect("append");
        }
        let mut projection = Projection::in_memory().expect("open projection");
        projection::replay(log.reader().expect("reader"), &mut projection).expect("replay");
        Store::new(log, projection)
    }

    fn removed(id: &str) -> memory_event::Event {
        memory_event::Event::RecordDeleted(MemoryRecordDeleted { id: id.to_owned() })
    }

    #[test]
    fn deleting_a_superseded_record_appends_nothing() {
        let dir = TempDir::new().expect("dir");
        let mut store = store_with(&dir);
        prepared(&mut store, created(record("mr-a", "lives at X"))).expect("create");
        prepared(&mut store, superseded("mr-a", record("mr-b", "lives at Y"))).expect("supersede");

        let error = store
            .review_delete("mr-a")
            .expect_err("a superseded row is not offered for removal");

        assert!(matches!(error, Error::RecordNotActive { id } if id == "mr-a"));
        assert_eq!(logged(&store), [0, 1], "nothing appended");
    }

    #[test]
    fn restoring_a_superseded_record_appends_nothing() {
        let dir = TempDir::new().expect("dir");
        let mut store = log_with(
            &dir,
            vec![
                created(record("mr-a", "lives at X")),
                superseded("mr-a", record("mr-b", "lives at Y")),
                removed("mr-a"),
            ],
        );

        let error = store
            .review_restore("mr-a", 2)
            .expect_err("an older UI could delete a superseded row");

        assert!(matches!(error, Error::IneligibleRestore { id, .. } if id == "mr-a"));
        assert_eq!(logged(&store), [0, 1, 2], "nothing appended");
        assert!(
            store
                .projection()
                .memory_record("mr-a")
                .expect("record")
                .is_none()
        );
    }

    #[test]
    fn restoring_an_unknown_id_appends_nothing() {
        let dir = TempDir::new().expect("dir");
        let (mut store, deleted_seq) = deleted_store(&dir);

        let unknown = store
            .review_restore("mr-zzz", deleted_seq)
            .expect_err("never deleted");
        assert!(matches!(unknown, Error::UnrecoverableRecord { .. }));

        let wrong_seq = store
            .review_restore("mr-a", 0)
            .expect_err("the create sequence is not a deletion");
        assert!(matches!(wrong_seq, Error::StaleDeletion { .. }));

        assert_eq!(logged(&store), [0, 1], "nothing appended");
    }

    #[test]
    fn a_record_without_a_recorded_active_status_is_not_restored() {
        let dir = TempDir::new().expect("dir");
        let mut log = Log::open(dir.path()).expect("open log");
        let mut pending = record("mr-a", "lives at X");
        pending.status = memory_record::Status::Unspecified as i32;
        log.append(logged_event(created(pending.clone())))
            .expect("append");
        log.append(logged_event(memory_event::Event::RecordDeleted(
            MemoryRecordDeleted {
                id: "mr-a".to_owned(),
            },
        )))
        .expect("append");
        let mut projection = Projection::in_memory().expect("open projection");
        projection::replay(log.reader().expect("reader"), &mut projection).expect("replay");
        let mut store = Store::new(log, projection);

        let error = store
            .review_restore("mr-a", 1)
            .expect_err("an unrecorded status is not Active");
        assert!(matches!(error, Error::IneligibleRestore { .. }));
        assert_eq!(logged(&store), [0, 1], "nothing appended");

        let error = prepared(&mut store, created(pending))
            .expect_err("a write must carry the Active status");
        assert!(matches!(error, Error::RecordStatus { .. }));
        assert_eq!(logged(&store), [0, 1], "nothing appended");
    }
}
