use std::time::{SystemTime, UNIX_EPOCH};

use arc_proto::v1::{Event, Source, event};
use prost_types::Timestamp;

use crate::log::{self, Log, LogReader};
use crate::projection::{self, Projection};

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("store log: {0}")]
    Log(#[from] log::Error),

    #[error("store projection: {0}")]
    Projection(#[from] projection::Error),
}

// the only writer: an append that does not project is a torn invariant, not a fast path
#[derive(Debug)]
pub struct Store {
    log: Log,
    projection: Projection,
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

#[cfg(test)]
mod tests {
    use arc_proto::v1::{
        MessageAppended, Role, SessionCreated, SessionEvent, Source, event, session_event,
    };
    use tempfile::TempDir;

    use super::Store;
    use crate::log::Log;
    use crate::projection::{self, MessageRow, Projection};

    fn session_created() -> event::Payload {
        event::Payload::Session(SessionEvent {
            event: Some(session_event::Event::SessionCreated(SessionCreated {
                session_id: "s-01".to_owned(),
                provider: "codex".to_owned(),
                model: "test-model".to_owned(),
                ..Default::default()
            })),
        })
    }

    fn message(content: &str) -> event::Payload {
        event::Payload::Session(SessionEvent {
            event: Some(session_event::Event::MessageAppended(MessageAppended {
                session_id: "s-01".to_owned(),
                role: Role::User as i32,
                content: content.to_owned(),
                ..Default::default()
            })),
        })
    }

    #[test]
    fn appends_project_and_replay_reaches_the_same_state() {
        let dir = TempDir::new().expect("dir");
        let mut store = Store::new(
            Log::open(dir.path()).expect("open log"),
            Projection::in_memory().expect("open projection"),
        );

        assert_eq!(
            store.append(Source::User, None, session_created()).unwrap(),
            0
        );
        assert_eq!(
            store.append(Source::User, None, message("hello")).unwrap(),
            1
        );
        assert_eq!(store.next_seq(), 2);

        let mut replayed = Projection::in_memory().expect("open projection");
        projection::replay(store.reader().expect("reader"), &mut replayed).expect("replay");
        assert_eq!(
            replayed.sessions().expect("sessions"),
            store.projection().sessions().expect("sessions")
        );
        assert_eq!(
            replayed.messages("s-01").expect("messages"),
            store.projection().messages("s-01").expect("messages")
        );
        assert!(matches!(
            store.projection().messages("s-01").expect("messages").last(),
            Some(MessageRow::Message { content, .. }) if content.as_str() == "hello"
        ));
    }
}
