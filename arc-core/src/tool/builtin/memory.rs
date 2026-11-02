use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use arc_proto::v1::{
    MemoryRecord, MemoryRecordCreated, MemoryRecordSuperseded, Provenance, ProvenanceEntry,
    memory_event, memory_record,
};
use serde::Deserialize;

use crate::archive::{Archive, Error, MemoryHit, MemoryRecordReply};
use crate::memory::{WriteFeedback, kind_name};
use crate::provider::ToolDefinition;
use crate::store::now_ts;
use crate::tool::{Tool, ToolReply, ToolSource, TurnContext, to_json};

pub struct MemoryRead {
    archive: Arc<Archive>,
}

impl MemoryRead {
    pub fn new(archive: Arc<Archive>) -> Self {
        Self { archive }
    }
}

#[derive(Deserialize)]
struct ReadArgs {
    id: String,
}

impl Tool for MemoryRead {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: "memory_read".to_owned(),
            description: "Fetch one memory record in full — body, links, and the sessions \
                          it was learned in. Ids come from the memory index or memory_search."
                .to_owned(),
            parameters: serde_json::json!({
                "type": "object",
                "properties": {
                    "id": {"type": "string", "description": "Record id, e.g. mr-…"}
                },
                "required": ["id"]
            }),
        }
    }

    fn source(&self) -> ToolSource {
        ToolSource::Builtin
    }

    fn execute(
        &self,
        arguments_json: String,
        _ctx: TurnContext,
    ) -> Pin<Box<dyn Future<Output = ToolReply> + Send + '_>> {
        Box::pin(async move {
            let args: ReadArgs = match serde_json::from_str(&arguments_json) {
                Ok(args) => args,
                Err(error) => {
                    return ToolReply::error(format!(
                        "ERROR: bad memory_read arguments ({error}). Pass {{\"id\": \"mr-…\"}}."
                    ));
                }
            };
            match self.archive.memory_record(&args.id) {
                Ok(Some(record)) => ToolReply::ok(to_json(&record)),
                Ok(None) => unknown_record(&args.id),
                Err(error) => ToolReply::error(format!("ERROR: memory read failed ({error}).")),
            }
        })
    }
}

pub struct MemorySearch {
    archive: Arc<Archive>,
}

impl MemorySearch {
    pub fn new(archive: Arc<Archive>) -> Self {
        Self { archive }
    }
}

#[derive(Deserialize)]
struct SearchArgs {
    query: String,
    namespace: Option<String>,
    as_of: Option<String>,
}

#[derive(serde::Serialize)]
struct SearchReplyJson {
    records: Vec<MemoryHit>,
}

impl Tool for MemorySearch {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: "memory_search".to_owned(),
            description: "Search saved memory records by words in their title, summary, or \
                          body. Returns matching records without bodies; fetch one with \
                          memory_read."
                .to_owned(),
            parameters: serde_json::json!({
                "type": "object",
                "properties": {
                    "query": {"type": "string", "description": "Words to match."},
                    "namespace": {
                        "type": "string",
                        "description": "Only this namespace; omit for all."
                    },
                    "as_of": {
                        "type": "string",
                        "description": "Search what was believed at this past time instead \
                            of now (RFC 3339 datetime, or a date meaning that day's end). \
                            Matches may include records since superseded."
                    }
                },
                "required": ["query"]
            }),
        }
    }

    fn source(&self) -> ToolSource {
        ToolSource::Builtin
    }

    fn execute(
        &self,
        arguments_json: String,
        _ctx: TurnContext,
    ) -> Pin<Box<dyn Future<Output = ToolReply> + Send + '_>> {
        Box::pin(async move {
            let args: SearchArgs = match serde_json::from_str(&arguments_json) {
                Ok(args) => args,
                Err(error) => {
                    return ToolReply::error(format!(
                        "ERROR: bad memory_search arguments ({error}). \
                         Pass {{\"query\": \"words to match\"}}."
                    ));
                }
            };
            let as_of = match args.as_of.as_deref().map(parse_as_of) {
                Some(Ok(micros)) => Some(micros),
                Some(Err(message)) => return ToolReply::error(format!("ERROR: {message}")),
                None => None,
            };
            match self
                .archive
                .memory_search(&args.query, args.namespace.as_deref(), as_of)
            {
                Ok(records) if records.is_empty() => ToolReply::ok(
                    "No memory records match. For something from a past conversation, \
                     search sessions_search before giving up."
                        .to_owned(),
                ),
                Ok(records) => ToolReply::ok(to_json(&SearchReplyJson { records })),
                Err(Error::Query { message }) => ToolReply::ok(format!("No results: {message}.")),
                Err(error) => ToolReply::error(format!("ERROR: memory search failed ({error}).")),
            }
        })
    }
}

pub struct MemoryWrite {
    archive: Arc<Archive>,
    namespaces: Vec<String>,
}

impl MemoryWrite {
    pub fn new(archive: Arc<Archive>, namespaces: Vec<String>) -> Self {
        Self {
            archive,
            namespaces,
        }
    }
}

pub struct MemorySupersede {
    archive: Arc<Archive>,
    namespaces: Vec<String>,
}

impl MemorySupersede {
    pub fn new(archive: Arc<Archive>, namespaces: Vec<String>) -> Self {
        Self {
            archive,
            namespaces,
        }
    }
}

#[derive(Deserialize)]
struct RecordArgs {
    kind: String,
    title: String,
    summary: String,
    body: String,
    namespace: Option<String>,
    #[serde(default)]
    links: Vec<String>,
    #[serde(default)]
    relearn: bool,
}

#[derive(Deserialize)]
struct SupersedeArgs {
    id: String,
    #[serde(flatten)]
    record: RecordArgs,
}

fn record_properties(namespaces: &[String]) -> serde_json::Value {
    serde_json::json!({
        "kind": {
            "type": "string",
            "enum": ["person", "project", "preference", "fact", "decision"]
        },
        "title": {"type": "string", "description": "A few words naming the fact."},
        "summary": {
            "type": "string",
            "description": "One declarative line; shown in every session."
        },
        "body": {"type": "string", "description": "The full fact, markdown."},
        "namespace": {
            "type": "string",
            "enum": namespaces,
            "description": "The project the fact concerns; global only when it \
                applies across projects. Do not generalize a project-specific preference."
        },
        "links": {
            "type": "array",
            "items": {"type": "string"},
            "description": "Related record ids."
        },
        "relearn": {
            "type": "boolean",
            "description": "Set true only when the human explicitly asked to save \
                something that was previously removed."
        }
    })
}

// 1.3 measured optional fields being silently dropped; required-with-escape
#[allow(clippy::result_large_err)]
fn resolve_namespace(namespace: Option<&str>, namespaces: &[String]) -> Result<String, ToolReply> {
    let Some(namespace) = namespace.map(str::trim).filter(|n| !n.is_empty()) else {
        return Err(ToolReply::error(format!(
            "ERROR: namespace is required — one of {}.",
            namespaces.join(", ")
        )));
    };
    if !namespaces.iter().any(|n| n == namespace) {
        return Err(ToolReply::error(format!(
            "ERROR: unknown namespace {namespace:?} — one of {}.",
            namespaces.join(", ")
        )));
    }
    Ok(namespace.to_owned())
}

impl Tool for MemoryWrite {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: "memory_write".to_owned(),
            description: "Save a durable preference, correction, or decision the human \
                          stated in this conversation, without waiting to be asked. Skip \
                          task and deployment status, transient failures, possibilities, \
                          assistant proposals, job handbacks, recalled facts, and anything \
                          an existing record already covers. Use memory_supersede when a \
                          record covers the subject and its content changed. A write whose \
                          normalized namespace, title, and summary match an active record \
                          returns that id and saves nothing. A fingerprint that was removed \
                          is refused unless the human explicitly asked to save it again; \
                          then pass relearn. Write self-contained facts with names, absolute \
                          dates, and the human's scope; keep the summary short and the detail \
                          in the body."
                .to_owned(),
            parameters: serde_json::json!({
                "type": "object",
                "properties": record_properties(&self.namespaces),
                "required": ["kind", "title", "summary", "body", "namespace"]
            }),
        }
    }

    fn source(&self) -> ToolSource {
        ToolSource::Builtin
    }

    fn execute(
        &self,
        arguments_json: String,
        ctx: TurnContext,
    ) -> Pin<Box<dyn Future<Output = ToolReply> + Send + '_>> {
        Box::pin(async move {
            let args: RecordArgs = match serde_json::from_str(&arguments_json) {
                Ok(args) => args,
                Err(error) => {
                    return ToolReply::error(format!(
                        "ERROR: bad memory_write arguments ({error}). Pass kind, title, \
                         summary, and body."
                    ));
                }
            };
            let relearn = args.relearn;
            let record = match build_record(args, ctx.namespaces(&self.namespaces), &ctx) {
                Ok(record) => record,
                Err(reply) => return reply,
            };
            let feedback = match write_feedback(&self.archive, &record) {
                Ok(feedback) => feedback,
                Err(reply) => return reply,
            };
            if let WriteFeedback::Active(id) = &feedback {
                tracing::debug!(record_id = %id, "memory write matched an active record");
                return ToolReply::ok(format!("Already saved (id: {id})."));
            }
            if let Err(reply) = refuse_deleted(&feedback, &record, relearn) {
                return reply;
            }
            let id = record.id.clone();
            ToolReply {
                memory_events: vec![memory_event::Event::RecordCreated(MemoryRecordCreated {
                    record: Some(record),
                })],
                ..ToolReply::ok(format!("Saved (id: {id})."))
            }
        })
    }
}

impl Tool for MemorySupersede {
    fn definition(&self) -> ToolDefinition {
        let mut properties = serde_json::Map::new();
        properties.insert(
            "id".to_owned(),
            serde_json::json!({"type": "string", "description": "Id of the record to replace."}),
        );
        if let serde_json::Value::Object(fields) = record_properties(&self.namespaces) {
            properties.extend(fields);
        }
        ToolDefinition {
            name: "memory_supersede".to_owned(),
            description: "Correct an active memory by passing its id and the full replacement \
                          record. The old record remains in history. Use instead of memory_write \
                          for a changed fact. An unchanged replacement saves nothing, and a \
                          superseded id is refused: supersede the record that replaced it. A \
                          replacement fingerprint that was removed is refused unless the human \
                          explicitly asked to re-learn it; then pass relearn."
                .to_owned(),
            parameters: serde_json::json!({
                "type": "object",
                "properties": properties,
                "required": ["id", "kind", "title", "summary", "body", "namespace"]
            }),
        }
    }

    fn source(&self) -> ToolSource {
        ToolSource::Builtin
    }

    fn execute(
        &self,
        arguments_json: String,
        ctx: TurnContext,
    ) -> Pin<Box<dyn Future<Output = ToolReply> + Send + '_>> {
        Box::pin(async move {
            let args: SupersedeArgs = match serde_json::from_str(&arguments_json) {
                Ok(args) => args,
                Err(error) => {
                    return ToolReply::error(format!(
                        "ERROR: bad memory_supersede arguments ({error}). Pass id plus \
                         kind, title, summary, and body."
                    ));
                }
            };
            let relearn = args.record.relearn;
            let target = match self.archive.memory_record(&args.id) {
                Ok(Some(target)) => target,
                Ok(None) => return unknown_record(&args.id),
                Err(error) => {
                    return ToolReply::error(format!("ERROR: memory read failed ({error})."));
                }
            };
            if target.status != ACTIVE {
                let current = target.superseded_by.as_deref().unwrap_or("another record");
                return ToolReply::error(format!(
                    "ERROR: {} is no longer active — it was replaced by {current}. \
                     Supersede the current record instead.",
                    args.id
                ));
            }
            let record = match build_record(args.record, ctx.namespaces(&self.namespaces), &ctx) {
                Ok(record) => record,
                Err(reply) => return reply,
            };
            let feedback = match write_feedback(&self.archive, &record) {
                Ok(feedback) => feedback,
                Err(reply) => return reply,
            };
            if let Err(reply) = refuse_deleted(&feedback, &record, relearn) {
                return reply;
            }
            if unchanged(&target, &record) {
                tracing::debug!(record_id = %target.id, "supersede changed nothing");
                return ToolReply::ok(format!("Already saved (id: {}).", target.id));
            }
            let content = format!("Superseded {} with {}.", args.id, record.id);
            ToolReply {
                memory_events: vec![memory_event::Event::RecordSuperseded(
                    MemoryRecordSuperseded {
                        superseded_id: args.id,
                        record: Some(record),
                    },
                )],
                ..ToolReply::ok(content)
            }
        })
    }
}

// an early-return-on-error reads best here; ToolReply is not on a hot path
#[allow(clippy::result_large_err)]
fn build_record(
    args: RecordArgs,
    namespaces: &[String],
    ctx: &TurnContext,
) -> Result<MemoryRecord, ToolReply> {
    let namespace = resolve_namespace(args.namespace.as_deref(), namespaces)?;
    let Some(kind) = parse_kind(&args.kind) else {
        return Err(ToolReply::error(format!(
            "ERROR: unknown kind {:?}. Use person, project, preference, fact, \
             or decision.",
            args.kind
        )));
    };
    for (field, value) in [
        ("title", &args.title),
        ("summary", &args.summary),
        ("body", &args.body),
    ] {
        if value.trim().is_empty() {
            return Err(ToolReply::error(format!(
                "ERROR: {field} must not be empty."
            )));
        }
    }
    Ok(mint_record(
        kind,
        Some(namespace),
        args.title,
        args.summary,
        args.body,
        args.links,
        &ctx.session_id,
    ))
}

pub(crate) fn parse_kind(name: &str) -> Option<memory_record::Kind> {
    match name {
        "person" => Some(memory_record::Kind::Person),
        "project" => Some(memory_record::Kind::Project),
        "preference" => Some(memory_record::Kind::Preference),
        "fact" => Some(memory_record::Kind::Fact),
        "decision" => Some(memory_record::Kind::Decision),
        _ => None,
    }
}

pub(crate) fn mint_record(
    kind: memory_record::Kind,
    namespace: Option<String>,
    title: String,
    summary: String,
    body: String,
    links: Vec<String>,
    session_id: &str,
) -> MemoryRecord {
    MemoryRecord {
        id: format!("mr-{}", uuid::Uuid::new_v4()),
        kind: kind as i32,
        namespace: namespace
            .filter(|namespace| !namespace.trim().is_empty())
            .unwrap_or_else(|| "global".to_owned()),
        title,
        summary,
        body,
        links,
        provenance: Some(Provenance {
            entries: vec![ProvenanceEntry {
                session_id: session_id.to_owned(),
                ts: Some(now_ts()),
            }],
        }),
        status: memory_record::Status::Active as i32,
    }
}

fn parse_as_of(raw: &str) -> Result<i64, String> {
    if let Ok(dt) = chrono::DateTime::parse_from_rfc3339(raw) {
        return Ok(dt.timestamp_micros());
    }
    if let Ok(date) = chrono::NaiveDate::parse_from_str(raw, "%Y-%m-%d") {
        let end_of_day = date
            .and_hms_micro_opt(23, 59, 59, 999_999)
            .expect("a fixed time of day is always valid");
        return Ok(end_of_day.and_utc().timestamp_micros());
    }
    Err(format!(
        "as_of {raw:?} is not a recognized time — use an RFC 3339 datetime \
         (e.g. 2026-03-15T14:00:00Z) or a bare date (e.g. 2026-03-15) meaning that day's end."
    ))
}

fn unknown_record(id: &str) -> ToolReply {
    ToolReply::error(format!(
        "ERROR: no memory record {id}. Ids come from the memory index or memory_search."
    ))
}

const ACTIVE: &str = "active";

#[allow(clippy::result_large_err)]
fn write_feedback(archive: &Archive, record: &MemoryRecord) -> Result<WriteFeedback, ToolReply> {
    archive
        .memory_write_feedback(&record.namespace, &record.title, &record.summary)
        .map_err(|error| ToolReply::error(format!("ERROR: memory check failed ({error}).")))
}

#[allow(clippy::result_large_err)]
fn refuse_deleted(
    feedback: &WriteFeedback,
    record: &MemoryRecord,
    relearn: bool,
) -> Result<(), ToolReply> {
    if !matches!(feedback, WriteFeedback::Deleted) || relearn {
        return Ok(());
    }
    Err(ToolReply::error(format!(
        "ERROR: {}/{} — {} was removed earlier. Save it again only when the human \
         explicitly asked; then pass relearn: true.",
        record.namespace, record.title, record.summary
    )))
}

fn unchanged(target: &MemoryRecordReply, record: &MemoryRecord) -> bool {
    target.kind == kind_name(record.kind)
        && target.namespace == record.namespace
        && target.title == record.title
        && target.summary == record.summary
        && target.body == record.body
        && target.links == record.links
}

#[cfg(test)]
mod tests {
    use arc_proto::v1::{
        Event, MemoryRecord, MemoryRecordCreated, MemoryRecordDeleted, Source, ToolOutcome, event,
        memory_event, memory_record, session_event,
    };
    use tempfile::TempDir;

    use super::{MemoryRead, MemorySearch, MemorySupersede, MemoryWrite};
    use crate::testkit::{
        ScriptedProvider, archive_at, call, channel, done_reply, engine_with_tools_at,
        replay_events, seed_memory_log, seed_memory_log_each, tool_stop,
    };
    use crate::tool::{Registry, Tool as _, TurnContext};

    #[tokio::test]
    async fn a_write_without_a_namespace_is_refused_naming_the_legal_values() {
        let dir = TempDir::new().expect("temp dir");
        let reply = MemoryWrite::new(
            archive_at(&dir),
            vec!["global".to_owned(), "arc".to_owned()],
        )
        .execute(
            r#"{"kind":"fact","title":"t","summary":"s","body":"b"}"#.to_owned(),
            TurnContext::default(),
        )
        .await;
        assert!(!reply.ok);
        assert!(
            reply.content.contains("namespace is required"),
            "{}",
            reply.content
        );
        assert!(reply.content.contains("global, arc"), "{}", reply.content);
    }

    const WRITE_ARGS: &str = r#"{"kind":"preference","namespace":"global","title":"Terse replies",
        "summary":"User prefers short answers","body":"User prefers short answers in chat."}"#;

    fn registry(tools: Vec<Box<dyn crate::tool::Tool>>) -> Registry {
        let mut registry = Registry::new(32 * 1024);
        for tool in tools {
            registry.register(tool);
        }
        registry
    }

    fn session_ev(event: &Event) -> &session_event::Event {
        match event.payload.as_ref() {
            Some(event::Payload::Session(session)) => session.event.as_ref().expect("event"),
            other => panic!("expected a session event, got {other:?}"),
        }
    }

    fn memory_ev(event: &Event) -> &memory_event::Event {
        match event.payload.as_ref() {
            Some(event::Payload::Memory(memory)) => memory.event.as_ref().expect("event"),
            other => panic!("expected a memory event, got {other:?}"),
        }
    }

    fn created_record(event: &Event) -> &MemoryRecord {
        match memory_ev(event) {
            memory_event::Event::RecordCreated(created) => created.record.as_ref().expect("record"),
            other => panic!("expected RecordCreated, got {other:?}"),
        }
    }

    fn seeded(id: &str, title: &str, summary: &str) -> memory_event::Event {
        memory_event::Event::RecordCreated(MemoryRecordCreated {
            record: Some(MemoryRecord {
                id: id.to_owned(),
                kind: memory_record::Kind::Fact as i32,
                namespace: "global".to_owned(),
                title: title.to_owned(),
                summary: summary.to_owned(),
                body: format!("{summary}, in full"),
                links: Vec::new(),
                provenance: None,
                status: memory_record::Status::Active as i32,
            }),
        })
    }

    #[tokio::test]
    async fn a_write_turn_appends_the_record_before_its_result() {
        let dir = TempDir::new().expect("temp dir");
        let provider = ScriptedProvider::scripted(vec![
            vec![
                Ok(call("c1", 0, "memory_write", WRITE_ARGS)),
                Ok(tool_stop()),
            ],
            done_reply("saved it"),
        ]);
        let (engine, run) = engine_with_tools_at(
            &provider,
            &dir,
            registry(vec![Box::new(MemoryWrite::new(
                archive_at(&dir),
                vec!["global".to_owned(), "arc".to_owned()],
            ))]),
        );
        let (tx, _rx) = channel();

        let reply = engine
            .send_message(&run, None, "remember this: terse replies", tx)
            .await
            .expect("send");

        let events = replay_events(dir.path());
        assert_eq!(events.len(), 8);
        assert!(matches!(
            session_ev(&events[3]),
            session_event::Event::ToolCallIssued(_)
        ));

        let record = created_record(&events[4]);
        assert_eq!(events[4].source, Source::Model as i32);
        assert!(record.id.starts_with("mr-"), "{}", record.id);
        assert_eq!(record.namespace, "global", "namespace defaults to global");
        assert_eq!(record.status, memory_record::Status::Active as i32);
        assert_eq!(record.kind, memory_record::Kind::Preference as i32);
        let provenance = record.provenance.as_ref().expect("provenance");
        assert_eq!(provenance.entries.len(), 1);
        assert_eq!(provenance.entries[0].session_id, reply.session_id);
        assert!(provenance.entries[0].ts.is_some());

        let session_event::Event::ToolResultRecorded(result) = session_ev(&events[5]) else {
            panic!("expected the result after the write, got {:?}", events[5]);
        };
        assert_eq!(result.outcome, ToolOutcome::Ok as i32);
        assert_eq!(result.content, format!("Saved (id: {}).", record.id));
    }

    #[tokio::test]
    async fn the_next_turn_carries_the_written_record_in_its_index() {
        let dir = TempDir::new().expect("temp dir");
        let provider = ScriptedProvider::scripted(vec![
            vec![
                Ok(call("c1", 0, "memory_write", WRITE_ARGS)),
                Ok(tool_stop()),
            ],
            done_reply("saved it"),
            done_reply("hello again"),
        ]);
        let (engine, run) = engine_with_tools_at(
            &provider,
            &dir,
            registry(vec![Box::new(MemoryWrite::new(
                archive_at(&dir),
                vec!["global".to_owned(), "arc".to_owned()],
            ))]),
        );
        let (tx, _rx) = channel();
        let reply = engine
            .send_message(&run, None, "remember this", tx)
            .await
            .expect("send");
        let (tx, _rx) = channel();
        engine
            .send_message(&run, Some(&reply.session_id), "what do you know?", tx)
            .await
            .expect("second send");

        let requests = provider.requests();
        let first_system = requests[0].system.as_deref().expect("system");
        assert!(
            !first_system.contains("Terse replies"),
            "the writing turn's snapshot predates the write"
        );
        let next_system = requests[2].system.as_deref().expect("system");
        assert!(next_system.contains("Terse replies"), "{next_system}");
        assert!(
            next_system.contains("User prefers short answers"),
            "{next_system}"
        );
    }

    #[tokio::test]
    async fn memory_read_round_trips_a_written_record() {
        let dir = TempDir::new().expect("temp dir");
        let provider = ScriptedProvider::scripted(vec![
            vec![
                Ok(call("c1", 0, "memory_write", WRITE_ARGS)),
                Ok(tool_stop()),
            ],
            done_reply("saved it"),
        ]);
        let (engine, run) = engine_with_tools_at(
            &provider,
            &dir,
            registry(vec![Box::new(MemoryWrite::new(
                archive_at(&dir),
                vec!["global".to_owned(), "arc".to_owned()],
            ))]),
        );
        let (tx, _rx) = channel();
        let reply = engine
            .send_message(&run, None, "remember this", tx)
            .await
            .expect("send");
        let id = created_record(&replay_events(dir.path())[4]).id.clone();

        let tool = MemoryRead::new(archive_at(&dir));
        let read = tool
            .execute(format!(r#"{{"id":"{id}"}}"#), TurnContext::default())
            .await;

        assert!(read.ok, "{}", read.content);
        assert!(
            read.content.contains("User prefers short answers in chat."),
            "{}",
            read.content
        );
        assert!(read.content.contains(&reply.session_id), "{}", read.content);
        assert!(read.content.contains("\"active\""), "{}", read.content);
    }

    #[tokio::test]
    async fn a_supersede_turn_retires_the_record_and_the_next_index_shows_the_replacement() {
        let dir = TempDir::new().expect("temp dir");
        seed_memory_log(&dir, vec![seeded("mr-old", "Old address", "lives at X")]);
        let provider = ScriptedProvider::scripted(vec![
            vec![
                Ok(call(
                    "c1",
                    0,
                    "memory_supersede",
                    r#"{"id":"mr-old","kind":"fact","namespace":"global","title":"New address",
                        "summary":"lives at Y","body":"User moved to Y."}"#,
                )),
                Ok(tool_stop()),
            ],
            done_reply("updated"),
            done_reply("hello again"),
        ]);
        let registry = registry(vec![Box::new(MemorySupersede::new(
            archive_at(&dir),
            vec!["global".to_owned(), "arc".to_owned()],
        ))]);
        let (engine, run) = engine_with_tools_at(&provider, &dir, registry);
        let (tx, _rx) = channel();
        let reply = engine
            .send_message(&run, None, "I moved to Y", tx)
            .await
            .expect("send");
        let (tx, _rx) = channel();
        engine
            .send_message(&run, Some(&reply.session_id), "where do I live?", tx)
            .await
            .expect("second send");

        let events = replay_events(dir.path());
        let memory_event::Event::RecordSuperseded(superseded) = memory_ev(&events[5]) else {
            panic!(
                "expected RecordSuperseded before the result, got {:?}",
                events[5]
            );
        };
        assert_eq!(superseded.superseded_id, "mr-old");
        let replacement = superseded.record.as_ref().expect("record");
        assert_ne!(replacement.id, "mr-old", "the replacement gets a fresh id");
        let session_event::Event::ToolResultRecorded(result) = session_ev(&events[6]) else {
            panic!("expected the result, got {:?}", events[6]);
        };
        assert_eq!(
            result.content,
            format!("Superseded mr-old with {}.", replacement.id)
        );

        let next_system = provider.requests()[2].system.clone().expect("system");
        assert!(next_system.contains("New address"), "{next_system}");
        assert!(
            !next_system.contains("Old address"),
            "the retired record left the index: {next_system}"
        );
    }

    #[tokio::test]
    async fn superseding_an_unknown_id_is_an_error_naming_it() {
        let dir = TempDir::new().expect("temp dir");
        seed_memory_log(&dir, vec![seeded("mr-real", "Real", "exists")]);
        let tool = MemorySupersede::new(
            archive_at(&dir),
            vec!["global".to_owned(), "arc".to_owned()],
        );

        let reply = tool
            .execute(
                r#"{"id":"mr-ghost","kind":"fact","namespace":"global","title":"t","summary":"s","body":"b"}"#
                    .to_owned(),
                TurnContext::default(),
            )
            .await;

        assert!(!reply.ok);
        assert!(reply.memory_events.is_empty(), "no event for a bad target");
        assert!(reply.content.contains("mr-ghost"), "{}", reply.content);
    }

    #[tokio::test]
    async fn memory_search_answers_compact_rows_and_honors_the_namespace() {
        let dir = TempDir::new().expect("temp dir");
        seed_memory_log(
            &dir,
            vec![seeded("mr-pal", "Gruvbox", "the palette everywhere")],
        );
        let tool = MemorySearch::new(archive_at(&dir));

        let reply = tool
            .execute(r#"{"query":"palette"}"#.to_owned(), TurnContext::default())
            .await;
        assert!(reply.ok);
        assert!(reply.content.contains("mr-pal"), "{}", reply.content);
        assert!(reply.content.contains("Gruvbox"), "{}", reply.content);
        assert!(
            !reply.content.contains("in full"),
            "bodies stay out of search results: {}",
            reply.content
        );

        let reply = tool
            .execute(
                r#"{"query":"palette","namespace":"arc"}"#.to_owned(),
                TurnContext::default(),
            )
            .await;
        assert!(reply.ok);
        assert!(
            reply.content.starts_with("No memory records match"),
            "the empty reply must point at sessions_search, got: {}",
            reply.content
        );
    }

    #[tokio::test]
    async fn a_bare_date_as_of_reaches_the_archive_as_that_days_end() {
        let dir = TempDir::new().expect("temp dir");
        let same_day = chrono::DateTime::parse_from_rfc3339("2026-03-10T10:00:00Z")
            .expect("valid")
            .timestamp_micros();
        let next_day = chrono::DateTime::parse_from_rfc3339("2026-03-11T10:00:00Z")
            .expect("valid")
            .timestamp_micros();
        seed_memory_log_each(
            &dir,
            vec![
                (seeded("mr-same", "Same day", "created same day"), same_day),
                (seeded("mr-next", "Next day", "created next day"), next_day),
            ],
        );
        let tool = MemorySearch::new(archive_at(&dir));

        let reply = tool
            .execute(
                r#"{"query":"created","as_of":"2026-03-10"}"#.to_owned(),
                TurnContext::default(),
            )
            .await;

        assert!(reply.ok, "{}", reply.content);
        assert!(reply.content.contains("mr-same"), "{}", reply.content);
        assert!(
            !reply.content.contains("mr-next"),
            "a bare date means that day's end, excluding the next day's record: {}",
            reply.content
        );
    }

    fn deleted(id: &str) -> memory_event::Event {
        memory_event::Event::RecordDeleted(MemoryRecordDeleted { id: id.to_owned() })
    }

    #[tokio::test]
    async fn an_active_fingerprint_returns_its_id_instead_of_a_second_record() {
        let dir = TempDir::new().expect("temp dir");
        seed_memory_log(
            &dir,
            vec![seeded(
                "mr-terse",
                "Terse replies",
                "User prefers short answers",
            )],
        );
        let reply = MemoryWrite::new(archive_at(&dir), namespaces())
            .execute(WRITE_ARGS.to_owned(), TurnContext::default())
            .await;

        assert!(reply.ok, "{}", reply.content);
        assert_eq!(reply.content, "Already saved (id: mr-terse).");
        assert!(reply.memory_events.is_empty(), "a duplicate saves nothing");
    }

    #[tokio::test]
    async fn a_removed_fingerprint_is_refused_until_the_human_asks_to_relearn_it() {
        let dir = TempDir::new().expect("temp dir");
        seed_memory_log(
            &dir,
            vec![
                seeded("mr-terse", "Terse replies", "User prefers short answers"),
                deleted("mr-terse"),
            ],
        );
        let tool = MemoryWrite::new(archive_at(&dir), namespaces());

        let refused = tool
            .execute(WRITE_ARGS.to_owned(), TurnContext::default())
            .await;
        assert!(!refused.ok, "{}", refused.content);
        assert!(
            refused.content.contains("was removed earlier") && refused.content.contains("relearn"),
            "{}",
            refused.content
        );
        assert!(
            refused.memory_events.is_empty(),
            "a refusal appends nothing"
        );

        let relearned = tool
            .execute(
                WRITE_ARGS.replace('}', ",\"relearn\":true}"),
                TurnContext::default(),
            )
            .await;
        assert!(relearned.ok, "{}", relearned.content);
        assert_eq!(
            relearned.memory_events.len(),
            1,
            "an explicit relearn saves"
        );
    }

    #[tokio::test]
    async fn a_body_only_correction_through_supersede_is_saved() {
        let dir = TempDir::new().expect("temp dir");
        seed_memory_log(
            &dir,
            vec![seeded(
                "mr-terse",
                "Terse replies",
                "User prefers short answers",
            )],
        );
        let tool = MemorySupersede::new(archive_at(&dir), namespaces());
        let args = |body: &str| {
            format!(
                r#"{{"id":"mr-terse","kind":"fact","namespace":"global",
                    "title":"Terse replies","summary":"User prefers short answers",
                    "body":"{body}"}}"#
            )
        };

        let unchanged = tool
            .execute(
                args("User prefers short answers, in full"),
                TurnContext::default(),
            )
            .await;
        assert!(unchanged.ok, "{}", unchanged.content);
        assert_eq!(unchanged.content, "Already saved (id: mr-terse).");
        assert!(
            unchanged.memory_events.is_empty(),
            "unchanged saves nothing"
        );

        let corrected = tool
            .execute(
                args("User prefers short answers, in full, corrected"),
                TurnContext::default(),
            )
            .await;
        assert!(corrected.ok, "{}", corrected.content);
        assert_eq!(
            corrected.memory_events.len(),
            1,
            "a changed body is a real correction"
        );
    }

    #[tokio::test]
    async fn a_superseded_target_is_refused_and_points_at_its_replacement() {
        let dir = TempDir::new().expect("temp dir");
        seed_memory_log(
            &dir,
            vec![
                seeded("mr-old", "Old address", "lives at X"),
                memory_event::Event::RecordSuperseded(arc_proto::v1::MemoryRecordSuperseded {
                    superseded_id: "mr-old".to_owned(),
                    record: Some(MemoryRecord {
                        id: "mr-new".to_owned(),
                        kind: memory_record::Kind::Fact as i32,
                        namespace: "global".to_owned(),
                        title: "New address".to_owned(),
                        summary: "lives at Y".to_owned(),
                        body: "moved to Y".to_owned(),
                        links: Vec::new(),
                        provenance: None,
                        status: memory_record::Status::Active as i32,
                    }),
                }),
            ],
        );
        let tool = MemorySupersede::new(archive_at(&dir), namespaces());
        let reply = tool
            .execute(
                r#"{"id":"mr-old","kind":"fact","namespace":"global",
                    "title":"Newer address","summary":"lives at Z","body":"moved again"}"#
                    .to_owned(),
                TurnContext::default(),
            )
            .await;

        assert!(!reply.ok, "{}", reply.content);
        assert!(reply.content.contains("mr-new"), "{}", reply.content);
        assert!(reply.memory_events.is_empty());
    }

    fn namespaces() -> Vec<String> {
        vec!["global".to_owned(), "arc".to_owned()]
    }

    #[tokio::test]
    async fn the_serving_snapshot_refuses_a_namespace_its_tool_still_offers() {
        let dir = TempDir::new().expect("temp dir");
        let tool = MemoryWrite::new(archive_at(&dir), namespaces());
        let serving = TurnContext {
            namespaces: Some(std::sync::Arc::new(vec!["global".to_owned()])),
            ..TurnContext::default()
        };
        let args = || {
            r#"{"kind":"fact","namespace":"arc","title":"t","summary":"s","body":"b"}"#.to_owned()
        };

        let stale = tool.execute(args(), serving).await;
        assert!(!stale.ok, "{}", stale.content);
        assert!(
            stale.content.contains("unknown namespace \"arc\""),
            "{}",
            stale.content
        );
        assert!(stale.memory_events.is_empty());

        let current = tool.execute(args(), TurnContext::default()).await;
        assert!(current.ok, "{}", current.content);
        assert_eq!(current.memory_events.len(), 1);
    }
}
