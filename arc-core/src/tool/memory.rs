use std::sync::{Arc, Mutex};

use arc_proto::v1::{
    MemoryEvent, MemoryRecord, MemoryRecordCreated, MemoryRecordDeleted, MemoryRecordUpdated,
    Provenance, ProvenanceEntry, Source, event, memory_event, memory_record,
};
use futures::future::BoxFuture;
use serde::Deserialize;
use serde_json::json;

use super::{Registry, Tool, ToolDefinition, ToolReply, ToolSource, TurnContext};
use crate::store::{Store, now_ts};

pub(crate) const TOPIC: &str = "arc:markdown";

#[derive(Clone, Copy)]
enum Operation {
    Read,
    Write,
    Delete,
}

struct MemoryTool {
    op: Operation,
    store: Arc<Mutex<Store>>,
}

pub(crate) fn register(registry: &mut Registry, store: &Arc<Mutex<Store>>) {
    for op in [Operation::Read, Operation::Write, Operation::Delete] {
        registry.register(Box::new(MemoryTool {
            op,
            store: Arc::clone(store),
        }));
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Read {
    id: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Write {
    id: String,
    summary: String,
    body: String,
    revision: Option<u64>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Delete {
    id: String,
    revision: u64,
}

impl Tool for MemoryTool {
    fn definition(&self) -> ToolDefinition {
        let id = json!({"type":"string"});
        let revision = json!({"type":"integer", "minimum":0});
        let (name, description, properties, required) = match self.op {
            Operation::Read => (
                "memory_read",
                "Read an active Markdown topic by path or a read-only legacy record by id.",
                json!({"id":id}),
                vec!["id"],
            ),
            Operation::Write => (
                "memory_write",
                "Save a topic by relative path like learning/music.md (lowercase slug). Supply a short one-line summary and the complete Markdown body (24 KiB max). Omit revision to create; to replace, read first and pass its revision. Never store secrets.",
                json!({"id":id,"summary":{"type":"string"},"body":{"type":"string"},"revision":revision}),
                vec!["id", "summary", "body"],
            ),
            Operation::Delete => (
                "memory_delete",
                "Retire a whole Markdown topic using its path and revision from memory_read. History is preserved. To forget one detail, revise the topic instead.",
                json!({"id":id,"revision":revision}),
                vec!["id", "revision"],
            ),
        };
        ToolDefinition {
            name: name.into(),
            description: description.into(),
            parameters: json!({"type":"object","properties":properties,"required":required,"additionalProperties":false}),
        }
    }

    fn source(&self) -> ToolSource {
        ToolSource::Builtin
    }

    fn execute(&self, arguments: String, ctx: TurnContext) -> BoxFuture<'_, ToolReply> {
        Box::pin(async move {
            self.apply(&arguments, &ctx.session_id)
                .map_or_else(ToolReply::error, ToolReply::ok)
        })
    }
}

impl MemoryTool {
    fn apply(&self, args: &str, session_id: &str) -> Result<String, String> {
        let invalid = |_| "Invalid memory tool arguments.".to_owned();
        // Check the revision and append under the same lock, even across sessions.
        let mut store = self.store.lock().expect("store lock poisoned");
        match self.op {
            Operation::Read => {
                let Read { id } = serde_json::from_str(args).map_err(invalid)?;
                store
                    .projection()
                    .memory_read(&id)
                    .map_err(|e| e.to_string())?
                    .ok_or_else(|| "No such active record.".into())
            }
            Operation::Write => {
                let input: Write = serde_json::from_str(args).map_err(invalid)?;
                write(&mut store, input, session_id)
            }
            Operation::Delete => {
                let Delete { id, revision } = serde_json::from_str(args).map_err(invalid)?;
                delete(&mut store, id, revision)
            }
        }
    }
}

fn check_revision(store: &Store, id: &str, expected: Option<u64>) -> Result<(), String> {
    let current = store
        .projection()
        .memory_version(id)
        .map_err(|e| e.to_string())?;
    match current {
        None if expected.is_none() => Ok(()),
        Some((true, version)) if Some(version) == expected => Ok(()),
        Some((false, _)) => Err("Legacy and inactive records are read-only.".into()),
        _ => Err("Topic changed, already exists or was retired. Read again before editing.".into()),
    }
}

#[tracing::instrument(name = "memory.write", skip_all)]
fn write(store: &mut Store, input: Write, session_id: &str) -> Result<String, String> {
    let Write {
        id,
        summary,
        body,
        revision,
    } = input;
    let valid_path = id.len() <= 160
        && id.strip_suffix(".md").is_some_and(|stem| {
            stem.split('/').all(|part| {
                !part.is_empty()
                    && part.bytes().all(|c| {
                        c.is_ascii_lowercase() || c.is_ascii_digit() || c == b'-' || c == b'_'
                    })
            })
        });
    if !valid_path {
        return Err("Use a relative slug path such as learning/music.md.".into());
    }
    let summary = summary.trim();
    if summary.is_empty() || summary.chars().count() > 200 || summary.chars().any(char::is_control)
    {
        return Err("Supply a single-line summary of at most 200 characters.".into());
    }
    if body.trim().is_empty() || body.len() > 24 * 1024 || body.contains('\0') {
        return Err("Supply a non-empty Markdown body of at most 24 KiB.".into());
    }
    check_revision(store, &id, revision)?;
    let title = body
        .trim_start()
        .lines()
        .next()
        .and_then(|line| line.strip_prefix("# "))
        .map(str::trim)
        .filter(|s| {
            !s.is_empty()
                && s.len() <= 120
                && !s.contains(['[', ']'])
                && !s.chars().any(char::is_control)
        })
        .unwrap_or(&id)
        .to_owned();
    let ts = now_ts();
    let record = Some(MemoryRecord {
        id,
        namespace: TOPIC.into(),
        title,
        summary: summary.into(),
        body,
        status: memory_record::Status::Active as i32,
        provenance: Some(Provenance {
            entries: vec![ProvenanceEntry {
                session_id: session_id.into(),
                ts: Some(ts),
            }],
        }),
        ..Default::default()
    });
    let change = if revision.is_some() {
        memory_event::Event::RecordUpdated(MemoryRecordUpdated { record })
    } else {
        memory_event::Event::RecordCreated(MemoryRecordCreated { record })
    };
    let seq = store
        .append(
            Source::Model,
            Some(ts),
            event::Payload::Memory(MemoryEvent {
                event: Some(change),
            }),
        )
        .map_err(|e| e.to_string())?;
    Ok(format!("Saved. Revision: {seq}"))
}

#[tracing::instrument(name = "memory.delete", skip_all)]
fn delete(store: &mut Store, id: String, revision: u64) -> Result<String, String> {
    check_revision(store, &id, Some(revision))?;
    let change = memory_event::Event::RecordDeleted(MemoryRecordDeleted { id });
    store
        .append(
            Source::Model,
            Some(now_ts()),
            event::Payload::Memory(MemoryEvent {
                event: Some(change),
            }),
        )
        .map_err(|e| e.to_string())?;
    Ok("Retired from active memory. Archive history is unchanged.".into())
}
