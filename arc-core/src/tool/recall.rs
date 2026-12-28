use super::{Registry, Tool, ToolDefinition, ToolReply, ToolSource, TurnContext};
use crate::store::Store;
use chrono::NaiveDate;
use futures::future::BoxFuture;
use serde::Deserialize;
use serde_json::json;
use std::sync::{Arc, Mutex};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Search {
    query: String,
    role: Option<String>,
    cwd: Option<String>,
    from: Option<String>,
    to: Option<String>,
    limit: Option<u8>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Read {
    session_id: String,
    around: Option<i64>,
    limit: Option<u8>,
}

enum Operation {
    Search,
    Read,
}
struct Recall {
    op: Operation,
    store: Arc<Mutex<Store>>,
}

pub(crate) fn register(registry: &mut Registry, store: &Arc<Mutex<Store>>) {
    for op in [Operation::Search, Operation::Read] {
        registry.register(Box::new(Recall {
            op,
            store: Arc::clone(store),
        }));
    }
}

fn date(value: Option<String>) -> Result<Option<i64>, String> {
    value
        .map(|s| {
            NaiveDate::parse_from_str(&s, "%Y-%m-%d")
                .map(|d| {
                    d.and_time(chrono::NaiveTime::MIN)
                        .and_utc()
                        .timestamp_micros()
                })
                .map_err(|_| "Expected YYYY-MM-DD".to_owned())
        })
        .transpose()
}

impl Tool for Recall {
    fn definition(&self) -> ToolDefinition {
        let limit = json!({"type":"integer","minimum":1,"maximum":20});
        let text = json!({"type":"string"});
        let (name, description, properties, required) = match self.op {
            Operation::Search => (
                "session_search",
                "Find historical user and assistant messages containing all query words, newest first. Optional exact cwd and UTC dates (YYYY-MM-DD, from inclusive, to exclusive). Default 10 hits.",
                json!({"query":text,"role":{"type":"string","enum":["user","assistant"]},"cwd":text,"from":text,"to":text,"limit":limit}),
                "query",
            ),
            Operation::Read => (
                "session_read",
                "Read recent historical messages or context around an event seq from session_search, in chronological order. Default 10 messages. Long messages are excerpted.",
                json!({"session_id":text,"around":{"type":"integer","minimum":0},"limit":limit}),
                "session_id",
            ),
        };
        ToolDefinition {
            name: name.into(),
            description: description.into(),
            parameters: json!({"type":"object","properties":properties,"required":[required],"additionalProperties":false}),
        }
    }
    fn source(&self) -> ToolSource {
        ToolSource::Builtin
    }
    fn execute(&self, arguments: String, _ctx: TurnContext) -> BoxFuture<'_, ToolReply> {
        Box::pin(async move {
            self.apply(&arguments)
                .map_or_else(ToolReply::error, ToolReply::ok)
        })
    }
}

impl Recall {
    fn apply(&self, args: &str) -> Result<String, String> {
        let invalid = |_| "Invalid session recall arguments".to_owned();
        let limit = |n: Option<u8>| n.unwrap_or(10).clamp(1, 20);
        let store = self.store.lock().expect("store lock poisoned");
        let db = store.projection();
        match self.op {
            Operation::Search => {
                let Search {
                    query,
                    role,
                    cwd,
                    from,
                    to,
                    limit: n,
                } = serde_json::from_str(args).map_err(invalid)?;
                if query.trim().is_empty() || query.len() > 512 {
                    return Err("Supply 1–512 bytes of search terms".into());
                }
                let terms = query
                    .split_whitespace()
                    .map(|s| format!("\"{}\"", s.replace('"', "\"\"")))
                    .collect::<Vec<_>>()
                    .join(" AND ");
                db.search_sessions(
                    &terms,
                    role.as_deref(),
                    cwd.as_deref(),
                    date(from)?,
                    date(to)?,
                    limit(n),
                )
            }
            Operation::Read => {
                let Read {
                    session_id,
                    around,
                    limit: n,
                } = serde_json::from_str(args).map_err(invalid)?;
                db.read_session(&session_id, around, limit(n))
            }
        }
        .map_err(|e| e.to_string())
    }
}
