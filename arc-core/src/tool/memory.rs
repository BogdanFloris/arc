use std::sync::Arc;

use futures::future::BoxFuture;
use serde::Deserialize;

use super::{Tool, ToolDefinition, ToolReply, ToolSource, TurnContext};
use crate::projection::Reader;

pub struct MemoryRead(pub Arc<Reader>);

#[derive(Deserialize)]
struct Args {
    id: String,
}

impl Tool for MemoryRead {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: "memory_read".into(),
            description: "Read one active record by id from the memory index.".into(),
            parameters: serde_json::json!({"type":"object", "properties":{"id":{"type":"string"}}, "required":["id"]}),
        }
    }

    fn source(&self) -> ToolSource {
        ToolSource::Builtin
    }

    fn execute(&self, arguments: String, _: TurnContext) -> BoxFuture<'_, ToolReply> {
        Box::pin(async move {
            let Ok(args) = serde_json::from_str::<Args>(&arguments) else {
                return ToolReply::error("Expected a memory record id.".into());
            };
            match self.0.memory_read(&args.id) {
                Ok(Some(record)) => ToolReply::ok(record),
                Ok(None) => ToolReply::error("No such active record.".into()),
                Err(error) => ToolReply::error(error.to_string()),
            }
        })
    }
}
