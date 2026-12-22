use std::collections::BTreeMap;

use serde::Deserialize;

use crate::provider::stream::{Deltas, FrameParser};
use crate::provider::{CompletionDelta, Error, Stop, ToolCall, Usage};

#[derive(Default)]
pub(super) struct Parser {
    building: BTreeMap<u32, Building>,
    finished: Vec<ToolCall>,
    reasoning: Option<Vec<u8>>,
    encrypted_reasoning: u32,
    text_parts: BTreeMap<(u32, u32), TextPart>,
}

const WEB_SEARCH: &str = "web_search";
const CUSTOM_INPUT: &str = super::CUSTOM_INPUT;

impl FrameParser for Parser {
    const PROVIDER: &'static str = "codex";

    fn frame(&mut self, payload: &str) -> Result<Deltas, Error> {
        let event: Event = serde_json::from_str(payload).map_err(|source| {
            Error::MalformedStream(format!(
                "the endpoint sent a frame that is not a response event: {source}: {}",
                crate::provider::snippet(payload)
            ))
        })?;
        let mut items = Vec::new();
        match event.kind.as_str() {
            "response.output_item.added" => {
                let item = event
                    .item
                    .ok_or_else(|| malformed("output_item.added", payload))?;
                match item.kind() {
                    "function_call" | "custom_tool_call" => {
                        let index = event.output_index.unwrap_or_default();
                        let custom = item.kind() == "custom_tool_call";
                        self.building.insert(
                            index,
                            Building {
                                call_id: item.get("call_id").unwrap_or_default(),
                                name: item.get("name").unwrap_or_default(),
                                arguments: item
                                    .get(if custom { "input" } else { "arguments" })
                                    .unwrap_or_default(),
                            },
                        );
                    }
                    "web_search_call" => items.push(CompletionDelta::ServerCall {
                        name: WEB_SEARCH.to_owned(),
                        payload_json: item.0.to_string(),
                    }),
                    _ => {}
                }
            }
            "response.function_call_arguments.delta" | "response.custom_tool_call_input.delta" => {
                let index = event.output_index.unwrap_or_default();
                let Some(building) = self.building.get_mut(&index) else {
                    return Err(Error::MalformedStream(format!(
                        "the endpoint continued a tool call at output index {index} that never opened"
                    )));
                };
                building
                    .arguments
                    .push_str(event.delta.as_deref().unwrap_or_default());
            }
            "response.function_call_arguments.done" | "response.custom_tool_call_input.done" => {
                let index = event.output_index.unwrap_or_default();
                if let (Some(building), Some(arguments)) = (
                    self.building.get_mut(&index),
                    event.arguments.or(event.input),
                ) {
                    building.arguments = arguments;
                }
            }
            "response.output_item.done" => {
                let item = event
                    .item
                    .ok_or_else(|| malformed("output_item.done", payload))?;
                match item.kind() {
                    "custom_tool_call" => {
                        let index = event.output_index.unwrap_or_default();
                        let building = self.building.remove(&index).unwrap_or_default();
                        let input = item.get("input").unwrap_or(building.arguments);
                        let position = u32::try_from(self.finished.len()).unwrap_or(u32::MAX);
                        self.finished.push(ToolCall {
                            id: item.get("call_id").unwrap_or(building.call_id),
                            index: position,
                            name: item.get("name").unwrap_or(building.name),
                            arguments: serde_json::json!({ CUSTOM_INPUT: input }).to_string(),
                            provider_roundtrip: Vec::new(),
                        });
                    }
                    "function_call" => {
                        let index = event.output_index.unwrap_or_default();
                        let building = self.building.remove(&index).unwrap_or_default();
                        let arguments = item.get("arguments").unwrap_or(building.arguments);
                        let name = item.get("name").unwrap_or(building.name);
                        if !matches!(
                            serde_json::from_str::<serde_json::Value>(&arguments),
                            Ok(serde_json::Value::Object(_))
                        ) {
                            return Err(Error::MalformedStream(format!(
                                "the endpoint's arguments for tool call `{name}` are not a JSON object: {}",
                                crate::provider::snippet(&arguments)
                            )));
                        }
                        let position = u32::try_from(self.finished.len()).unwrap_or(u32::MAX);
                        self.finished.push(ToolCall {
                            id: item.get("call_id").unwrap_or(building.call_id),
                            index: position,
                            name,
                            arguments,
                            provider_roundtrip: Vec::new(),
                        });
                    }
                    "reasoning" if item.0.get("encrypted_content").is_some() => {
                        self.encrypted_reasoning += 1;
                        self.reasoning = Some(item.0.to_string().into_bytes());
                    }
                    "web_search_call" => items.push(CompletionDelta::ServerResponse {
                        name: WEB_SEARCH.to_owned(),
                        payload_json: item.0.to_string(),
                    }),
                    "message" => {
                        self.message(event.output_index.unwrap_or_default(), &item);
                    }
                    _ => {}
                }
            }
            "response.output_text.delta" => {
                if let Some(delta) = event.delta.filter(|it| !it.is_empty()) {
                    let part = self
                        .text_parts
                        .entry((
                            event.output_index.unwrap_or_default(),
                            event.content_index.unwrap_or_default(),
                        ))
                        .or_default();
                    if part.first_astral.is_none() {
                        part.first_astral = delta
                            .chars()
                            .position(|character| u32::from(character) > 0xffff)
                            .map(|index| part.text_chars + index as u64);
                    }
                    part.text_chars += delta.chars().count() as u64;
                    items.push(CompletionDelta::Text(delta));
                }
            }
            "response.output_text.annotation.added" => {
                if let Some(annotation) = event.annotation {
                    self.text_parts
                        .entry((
                            event.output_index.unwrap_or_default(),
                            event.content_index.unwrap_or_default(),
                        ))
                        .or_default()
                        .annotate(annotation);
                }
            }
            "response.content_part.done" => {
                if let Some(part) = event.part {
                    self.part(
                        event.output_index.unwrap_or_default(),
                        event.content_index.unwrap_or_default(),
                        &part,
                    );
                }
            }
            "response.reasoning_summary_text.delta" | "response.reasoning_text.delta" => {
                if let Some(delta) = event.delta.filter(|it| !it.is_empty()) {
                    items.push(CompletionDelta::Reasoning(delta));
                }
            }
            "response.reasoning_summary_part.done" => {
                items.push(CompletionDelta::Reasoning("\n\n".to_owned()));
            }
            "response.completed" | "response.done" | "response.incomplete" => {
                let response = event.response.unwrap_or_default();
                for (index, item) in response.output.iter().enumerate() {
                    self.message(u32::try_from(index).unwrap_or(u32::MAX), item);
                }
                let usage = response.usage.map(|usage| {
                    if usage.input_tokens_details.cached_tokens > 0 {
                        tracing::info!(
                            counter.cached_tokens = usage.input_tokens_details.cached_tokens,
                            counter.prompt_tokens = usage.input_tokens,
                            "prompt cache hit"
                        );
                    }
                    Usage {
                        input_tokens: usage.input_tokens,
                        output_tokens: usage.output_tokens,
                    }
                });
                let reasoning = self.reasoning.take().unwrap_or_default();
                let encrypted = std::mem::take(&mut self.encrypted_reasoning);
                if encrypted > 1 {
                    tracing::warn!(
                        count = encrypted,
                        "the response carried several encrypted reasoning items; replay uses the last"
                    );
                }
                let calls: Vec<CompletionDelta> = std::mem::take(&mut self.finished)
                    .into_iter()
                    .map(|mut call| {
                        call.provider_roundtrip.clone_from(&reasoning);
                        CompletionDelta::ToolCall(call)
                    })
                    .collect();
                let stop = if event.kind == "response.incomplete"
                    || response.status.as_deref() == Some("incomplete")
                    || response.incomplete_details.is_some()
                {
                    match response
                        .incomplete_details
                        .and_then(|details| details.reason)
                        .as_deref()
                    {
                        Some("max_output_tokens") => Stop::Truncated,
                        Some("content_filter") => Stop::Filtered,
                        _ => Stop::Incomplete,
                    }
                } else {
                    match response.status.as_deref() {
                        Some("completed") | None if !calls.is_empty() => Stop::ToolCalls,
                        Some("completed") | None => Stop::EndTurn,
                        _ => Stop::Incomplete,
                    }
                };
                let citations = self.citations();
                if !citations.is_empty() {
                    items.push(CompletionDelta::Grounding(
                        serde_json::json!({ "annotations": citations }).to_string(),
                    ));
                }
                items.extend(calls);
                return Ok(Deltas {
                    items,
                    usage,
                    finished: Some(stop),
                });
            }
            "response.failed" | "error" => {
                let mut error = event
                    .response
                    .and_then(|r| r.error)
                    .or(event.error)
                    .unwrap_or_default();
                error.code = error.code.or(event.code);
                error.message = error.message.or(event.message);
                error.resets_at = error.resets_at.or(event.resets_at);
                if error.code.as_deref().is_none_or(str::is_empty)
                    && error.message.as_deref().is_none_or(str::is_empty)
                {
                    error.message =
                        Some(format!("Codex sent {} without error details", event.kind));
                }
                return Err(refusal(error));
            }
            _ => {}
        }
        Ok(Deltas {
            items,
            usage: None,
            finished: None,
        })
    }
}

impl Parser {
    fn message(&mut self, output_index: u32, item: &Item) {
        if item.kind() != "message" {
            return;
        }
        if let Some(parts) = item.0["content"].as_array() {
            for (index, part) in parts.iter().enumerate() {
                self.part(output_index, u32::try_from(index).unwrap_or(u32::MAX), part);
            }
        }
    }

    fn part(&mut self, output_index: u32, content_index: u32, part: &serde_json::Value) {
        if part["type"] != "output_text" {
            return;
        }
        let text = self
            .text_parts
            .entry((output_index, content_index))
            .or_default();
        if let Some(annotations) = part["annotations"].as_array() {
            for annotation in annotations {
                text.annotate(annotation.clone());
            }
        }
    }

    fn citations(&mut self) -> Vec<serde_json::Value> {
        let mut offset = 0;
        let mut citations = Vec::new();
        for ((_, content_index), part) in std::mem::take(&mut self.text_parts) {
            let length = part.text_chars;
            for mut annotation in part.annotations {
                let start = annotation["start_index"].as_u64();
                let end = annotation["end_index"].as_u64();
                if let (Some(start), Some(end)) = (start, end) {
                    // Unproven offset conventions must not create incorrect links.
                    if start > end
                        || end > length
                        || content_index != 0
                        || part.first_astral.is_some_and(|index| index < end)
                    {
                        if let Some(fields) = annotation.as_object_mut() {
                            fields.remove("start_index");
                            fields.remove("end_index");
                        }
                    } else {
                        annotation["start_index"] = (offset + start).into();
                        annotation["end_index"] = (offset + end).into();
                    }
                }
                citations.push(annotation);
            }
            offset += length;
        }
        citations
    }
}

#[derive(Default)]
struct TextPart {
    text_chars: u64,
    first_astral: Option<u64>,
    annotations: Vec<serde_json::Value>,
}

impl TextPart {
    fn annotate(&mut self, annotation: serde_json::Value) {
        if annotation["type"] == "url_citation"
            && !self.annotations.iter().any(|seen| {
                [
                    "url",
                    "start_index",
                    "end_index",
                    "citation_id",
                    "ref_id",
                    "ref",
                    "source_id",
                    "marker",
                    "id",
                ]
                .iter()
                .all(|key| seen[key] == annotation[key])
            })
        {
            self.annotations.push(annotation);
        }
    }
}

fn malformed(what: &str, payload: &str) -> Error {
    Error::MalformedStream(format!(
        "the endpoint's {what} event has no item: {}",
        crate::provider::snippet(payload)
    ))
}

fn refusal(error: ErrorJson) -> Error {
    let code = error.code.unwrap_or_default();
    let message = error.message.unwrap_or_default();
    let detail = if message.is_empty() {
        code.clone()
    } else if code.is_empty() {
        message
    } else {
        format!("{code}: {message}")
    };
    if matches!(
        code.as_str(),
        "usage_limit_reached" | "usage_not_included" | "rate_limit_exceeded"
    ) {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or_default();
        return Error::RateLimited {
            retry_after: error.resets_at.map(|at| at.saturating_sub(now)),
            detail,
        };
    }
    Error::Refused(detail)
}

#[derive(Default)]
struct Building {
    call_id: String,
    name: String,
    arguments: String,
}

#[derive(Deserialize)]
struct Event {
    #[serde(rename = "type")]
    kind: String,
    output_index: Option<u32>,
    content_index: Option<u32>,
    delta: Option<String>,
    arguments: Option<String>,
    input: Option<String>,
    item: Option<Item>,
    part: Option<serde_json::Value>,
    annotation: Option<serde_json::Value>,
    response: Option<ResponseJson>,
    error: Option<ErrorJson>,
    resets_at: Option<u64>,
    code: Option<String>,
    message: Option<String>,
}

// kept whole: a reasoning item is replayed byte-for-byte as the backend sent it
#[derive(Deserialize)]
struct Item(serde_json::Value);

impl Item {
    fn kind(&self) -> &str {
        self.0["type"].as_str().unwrap_or_default()
    }

    fn get(&self, field: &str) -> Option<String> {
        self.0
            .get(field)
            .map(|value| value.as_str().unwrap_or_default().to_owned())
    }
}

#[derive(Default, Deserialize)]
struct ResponseJson {
    status: Option<String>,
    usage: Option<UsageJson>,
    error: Option<ErrorJson>,
    incomplete_details: Option<IncompleteDetails>,
    #[serde(default)]
    output: Vec<Item>,
}

#[derive(Deserialize)]
struct IncompleteDetails {
    reason: Option<String>,
}

#[derive(Default, Deserialize)]
struct ErrorJson {
    code: Option<String>,
    message: Option<String>,
    resets_at: Option<u64>,
}

#[derive(Deserialize)]
struct UsageJson {
    #[serde(default)]
    input_tokens: u32,
    #[serde(default)]
    output_tokens: u32,
    #[serde(default)]
    input_tokens_details: InputTokensDetails,
}

#[derive(Default, Deserialize)]
struct InputTokensDetails {
    #[serde(default)]
    cached_tokens: u32,
}

#[cfg(test)]
mod tests {
    use futures::{StreamExt, stream};
    use serde_json::{Value, json};
    use tracing::Span;

    use super::Parser;
    use crate::provider::stream::{DeltaStream, FrameParser};
    use crate::provider::{CompletionDelta, Error, Stop, Usage};
    use crate::testkit::WarningCapture;

    fn sse(events: &[Value]) -> Vec<u8> {
        let mut out = String::new();
        for event in events {
            out.push_str("event: ");
            out.push_str(event["type"].as_str().unwrap());
            out.push_str("\ndata: ");
            out.push_str(&event.to_string());
            out.push_str("\n\n");
        }
        out.into_bytes()
    }

    async fn deltas(chunks: Vec<Vec<u8>>) -> Vec<Result<CompletionDelta, Error>> {
        let bytes = stream::iter(chunks.into_iter().map(Ok::<Vec<u8>, reqwest::Error>));
        DeltaStream::new(bytes, Parser::default(), Span::none())
            .collect()
            .await
    }

    async fn ok(chunks: Vec<Vec<u8>>) -> Vec<CompletionDelta> {
        deltas(chunks)
            .await
            .into_iter()
            .collect::<Result<_, _>>()
            .expect("stream should not fail")
    }

    fn completed(input: u32, output: u32, cached: u32) -> Value {
        json!({
            "type": "response.completed",
            "response": {
                "id": "resp_1",
                "status": "completed",
                "usage": {
                    "input_tokens": input,
                    "output_tokens": output,
                    "input_tokens_details": {"cached_tokens": cached},
                },
            },
        })
    }

    fn text_turn() -> Vec<Value> {
        vec![
            json!({"type": "response.created", "response": {"id": "resp_1"}}),
            json!({"type": "response.output_item.added", "output_index": 0,
                   "item": {"type": "reasoning", "id": "rs_1", "summary": []}}),
            json!({"type": "response.reasoning_summary_text.delta", "output_index": 0, "delta": "thinking"}),
            json!({"type": "response.output_item.done", "output_index": 0,
                   "item": {"type": "reasoning", "id": "rs_1", "summary": [], "encrypted_content": "enc"}}),
            json!({"type": "response.output_item.added", "output_index": 1,
                   "item": {"type": "message", "id": "msg_1", "role": "assistant", "content": []}}),
            json!({"type": "response.output_text.delta", "output_index": 1, "delta": "Hello"}),
            json!({"type": "response.output_text.delta", "output_index": 1, "delta": " arc"}),
            json!({"type": "response.output_text.done", "output_index": 1, "text": "Hello arc"}),
            json!({"type": "response.output_item.done", "output_index": 1,
                   "item": {"type": "message", "id": "msg_1", "role": "assistant",
                            "content": [{"type": "output_text", "text": "Hello arc"}]}}),
            completed(17, 7, 12),
        ]
    }

    #[tokio::test]
    async fn a_text_turn_decodes_to_reasoning_text_and_usage() {
        let seen = ok(vec![sse(&text_turn())]).await;

        assert_eq!(
            seen,
            [
                CompletionDelta::Reasoning("thinking".to_owned()),
                CompletionDelta::Text("Hello".to_owned()),
                CompletionDelta::Text(" arc".to_owned()),
                CompletionDelta::Done {
                    usage: Usage {
                        input_tokens: 17,
                        output_tokens: 7,
                    },
                    stop: Stop::EndTurn,
                },
            ]
        );
    }

    #[tokio::test]
    async fn incomplete_responses_preserve_their_reason_and_usage() {
        for event_type in ["response.incomplete", "response.done", "response.completed"] {
            for (reason, stop) in [
                (Some("max_output_tokens"), Stop::Truncated),
                (Some("content_filter"), Stop::Filtered),
                (Some("unknown"), Stop::Incomplete),
                (None, Stop::Incomplete),
            ] {
                for measured in [false, true] {
                    let mut events = text_turn();
                    events.pop();
                    let mut response = json!({"status": "incomplete"});
                    if let Some(reason) = reason {
                        response["incomplete_details"] = json!({"reason": reason});
                    }
                    if measured {
                        response["usage"] = completed(17, 7, 0)["response"]["usage"].clone();
                    }
                    events.push(json!({"type": event_type, "response": response}));
                    let seen = ok(vec![sse(&events)]).await;
                    assert_eq!(
                        seen.last(),
                        Some(&if measured {
                            CompletionDelta::Done {
                                usage: Usage {
                                    input_tokens: 17,
                                    output_tokens: 7,
                                },
                                stop,
                            }
                        } else {
                            CompletionDelta::UnmeasuredDone { stop }
                        }),
                        "{event_type}, {reason:?}, measured={measured}"
                    );
                    assert!(seen.contains(&CompletionDelta::Text("Hello".to_owned())));
                }
            }
        }
    }

    #[tokio::test]
    async fn an_incomplete_event_without_details_is_not_completed() {
        let seen = ok(vec![sse(&[json!({"type": "response.incomplete"})])]).await;
        assert_eq!(
            seen,
            [CompletionDelta::UnmeasuredDone {
                stop: Stop::Incomplete
            }]
        );
    }

    #[tokio::test]
    async fn calls_do_not_override_an_incomplete_response() {
        let mut events = tool_turn();
        events.pop();
        events.push(json!({"type": "response.incomplete", "response": {
            "incomplete_details": {"reason": "max_output_tokens"},
        }}));
        let seen = ok(vec![sse(&events)]).await;
        assert_eq!(
            seen.last(),
            Some(&CompletionDelta::UnmeasuredDone {
                stop: Stop::Truncated
            })
        );
        assert!(
            seen.iter()
                .any(|delta| matches!(delta, CompletionDelta::ToolCall(_)))
        );
    }

    fn tool_turn() -> Vec<Value> {
        vec![
            json!({"type": "response.output_item.added", "output_index": 0,
                   "item": {"type": "reasoning", "id": "rs_9", "summary": []}}),
            json!({"type": "response.output_item.done", "output_index": 0,
                   "item": {"type": "reasoning", "id": "rs_9", "summary": [], "encrypted_content": "ENC9"}}),
            json!({"type": "response.output_item.added", "output_index": 1,
                   "item": {"type": "function_call", "id": "fc_1", "call_id": "call_a",
                            "name": "get_time", "arguments": ""}}),
            json!({"type": "response.function_call_arguments.delta", "output_index": 1, "delta": "{\"zone\":"}),
            json!({"type": "response.function_call_arguments.delta", "output_index": 1, "delta": " \"UTC\"}"}),
            json!({"type": "response.function_call_arguments.done", "output_index": 1, "arguments": "{\"zone\": \"UTC\"}"}),
            json!({"type": "response.output_item.done", "output_index": 1,
                   "item": {"type": "function_call", "id": "fc_1", "call_id": "call_a",
                            "name": "get_time", "arguments": "{\"zone\": \"UTC\"}"}}),
            json!({"type": "response.output_item.added", "output_index": 2,
                   "item": {"type": "function_call", "id": "fc_2", "call_id": "call_b",
                            "name": "read", "arguments": ""}}),
            json!({"type": "response.output_item.done", "output_index": 2,
                   "item": {"type": "function_call", "id": "fc_2", "call_id": "call_b",
                            "name": "read", "arguments": "{\"path\": \"a.rs\"}"}}),
            completed(40, 9, 0),
        ]
    }

    #[tokio::test]
    async fn tool_calls_arrive_whole_at_the_end_carrying_the_reasoning_item() {
        let seen = ok(vec![sse(&tool_turn())]).await;

        let [
            CompletionDelta::ToolCall(first),
            CompletionDelta::ToolCall(second),
            done,
        ] = seen.as_slice()
        else {
            panic!("expected two calls and a done, got {seen:?}");
        };
        assert_eq!(
            (first.id.as_str(), first.index, first.name.as_str()),
            ("call_a", 0, "get_time")
        );
        assert_eq!(first.arguments, r#"{"zone": "UTC"}"#);
        assert_eq!(
            (second.id.as_str(), second.index, second.name.as_str()),
            ("call_b", 1, "read")
        );
        let replay: Value = serde_json::from_slice(&first.provider_roundtrip).expect("json");
        assert_eq!(replay["type"], "reasoning");
        assert_eq!(replay["id"], "rs_9");
        assert_eq!(replay["encrypted_content"], "ENC9");
        assert_eq!(first.provider_roundtrip, second.provider_roundtrip);
        assert_eq!(
            *done,
            CompletionDelta::Done {
                usage: Usage {
                    input_tokens: 40,
                    output_tokens: 9,
                },
                stop: Stop::ToolCalls,
            }
        );
    }

    #[tokio::test]
    async fn a_web_search_arrives_as_a_server_call_its_response_and_grounding() {
        let events = vec![
            json!({"type": "response.output_item.added", "output_index": 0,
                   "item": {"type": "web_search_call", "id": "ws_1", "status": "in_progress"}}),
            json!({"type": "response.web_search_call.searching", "output_index": 0, "item_id": "ws_1"}),
            json!({"type": "response.output_item.done", "output_index": 0,
                   "item": {"type": "web_search_call", "id": "ws_1", "status": "completed",
                            "action": {"type": "search", "query": "arc daemon"}}}),
            json!({"type": "response.output_item.added", "output_index": 1,
                   "item": {"type": "message", "id": "msg_1", "role": "assistant", "content": []}}),
            json!({"type": "response.output_text.delta", "output_index": 1, "delta": "It is a daemon."}),
            json!({"type": "response.output_item.done", "output_index": 1,
            "item": {"type": "message", "id": "msg_1", "role": "assistant", "content": [{
                "type": "output_text", "text": "It is a daemon.",
                "annotations": [
                    {"type": "url_citation", "url": "https://a.example/x", "title": "A", "start_index": 0, "end_index": 5},
                    {"type": "url_citation", "url": "https://a.example/x", "title": "A again", "start_index": 6, "end_index": 9},
                    {"type": "url_citation", "url": "https://b.example/y", "title": "B", "start_index": 10, "end_index": 14},
                ]}]}}),
            completed(30, 8, 0),
        ];

        let seen = ok(vec![sse(&events)]).await;

        let [
            CompletionDelta::ServerCall {
                name: call_name,
                payload_json: call,
            },
            CompletionDelta::ServerResponse {
                name: response_name,
                payload_json: response,
            },
            CompletionDelta::Text(text),
            CompletionDelta::Grounding(grounding),
            CompletionDelta::Done {
                stop: Stop::EndTurn,
                ..
            },
        ] = seen.as_slice()
        else {
            panic!("{seen:?}");
        };
        assert_eq!(
            (call_name.as_str(), response_name.as_str()),
            ("web_search", "web_search")
        );
        assert!(call.contains("in_progress"), "{call}");
        assert!(response.contains("arc daemon"), "{response}");
        assert_eq!(text, "It is a daemon.");
        let grounding: Value = serde_json::from_str(grounding).expect("json");
        let urls: Vec<&str> = grounding["annotations"]
            .as_array()
            .unwrap()
            .iter()
            .map(|a| a["url"].as_str().unwrap())
            .collect();
        assert_eq!(
            urls,
            [
                "https://a.example/x",
                "https://a.example/x",
                "https://b.example/y"
            ],
            "repeated citations retain their distinct spans"
        );
    }

    #[tokio::test]
    async fn citations_from_stream_parts_and_final_output_share_message_offsets() {
        let first = json!({
            "type": "url_citation", "url": "https://a.example/",
            "title": "A", "start_index": 2, "end_index": 3
        });
        let second = json!({
            "type": "url_citation", "url": "https://a.example/",
            "title": "A", "start_index": 0, "end_index": 1
        });
        let events = [
            json!({
                "type": "response.output_text.delta", "output_index": 0,
                "content_index": 0, "delta": "α X"
            }),
            json!({
                "type": "response.output_text.annotation.added", "output_index": 0,
                "content_index": 0, "annotation": first
            }),
            json!({
                "type": "response.content_part.done", "output_index": 0, "content_index": 0,
                "part": {"type": "output_text", "text": "α X", "annotations": [first]}
            }),
            json!({
                "type": "response.output_item.done", "output_index": 0,
                "item": {"type": "message", "content": [
                    {"type": "output_text", "text": "α X", "annotations": [first]}
                ]}
            }),
            json!({
                "type": "response.output_text.delta", "output_index": 0,
                "content_index": 1, "delta": "Y "
            }),
            json!({
                "type": "response.output_text.annotation.added", "output_index": 0,
                "content_index": 1, "annotation": second
            }),
            json!({
                "type": "response.output_text.delta", "output_index": 2,
                "content_index": 0, "delta": "Z"
            }),
            json!({
                "type": "response.completed", "response": {
                    "status": "completed", "output": [
                        {"type": "message", "content": [
                            {"type": "output_text", "text": "α X", "annotations": [first]},
                            {"type": "output_text", "text": "Y ", "annotations": [second]}
                        ]},
                        {"type": "web_search_call"},
                        {"type": "message", "content": [
                            {"type": "output_text", "text": "Z", "annotations": [second]}
                        ]}
                    ]
                }
            }),
        ];
        let seen = ok(vec![sse(&events)]).await;
        let grounding = seen
            .iter()
            .find_map(|delta| match delta {
                CompletionDelta::Grounding(json) => Some(json),
                _ => None,
            })
            .expect("citation metadata");
        let grounding: Value = serde_json::from_str(grounding).expect("json");
        let spans: Vec<_> = grounding["annotations"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|annotation| {
                Some((
                    annotation["start_index"].as_u64()?,
                    annotation["end_index"].as_u64()?,
                ))
            })
            .collect();
        assert_eq!(spans, [(2, 3), (5, 6)]);
        assert_eq!(grounding["annotations"].as_array().unwrap().len(), 3);
    }

    #[tokio::test]
    async fn uncertain_astral_offsets_keep_sources_without_guessing_positions() {
        let seen = ok(vec![sse(&[
            json!({"type": "response.output_text.delta", "output_index": 0, "delta": "🙂 answer"}),
            json!({
                "type": "response.output_item.done", "output_index": 0,
                "item": {"type": "message", "content": [{
                    "type": "output_text", "text": "🙂 answer", "annotations": [{
                        "type": "url_citation", "url": "https://example.test/",
                        "start_index": 2, "end_index": 8
                    }]
                }]}
            }),
            completed(1, 1, 0),
        ])])
        .await;
        let grounding: Value = seen
            .iter()
            .find_map(|delta| match delta {
                CompletionDelta::Grounding(json) => Some(serde_json::from_str(json).unwrap()),
                _ => None,
            })
            .unwrap();
        let citation = &grounding["annotations"][0];
        assert_eq!(citation["url"], "https://example.test/");
        assert!(citation.get("start_index").is_none());
        assert!(citation.get("end_index").is_none());
    }

    #[tokio::test]
    async fn citation_offsets_outside_streamed_text_are_not_used_for_links() {
        let annotations = [
            json!({
                "type": "url_citation", "url": "https://a.example/",
                "start_index": 2, "end_index": 1
            }),
            json!({
                "type": "url_citation", "url": "https://b.example/",
                "start_index": 0, "end_index": 10
            }),
        ];
        let seen = ok(vec![sse(&[
            json!({"type": "response.output_text.delta", "output_index": 0, "delta": "OK"}),
            json!({
                "type": "response.output_item.done", "output_index": 0,
                "item": {"type": "message", "content": [
                    {"type": "output_text", "text": "OK", "annotations": annotations}
                ]}
            }),
            completed(1, 1, 0),
        ])])
        .await;
        let grounding: Value = seen
            .iter()
            .find_map(|delta| match delta {
                CompletionDelta::Grounding(json) => Some(serde_json::from_str(json).unwrap()),
                _ => None,
            })
            .expect("source URLs survive");
        let annotations = grounding["annotations"].as_array().unwrap();
        assert_eq!(annotations.len(), 2);
        for annotation in annotations {
            assert!(annotation.get("url").is_some());
            assert!(annotation.get("start_index").is_none());
            assert!(annotation.get("end_index").is_none());
        }
    }

    #[tokio::test]
    async fn a_custom_tool_call_streams_its_input_into_the_json_input_property() {
        let events = vec![
            json!({"type": "response.output_item.added", "output_index": 0,
                   "item": {"type": "custom_tool_call", "id": "ctc_1", "call_id": "call_c",
                            "name": "apply_patch", "input": ""}}),
            json!({"type": "response.custom_tool_call_input.delta", "output_index": 0, "delta": "*** Begin Patch\n"}),
            json!({"type": "response.custom_tool_call_input.delta", "output_index": 0, "delta": "*** Delete File: x\n*** End Patch"}),
            json!({"type": "response.custom_tool_call_input.done", "output_index": 0,
                   "input": "*** Begin Patch\n*** Delete File: x\n*** End Patch"}),
            json!({"type": "response.output_item.done", "output_index": 0,
                   "item": {"type": "custom_tool_call", "id": "ctc_1", "call_id": "call_c",
                            "name": "apply_patch", "input": "*** Begin Patch\n*** Delete File: x\n*** End Patch"}}),
            completed(5, 5, 0),
        ];

        let seen = ok(vec![sse(&events)]).await;

        let [
            CompletionDelta::ToolCall(call),
            CompletionDelta::Done {
                stop: Stop::ToolCalls,
                ..
            },
        ] = seen.as_slice()
        else {
            panic!("{seen:?}");
        };
        assert_eq!(
            (call.id.as_str(), call.name.as_str()),
            ("call_c", "apply_patch")
        );
        let args: Value = serde_json::from_str(&call.arguments).expect("json object");
        assert_eq!(
            args["input"],
            "*** Begin Patch\n*** Delete File: x\n*** End Patch"
        );
    }

    #[tokio::test]
    async fn arguments_that_are_not_an_object_fail_the_stream() {
        let events = vec![
            json!({"type": "response.output_item.done", "output_index": 0,
                   "item": {"type": "function_call", "call_id": "c", "name": "f", "arguments": "[1]"}}),
            completed(1, 1, 0),
        ];

        let seen = deltas(vec![sse(&events)]).await;

        assert!(
            matches!(seen.as_slice(), [Err(Error::MalformedStream(_))]),
            "{seen:?}"
        );
    }

    #[tokio::test]
    async fn a_usage_limit_failure_is_rate_limited_with_the_reset() {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let events = vec![json!({"type": "response.failed", "response": {
            "status": "failed",
            "error": {"code": "usage_limit_reached", "message": "plan limit", "resets_at": now + 600},
        }})];

        let seen = deltas(vec![sse(&events)]).await;

        match seen.as_slice() {
            [
                Err(Error::RateLimited {
                    retry_after: Some(after),
                    detail,
                }),
            ] => {
                assert!((590..=600).contains(after), "{after}");
                assert!(detail.contains("plan limit"), "{detail}");
            }
            other => panic!("{other:?}"),
        }
    }

    #[tokio::test]
    async fn failures_accept_nested_errors_and_never_report_an_empty_reason() {
        let nested = json!({"type":"error","error":{"code":"server_error","message":"try later"}});
        let missing = json!({"type":"response.failed","response":{"status":"failed"}});
        for (frame, expected) in [
            (nested, "server_error: try later"),
            (missing, "Codex sent response.failed without error details"),
        ] {
            let seen = deltas(vec![sse(&[frame])]).await;
            assert!(matches!(seen.as_slice(), [Err(Error::Refused(detail))] if detail == expected));
        }
    }

    #[tokio::test]
    async fn any_other_failure_is_a_refusal_in_the_servers_words() {
        let events =
            vec![json!({"type": "error", "code": "invalid_prompt", "message": "too long"})];

        let seen = deltas(vec![sse(&events)]).await;

        match seen.as_slice() {
            [Err(Error::Refused(detail))] => assert_eq!(detail, "invalid_prompt: too long"),
            other => panic!("{other:?}"),
        }
    }

    fn reasoning(id: &str, encrypted: &str) -> Value {
        json!({"type": "response.output_item.done", "output_index": 0,
               "item": {"type": "reasoning", "id": id, "summary": [],
                        "encrypted_content": encrypted}})
    }

    fn function_call(name: &str) -> Value {
        json!({"type": "response.output_item.done", "output_index": 1,
               "item": {"type": "function_call", "call_id": "call_a", "name": name,
                        "arguments": "{}"}})
    }

    fn frame(parser: &mut Parser, events: &[Value]) -> Vec<CompletionDelta> {
        let mut items = Vec::new();
        for event in events {
            items.extend(parser.frame(&event.to_string()).expect("a frame").items);
        }
        items
    }

    #[test]
    fn more_than_one_encrypted_reasoning_item_is_warned_about() {
        let capture = WarningCapture::start();
        let mut parser = Parser::default();

        let items = frame(
            &mut parser,
            &[
                reasoning("rs_1", "ENC1"),
                reasoning("rs_2", "ENC2"),
                function_call("f"),
                completed(1, 1, 0),
            ],
        );

        let call = items
            .into_iter()
            .find_map(|item| match item {
                CompletionDelta::ToolCall(call) => Some(call),
                _ => None,
            })
            .expect("a tool call");
        let replay: Value = serde_json::from_slice(&call.provider_roundtrip).expect("json");
        assert_eq!(replay["id"], "rs_2", "the last item still replays");
        assert_eq!(replay["encrypted_content"], "ENC2");

        let warnings = capture.warnings();
        assert_eq!(warnings.matches("count=2").count(), 1, "{warnings}");
        assert!(
            !warnings.contains("ENC1") && !warnings.contains("ENC2"),
            "the payload stays out of the log: {warnings}"
        );
    }

    #[test]
    fn the_encrypted_reasoning_count_resets_between_responses() {
        let capture = WarningCapture::start();
        let mut parser = Parser::default();

        for _ in 0..2 {
            frame(
                &mut parser,
                &[
                    reasoning("rs_1", "ENC"),
                    reasoning("rs_2", "ENC"),
                    completed(1, 1, 0),
                ],
            );
        }

        let warnings = capture.warnings();
        assert_eq!(warnings.matches("count=2").count(), 2, "{warnings}");
    }

    #[test]
    fn a_single_encrypted_reasoning_item_is_not_warned_about() {
        let capture = WarningCapture::start();
        let mut parser = Parser::default();

        frame(&mut parser, &[reasoning("rs_1", "ENC"), completed(1, 1, 0)]);

        assert!(capture.warnings().is_empty(), "{}", capture.warnings());
    }
}
