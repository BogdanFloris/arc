mod stream;

use futures::future::BoxFuture;
use reqwest::header::{ACCEPT, AUTHORIZATION};
use serde::Serialize;

use crate::provider::{
    CompletionRequest, CompletionStream, Error, Message, Provider, Thinking, ToolDefinition,
    failure, opencode_go, stream as delta_stream,
};
use arc_proto::v1::Role;

const NAME: &str = "openai-compat";

const COMPLETIONS_PATH: &str = "/v1/chat/completions";

pub struct OpenAiCompat {
    endpoint: String,
    key: Option<String>,
    http: reqwest::Client,
    allowance_cache: tokio::sync::Mutex<opencode_go::Cache>,
}

// key should not reache a log
impl std::fmt::Debug for OpenAiCompat {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OpenAiCompat")
            .field("endpoint", &self.endpoint)
            .field("key", &self.key.as_ref().map(|_| "<redacted>"))
            .finish_non_exhaustive()
    }
}

impl OpenAiCompat {
    pub fn new(endpoint: &str) -> Self {
        Self::build(endpoint, None)
    }

    pub fn keyed(endpoint: &str, key: String) -> Self {
        Self::build(endpoint, Some(key))
    }

    fn build(endpoint: &str, key: Option<String>) -> Self {
        Self {
            endpoint: endpoint.trim_end_matches('/').to_owned(),
            key,
            allowance_cache: tokio::sync::Mutex::new(opencode_go::Cache::default()),
            // no pooling: a stale keep-alive kills the tool loop's second call
            http: reqwest::Client::builder()
                .user_agent(concat!("arc/", env!("CARGO_PKG_VERSION")))
                .pool_max_idle_per_host(0)
                .build()
                .expect("default reqwest client"),
        }
    }

    pub fn endpoint(&self) -> &str {
        &self.endpoint
    }
}

impl Provider for OpenAiCompat {
    fn name(&self) -> &'static str {
        NAME
    }

    fn endpoint(&self) -> &str {
        &self.endpoint
    }

    fn allowance(&self) -> BoxFuture<'_, Result<Option<crate::provider::AccountAllowance>, Error>> {
        Box::pin(async move {
            opencode_go::fetch(
                &self.endpoint,
                self.key.as_deref(),
                &self.http,
                &self.allowance_cache,
            )
            .await
        })
    }

    #[tracing::instrument(
        level = "info",
        name = "openai.complete",
        skip_all,
        fields(
            provider = NAME,
            model = %request.model,
            role = crate::provider::role_label(request.role),
            messages = request.messages.len(),
        )
    )]
    fn complete(
        &self,
        request: CompletionRequest,
    ) -> BoxFuture<'_, Result<CompletionStream, Error>> {
        Box::pin(async move {
            let payload = Payload::new(&request)?;
            let session_id = request.cache_key.as_deref();

            let mut request = self
                .http
                .post(format!("{}{COMPLETIONS_PATH}", self.endpoint))
                .header(ACCEPT, "text/event-stream");
            if let Some(session_id) = session_id {
                request = request.header("x-opencode-session", session_id);
            }
            if let Some(key) = &self.key {
                request = request.header(AUTHORIZATION, format!("Bearer {key}"));
            }
            let response = request.json(&payload).send().await?;

            if !response.status().is_success() {
                return Err(failure(response).await);
            }
            Ok(delta_stream::deltas(
                response,
                stream::Parser::default(),
                tracing::Span::current(),
            ))
        })
    }
}

#[derive(Serialize)]
struct Payload<'a> {
    model: &'a str,
    messages: Vec<WireMessage<'a>>,
    stream: bool,
    stream_options: StreamOptions,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    tools: Vec<WireTool<'a>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    seed: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    reasoning_effort: Option<&'static str>,
}

#[derive(Serialize)]
struct StreamOptions {
    include_usage: bool,
}

#[derive(Serialize)]
#[serde(untagged)]
enum WireMessage<'a> {
    Text {
        role: &'static str,
        content: &'a str,
        #[serde(skip_serializing_if = "Option::is_none")]
        reasoning_content: Option<&'a str>,
    },

    ToolCalls {
        role: &'static str,
        tool_calls: Vec<WireToolCall<'a>>,
        #[serde(skip_serializing_if = "Option::is_none")]
        reasoning_content: Option<&'a str>,
    },

    ToolResult {
        role: &'static str,
        tool_call_id: &'a str,
        content: &'a str,
    },
}

#[derive(Serialize)]
struct WireToolCall<'a> {
    id: &'a str,
    #[serde(rename = "type")]
    kind: &'static str,
    function: WireCalledFunction<'a>,
}

#[derive(Serialize)]
struct WireCalledFunction<'a> {
    name: &'a str,
    arguments: &'a str,
}

#[derive(Serialize)]
struct WireTool<'a> {
    #[serde(rename = "type")]
    kind: &'static str,
    function: WireFunction<'a>,
}

#[derive(Serialize)]
struct WireFunction<'a> {
    name: &'a str,
    description: &'a str,
    parameters: &'a serde_json::Value,
}

const FUNCTION: &str = "function";

impl<'a> Payload<'a> {
    fn new(request: &'a CompletionRequest) -> Result<Self, Error> {
        let system = request
            .system
            .as_deref()
            .filter(|system| !system.trim().is_empty())
            .map(|content| WireMessage::Text {
                role: "system",
                content,
                reasoning_content: None,
            });

        // DeepSeek 400s or degrades without reasoning_content once tools are offered
        let emit_reasoning = !request.tools.is_empty();
        let turns: Vec<WireMessage> = request
            .messages
            .iter()
            .map(|message| wire_message(message, emit_reasoning))
            .collect::<Result<_, _>>()?;

        Ok(Self {
            model: &request.model,
            messages: system.into_iter().chain(turns).collect(),
            stream: true,
            stream_options: StreamOptions {
                include_usage: true,
            },
            tools: request.tools.iter().map(wire_tool).collect(),
            // DeepSeek accepts only nonnegative signed 64-bit seeds.
            seed: request.seed.map(|seed| seed & i64::MAX as u64),
            reasoning_effort: reasoning_effort(request.thinking),
        })
    }
}

// Default omits the field: OpenCode Go's measured wire shape, byte-stable for cache hits
fn reasoning_effort(thinking: Thinking) -> Option<&'static str> {
    match thinking {
        Thinking::Default => None,
        Thinking::Minimal | Thinking::None => Some("none"),
        Thinking::Low => Some("low"),
        Thinking::Medium => Some("medium"),
        Thinking::High => Some("high"),
        Thinking::Xhigh => Some("xhigh"),
        Thinking::Max => Some("max"),
    }
}

fn wire_tool(tool: &ToolDefinition) -> WireTool<'_> {
    WireTool {
        kind: FUNCTION,
        function: WireFunction {
            name: &tool.name,
            description: &tool.description,
            parameters: &tool.parameters,
        },
    }
}

fn wire_message(message: &Message, emit_reasoning: bool) -> Result<WireMessage<'_>, Error> {
    let (role, content, reasoning) = match message {
        Message::Text {
            role,
            content,
            reasoning,
        } => (role, content, reasoning),
        Message::UserWithAttachments { .. } => {
            return Err(Error::InvalidRequest(
                "this provider does not support picture attachments".to_owned(),
            ));
        }
        Message::ToolCalls { calls, reasoning } => {
            return Ok(WireMessage::ToolCalls {
                role: "assistant",
                tool_calls: calls
                    .iter()
                    .map(|call| WireToolCall {
                        id: &call.id,
                        kind: FUNCTION,
                        function: WireCalledFunction {
                            name: &call.name,
                            arguments: &call.arguments,
                        },
                    })
                    .collect(),
                reasoning_content: emit_reasoning.then(|| reasoning.as_deref().unwrap_or("")),
            });
        }
        Message::ToolResult { call_id, content } => {
            return Ok(WireMessage::ToolResult {
                role: "tool",
                tool_call_id: call_id,
                content,
            });
        }
    };

    let role = match role {
        Role::User => "user",
        Role::Assistant => "assistant",
        Role::System => {
            return Err(Error::InvalidRequest(
                "system prompts go in CompletionRequest::system, not the history".to_owned(),
            ));
        }
        Role::Unspecified => {
            return Err(Error::InvalidRequest(
                "a message in the request has an unset role".to_owned(),
            ));
        }
    };
    let reasoning_content =
        (emit_reasoning && role == "assistant").then(|| reasoning.as_deref().unwrap_or(""));
    Ok(WireMessage::Text {
        role,
        content,
        reasoning_content,
    })
}

#[cfg(test)]
mod tests {
    use futures::StreamExt as _;
    use serde_json::{Value, json};
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, Request, ResponseTemplate};

    use super::*;
    use crate::provider::Thinking;
    use crate::provider::{CompletionDelta, Stop, ToolCall, Usage};
    use arc_proto::v1::SessionRole;

    fn request(system: Option<&str>, turns: &[(Role, &str)]) -> CompletionRequest {
        CompletionRequest {
            model: "qwen3-8b".to_owned(),
            role: SessionRole::Archivist,
            system: system.map(str::to_owned),
            messages: turns
                .iter()
                .map(|(role, content)| Message::Text {
                    role: *role,
                    content: (*content).to_owned(),
                    reasoning: None,
                })
                .collect(),
            tools: Vec::new(),
            seed: None,
            thinking: Thinking::Default,
            thinking_updates: Vec::new(),
            web: false,
            cache_key: None,
        }
    }

    async fn complete_against(
        template: ResponseTemplate,
        req: CompletionRequest,
    ) -> (
        Result<Vec<Result<CompletionDelta, Error>>, Error>,
        Vec<Request>,
    ) {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path(COMPLETIONS_PATH))
            .respond_with(template)
            .mount(&server)
            .await;

        let provider = OpenAiCompat::new(&server.uri());
        let outcome = match provider.complete(req).await {
            Ok(stream) => Ok(stream.collect().await),
            Err(error) => Err(error),
        };
        (
            outcome,
            server.received_requests().await.unwrap_or_default(),
        )
    }

    fn sse_body(text: &str) -> String {
        format!(
            "data: {}\n\ndata: {}\n\ndata: [DONE]\n\n",
            json!({"choices":[{"index":0,"delta":{"content":text},"finish_reason":"stop"}]}),
            json!({"choices":[],"usage":{"prompt_tokens":7,"completion_tokens":3}}),
        )
    }

    #[tokio::test]
    async fn routing_headers_keep_the_conversation_id_across_calls() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path(COMPLETIONS_PATH))
            .respond_with(ResponseTemplate::new(200).set_body_string(sse_body("ok")))
            .mount(&server)
            .await;
        let provider = OpenAiCompat::keyed(&server.uri(), "test-key".to_owned());
        for session_id in [
            Some("session-a"),
            Some("session-a"),
            Some("session-b"),
            None,
        ] {
            let mut req = request(None, &[(Role::User, "hi")]);
            req.cache_key = session_id.map(str::to_owned);
            provider
                .complete(req)
                .await
                .expect("complete")
                .collect::<Vec<_>>()
                .await;
        }
        let requests = server.received_requests().await.expect("requests");
        assert_eq!(requests.len(), 4);
        for (request, expected) in requests.iter().zip([
            Some("session-a"),
            Some("session-a"),
            Some("session-b"),
            None,
        ]) {
            assert_eq!(
                request
                    .headers
                    .get("x-opencode-session")
                    .map(|value| value.to_str().unwrap()),
                expected,
            );
            assert_eq!(
                request.headers["user-agent"],
                concat!("arc/", env!("CARGO_PKG_VERSION"))
            );
            assert_eq!(request.headers["authorization"], "Bearer test-key");
        }
    }

    #[tokio::test]
    async fn a_completion_round_trips_text_and_usage() {
        let template = ResponseTemplate::new(200)
            .insert_header("content-type", "text/event-stream")
            .set_body_string(sse_body("hello arc"));
        let (outcome, _) = complete_against(template, request(None, &[(Role::User, "hi")])).await;

        let deltas: Vec<CompletionDelta> = outcome
            .expect("request accepted")
            .into_iter()
            .collect::<Result<_, _>>()
            .expect("stream decodes");
        assert_eq!(
            deltas,
            [
                CompletionDelta::Text("hello arc".to_owned()),
                CompletionDelta::Done {
                    usage: Usage {
                        input_tokens: 7,
                        output_tokens: 3
                    },
                    stop: Stop::EndTurn,
                },
            ]
        );
    }

    #[tokio::test]
    async fn the_request_carries_the_wire_shape() {
        let template = ResponseTemplate::new(200).set_body_string(sse_body("ok"));
        let (_, requests) = complete_against(
            template,
            request(
                Some("be terse"),
                &[(Role::User, "one"), (Role::Assistant, "re: one")],
            ),
        )
        .await;

        assert_eq!(requests.len(), 1);
        let body: Value = serde_json::from_slice(&requests[0].body).expect("json body");
        assert_eq!(body["model"], "qwen3-8b");
        assert_eq!(body["stream"], true);
        assert_eq!(body["stream_options"]["include_usage"], true);
        assert_eq!(
            body["messages"],
            json!([
                {"role": "system", "content": "be terse"},
                {"role": "user", "content": "one"},
                {"role": "assistant", "content": "re: one"},
            ])
        );
    }

    #[tokio::test]
    async fn a_chosen_thinking_level_reaches_the_body_and_default_omits_it() {
        let template = ResponseTemplate::new(200).set_body_string(sse_body("ok"));
        let mut req = request(None, &[(Role::User, "hi")]);
        req.thinking = Thinking::High;
        let (_, requests) = complete_against(template, req).await;
        let body: Value = serde_json::from_slice(&requests[0].body).expect("json body");
        assert_eq!(body["reasoning_effort"], "high");

        let template = ResponseTemplate::new(200).set_body_string(sse_body("ok"));
        let (_, requests) = complete_against(template, request(None, &[(Role::User, "hi")])).await;
        let body: Value = serde_json::from_slice(&requests[0].body).expect("json body");
        assert!(body.get("reasoning_effort").is_none());
    }

    #[tokio::test]
    async fn tools_are_offered_in_the_dialects_shape() {
        let mut req = request(None, &[(Role::User, "what do you know about arc?")]);
        req.tools = vec![ToolDefinition {
            name: "memory_search".to_owned(),
            description: "Search durable memory".to_owned(),
            parameters: json!({
                "type": "object",
                "properties": {"query": {"type": "string"}},
                "required": ["query"],
            }),
        }];
        let template = ResponseTemplate::new(200).set_body_string(sse_body("ok"));

        let (_, requests) = complete_against(template, req).await;

        let body: Value = serde_json::from_slice(&requests[0].body).expect("json body");
        assert_eq!(
            body["tools"],
            json!([{
                "type": "function",
                "function": {
                    "name": "memory_search",
                    "description": "Search durable memory",
                    "parameters": {
                        "type": "object",
                        "properties": {"query": {"type": "string"}},
                        "required": ["query"],
                    },
                },
            }])
        );
    }

    fn a_tool() -> ToolDefinition {
        ToolDefinition {
            name: "get_time".to_owned(),
            description: "Current time".to_owned(),
            parameters: json!({"type": "object", "properties": {}}),
        }
    }

    #[tokio::test]
    async fn reasoning_content_is_empty_string_for_an_assistant_message_with_no_reasoning() {
        let mut req = request(None, &[(Role::User, "hi"), (Role::Assistant, "re: hi")]);
        req.tools = vec![a_tool()];
        let template = ResponseTemplate::new(200).set_body_string(sse_body("ok"));

        let (_, requests) = complete_against(template, req).await;

        let body: Value = serde_json::from_slice(&requests[0].body).expect("json body");
        assert_eq!(body["messages"][1]["reasoning_content"], "");
    }

    #[tokio::test]
    async fn tool_calls_and_their_results_go_back_as_history() {
        let mut req = request(None, &[(Role::User, "what time is it?")]);
        req.messages.push(Message::ToolCalls {
            calls: vec![ToolCall {
                id: "VB3c1GM6".to_owned(),
                index: 0,
                name: "get_time".to_owned(),
                arguments: "{}".to_owned(),
                provider_roundtrip: Vec::new(),
            }],
            reasoning: None,
        });
        req.messages.push(Message::ToolResult {
            call_id: "VB3c1GM6".to_owned(),
            content: "2026-08-14T09:12:00Z".to_owned(),
        });
        let template = ResponseTemplate::new(200).set_body_string(sse_body("ok"));

        let (_, requests) = complete_against(template, req).await;

        let body: Value = serde_json::from_slice(&requests[0].body).expect("json body");
        assert_eq!(
            body["messages"],
            json!([
                {"role": "user", "content": "what time is it?"},
                {
                    "role": "assistant",
                    "tool_calls": [{
                        "id": "VB3c1GM6",
                        "type": "function",
                        "function": {"name": "get_time", "arguments": "{}"},
                    }],
                },
                {
                    "role": "tool",
                    "tool_call_id": "VB3c1GM6",
                    "content": "2026-08-14T09:12:00Z",
                },
            ])
        );
    }

    #[tokio::test]
    async fn a_rejection_keeps_the_servers_own_words() {
        let template = ResponseTemplate::new(400).set_body_json(json!({
            "error": {"message": "model 'nope' not found", "type": "invalid_request_error"}
        }));
        let (outcome, _) = complete_against(template, request(None, &[(Role::User, "hi")])).await;

        match outcome {
            Err(Error::Http { status, body }) => {
                assert_eq!(status, 400);
                assert!(body.contains("not found"), "{body}");
            }
            other => panic!("expected Error::Http, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn a_429_is_rate_limited_with_the_servers_detail() {
        let template = ResponseTemplate::new(429).set_body_json(json!({
            "error": {"message": "server busy", "type": "unavailable_error"}
        }));
        let (outcome, _) = complete_against(template, request(None, &[(Role::User, "hi")])).await;

        match outcome {
            Err(Error::RateLimited { detail, .. }) => assert_eq!(detail, "server busy"),
            other => panic!("expected Error::RateLimited, got {other:?}"),
        }
    }
}
