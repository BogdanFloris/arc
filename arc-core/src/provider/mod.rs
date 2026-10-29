pub mod codex;
pub mod gemini;
pub mod openai;
pub mod opencode_go;
pub mod sidecar;
pub mod sse;
pub(crate) mod stream;

use std::pin::Pin;

use arc_proto::v1::{ImageAttachment, Role, SessionRole};
use futures::Stream;
use futures::future::BoxFuture;

const MAX_BODY_SNIPPET: usize = 512;

#[derive(Debug, Clone, PartialEq)]
pub struct CompletionRequest {
    pub model: String,
    pub role: SessionRole,
    pub thinking: Thinking,
    pub thinking_updates: Vec<(usize, Thinking)>,
    pub system: Option<String>,
    pub messages: Vec<Message>,
    pub tools: Vec<ToolDefinition>,
    pub seed: Option<u64>,
    pub web: bool,

    /// A stable id for the conversation the request belongs to, for providers
    /// that route prompt-cache lookups by key. The session id in practice.
    pub cache_key: Option<String>,
}

#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, Hash, serde::Deserialize, serde::Serialize,
)]
#[serde(rename_all = "snake_case")]
pub enum Thinking {
    #[default]
    Default,
    /// As little as the provider allows. Not always none: Gemini has no level
    /// below MINIMAL, and Qwen reads `/no_think` out of the prompt.
    Minimal,
    Low,
    Medium,
    High,
    Xhigh,
    Max,
    None,
}

impl Thinking {
    pub fn label(self) -> &'static str {
        match self {
            Self::Default => "default",
            Self::Minimal => "minimal",
            Self::Low => "low",
            Self::Medium => "medium",
            Self::High => "high",
            Self::Xhigh => "xhigh",
            Self::Max => "max",
            Self::None => "none",
        }
    }

    pub fn from_label(label: &str) -> Option<Self> {
        Some(match label {
            "default" => Self::Default,
            "minimal" => Self::Minimal,
            "none" => Self::None,
            "low" => Self::Low,
            "medium" => Self::Medium,
            "high" => Self::High,
            "xhigh" => Self::Xhigh,
            "max" => Self::Max,
            _ => return None,
        })
    }
}

pub fn supported_thinking(provider: &str, model: &str) -> &'static [Thinking] {
    const NONE: &[Thinking] = &[];
    const SOL: &[Thinking] = &[
        Thinking::Low,
        Thinking::Medium,
        Thinking::High,
        Thinking::Xhigh,
        Thinking::Max,
    ];
    const LUNA: &[Thinking] = &[
        Thinking::None,
        Thinking::Low,
        Thinking::Medium,
        Thinking::High,
        Thinking::Xhigh,
        Thinking::Max,
    ];
    const GEMINI: &[Thinking] = &[Thinking::Low, Thinking::Medium, Thinking::High];
    const OPENAI_COMPAT: &[Thinking] = &[
        Thinking::Default,
        Thinking::Low,
        Thinking::Medium,
        Thinking::High,
    ];
    match (provider, model) {
        ("codex", "gpt-6-astra" | "gpt-6.1-sol") => SOL,
        ("codex", "gpt-6-luna") => LUNA,
        ("gemini", "gemini-flash") => GEMINI,
        ("openai-compat", _) => OPENAI_COMPAT,
        _ => NONE,
    }
}

pub fn role_label(role: SessionRole) -> &'static str {
    match role {
        SessionRole::Unspecified => "unspecified",
        SessionRole::Chat => "assistant",
        SessionRole::Executor => "executor",
        SessionRole::Archivist => "archivist",
    }
}

pub const LEGACY_DIRECT_ROLE: i32 = 4;

#[derive(Debug, Clone, PartialEq)]
pub struct ToolDefinition {
    pub name: String,

    pub description: String,

    pub parameters: serde_json::Value,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Message {
    Text {
        role: Role,
        content: String,
        // DeepSeek requires this replayed on the next request; never logged
        reasoning: Option<String>,
    },
    UserWithAttachments {
        content: String,
        attachments: Vec<ImageAttachment>,
    },
    ToolCalls {
        calls: Vec<ToolCall>,
        reasoning: Option<String>,
    },
    ToolResult {
        call_id: String,
        content: String,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ToolCall {
    pub id: String,
    pub index: u32,
    pub name: String,
    pub arguments: String,
    // opaque per-call bytes a provider must see again on the tool result
    pub provider_roundtrip: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CompletionDelta {
    Text(String),
    Reasoning(String),
    ToolCall(ToolCall),
    ServerCall { name: String, payload_json: String },
    ServerResponse { name: String, payload_json: String },
    Grounding(String),
    Done { usage: Usage, stop: Stop },
    UnmeasuredDone { stop: Stop },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Stop {
    EndTurn,
    ToolCalls,
    Truncated,
    Filtered,
    Incomplete,
}

impl Stop {
    pub(crate) fn is_incomplete(self) -> bool {
        matches!(self, Self::Truncated | Self::Filtered | Self::Incomplete)
    }

    pub(crate) fn outcome(self) -> &'static str {
        match self {
            Self::EndTurn => "done",
            Self::ToolCalls => "tool_calls",
            Self::Truncated => "truncated",
            Self::Filtered => "filtered",
            Self::Incomplete => "incomplete",
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Usage {
    pub input_tokens: u32,
    pub output_tokens: u32,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AccountAllowance {
    pub observed_at: i64,
    pub stale: bool,
    pub primary: Option<AllowanceWindow>,
    pub secondary: Option<AllowanceWindow>,
    pub tertiary: Option<AllowanceWindow>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AllowanceWindow {
    pub remaining_percent: f64,
    pub window_seconds: Option<u64>,
    pub resets_at_unix_seconds: Option<i64>,
    pub label: Option<String>,
}

pub type CompletionStream = Pin<Box<dyn Stream<Item = Result<CompletionDelta, Error>> + Send>>;

pub trait Provider: Send + Sync + std::fmt::Debug {
    fn name(&self) -> &'static str;

    /// Only for the startup log; a test double has nowhere to point.
    #[allow(clippy::unnecessary_literal_bound)]
    fn endpoint(&self) -> &str {
        ""
    }

    fn allowance(&self) -> BoxFuture<'_, Result<Option<AccountAllowance>, Error>> {
        Box::pin(async { Ok(None) })
    }

    fn supports_images(&self) -> bool {
        false
    }

    fn complete(
        &self,
        request: CompletionRequest,
    ) -> BoxFuture<'_, Result<CompletionStream, Error>>;
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("provider cannot send this request: {0}")]
    InvalidRequest(String),

    #[error("provider transport failed: {0}")]
    Transport(#[from] reqwest::Error),

    #[error("provider returned HTTP {status}: {body}")]
    Http { status: u16, body: String },

    #[error("provider authentication failed: {0}")]
    Auth(String),

    #[error(
        "provider rate limited{}{}",
        retry_after.map_or(String::new(), |s| format!(", retry after {s}s")),
        if detail.is_empty() { String::new() } else { format!(": {detail}") }
    )]
    RateLimited {
        retry_after: Option<u64>,
        detail: String,
    },

    #[error("malformed provider stream: {0}")]
    MalformedStream(String),

    #[error("provider refused the request: {0}")]
    Refused(String),
}

impl Error {
    pub fn http(status: u16, body: &str) -> Self {
        let end = if body.len() <= MAX_BODY_SNIPPET {
            body.len()
        } else {
            (0..=MAX_BODY_SNIPPET)
                .rev()
                .find(|&i| body.is_char_boundary(i))
                .unwrap_or(0)
        };
        Self::Http {
            status,
            body: body[..end].to_owned(),
        }
    }
}

pub(crate) async fn failure(response: reqwest::Response) -> Error {
    let status = response.status().as_u16();
    let body = response.text().await.unwrap_or_default();

    match status {
        401 | 403 => Error::Auth(format!(
            "the endpoint rejected the request with HTTP {status}: {}",
            snippet(&body)
        )),
        429 => Error::RateLimited {
            retry_after: None,
            detail: snippet(&body),
        },
        _ => Error::http(status, &body),
    }
}

pub(crate) fn snippet(body: &str) -> String {
    #[derive(serde::Deserialize)]
    struct ErrorBody {
        error: ErrorDetail,
    }
    #[derive(serde::Deserialize)]
    struct ErrorDetail {
        message: String,
    }

    if let Ok(parsed) = serde_json::from_str::<ErrorBody>(body) {
        return parsed.error.message;
    }
    let mut prefix = body.trim().to_owned();
    let mut end = prefix.len().min(200);
    while !prefix.is_char_boundary(end) {
        end -= 1;
    }
    prefix.truncate(end);
    prefix
}

#[cfg(test)]
mod tests {
    use futures::{StreamExt, stream};

    use futures::future::BoxFuture;

    use super::{
        CompletionDelta, CompletionRequest, CompletionStream, Error, MAX_BODY_SNIPPET, Message,
        Provider, Role, SessionRole, Stop, Thinking, ToolCall, Usage, supported_thinking,
    };

    #[test]
    fn openai_compat_supported_thinking_spans_models() {
        let expected = [
            Thinking::Default,
            Thinking::Low,
            Thinking::Medium,
            Thinking::High,
        ];
        assert_eq!(
            supported_thinking("openai-compat", "glm-5.3-flash"),
            expected
        );
        assert_eq!(
            supported_thinking("openai-compat", "deepseek-v4.1-flash"),
            expected
        );
    }

    #[derive(Debug)]
    struct MockProvider {
        items: Vec<Result<CompletionDelta, Error>>,
        setup_failure: Option<&'static str>,
    }

    impl MockProvider {
        fn streaming(items: Vec<Result<CompletionDelta, Error>>) -> Self {
            Self {
                items,
                setup_failure: None,
            }
        }

        fn failing_setup(reason: &'static str) -> Self {
            Self {
                items: Vec::new(),
                setup_failure: Some(reason),
            }
        }
    }

    impl Provider for MockProvider {
        fn name(&self) -> &'static str {
            "mock"
        }

        fn complete(
            &self,
            _request: CompletionRequest,
        ) -> BoxFuture<'_, Result<CompletionStream, Error>> {
            Box::pin(async move {
                if let Some(reason) = self.setup_failure {
                    return Err(Error::Auth(reason.to_owned()));
                }
                let items: Vec<_> = self
                    .items
                    .iter()
                    .map(|item| match item {
                        Ok(delta) => Ok(delta.clone()),
                        Err(err) => Err(Error::MalformedStream(err.to_string())),
                    })
                    .collect();
                Ok(Box::pin(stream::iter(items)) as CompletionStream)
            })
        }
    }

    fn request() -> CompletionRequest {
        CompletionRequest {
            model: "test-model".to_owned(),
            role: SessionRole::Chat,
            system: Some("be terse".to_owned()),
            messages: vec![Message::Text {
                role: Role::User,
                content: "hello".to_owned(),
                reasoning: None,
            }],
            tools: Vec::new(),
            seed: None,
            thinking: Thinking::Default,
            thinking_updates: Vec::new(),
            web: false,
            cache_key: None,
        }
    }

    #[derive(Debug, Default, PartialEq, Eq)]
    struct Drained {
        text: String,
        reasoning: String,
        calls: Vec<ToolCall>,
        ending: Option<(Option<Usage>, Stop)>,
    }

    async fn drain<P: Provider>(
        provider: &P,
        request: CompletionRequest,
    ) -> Result<Drained, Error> {
        let mut stream = provider.complete(request).await?;
        let mut drained = Drained::default();
        while let Some(item) = stream.next().await {
            match item? {
                CompletionDelta::Text(chunk) => drained.text.push_str(&chunk),
                CompletionDelta::Reasoning(chunk) => drained.reasoning.push_str(&chunk),
                CompletionDelta::ToolCall(call) => drained.calls.push(call),
                CompletionDelta::ServerCall { .. }
                | CompletionDelta::ServerResponse { .. }
                | CompletionDelta::Grounding(_) => {}
                CompletionDelta::Done { usage, stop } => {
                    drained.ending = Some((Some(usage), stop));
                }
                CompletionDelta::UnmeasuredDone { stop } => {
                    drained.ending = Some((None, stop));
                }
            }
        }
        Ok(drained)
    }

    #[tokio::test]
    async fn collects_text_chunks_and_closing_usage() {
        let usage = Usage {
            input_tokens: 12,
            output_tokens: 3,
        };
        let provider = MockProvider::streaming(vec![
            Ok(CompletionDelta::Reasoning("thinking".to_owned())),
            Ok(CompletionDelta::Text("hello".to_owned())),
            Ok(CompletionDelta::Text(", world".to_owned())),
            Ok(CompletionDelta::Done {
                usage,
                stop: Stop::EndTurn,
            }),
        ]);

        let drained = drain(&provider, request()).await.expect("stream");

        assert_eq!(provider.name(), "mock");
        assert_eq!(
            drained,
            Drained {
                text: "hello, world".to_owned(),
                reasoning: "thinking".to_owned(),
                calls: Vec::new(),
                ending: Some((Some(usage), Stop::EndTurn)),
            }
        );
    }

    #[tokio::test]
    async fn a_turn_that_wants_tools_ends_saying_so() {
        let call = ToolCall {
            id: "Mv4PbWn7".to_owned(),
            index: 0,
            name: "memory_search".to_owned(),
            arguments: r#"{"query": "arc"}"#.to_owned(),
            provider_roundtrip: Vec::new(),
        };
        let provider = MockProvider::streaming(vec![
            Ok(CompletionDelta::ToolCall(call.clone())),
            Ok(CompletionDelta::Done {
                usage: Usage::default(),
                stop: Stop::ToolCalls,
            }),
        ]);

        let drained = drain(&provider, request()).await.expect("stream");

        assert!(drained.text.is_empty());
        assert_eq!(drained.calls, [call]);
        assert_eq!(
            drained.ending,
            Some((Some(Usage::default()), Stop::ToolCalls))
        );
    }

    #[tokio::test]
    async fn setup_failure_yields_no_stream() {
        let provider = MockProvider::failing_setup("no token");

        let err = drain(&provider, request())
            .await
            .expect_err("setup failure");

        assert!(matches!(err, Error::Auth(reason) if reason == "no token"));
    }

    #[tokio::test]
    async fn mid_stream_failure_arrives_after_the_text_before_it() {
        let provider = MockProvider::streaming(vec![
            Ok(CompletionDelta::Text("partial".to_owned())),
            Err(Error::MalformedStream("truncated frame".to_owned())),
        ]);

        let mut stream = provider.complete(request()).await.expect("stream");

        assert_eq!(
            stream.next().await.expect("first item").expect("text"),
            CompletionDelta::Text("partial".to_owned())
        );
        let err = stream
            .next()
            .await
            .expect("second item")
            .expect_err("mid-stream failure");
        assert!(matches!(err, Error::MalformedStream(_)));
    }

    #[test]
    fn http_error_keeps_short_bodies_whole() {
        let err = Error::http(429, "slow down");

        assert!(matches!(err, Error::Http { status: 429, body } if body == "slow down"));
    }

    #[test]
    fn http_error_truncates_long_bodies_on_a_character_boundary() {
        let body = "é".repeat(MAX_BODY_SNIPPET);

        let Error::Http { body: snippet, .. } = Error::http(500, &body) else {
            panic!("expected an HTTP error");
        };

        assert!(snippet.len() <= MAX_BODY_SNIPPET);
        assert!(body.starts_with(&snippet));
        assert!(
            snippet.len() > MAX_BODY_SNIPPET - 4,
            "truncated too eagerly"
        );
    }
}
