//! Shadow evaluation: one frozen corpus case through the production extractor,
//! recording what the model saw and returned.

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use arc_proto::v1::memory_event;
use futures::StreamExt as _;
use futures::future::BoxFuture;

use crate::consolidation::extract::{ModelExtractor, PROMPT_VERSION};
use crate::consolidation::{ExtractError, Extractor as _};
use crate::memory_corpus::Case;
use crate::provider::{
    AccountAllowance, CompletionDelta, CompletionRequest, CompletionStream, Error as ProviderError,
    Provider, Stop, Thinking, Usage,
};

#[derive(Debug)]
pub struct Evaluation {
    pub request: Option<CompletionRequest>,
    pub raw_text: String,
    /// Measured usage stays distinct from an unmeasured ending.
    pub ending: Option<(Option<Usage>, Stop)>,
    pub elapsed: Duration,
    pub events: Result<Vec<memory_event::Event>, ExtractError>,
}

#[tracing::instrument(
    name = "memory.eval.case",
    skip_all,
    fields(
        model = %model,
        provider = tracing::field::Empty,
        case = case.name,
        prompt_version = PROMPT_VERSION,
        outcome = tracing::field::Empty,
        events = tracing::field::Empty,
        elapsed_ms = tracing::field::Empty,
    )
)]
pub async fn run_case(
    provider: Arc<dyn Provider>,
    model: &str,
    thinking: Thinking,
    timeout: Duration,
    case: &Case,
) -> Evaluation {
    let span = tracing::Span::current();
    span.record("provider", provider.name());
    let recorded = Arc::new(Recording::new(provider));
    let capture = Arc::clone(&recorded.capture);
    let extractor = ModelExtractor::new(
        Arc::clone(&recorded) as Arc<dyn Provider>,
        model,
        thinking,
        timeout,
        Some(case.identity.to_owned()),
        case.namespaces.clone(),
    );
    let started = Instant::now();
    let events = extractor.extract(&case.snapshot).await;
    let elapsed = started.elapsed();
    let (request, raw_text, ending) = {
        let mut capture = capture.lock().expect("capture");
        (
            capture.request.take(),
            std::mem::take(&mut capture.text),
            capture.ending,
        )
    };
    span.record("outcome", if events.is_ok() { "ok" } else { "failed" });
    span.record("events", events.as_ref().map_or(0, Vec::len) as u64);
    span.record("elapsed_ms", elapsed.as_millis());
    Evaluation {
        request,
        raw_text,
        ending,
        elapsed,
        events,
    }
}

struct Recording {
    inner: Arc<dyn Provider>,
    capture: Arc<Mutex<Capture>>,
}

impl Recording {
    fn new(inner: Arc<dyn Provider>) -> Self {
        Self {
            inner,
            capture: Arc::new(Mutex::new(Capture::default())),
        }
    }
}

#[derive(Debug, Default)]
struct Capture {
    request: Option<CompletionRequest>,
    text: String,
    ending: Option<(Option<Usage>, Stop)>,
}

impl Capture {
    fn record(&mut self, delta: &CompletionDelta) {
        match delta {
            CompletionDelta::Text(chunk) => self.text.push_str(chunk),
            CompletionDelta::Done { usage, stop } => self.ending = Some((Some(*usage), *stop)),
            CompletionDelta::UnmeasuredDone { stop } => self.ending = Some((None, *stop)),
            CompletionDelta::Reasoning(_)
            | CompletionDelta::ToolCall(_)
            | CompletionDelta::ServerCall { .. }
            | CompletionDelta::ServerResponse { .. }
            | CompletionDelta::Grounding(_) => {}
        }
    }
}

// Provider debug output may contain credentials
impl std::fmt::Debug for Recording {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Recording")
            .field("provider", &self.inner.name())
            .finish_non_exhaustive()
    }
}

impl Provider for Recording {
    fn name(&self) -> &'static str {
        self.inner.name()
    }

    fn endpoint(&self) -> &str {
        self.inner.endpoint()
    }

    fn allowance(&self) -> BoxFuture<'_, Result<Option<AccountAllowance>, ProviderError>> {
        self.inner.allowance()
    }

    fn supports_images(&self) -> bool {
        self.inner.supports_images()
    }

    fn complete(
        &self,
        request: CompletionRequest,
    ) -> BoxFuture<'_, Result<CompletionStream, ProviderError>> {
        let inner = Arc::clone(&self.inner);
        let capture = Arc::clone(&self.capture);
        Box::pin(async move {
            capture.lock().expect("capture").request = Some(request.clone());
            let stream = inner.complete(request).await?;
            let recorded = Arc::clone(&capture);
            Ok(Box::pin(stream.map(move |item| {
                if let Ok(delta) = &item {
                    recorded.lock().expect("capture").record(delta);
                }
                item
            })) as CompletionStream)
        })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use arc_proto::v1::{MemoryRecord, Role, SessionRole, Source, memory_event, memory_record};

    use crate::consolidation::extract::{ModelExtractor, PROMPT};
    use crate::consolidation::{Extractor as _, SessionSnapshot};
    use crate::memory_corpus::{Case, ExpectedAction, ExpectedMemory};
    use crate::projection::{ConsolidationRow, DeletedMemoryEntry, MessageRow};
    use crate::provider::{CompletionDelta, Error as ProviderError, Provider, Stop, Thinking};
    use crate::testkit::{ScriptedProvider, done_reply, turn, usage};

    use super::{Recording, run_case};

    const MODEL: &str = "test-model";
    const TIMEOUT: Duration = Duration::from_secs(30);
    const WRITE: &str = r#"{"operations":[{"op":"write","kind":"preference","namespace":"global","title":"Short commit subjects","summary":"Commits use imperative subject lines","body":"Commits use imperative subject lines up to 72 characters.","links":[]}]}"#;

    fn message_row(seq: u64, role: Role, source: Source, content: &str) -> ConsolidationRow {
        ConsolidationRow {
            seq,
            ts: None,
            row: MessageRow::Message {
                role: role as i32,
                content: content.to_owned(),
                partial: false,
                turn_id: "t-1".to_owned(),
                source: source as i32,
                input_tokens: 0,
                output_tokens: 0,
                elapsed_ms: 0,
                grounding_json: String::new(),
                attachments: Vec::new(),
            },
        }
    }

    fn snapshot() -> SessionSnapshot {
        SessionSnapshot {
            session_id: "s-eval".to_owned(),
            rows: vec![
                message_row(1, Role::User, Source::User, "keep commit subjects short"),
                message_row(2, Role::Assistant, Source::Model, "noted"),
            ],
            latest_seq: 2,
            memory_index: Vec::new(),
            deleted_memory: Vec::new(),
            memory_revision: Some(7),
            role: SessionRole::Chat as i32,
            source: Source::User as i32,
        }
    }

    fn case(snapshot: SessionSnapshot) -> Case {
        Case {
            name: "short-commit-subjects",
            snapshot,
            identity: "Mira is the user. ARC is the assistant.",
            namespaces: vec!["global".to_owned(), "workbench".to_owned()],
            required: Vec::new(),
            forbidden: Vec::new(),
        }
    }

    fn strip_minted(record: &mut MemoryRecord) {
        record.id.clear();
        if let Some(provenance) = record.provenance.as_mut() {
            for entry in &mut provenance.entries {
                entry.ts = None;
            }
        }
    }

    fn record(events: &[memory_event::Event]) -> Vec<String> {
        events
            .iter()
            .map(|event| {
                let mut event = event.clone();
                match &mut event {
                    memory_event::Event::RecordCreated(created) => {
                        if let Some(record) = created.record.as_mut() {
                            strip_minted(record);
                        }
                    }
                    memory_event::Event::RecordSuperseded(superseded) => {
                        if let Some(record) = superseded.record.as_mut() {
                            strip_minted(record);
                        }
                    }
                    _ => {}
                }
                format!("{event:?}")
            })
            .collect()
    }

    #[tokio::test]
    async fn request_carries_archivist_role_cache_key_identity_and_namespaces() {
        let provider = ScriptedProvider::scripted(vec![done_reply(WRITE)]);
        let case = case(snapshot());
        let evaluation = run_case(provider, MODEL, Thinking::Low, TIMEOUT, &case).await;

        let request = evaluation.request.expect("the request is recorded");
        assert_eq!(request.role, SessionRole::Archivist);
        assert_eq!(request.model, MODEL);
        assert_eq!(request.thinking, Thinking::Low);
        assert_eq!(request.cache_key.as_deref(), Some("s-eval"));
        assert_eq!(request.system.as_deref(), Some(PROMPT));
        assert_eq!(request.messages.len(), 1);
        let (role, content) = turn(&request.messages[0]);
        assert_eq!(role, Role::User);
        assert!(content.contains(case.identity));
        assert!(content.contains("global, workbench"));
        assert_eq!(evaluation.raw_text, WRITE);
        assert!(evaluation.events.is_ok());
    }

    #[tokio::test]
    async fn rubric_fields_never_reach_the_request() {
        let provider = ScriptedProvider::scripted(vec![done_reply(WRITE)]);
        let mut case = case(snapshot());
        let baseline = run_case(
            ScriptedProvider::scripted(vec![done_reply(WRITE)]),
            MODEL,
            Thinking::Low,
            TIMEOUT,
            &case,
        )
        .await;
        case.required = vec![
            ExpectedMemory {
                claim: "SENTINEL-CLAIM",
                namespace: "global",
                kind: memory_record::Kind::Preference,
                action: ExpectedAction::Write,
                seq: 1,
                quote: "SENTINEL-QUOTE",
            },
            ExpectedMemory {
                claim: "SENTINEL-SUPERSEDE-CLAIM",
                namespace: "global",
                kind: memory_record::Kind::Preference,
                action: ExpectedAction::Supersede("mr-SENTINEL-TARGET"),
                seq: 1,
                quote: "SENTINEL-SUPERSEDE-QUOTE",
            },
        ];
        case.forbidden = vec!["SENTINEL-FORBIDDEN"];
        let evaluation = run_case(provider, MODEL, Thinking::Low, TIMEOUT, &case).await;
        assert_eq!(
            evaluation.request, baseline.request,
            "changing the rubric must not change the request"
        );
        let request = format!("{:?}", evaluation.request.expect("request"));
        for sentinel in [
            "SENTINEL-CLAIM",
            "SENTINEL-QUOTE",
            "SENTINEL-SUPERSEDE",
            "SENTINEL-TARGET",
            "SENTINEL-FORBIDDEN",
        ] {
            assert!(
                !request.contains(sentinel),
                "{sentinel} leaked into the request"
            );
        }
    }

    #[tokio::test]
    async fn shadow_run_matches_the_production_extractor_across_repeats() {
        let direct_provider = ScriptedProvider::scripted(vec![done_reply(WRITE)]);
        let case = case(snapshot());

        let first = run_case(
            ScriptedProvider::scripted(vec![done_reply(WRITE)]),
            MODEL,
            Thinking::Low,
            TIMEOUT,
            &case,
        )
        .await;
        let second = run_case(
            ScriptedProvider::scripted(vec![done_reply(WRITE)]),
            MODEL,
            Thinking::Low,
            TIMEOUT,
            &case,
        )
        .await;
        assert_eq!(
            first.request, second.request,
            "repeats keep the same seed and cache key"
        );

        let extractor = ModelExtractor::new(
            Arc::clone(&direct_provider) as Arc<dyn Provider>,
            MODEL,
            Thinking::Low,
            TIMEOUT,
            Some(case.identity.to_owned()),
            case.namespaces.clone(),
        );
        let direct = extractor
            .extract(&case.snapshot)
            .await
            .expect("direct extraction");

        assert_eq!(second.request.as_ref(), direct_provider.requests().first());
        let shadow = second.events.expect("shadow extraction");
        assert_eq!(shadow.len(), 1);
        assert_eq!(record(&shadow), record(&direct));
    }

    #[tokio::test]
    async fn deleted_candidate_is_suppressed_but_the_reply_is_retained() {
        let mut snapshot = snapshot();
        snapshot.deleted_memory = vec![DeletedMemoryEntry {
            id: "mr-deleted".to_owned(),
            namespace: "global".to_owned(),
            title: "Short commit subjects".to_owned(),
            summary: "Commits use imperative subject lines".to_owned(),
            deleted_seq: 5,
            deleted_at: None,
        }];
        let provider = ScriptedProvider::scripted(vec![done_reply(WRITE)]);
        let evaluation = run_case(provider, MODEL, Thinking::Low, TIMEOUT, &case(snapshot)).await;

        assert!(evaluation.raw_text.contains("Short commit subjects"));
        assert_eq!(evaluation.ending, Some((Some(usage()), Stop::EndTurn)));
        assert!(matches!(&evaluation.events, Ok(events) if events.is_empty()));
    }

    #[tokio::test]
    async fn failed_passes_cannot_look_like_accepted_empty_output() {
        let filtered = ScriptedProvider::scripted(vec![vec![
            Ok(CompletionDelta::Text(WRITE.to_owned())),
            Ok(CompletionDelta::Done {
                usage: usage(),
                stop: Stop::Filtered,
            }),
        ]]);
        let evaluation = run_case(filtered, MODEL, Thinking::Low, TIMEOUT, &case(snapshot())).await;
        assert!(evaluation.events.is_err());
        assert_eq!(evaluation.ending, Some((Some(usage()), Stop::Filtered)));

        let incomplete = ScriptedProvider::scripted(vec![vec![
            Ok(CompletionDelta::Text(WRITE.to_owned())),
            Ok(CompletionDelta::Done {
                usage: usage(),
                stop: Stop::Incomplete,
            }),
        ]]);
        let evaluation =
            run_case(incomplete, MODEL, Thinking::Low, TIMEOUT, &case(snapshot())).await;
        assert!(evaluation.events.is_err());

        let broken = ScriptedProvider::scripted(vec![vec![
            Ok(CompletionDelta::Text("{\"operations\":".to_owned())),
            Err(ProviderError::MalformedStream(
                "connection reset".to_owned(),
            )),
        ]]);
        let evaluation = run_case(broken, MODEL, Thinking::Low, TIMEOUT, &case(snapshot())).await;
        assert!(evaluation.events.is_err());
        assert_eq!(evaluation.raw_text, "{\"operations\":");
        assert_eq!(evaluation.ending, None);
    }

    #[tokio::test]
    async fn unmeasured_done_leaves_usage_unknown() {
        let provider = ScriptedProvider::scripted(vec![vec![
            Ok(CompletionDelta::Text(WRITE.to_owned())),
            Ok(CompletionDelta::UnmeasuredDone {
                stop: Stop::EndTurn,
            }),
        ]]);
        let evaluation = run_case(provider, MODEL, Thinking::Low, TIMEOUT, &case(snapshot())).await;

        assert_eq!(evaluation.ending, Some((None, Stop::EndTurn)));
        assert!(matches!(&evaluation.events, Ok(events) if events.len() == 1));
    }

    #[tokio::test]
    async fn reasoning_is_forwarded_but_never_retained() {
        let provider = ScriptedProvider::scripted(vec![vec![
            Ok(CompletionDelta::Reasoning(
                "SENTINEL-THOUGHT weighing durability".to_owned(),
            )),
            Ok(CompletionDelta::Text(WRITE.to_owned())),
            Ok(CompletionDelta::Done {
                usage: usage(),
                stop: Stop::EndTurn,
            }),
        ]]);
        let evaluation = run_case(provider, MODEL, Thinking::Low, TIMEOUT, &case(snapshot())).await;

        assert_eq!(evaluation.raw_text, WRITE);
        assert!(!format!("{evaluation:?}").contains("SENTINEL-THOUGHT"));
    }

    #[tokio::test]
    async fn corpus_requests_carry_their_evidence() {
        use crate::memory_corpus::cases;

        for case in cases() {
            let provider = ScriptedProvider::scripted(vec![done_reply(r#"{"operations":[]}"#)]);
            let evaluation = run_case(provider, MODEL, Thinking::Low, TIMEOUT, &case).await;
            let request = evaluation.request.expect("request");
            let (_, content) = turn(&request.messages[0]);
            for expected in &case.required {
                assert!(
                    content.contains(expected.quote),
                    "{}: quotation hidden from the request: {}",
                    case.name,
                    expected.quote
                );
                if let ExpectedAction::Supersede(id) = &expected.action {
                    assert!(
                        content.contains(*id),
                        "{}: supersede target {id} hidden from the request",
                        case.name
                    );
                }
            }
            for entry in &case.snapshot.memory_index {
                assert!(
                    content.contains(&entry.id),
                    "{}: existing record {} hidden from the request",
                    case.name,
                    entry.id
                );
            }
            for entry in &case.snapshot.deleted_memory {
                assert!(
                    content.contains(&entry.id),
                    "{}: deleted record {} hidden from the request",
                    case.name,
                    entry.id
                );
            }
        }
    }

    #[tokio::test]
    async fn the_proxy_forwards_provider_metadata() {
        let provider = ScriptedProvider::scripted(Vec::new());
        let recording = Recording::new(Arc::clone(&provider) as Arc<dyn Provider>);
        assert_eq!(recording.name(), "scripted");
        assert_eq!(recording.endpoint(), provider.endpoint());
        assert!(recording.supports_images());
        assert_eq!(
            format!("{recording:?}"),
            "Recording { provider: \"scripted\", .. }"
        );
        assert!(recording.allowance().await.expect("allowance").is_none());
    }
}
