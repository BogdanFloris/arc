pub mod builtin;
pub mod workspace;

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use arc_proto::v1::{Budget, SessionRole};

use crate::provider::ToolDefinition;
use crate::tool::workspace::Grants;

#[derive(Debug, Clone, Default)]
pub struct TurnContext {
    pub session_id: String,
    pub turn_id: String,
    pub grants: Option<Arc<Grants>>,
    pub command_prefix: Vec<String>,
    /// The serving snapshot's writable namespaces; the tool's own list is the fallback.
    pub namespaces: Option<Arc<Vec<String>>>,
}

impl TurnContext {
    pub fn namespaces<'a>(&'a self, fallback: &'a [String]) -> &'a [String] {
        self.namespaces.as_deref().map_or(fallback, Vec::as_slice)
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct JobRequest {
    pub role: SessionRole,
    pub project: String,
    pub brief: String,
    pub budget: Option<Budget>,
    pub intent: Intent,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Intent {
    Analyze,
    Implement,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ContinueRequest {
    pub session_id: String,
    pub message: String,
}

pub struct ToolReply {
    pub content: String,
    pub changed_paths: Vec<String>,
    pub ok: bool,
    pub memory_events: Vec<arc_proto::v1::memory_event::Event>,
    pub job_request: Option<JobRequest>,
    pub continue_request: Option<ContinueRequest>,
    pub cancel_request: Option<String>,
}

impl ToolReply {
    pub fn ok(content: String) -> Self {
        Self {
            content,
            changed_paths: Vec::new(),
            ok: true,
            memory_events: Vec::new(),
            job_request: None,
            continue_request: None,
            cancel_request: None,
        }
    }

    pub fn error(content: String) -> Self {
        Self {
            content,
            changed_paths: Vec::new(),
            ok: false,
            memory_events: Vec::new(),
            job_request: None,
            continue_request: None,
            cancel_request: None,
        }
    }
}

pub(crate) struct DispatchOutcome {
    pub content: String,
    pub changed_paths: Vec<String>,
    pub ok: bool,
    pub truncated: bool,
    pub memory_events: Vec<arc_proto::v1::memory_event::Event>,
    pub job_request: Option<JobRequest>,
    pub continue_request: Option<ContinueRequest>,
    pub cancel_request: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum ToolSource {
    Builtin,
    Jobs,
    Web,
    SharedWeb,
    Workspace,
    Patch,
    Replacement,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Editing {
    Patch,
    Replacement,
}

impl Editing {
    pub fn for_provider(provider: &str) -> Self {
        if provider == "codex" {
            Self::Patch
        } else {
            Self::Replacement
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Patch => "patch",
            Self::Replacement => "replacement",
        }
    }

    pub fn source(self) -> ToolSource {
        match self {
            Self::Patch => ToolSource::Patch,
            Self::Replacement => ToolSource::Replacement,
        }
    }
}

impl ToolSource {
    pub const ALL: [ToolSource; 7] = [
        ToolSource::Builtin,
        ToolSource::Jobs,
        ToolSource::Web,
        ToolSource::SharedWeb,
        ToolSource::Workspace,
        ToolSource::Patch,
        ToolSource::Replacement,
    ];
}

// matches arcd's default max_tool_result_bytes
pub(crate) const DEFAULT_MAX_RESULT_BYTES: usize = 32 * 1024;

pub trait Tool: Send + Sync {
    fn definition(&self) -> ToolDefinition;
    fn source(&self) -> ToolSource;
    fn execute(
        &self,
        arguments_json: String,
        ctx: TurnContext,
    ) -> Pin<Box<dyn Future<Output = ToolReply> + Send + '_>>;

    fn set_output_budget(&mut self, _bytes: usize) {}
}

pub(crate) fn to_json<T: serde::Serialize>(value: &T) -> String {
    serde_json::to_string(value)
        .unwrap_or_else(|error| format!("ERROR: could not serialize the reply ({error})."))
}

pub struct Registry {
    tools: BTreeMap<String, Box<dyn Tool>>,
    max_tool_result_bytes: usize,
}

impl Default for Registry {
    fn default() -> Self {
        Self::new(32 * 1024)
    }
}

impl Registry {
    pub fn new(max_tool_result_bytes: usize) -> Self {
        Registry {
            tools: BTreeMap::new(),
            max_tool_result_bytes,
        }
    }

    pub fn register(&mut self, mut tool: Box<dyn Tool>) {
        tool.set_output_budget(self.max_tool_result_bytes);
        let name = tool.definition().name;
        debug_assert!(
            !self.tools.contains_key(&name),
            "registry already contains the tool {name}"
        );
        self.tools.insert(name, tool);
    }

    pub(crate) fn definitions(&self, sources: &[ToolSource]) -> Vec<ToolDefinition> {
        self.tools
            .values()
            .filter(|tool| sources.contains(&tool.source()))
            .map(|tool| tool.definition())
            .collect()
    }

    #[tracing::instrument(
        name = "tool.dispatch",
        skip_all,
        fields(tool = name, outcome = tracing::field::Empty)
    )]
    pub(crate) async fn dispatch(
        &self,
        name: &str,
        arguments_json: String,
        ctx: TurnContext,
        sources: &[ToolSource],
    ) -> DispatchOutcome {
        let span = tracing::Span::current();
        let tool = match self.tools.get(name) {
            Some(tool) if sources.contains(&tool.source()) => tool,
            unavailable => {
                let held = unavailable.is_some();
                span.record("outcome", if held { "unheld-tool" } else { "unknown-tool" });
                return DispatchOutcome {
                    content: format!(
                        "ERROR: Tool {name} is not available{}.",
                        if held { " in this session" } else { "" }
                    ),
                    changed_paths: Vec::new(),
                    ok: false,
                    truncated: false,
                    memory_events: Vec::new(),
                    job_request: None,
                    continue_request: None,
                    cancel_request: None,
                };
            }
        };
        let reply = tool.execute(arguments_json, ctx).await;
        span.record("outcome", if reply.ok { "ok" } else { "error" });
        let (content, truncated) = self.truncate(reply.content);
        DispatchOutcome {
            content,
            changed_paths: reply.changed_paths,
            ok: reply.ok,
            truncated,
            memory_events: reply.memory_events,
            job_request: reply.job_request,
            continue_request: reply.continue_request,
            cancel_request: reply.cancel_request,
        }
    }

    fn truncate(&self, content: String) -> (String, bool) {
        if content.len() <= self.max_tool_result_bytes {
            return (content, false);
        }
        let marker = " [truncated]";
        let marker = &marker[..marker.len().min(self.max_tool_result_bytes)];
        let mut cut = self.max_tool_result_bytes - marker.len();
        while !content.is_char_boundary(cut) {
            cut -= 1;
        }
        (format!("{}{marker}", &content[..cut]), true)
    }
}

#[cfg(test)]
mod tests {
    use super::{DEFAULT_MAX_RESULT_BYTES, Registry, Tool, ToolReply, ToolSource, TurnContext};
    use crate::provider::ToolDefinition;
    use std::future::Future;
    use std::pin::Pin;
    use std::sync::Arc;

    struct Scripted {
        name: &'static str,
        content: &'static str,
        ok: bool,
        source: ToolSource,
    }

    fn workspace_registry(max_tool_result_bytes: usize) -> Registry {
        use crate::tool::workspace::{Workspace, tools};
        let mut registry = Registry::new(max_tool_result_bytes);
        for tool in tools(Arc::new(Workspace::new())) {
            registry.register(tool);
        }
        registry
    }

    fn workspace_ctx(root: &std::path::Path) -> TurnContext {
        use crate::tool::workspace::{Grant, Grants, Mode};
        let grants = Grants::new(vec![Grant::new(root, Mode::ReadWrite)]).expect("grants");
        TurnContext {
            grants: Some(Arc::new(grants)),
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn read_pages_keep_their_footer_and_continue_exactly() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("big.txt");
        let lines: Vec<String> = (1..=120)
            .map(|n| format!("{n:04}-{}", "é".repeat(510)))
            .collect();
        std::fs::write(&path, lines.join("\n")).unwrap();
        let registry = workspace_registry(DEFAULT_MAX_RESULT_BYTES);

        let mut collected = Vec::new();
        let mut offset: Option<usize> = None;
        loop {
            let mut args = serde_json::json!({ "path": path });
            if let Some(offset) = offset {
                args["offset"] = offset.into();
            }
            let outcome = registry
                .dispatch(
                    "read",
                    args.to_string(),
                    workspace_ctx(dir.path()),
                    &[ToolSource::Workspace],
                )
                .await;
            assert!(outcome.ok, "{}", outcome.content);
            assert!(
                !outcome.truncated,
                "the page fits the registry cap: {}",
                outcome.content.len()
            );
            assert!(outcome.content.len() <= DEFAULT_MAX_RESULT_BYTES);
            assert!(!outcome.content.contains('\u{FFFD}'), "no split characters");

            let mut page: Vec<&str> = outcome.content.lines().collect();
            let footer = page
                .last()
                .copied()
                .filter(|last| last.starts_with("[lines "));
            if footer.is_some() {
                page.pop();
            }
            offset = footer.and_then(|footer| {
                let next = footer.split_once("continue with offset=")?.1;
                next.trim_end_matches(']').parse().ok()
            });
            collected.extend(page.into_iter().map(str::to_owned));
            if offset.is_none() {
                break;
            }
        }
        assert_eq!(collected, lines, "every line once, in order");
    }

    #[tokio::test]
    async fn a_line_longer_than_a_page_keeps_its_footer_through_the_registry() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("minified.js");
        std::fs::write(&path, "é".repeat(60_000)).unwrap();
        let registry = workspace_registry(DEFAULT_MAX_RESULT_BYTES);

        let outcome = registry
            .dispatch(
                "read",
                serde_json::json!({ "path": path }).to_string(),
                workspace_ctx(dir.path()),
                &[ToolSource::Workspace],
            )
            .await;

        assert!(outcome.ok, "{}", outcome.content);
        assert!(!outcome.truncated);
        assert!(outcome.content.len() <= DEFAULT_MAX_RESULT_BYTES);
        assert!(
            outcome
                .content
                .ends_with("[lines 1-1 of 1; line 1 cut; use bash for the rest]"),
            "{} bytes end with {}",
            outcome.content.len(),
            tail(&outcome.content)
        );
    }

    #[tokio::test]
    async fn noisy_bash_streams_keep_both_diagnostic_tails_through_the_registry() {
        let dir = tempfile::tempdir().unwrap();
        let registry = workspace_registry(DEFAULT_MAX_RESULT_BYTES);

        let outcome = registry
            .dispatch(
                "bash",
                serde_json::json!({ "command": noisy_command() }).to_string(),
                workspace_ctx(dir.path()),
                &[ToolSource::Workspace],
            )
            .await;

        assert!(!outcome.ok, "the command exits nonzero");
        assert!(
            !outcome.truncated,
            "the tool stays inside the registry cap: {}",
            outcome.content.len()
        );
        assert!(outcome.content.len() <= DEFAULT_MAX_RESULT_BYTES);
        assert!(outcome.content.contains("exit 1"), "the header survives");
        assert!(outcome.content.contains("bytes omitted"));
        assert!(outcome.content.contains("ERROR: stdout tail"));
        assert!(outcome.content.contains("--- stderr ---"));
        assert!(
            outcome.content.ends_with("ERROR: stderr tail\n"),
            "{}",
            tail(&outcome.content)
        );
    }

    #[tokio::test]
    async fn a_small_registry_cap_still_keeps_the_bash_stderr_tail() {
        let dir = tempfile::tempdir().unwrap();
        let registry = workspace_registry(8 * 1024);

        let outcome = registry
            .dispatch(
                "bash",
                serde_json::json!({ "command": noisy_command() }).to_string(),
                workspace_ctx(dir.path()),
                &[ToolSource::Workspace],
            )
            .await;

        assert!(!outcome.truncated, "the tool stays inside the cap");
        assert!(outcome.content.len() <= 8 * 1024);
        assert!(
            outcome.content.ends_with("ERROR: stderr tail\n"),
            "{}",
            tail(&outcome.content)
        );
    }

    fn tail(content: &str) -> String {
        content
            .chars()
            .rev()
            .take(80)
            .collect::<Vec<_>>()
            .into_iter()
            .rev()
            .collect()
    }

    fn noisy_command() -> &'static str {
        "head -c 40000 /dev/zero | tr '\\0' 'o'; echo; echo ERROR: stdout tail; \
         head -c 40000 /dev/zero | tr '\\0' 'e' >&2; echo 'ERROR: stderr tail' >&2; exit 1"
    }

    #[tokio::test]
    async fn confirmed_paths_survive_the_tool_result_text_cap() {
        use crate::tool::workspace::{Grant, Grants, Mode, Workspace, write::Write};
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("a.txt");
        let mut registry = Registry::new(4);
        registry.register(Box::new(Write::new(std::sync::Arc::new(Workspace::new()))));
        let outcome = registry
            .dispatch(
                "write",
                serde_json::json!({"path": path, "content": "a"}).to_string(),
                TurnContext {
                    session_id: "child".to_owned(),
                    grants: Some(std::sync::Arc::new(
                        Grants::new(vec![Grant::new(dir.path(), Mode::ReadWrite)]).unwrap(),
                    )),
                    ..Default::default()
                },
                &[ToolSource::Replacement],
            )
            .await;
        assert!(outcome.ok);
        assert!(outcome.truncated);
        assert_eq!(
            outcome.changed_paths,
            [path.canonicalize().unwrap().to_string_lossy()]
        );
    }

    impl Tool for Scripted {
        fn definition(&self) -> ToolDefinition {
            ToolDefinition {
                name: self.name.to_owned(),
                description: String::new(),
                parameters: serde_json::json!({"type": "object", "properties": {}}),
            }
        }

        fn source(&self) -> ToolSource {
            self.source
        }

        fn execute(
            &self,
            _arguments_json: String,
            _ctx: TurnContext,
        ) -> Pin<Box<dyn Future<Output = ToolReply> + Send + '_>> {
            let reply = if self.ok {
                ToolReply::ok(self.content.to_owned())
            } else {
                ToolReply::error(self.content.to_owned())
            };
            Box::pin(async move { reply })
        }
    }

    struct WhereAmI;

    impl Tool for WhereAmI {
        fn definition(&self) -> ToolDefinition {
            ToolDefinition {
                name: "where_am_i".to_owned(),
                description: String::new(),
                parameters: serde_json::json!({"type": "object"}),
            }
        }

        fn source(&self) -> ToolSource {
            ToolSource::Builtin
        }

        fn execute(
            &self,
            _arguments_json: String,
            ctx: TurnContext,
        ) -> Pin<Box<dyn Future<Output = ToolReply> + Send + '_>> {
            Box::pin(async move { ToolReply::ok(format!("{}/{}", ctx.session_id, ctx.turn_id)) })
        }
    }

    fn registry(tools: Vec<Box<dyn Tool>>) -> Registry {
        let mut registry = Registry::new(32 * 1024);
        for tool in tools {
            registry.register(tool);
        }
        registry
    }

    fn names(registry: &Registry, sources: &[ToolSource]) -> Vec<String> {
        registry
            .definitions(sources)
            .into_iter()
            .map(|def| def.name)
            .collect()
    }

    fn scripted(name: &'static str, content: &'static str, ok: bool) -> Box<dyn Tool> {
        sourced(name, content, ok, ToolSource::Builtin)
    }

    fn sourced(
        name: &'static str,
        content: &'static str,
        ok: bool,
        source: ToolSource,
    ) -> Box<dyn Tool> {
        Box::new(Scripted {
            name,
            content,
            ok,
            source,
        })
    }

    #[tokio::test]
    async fn dispatch_hands_the_turn_context_to_the_tool() {
        let mut registry = Registry::new(32 * 1024);
        registry.register(Box::new(WhereAmI));

        let ctx = TurnContext {
            session_id: "s-77".to_owned(),
            turn_id: "t-42".to_owned(),
            grants: None,
            command_prefix: Vec::new(),
            namespaces: None,
        };
        let outcome = registry
            .dispatch("where_am_i", "{}".into(), ctx, &ToolSource::ALL)
            .await;
        assert_eq!(outcome.content, "s-77/t-42");
    }

    #[tokio::test]
    async fn truncation_lands_on_a_char_boundary_inside_the_cap() {
        let mut registry = Registry::new(15);
        registry.register(scripted("accents", "éééééééé", true));

        let outcome = registry
            .dispatch(
                "accents",
                "{}".into(),
                TurnContext::default(),
                &ToolSource::ALL,
            )
            .await;
        assert!(outcome.truncated);
        assert_eq!(outcome.content, "é [truncated]");
        assert!(outcome.content.len() <= 15);
    }

    #[test]
    fn truncation_markers_fit_even_the_smallest_caps() {
        for budget in [0, 1, 4, 11, 12, 13, 64] {
            let (content, truncated) = Registry::new(budget).truncate("é".repeat(100));
            assert!(truncated);
            assert!(content.len() <= budget, "{budget}: {content:?}");
        }
    }

    #[test]
    fn definitions_offers_only_the_sources_asked_for() {
        let registry = registry(vec![
            sourced("recall", "", true, ToolSource::Builtin),
            sourced("read", "", true, ToolSource::Workspace),
        ]);

        assert_eq!(names(&registry, &[ToolSource::Builtin]), ["recall"]);
        assert_eq!(names(&registry, &[ToolSource::Workspace]), ["read"]);
        assert_eq!(names(&registry, &ToolSource::ALL), ["read", "recall"]);
    }

    #[tokio::test]
    async fn a_tool_outside_the_offered_sources_is_unavailable_in_this_session() {
        let registry = registry(vec![sourced(
            "read",
            "workspace result",
            true,
            ToolSource::Workspace,
        )]);

        let outcome = registry
            .dispatch(
                "read",
                "{}".into(),
                TurnContext::default(),
                &[ToolSource::Builtin],
            )
            .await;
        assert!(!outcome.ok);
        assert_eq!(
            outcome.content,
            "ERROR: Tool read is not available in this session."
        );
    }
}
