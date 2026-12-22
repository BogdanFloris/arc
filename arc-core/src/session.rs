use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::PathBuf;
use std::sync::{Arc, Mutex as StdMutex};

use arc_proto::v1::{
    ImageAttachment, MessageAppended, ModelChoice as WireModelChoice, ModelList, Notification,
    Role, RoleEvent, RoleModelSelected, SessionAppended, SessionCompacted, SessionCreated,
    SessionEvent, SessionRole, Source, ToolCallIssued, ToolOutcome, ToolResultRecorded,
};
use arc_proto::v1::{event, notification, role_event, session_event};
use futures::StreamExt as _;

use tokio::sync::broadcast;
use tokio::sync::mpsc;
use tokio::sync::watch;

use crate::compaction;
use crate::projection::{self, MessageRow, SessionSummary};
use crate::provider::{
    self, CompletionDelta, CompletionRequest, Message, Provider, Stop, Thinking, ToolCall, Usage,
};
use crate::runtime::{Handle, View};
use crate::store::{self, Store, now_ts};
use crate::tool::workspace::{Grants, Mode};
use crate::tool::{DispatchOutcome, Registry, ToolSource, TurnContext};

const MAX_EXECUTOR_TOOL_STEPS: usize = 256;

fn max_tool_steps(role: SessionRole) -> usize {
    match role {
        SessionRole::Chat | SessionRole::Executor => MAX_EXECUTOR_TOOL_STEPS,
        _ => 8,
    }
}

fn elapsed_ms_since(start: std::time::Instant) -> u32 {
    u32::try_from(start.elapsed().as_millis()).unwrap_or(u32::MAX)
}

#[derive(Clone, Debug)]
pub struct Runner {
    pub role: SessionRole,
    pub provider: Arc<dyn Provider>,
    pub model: String,
    pub thinking: Thinking,
    pub system: Option<String>,
    pub compact_at: Option<u32>,
    pub context_window: Option<u32>,
    pub editing: crate::tool::Editing,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ModelChoice {
    pub name: String,
    pub provider: String,
    pub model: String,
    pub thinking: Thinking,
    pub editing: crate::tool::Editing,
}

pub struct Engine {
    store: StdMutex<Store>,
    runtime: Handle,
    turns: StdMutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
    live_turns: StdMutex<HashMap<String, LiveTurn>>,
    notifier: Option<broadcast::Sender<Notification>>,
}

#[derive(Debug, Clone)]
pub struct Inbound {
    pub content: String,
    pub source: Source,
    pub attachments: Vec<ImageAttachment>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EngineEvent {
    Accepted {
        session_id: String,
    },
    Delta(String),
    Reasoning(String),
    ToolCallStarted {
        call_id: String,
        index: u32,
        name: String,
        arguments_json: String,
    },
    ToolCallEnded {
        call_id: String,
        outcome: ToolOutcome,
        content: String,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Reply {
    pub session_id: String,
    pub seq: u64,
    pub usage: Option<Usage>,
    pub partial: bool,
    pub step_capped: bool,
    pub grounding_json: String,
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("session store: {0}")]
    Store(#[from] store::Error),

    #[error("session projection: {0}")]
    Projection(#[from] projection::Error),

    #[error("session provider: {0}")]
    Provider(#[from] provider::Error),

    #[error("refusing to send an empty message")]
    EmptyMessage,

    #[error("image attachment: {0}")]
    Attachment(#[from] crate::attachment::Error),

    #[error("the {provider} provider does not support picture attachments")]
    AttachmentsUnsupported { provider: String },

    #[error("no runner is configured for the {role} role")]
    NoRunner { role: String },

    #[error("session {session_id} is pinned to the {pinned} role; this engine serves {serving}")]
    RoleMismatch {
        session_id: String,
        pinned: String,
        serving: String,
    },

    #[error(
        "session {session_id} was recorded on {pinned}; the {role} turn tried {serving}. \
         Use its recorded model to resume."
    )]
    ModelMismatch {
        session_id: String,
        pinned: String,
        role: String,
        serving: String,
    },

    #[error("the model produced no reply")]
    EmptyReply,

    #[error("the model stopped without a complete reply ({reason})")]
    IncompleteReply { reason: &'static str },

    #[error("thinking update position exceeds transcript length")]
    InvalidThinkingPosition,

    #[error("compaction failed: {reason}; no summary was saved")]
    CompactionFailed { reason: String },

    #[error("the turn was cancelled before it produced anything durable")]
    Cancelled,

    #[error("session {session_id} requires unavailable model {choice}")]
    MissingChoice { session_id: String, choice: String },
    #[error("session {session_id} has multiple matches for {provider}/{model}")]
    AmbiguousChoice {
        session_id: String,
        provider: String,
        model: String,
    },

    #[error("`{choice}` is not one of the {role} role's model choices")]
    UnknownChoice { role: String, choice: String },

    #[error("project {project}: could not resolve its granted roots: {source}")]
    Grants {
        project: String,
        #[source]
        source: std::io::Error,
    },

    #[error("session {session_id} does not exist")]
    UnknownSession { session_id: String },

    #[error("unsupported thinking level {thinking} for {provider}/{model}")]
    UnsupportedThinking {
        thinking: String,
        provider: String,
        model: String,
    },

    #[error("session {session_id} has an active turn")]
    ThinkingWhileBusy { session_id: String },

    #[error("session {session_id} uses the retired code role; start a new assistant session")]
    HistoricalSession { session_id: String },
}

impl Engine {
    pub fn new(store: Store, registry: Registry) -> Self {
        Self::with_view(
            store,
            crate::runtime::View {
                registry: Arc::new(registry),
                ..crate::runtime::View::default()
            },
        )
    }

    pub fn with_view(store: Store, view: crate::runtime::View) -> Self {
        Self {
            store: StdMutex::new(store),
            runtime: Handle::new(view),
            turns: StdMutex::new(HashMap::new()),
            live_turns: StdMutex::new(HashMap::new()),
            notifier: None,
        }
    }

    pub fn runtime_handle(&self) -> Handle {
        self.runtime.clone()
    }

    pub fn runtime(&self) -> Arc<crate::runtime::View> {
        self.runtime.snapshot()
    }

    pub fn publish(&self, view: crate::runtime::View) -> Arc<crate::runtime::View> {
        self.runtime.publish(view)
    }

    pub(crate) fn with_store<T>(&self, f: impl FnOnce(&Store) -> T) -> T {
        let store = self.store.lock().expect("store lock poisoned");
        f(&store)
    }

    pub(crate) fn with_store_mut<T>(&self, f: impl FnOnce(&mut Store) -> T) -> T {
        let mut store = self.store.lock().expect("store lock poisoned");
        f(&mut store)
    }

    pub fn cancel_turn(&self, session_id: &str) -> bool {
        let live = self.live_turns.lock().expect("live turns lock poisoned");
        match live.get(session_id) {
            Some(turn) => {
                let _ = turn.cancel.send(true);
                true
            }
            None => false,
        }
    }

    pub fn turn_is_live(&self, session_id: &str) -> bool {
        self.live_turns
            .lock()
            .expect("live turns lock poisoned")
            .contains_key(session_id)
    }

    pub fn queue_message(&self, session_id: &str, content: &str, source: Source) -> bool {
        self.queue_message_with_attachments(session_id, content, source, Vec::new())
    }

    pub fn queue_message_with_attachments(
        &self,
        session_id: &str,
        content: &str,
        source: Source,
        attachments: Vec<ImageAttachment>,
    ) -> bool {
        let live = self.live_turns.lock().expect("live turns lock poisoned");
        match live.get(session_id) {
            Some(turn) => turn
                .inbox
                .send(Inbound {
                    content: content.to_owned(),
                    source,
                    attachments,
                })
                .is_ok(),
            None => false,
        }
    }

    pub(crate) fn turn_guard(&self, session_id: &str) -> Arc<tokio::sync::Mutex<()>> {
        let mut turns = self.turns.lock().expect("turns lock poisoned");
        Arc::clone(
            turns
                .entry(session_id.to_owned())
                .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(()))),
        )
    }

    #[must_use]
    pub fn with_role_choices(self, role_choices: BTreeMap<SessionRole, Vec<ModelChoice>>) -> Self {
        self.runtime.update(|view| view.choices = role_choices);
        self
    }

    #[must_use]
    pub fn with_compaction_runners(self, runners: Vec<(String, Runner)>) -> Self {
        self.runtime.update(|view| view.compaction = runners);
        self
    }

    #[must_use]
    pub fn with_role_identities(
        self,
        role_identities: BTreeMap<SessionRole, (String, String)>,
    ) -> Self {
        self.with_role_choices(
            role_identities
                .into_iter()
                .map(|(role, (provider, model))| {
                    (
                        role,
                        vec![ModelChoice {
                            name: model.clone(),
                            editing: crate::tool::Editing::for_provider(&provider),
                            provider,
                            model,
                            thinking: Thinking::Default,
                        }],
                    )
                })
                .collect(),
        )
    }

    pub fn selected_choice(&self, role: SessionRole) -> Result<Option<String>, Error> {
        Ok(self.current_choice(role)?.map(|choice| choice.name))
    }

    pub fn selected_choice_in(
        &self,
        view: &View,
        role: SessionRole,
    ) -> Result<Option<String>, Error> {
        Ok(self
            .current_choice_in(view, role)?
            .map(|choice| choice.name))
    }

    fn current_choice(&self, role: SessionRole) -> Result<Option<ModelChoice>, Error> {
        self.current_choice_in(&self.runtime.snapshot(), role)
    }

    fn current_choice_in(
        &self,
        view: &View,
        role: SessionRole,
    ) -> Result<Option<ModelChoice>, Error> {
        let Some(choices) = view.choices.get(&role) else {
            return Ok(None);
        };
        let selected = self.with_store(|store| store.projection().role_selection(role))?;
        Ok(selected
            .and_then(|name| choices.iter().find(|choice| choice.name == name))
            .or_else(|| choices.first())
            .cloned())
    }

    fn choice_for(
        &self,
        view: &View,
        role: SessionRole,
        choice: &str,
    ) -> Result<Option<ModelChoice>, Error> {
        if choice.is_empty() {
            return self.current_choice_in(view, role);
        }
        view.choices
            .get(&role)
            .and_then(|menu| menu.iter().find(|entry| entry.name == choice))
            .cloned()
            .map(Some)
            .ok_or_else(|| Error::UnknownChoice {
                role: provider::role_label(role).to_owned(),
                choice: choice.to_owned(),
            })
    }

    pub fn model_list(&self) -> Result<ModelList, Error> {
        self.model_list_in(&self.runtime.snapshot())
    }

    pub fn model_list_in(&self, view: &View) -> Result<ModelList, Error> {
        let mut choices = Vec::new();
        for (role, menu) in &view.choices {
            let selected = self.selected_choice_in(view, *role)?;
            for choice in menu {
                choices.push(WireModelChoice {
                    role: *role as i32,
                    name: choice.name.clone(),
                    provider: choice.provider.clone(),
                    model: choice.model.clone(),
                    thinking: choice.thinking.label().to_owned(),
                    supported_thinking: Self::supported_efforts(
                        view,
                        &choice.provider,
                        &choice.model,
                    )
                    .into_iter()
                    .map(|effort| effort.label().to_owned())
                    .collect(),
                    selected: selected.as_deref() == Some(choice.name.as_str()),
                });
            }
        }
        Ok(ModelList { choices })
    }

    #[tracing::instrument(name = "engine.select_model", skip_all, fields(role = provider::role_label(role), choice))]
    pub fn select_model(&self, role: SessionRole, choice: &str) -> Result<(), Error> {
        let view = self.runtime.snapshot();
        let on_menu = view
            .choices
            .get(&role)
            .is_some_and(|menu| menu.iter().any(|entry| entry.name == choice));
        if !on_menu {
            return Err(Error::UnknownChoice {
                role: provider::role_label(role).to_owned(),
                choice: choice.to_owned(),
            });
        }
        let payload = event::Payload::Role(RoleEvent {
            event: Some(role_event::Event::ModelSelected(RoleModelSelected {
                role: role as i32,
                choice: choice.to_owned(),
            })),
        });
        self.with_store_mut(|store| store.append(Source::User, Some(now_ts()), payload))?;
        if let Some(notifier) = &self.notifier {
            let _ = notifier.send(Notification {
                event: Some(notification::Event::ModelsChanged(self.model_list()?)),
            });
        }
        Ok(())
    }

    #[must_use]
    pub fn with_notifier(mut self, notifier: broadcast::Sender<Notification>) -> Self {
        self.notifier = Some(notifier);
        self
    }

    pub fn create_session(&self, runner: &Runner) -> Result<String, Error> {
        self.create_session_with_choice(runner, "")
    }

    pub fn create_session_with_choice(
        &self,
        runner: &Runner,
        choice: &str,
    ) -> Result<String, Error> {
        self.create_session_with_directory(runner, choice, "")
    }

    pub fn create_session_with_directory(
        &self,
        runner: &Runner,
        choice: &str,
        directory: &str,
    ) -> Result<String, Error> {
        self.create_session_with_directory_in(&self.runtime(), runner, choice, directory, "")
    }

    pub fn create_session_with_directory_in(
        &self,
        view: &View,
        runner: &Runner,
        choice: &str,
        directory: &str,
        thinking: &str,
    ) -> Result<String, Error> {
        self.create_session_in(view, runner, "", runner.role, choice, directory, thinking)
    }

    pub fn create_direct_session(
        &self,
        runner: &Runner,
        project: &str,
        role: SessionRole,
    ) -> Result<String, Error> {
        self.create_direct_session_with_choice(runner, project, role, "")
    }

    pub fn create_direct_session_with_choice(
        &self,
        runner: &Runner,
        project: &str,
        role: SessionRole,
        choice: &str,
    ) -> Result<String, Error> {
        self.create_direct_session_with_choice_in(&self.runtime(), runner, project, role, choice)
    }

    pub fn create_direct_session_with_choice_in(
        &self,
        view: &View,
        runner: &Runner,
        project: &str,
        role: SessionRole,
        choice: &str,
    ) -> Result<String, Error> {
        self.create_session_in(view, runner, project, role, choice, "", "")
    }

    #[allow(clippy::too_many_arguments)]
    fn create_session_in(
        &self,
        view: &View,
        runner: &Runner,
        project: &str,
        role: SessionRole,
        choice: &str,
        directory: &str,
        thinking: &str,
    ) -> Result<String, Error> {
        let mut selected = self.choice_for(view, role, choice)?;
        if let Some(pick) = &mut selected {
            Self::check_effort(view, pick, thinking)?;
        }
        let directory = if directory.is_empty() {
            String::new()
        } else {
            std::fs::canonicalize(directory)
                .map_err(|source| Error::Grants {
                    project: directory.to_owned(),
                    source,
                })?
                .to_string_lossy()
                .into_owned()
        };
        let session_id = uuid::Uuid::new_v4().to_string();
        self.record_created(
            &session_id,
            runner,
            role,
            selected.as_ref(),
            project,
            directory,
            !choice.is_empty() && role == SessionRole::Chat,
        )?;
        Ok(session_id)
    }

    #[allow(clippy::too_many_arguments)]
    fn record_created(
        &self,
        session_id: &str,
        runner: &Runner,
        role: SessionRole,
        selected: Option<&ModelChoice>,
        project: &str,
        working_directory: String,
        remember_choice: bool,
    ) -> Result<(), Error> {
        let editing = selected.map_or(runner.editing, |pick| pick.editing);
        self.record(
            Source::User,
            session_event::Event::SessionCreated(SessionCreated {
                session_id: session_id.to_owned(),
                provider: selected.map_or_else(
                    || runner.provider.name().to_owned(),
                    |pick| pick.provider.clone(),
                ),
                model: selected.map_or_else(|| runner.model.clone(), |pick| pick.model.clone()),
                role: role as i32,
                project: project.to_owned(),
                working_directory,
                remember_choice,
                editing: editing.as_str().to_owned(),
                choice: selected.map_or_else(String::new, |pick| pick.name.clone()),
                thinking: selected
                    .map_or(runner.thinking, |pick| pick.thinking)
                    .label()
                    .to_owned(),
                ..Default::default()
            }),
        )?;
        Ok(())
    }

    pub fn session_thinking(
        &self,
        session_id: &str,
        fallback: Thinking,
    ) -> Result<Thinking, Error> {
        let (value, known) = self.with_store(|store| {
            let projection = store.projection();
            Ok::<_, Error>((
                projection.session_thinking(session_id)?,
                projection.session_identity(session_id)?.is_some(),
            ))
        })?;
        match value {
            None if known => Ok(fallback),
            None => Err(Error::UnknownSession {
                session_id: session_id.to_owned(),
            }),
            Some(label) => Ok(Thinking::from_label(&label).unwrap_or(fallback)),
        }
    }

    fn check_effort(view: &View, choice: &mut ModelChoice, label: &str) -> Result<(), Error> {
        if label.is_empty() || label == choice.thinking.label() {
            return Ok(());
        }
        choice.thinking = Thinking::from_label(label)
            .filter(|level| {
                Self::supported_efforts(view, &choice.provider, &choice.model).contains(level)
            })
            .ok_or_else(|| Error::UnsupportedThinking {
                thinking: label.to_owned(),
                provider: choice.provider.clone(),
                model: choice.model.clone(),
            })?;
        Ok(())
    }

    #[tracing::instrument(
        name = "session.set_model",
        skip_all,
        fields(session_id, choice, thinking)
    )]
    pub fn set_session_model(
        &self,
        session_id: &str,
        choice: &str,
        thinking: &str,
    ) -> Result<(), Error> {
        let guard = self.turn_guard(session_id);
        let _turn = guard.try_lock().map_err(|_| Error::ThinkingWhileBusy {
            session_id: session_id.to_owned(),
        })?;
        let (provider, _) =
            self.session_identity(session_id)?
                .ok_or_else(|| Error::UnknownSession {
                    session_id: session_id.to_owned(),
                })?;
        if self.session_role(session_id)? != Some(SessionRole::Chat) {
            return Err(Error::HistoricalSession {
                session_id: session_id.to_owned(),
            });
        }
        let view = self.runtime();
        let mut selected = self
            .choice_for(&view, SessionRole::Chat, choice)?
            .filter(|pick| !choice.is_empty() && pick.provider == provider)
            .ok_or_else(|| Error::UnknownChoice {
                role: "assistant".into(),
                choice: choice.to_owned(),
            })?;
        Self::check_effort(&view, &mut selected, thinking)?;

        self.record(
            Source::User,
            session_event::Event::SessionModelSelected(arc_proto::v1::SessionModelSelected {
                session_id: session_id.to_owned(),
                choice: selected.name,
                model: selected.model,
                thinking: selected.thinking.label().to_owned(),
            }),
        )?;
        Ok(())
    }

    pub fn set_session_thinking(&self, session_id: &str, label: &str) -> Result<(), Error> {
        let thinking = Thinking::from_label(label).ok_or_else(|| Error::UnsupportedThinking {
            thinking: label.to_owned(),
            provider: String::new(),
            model: String::new(),
        })?;
        let (provider, model) = self
            .with_store(|store| {
                let projection = store.projection();
                Ok::<_, Error>(projection.session_identity(session_id)?)
            })?
            .ok_or_else(|| Error::UnknownSession {
                session_id: session_id.to_owned(),
            })?;
        let efforts = Self::supported_efforts(&self.runtime(), &provider, &model);
        if !efforts.contains(&thinking) {
            return Err(Error::UnsupportedThinking {
                thinking: label.to_owned(),
                provider,
                model,
            });
        }
        let guard = self.turn_guard(session_id);
        let _turn = guard.try_lock().map_err(|_| Error::ThinkingWhileBusy {
            session_id: session_id.to_owned(),
        })?;
        self.record(
            Source::User,
            session_event::Event::SessionThinkingSelected(arc_proto::v1::SessionThinkingSelected {
                session_id: session_id.to_owned(),
                thinking: label.to_owned(),
            }),
        )?;
        Ok(())
    }

    fn supported_efforts(view: &View, provider: &str, model: &str) -> Vec<Thinking> {
        let mut runners = view
            .menus
            .values()
            .flatten()
            .map(|(_, runner)| runner)
            .chain(view.compaction.iter().map(|(_, runner)| runner));
        runners
            .find(|runner| runner.provider.name() == provider)
            .map_or_else(Vec::new, |runner| runner.provider.supported_efforts(model))
    }

    fn grants(&self, session_id: &str, new_session: bool) -> Result<Option<Arc<Grants>>, Error> {
        if new_session {
            return Ok(None);
        }
        // a created session keeps its recorded directory
        if let Some(directory) =
            self.with_store(|store| store.projection().session_working_directory(session_id))?
        {
            if !directory.is_empty() {
                return Ok(Some(Arc::new(Grants::from_recorded(vec![(
                    PathBuf::from(directory),
                    Mode::ReadWrite,
                )]))));
            }
        }
        let recorded = self.with_store(|store| store.projection().session_grants(session_id))?;
        if recorded.is_empty() {
            return Ok(None);
        }
        let roots = recorded
            .into_iter()
            .map(|(root, read_write)| {
                let mode = if read_write {
                    Mode::ReadWrite
                } else {
                    Mode::ReadOnly
                };
                (PathBuf::from(root), mode)
            })
            .collect();
        Ok(Some(Arc::new(Grants::from_recorded(roots))))
    }

    #[tracing::instrument(
        level = "info",
        name = "session.send_message",
        skip_all,
        fields(
            model = %runner.model,
            role = provider::role_label(runner.role),
            thinking = runner.thinking.label(),
            session_id = tracing::field::Empty,
            new_session = tracing::field::Empty,
            outcome = tracing::field::Empty,
            assistant_seq = tracing::field::Empty,
            tool_steps = tracing::field::Empty,
        )
    )]
    pub async fn send_message(
        &self,
        runner: &Runner,
        session_id: Option<&str>,
        content: &str,
        events: mpsc::Sender<EngineEvent>,
    ) -> Result<Reply, Error> {
        self.send_message_from(runner, session_id, content, Source::User, events)
            .await
    }

    pub async fn send_message_from(
        &self,
        runner: &Runner,
        session_id: Option<&str>,
        content: &str,
        source: Source,
        events: mpsc::Sender<EngineEvent>,
    ) -> Result<Reply, Error> {
        self.send_message_from_with_attachments(
            runner,
            session_id,
            content,
            source,
            Vec::new(),
            events,
        )
        .await
    }

    pub async fn send_message_from_with_attachments(
        &self,
        runner: &Runner,
        session_id: Option<&str>,
        content: &str,
        source: Source,
        attachments: Vec<ImageAttachment>,
        events: mpsc::Sender<EngineEvent>,
    ) -> Result<Reply, Error> {
        self.send_message_from_with_attachments_in(
            self.runtime(),
            runner,
            session_id,
            content,
            source,
            attachments,
            events,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn send_message_from_with_attachments_in(
        &self,
        view: Arc<View>,
        runner: &Runner,
        session_id: Option<&str>,
        content: &str,
        source: Source,
        mut attachments: Vec<ImageAttachment>,
        events: mpsc::Sender<EngineEvent>,
    ) -> Result<Reply, Error> {
        if content.trim().is_empty() && attachments.is_empty() {
            return Err(Error::EmptyMessage);
        }
        crate::attachment::validate(&mut attachments)?;
        if !attachments.is_empty() && !runner.provider.supports_images() {
            return Err(Error::AttachmentsUnsupported {
                provider: runner.provider.name().to_owned(),
            });
        }
        let (session_id, new_session) = match session_id {
            Some(id) => (id.to_owned(), false),
            None => (uuid::Uuid::new_v4().to_string(), true),
        };
        self.run_session_turn(
            view,
            runner,
            session_id,
            new_session,
            Some(Inbound {
                content: content.to_owned(),
                source,
                attachments,
            }),
            events,
        )
        .await
    }

    pub async fn continue_session(
        &self,
        runner: &Runner,
        session_id: &str,
        events: mpsc::Sender<EngineEvent>,
    ) -> Result<Reply, Error> {
        self.continue_session_in(self.runtime(), runner, session_id, events)
            .await
    }

    pub async fn continue_session_in(
        &self,
        view: Arc<View>,
        runner: &Runner,
        session_id: &str,
        events: mpsc::Sender<EngineEvent>,
    ) -> Result<Reply, Error> {
        self.run_session_turn(view, runner, session_id.to_owned(), false, None, events)
            .await
    }

    async fn run_session_turn(
        &self,
        view: Arc<View>,
        runner: &Runner,
        session_id: String,
        new_session: bool,
        message: Option<Inbound>,
        events: mpsc::Sender<EngineEvent>,
    ) -> Result<Reply, Error> {
        let span = tracing::Span::current();
        span.record("session_id", session_id.as_str());
        span.record("new_session", new_session);
        let turn_id = uuid::Uuid::new_v4().to_string();

        let guard = self.turn_guard(&session_id);
        let turn = guard.lock().await;

        if !new_session {
            self.enforce_pin(runner, &session_id)?;
        }
        let sources = tool_sources();
        let command_prefix: Vec<String> = Vec::new();
        let grants = self.grants(&session_id, new_session)?;

        if new_session {
            let selected = view.choices.get(&runner.role).and_then(|menu| {
                menu.iter().find(|choice| {
                    choice.provider == runner.provider.name()
                        && choice.model == runner.model
                        && choice.thinking == runner.thinking
                })
            });
            self.record_created(
                &session_id,
                runner,
                runner.role,
                selected,
                "",
                String::new(),
                false,
            )?;
        }
        if let Some(message) = message {
            self.record(
                message.source,
                session_event::Event::MessageAppended(MessageAppended {
                    session_id: session_id.clone(),
                    role: Role::User as i32,
                    content: message.content,
                    partial: false,
                    turn_id: turn_id.clone(),
                    attachments: message.attachments,
                    ..Default::default()
                }),
            )?;
        }

        let reply = self
            .drive_turn(
                &view,
                runner,
                &session_id,
                &turn_id,
                &sources,
                grants.as_ref(),
                &command_prefix,
                &events,
            )
            .await;
        drop(turn);
        reply
    }

    #[allow(clippy::too_many_arguments)]
    async fn drive_turn(
        &self,
        view: &View,
        runner: &Runner,
        session_id: &str,
        turn_id: &str,
        sources: &[ToolSource],
        grants: Option<&Arc<Grants>>,
        command_prefix: &[String],
        events: &mpsc::Sender<EngineEvent>,
    ) -> Result<Reply, Error> {
        let _ = events
            .send(EngineEvent::Accepted {
                session_id: session_id.to_owned(),
            })
            .await;

        let span = tracing::Span::current();
        let turn_start = std::time::Instant::now();
        let (mut transcript, system) = self.open_turn(runner, session_id)?;
        let mut total_usage: Option<Usage> = None;
        let mut steps = 0;

        let (cancel_tx, mut cancel_rx) = watch::channel(false);
        let (inbox_tx, mut inbox_rx) = mpsc::unbounded_channel::<Inbound>();
        self.live_turns
            .lock()
            .expect("live turns lock poisoned")
            .insert(
                session_id.to_owned(),
                LiveTurn {
                    cancel: cancel_tx,
                    inbox: inbox_tx,
                },
            );
        let _turn_guard = TurnRegistration {
            live: &self.live_turns,
            session_id,
        };

        let mut attempted_compaction = None;
        loop {
            // the last step offers no tools, so the model has to answer
            let last_step = steps >= max_tool_steps(runner.role);
            let request = self.completion_request(
                view,
                runner,
                session_id,
                system.clone(),
                transcript.clone(),
                last_step,
                sources,
            )?;

            let (ending, text, reasoning, calls, step_usage) =
                Self::run_completion(runner, request, events, &mut total_usage, &mut cancel_rx)
                    .await?;
            if let Some(usage) = step_usage {
                self.record(
                    Source::System,
                    session_event::Event::ContextMeasured(arc_proto::v1::ContextMeasured {
                        session_id: session_id.to_owned(),
                        input_tokens: usage.input_tokens,
                        context_window: runner.context_window,
                        compact_at: runner.compact_at,
                    }),
                )?;
            }
            let over_budget = runner
                .compact_at
                .is_some_and(|limit| step_usage.is_some_and(|usage| usage.input_tokens >= limit));

            let completed_seq = match ending {
                Ending::Done(Stop::ToolCalls) if !last_step && !calls.is_empty() => {
                    steps += 1;
                    span.record("tool_steps", steps);
                    let cancelled = self
                        .tool_step(
                            view,
                            session_id,
                            turn_id,
                            text,
                            reasoning,
                            calls,
                            sources,
                            grants,
                            command_prefix,
                            &mut transcript,
                            events,
                            &mut cancel_rx,
                        )
                        .await?;
                    if cancelled {
                        span.record("outcome", "cancelled");
                        // the step's own text, if any, already landed as a
                        // durable message above tool_step; nothing new to add
                        break Ok(Reply {
                            session_id: session_id.to_owned(),
                            seq: 0,
                            usage: total_usage,
                            partial: true,
                            step_capped: false,
                            grounding_json: String::new(),
                        });
                    }
                    self.drain_inbox(session_id, turn_id, &mut inbox_rx, &mut transcript)?;
                    None
                }
                Ending::Done(stop) => {
                    let partial = stop.is_incomplete();
                    if partial && text.is_empty() {
                        if self.drain_inbox(session_id, turn_id, &mut inbox_rx, &mut transcript)? {
                            continue;
                        }
                        span.record("outcome", stop.outcome());
                        break Err(Error::IncompleteReply {
                            reason: stop.outcome(),
                        });
                    }
                    let elapsed_ms = elapsed_ms_since(turn_start);
                    let seq = self.append_reply(
                        session_id,
                        turn_id,
                        &text,
                        partial,
                        total_usage,
                        elapsed_ms,
                    )?;
                    transcript.push(Message::Text {
                        role: Role::Assistant,
                        content: text,
                        reasoning: None,
                    });
                    // a message that lands right as the model stops keeps
                    // the turn going instead of ending it unanswered
                    let steered =
                        self.drain_inbox(session_id, turn_id, &mut inbox_rx, &mut transcript)?;
                    (!steered).then_some((seq, stop))
                }
                Ending::Cut { cancelled } if text.is_empty() => {
                    span.record("outcome", if cancelled { "cancelled" } else { "error" });
                    break Err(if cancelled {
                        Error::Cancelled
                    } else {
                        Error::EmptyReply
                    });
                }
                Ending::Cut { cancelled } => {
                    let elapsed_ms = elapsed_ms_since(turn_start);
                    let seq = self.append_reply(
                        session_id,
                        turn_id,
                        &text,
                        true,
                        total_usage,
                        elapsed_ms,
                    )?;
                    span.record("outcome", if cancelled { "cancelled" } else { "partial" });
                    span.record("assistant_seq", seq);
                    break Ok(Reply {
                        session_id: session_id.to_owned(),
                        seq,
                        usage: None,
                        partial: true,
                        step_capped: last_step,
                        grounding_json: String::new(),
                    });
                }
                Ending::Failed(error) => {
                    if !text.is_empty() {
                        let elapsed_ms = elapsed_ms_since(turn_start);
                        let seq = self.append_reply(
                            session_id,
                            turn_id,
                            &text,
                            true,
                            total_usage,
                            elapsed_ms,
                        )?;
                        span.record("assistant_seq", seq);
                    }
                    span.record("outcome", "error");
                    break Err(error.into());
                }
            };
            if over_budget && completed_seq.is_none_or(|(_, stop)| !stop.is_incomplete()) {
                let cutoff = self.compaction_cutoff(session_id)?;
                if cutoff > attempted_compaction {
                    attempted_compaction = cutoff;
                    if self.compact_in(view, runner, session_id, turn_id).await?
                        && completed_seq.is_none()
                    {
                        let rows = self
                            .with_store(|store| store.projection().lineage_messages(session_id))?;
                        transcript = rebuild_transcript(&rows);
                    }
                }
            }
            if let Some((seq, stop)) = completed_seq {
                let partial = stop.is_incomplete();
                span.record("outcome", if partial { stop.outcome() } else { "done" });
                span.record("assistant_seq", seq);
                break Ok(Reply {
                    session_id: session_id.to_owned(),
                    seq,
                    usage: total_usage,
                    partial,
                    step_capped: last_step,
                    grounding_json: String::new(),
                });
            }
        }
    }

    async fn run_completion(
        runner: &Runner,
        request: CompletionRequest,
        events: &mpsc::Sender<EngineEvent>,
        total_usage: &mut Option<Usage>,
        cancel_rx: &mut watch::Receiver<bool>,
    ) -> Result<(Ending, String, String, Vec<ToolCall>, Option<Usage>), Error> {
        let mut stream = runner.provider.complete(request).await?;
        let mut text = String::new();
        let mut reasoning = String::new();
        let mut calls = Vec::new();
        let mut step_usage: Option<Usage> = None;
        let ending = loop {
            let delta = tokio::select! {
                _ = cancel_rx.changed() => break Ending::Cut { cancelled: true },
                delta = stream.next() => delta,
            };
            match delta {
                Some(Ok(CompletionDelta::Text(chunk))) => {
                    text.push_str(&chunk);
                    let _ = events.send(EngineEvent::Delta(chunk)).await;
                }
                Some(Ok(CompletionDelta::Reasoning(chunk))) => {
                    reasoning.push_str(&chunk);
                    let _ = events.send(EngineEvent::Reasoning(chunk)).await;
                }
                Some(Ok(CompletionDelta::ToolCall(call))) => calls.push(call),
                Some(Ok(CompletionDelta::UnmeasuredDone { stop })) => {
                    break Ending::Done(stop);
                }
                Some(Ok(CompletionDelta::Done { usage, stop })) => {
                    let total = total_usage.get_or_insert(Usage::default());
                    total.input_tokens = total.input_tokens.saturating_add(usage.input_tokens);
                    total.output_tokens = total.output_tokens.saturating_add(usage.output_tokens);
                    step_usage = Some(usage);
                    break Ending::Done(stop);
                }
                Some(Ok(_)) => {}
                Some(Err(error)) => break Ending::Failed(error),
                None => break Ending::Cut { cancelled: false },
            }
        };
        let (text, reasoning) = split_leaked_thinking(text, reasoning);
        Ok((ending, text, reasoning, calls, step_usage))
    }

    #[allow(clippy::too_many_arguments)]
    async fn tool_step(
        &self,
        view: &View,
        session_id: &str,
        turn_id: &str,
        text: String,
        reasoning: String,
        mut calls: Vec<ToolCall>,
        sources: &[ToolSource],
        grants: Option<&Arc<Grants>>,
        command_prefix: &[String],
        transcript: &mut Vec<Message>,
        events: &mpsc::Sender<EngineEvent>,
        cancel_rx: &mut watch::Receiver<bool>,
    ) -> Result<bool, Error> {
        if !text.is_empty() {
            self.record(
                Source::Model,
                session_event::Event::MessageAppended(MessageAppended {
                    session_id: session_id.to_owned(),
                    role: Role::Assistant as i32,
                    content: text.clone(),
                    partial: false,
                    turn_id: turn_id.to_owned(),
                    ..Default::default()
                }),
            )?;
            transcript.push(Message::Text {
                role: Role::Assistant,
                content: text,
                reasoning: None,
            });
        }

        calls.sort_unstable_by_key(|call| call.index);
        // models sometimes omit or repeat call ids; the log needs them unique
        let mut seen = self.with_store(|store| store.projection().call_ids(session_id))?;
        for call in &mut calls {
            if call.id.is_empty() || seen.contains(&call.id) {
                call.id = uuid::Uuid::new_v4().to_string();
            }
            seen.insert(call.id.clone());
        }

        for call in &calls {
            self.record(
                Source::Model,
                session_event::Event::ToolCallIssued(ToolCallIssued {
                    session_id: session_id.to_owned(),
                    turn_id: turn_id.to_owned(),
                    call_id: call.id.clone(),
                    index: call.index,
                    name: call.name.clone(),
                    arguments_json: call.arguments.clone(),
                    provider_roundtrip: call.provider_roundtrip.clone(),
                }),
            )?;
            let _ = events
                .send(EngineEvent::ToolCallStarted {
                    call_id: call.id.clone(),
                    index: call.index,
                    name: call.name.clone(),
                    arguments_json: call.arguments.clone(),
                })
                .await;
        }

        let mut results = Vec::with_capacity(calls.len());
        let mut cancelled = false;
        for call in &calls {
            let ctx = TurnContext {
                session_id: session_id.to_owned(),
                turn_id: turn_id.to_owned(),
                grants: grants.cloned(),
                command_prefix: command_prefix.to_vec(),
            };
            let dispatch = view
                .registry
                .dispatch(&call.name, call.arguments.clone(), ctx, sources);
            // Dropping dispatch kills Bash's process group.
            let outcome = tokio::select! {
                outcome = dispatch => outcome,
                _ = cancel_rx.changed() => {
                    cancelled = true;
                    break;
                }
            };
            let DispatchOutcome {
                content,
                changed_paths,
                ok,
                truncated,
                ..
            } = outcome;
            let outcome = if ok {
                ToolOutcome::Ok
            } else {
                ToolOutcome::Error
            };
            self.record(
                Source::System,
                session_event::Event::ToolResultRecorded(ToolResultRecorded {
                    session_id: session_id.to_owned(),
                    turn_id: turn_id.to_owned(),
                    call_id: call.id.clone(),
                    outcome: outcome as i32,
                    content: content.clone(),
                    truncated,
                    changed_paths,
                }),
            )?;
            let _ = events
                .send(EngineEvent::ToolCallEnded {
                    call_id: call.id.clone(),
                    outcome,
                    content: content.clone(),
                })
                .await;
            results.push((call.id.clone(), content));
        }

        if cancelled {
            for call in calls.iter().skip(results.len()) {
                let content = "cancelled by the user".to_owned();
                self.record(
                    Source::System,
                    session_event::Event::ToolResultRecorded(ToolResultRecorded {
                        changed_paths: Vec::new(),
                        session_id: session_id.to_owned(),
                        turn_id: turn_id.to_owned(),
                        call_id: call.id.clone(),
                        outcome: ToolOutcome::Error as i32,
                        content: content.clone(),
                        truncated: false,
                    }),
                )?;
                let _ = events
                    .send(EngineEvent::ToolCallEnded {
                        call_id: call.id.clone(),
                        outcome: ToolOutcome::Error,
                        content: content.clone(),
                    })
                    .await;
            }
            return Ok(true);
        }

        transcript.push(Message::ToolCalls {
            calls,
            reasoning: (!reasoning.is_empty()).then_some(reasoning),
        });
        for (call_id, content) in results {
            transcript.push(Message::ToolResult { call_id, content });
        }
        Ok(false)
    }

    fn enforce_pin(&self, runner: &Runner, session_id: &str) -> Result<(), Error> {
        match self.with_store(|store| store.projection().session_role(session_id))? {
            Some(provider::LEGACY_DIRECT_ROLE) => {
                return Err(Error::HistoricalSession {
                    session_id: session_id.to_owned(),
                });
            }
            // sessions logged before roles exist stay unpinned
            Some(pinned) if pinned == SessionRole::Unspecified as i32 => return Ok(()),
            Some(pinned) if pinned != runner.role as i32 => {
                return Err(Error::RoleMismatch {
                    session_id: session_id.to_owned(),
                    pinned: role_name(pinned),
                    serving: provider::role_label(runner.role).to_owned(),
                });
            }
            Some(_) | None => {}
        }
        match self.identity_mismatch(runner, session_id) {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }

    fn identity_mismatch(&self, runner: &Runner, session_id: &str) -> Option<Error> {
        let recorded = self
            .with_store(|store| store.projection().session_identity(session_id))
            .ok()
            .flatten()?;
        if recorded.0.is_empty() && recorded.1.is_empty() {
            return None;
        }
        let current = (runner.provider.name().to_owned(), runner.model.clone());
        if recorded == current {
            return None;
        }
        Some(Error::ModelMismatch {
            session_id: session_id.to_owned(),
            pinned: identity_label(&recorded.0, &recorded.1),
            role: provider::role_label(runner.role).to_owned(),
            serving: identity_label(&current.0, &current.1),
        })
    }

    pub fn sessions(&self) -> Result<Vec<SessionSummary>, Error> {
        Ok(self.with_store(|store| store.projection().sessions())?)
    }

    pub fn session_choice(&self, session_id: &str) -> Result<Option<String>, Error> {
        Ok(self.with_store(|store| store.projection().session_choice(session_id))?)
    }

    pub fn session_identity(&self, session_id: &str) -> Result<Option<(String, String)>, Error> {
        Ok(self.with_store(|store| store.projection().session_identity(session_id))?)
    }

    pub fn session_project(&self, session_id: &str) -> Result<Option<String>, Error> {
        Ok(self.with_store(|store| store.projection().session_project(session_id))?)
    }

    pub fn session_working_directory(&self, session_id: &str) -> Result<Option<String>, Error> {
        Ok(self.with_store(|store| store.projection().session_working_directory(session_id))?)
    }

    pub fn session_usage_tokens(&self, session_id: &str) -> Result<u64, Error> {
        let rows = self.with_store(|store| store.projection().messages(session_id))?;
        Ok(rows.iter().fold(0u64, |total, row| match row {
            MessageRow::Message {
                input_tokens,
                output_tokens,
                ..
            } => total + u64::from(*input_tokens) + u64::from(*output_tokens),
            _ => total,
        }))
    }

    pub fn changed_paths_for_reply(
        &self,
        session_id: &str,
        reply_seq: u64,
    ) -> Result<Option<Vec<String>>, Error> {
        Ok(self.with_store(|store| {
            store
                .projection()
                .changed_paths_for_reply(session_id, reply_seq)
        })?)
    }

    pub fn append_message(
        &self,
        session_id: &str,
        content: &str,
        source: Source,
    ) -> Result<(), Error> {
        self.record(
            source,
            session_event::Event::MessageAppended(MessageAppended {
                session_id: session_id.to_owned(),
                role: Role::User as i32,
                content: content.to_owned(),
                partial: false,
                turn_id: uuid::Uuid::new_v4().to_string(),
                ..Default::default()
            }),
        )?;
        Ok(())
    }

    pub fn last_assistant_message(&self, session_id: &str) -> Result<Option<String>, Error> {
        let rows = self.with_store(|store| store.projection().messages(session_id))?;
        Ok(rows.into_iter().rev().find_map(|row| match row {
            MessageRow::Message { role, content, .. }
                if role == Role::Assistant as i32 && !content.is_empty() =>
            {
                Some(content)
            }
            _ => None,
        }))
    }

    pub fn session_role(&self, session_id: &str) -> Result<Option<SessionRole>, Error> {
        let raw = self.with_store(|store| store.projection().session_role(session_id))?;
        if raw == Some(provider::LEGACY_DIRECT_ROLE) {
            return Err(Error::HistoricalSession {
                session_id: session_id.to_owned(),
            });
        }
        Ok(raw.and_then(|role| SessionRole::try_from(role).ok()))
    }

    #[cfg(test)]
    pub(crate) fn transcript(
        &self,
        session_id: &str,
    ) -> Result<Vec<arc_proto::v1::HistoryEntry>, Error> {
        Ok(self
            .with_store(|store| store.projection().messages(session_id))?
            .into_iter()
            .map(projection::history_entry)
            .collect())
    }

    fn record(&self, source: Source, payload: session_event::Event) -> Result<u64, Error> {
        let session_id = session_id_of(&payload).to_owned();
        let payload = event::Payload::Session(SessionEvent {
            event: Some(payload),
        });
        let seq = self.with_store_mut(|store| store.append(source, Some(now_ts()), payload))?;
        self.notify_appended(session_id);
        Ok(seq)
    }

    fn notify_appended(&self, session_id: String) {
        let Some(notifier) = &self.notifier else {
            return;
        };
        let _ = notifier.send(Notification {
            event: Some(notification::Event::SessionAppended(SessionAppended {
                session_id,
            })),
        });
    }

    // arrival order: a message sent while the turn is between steps lands
    // in the transcript exactly where it was queued
    fn drain_inbox(
        &self,
        session_id: &str,
        turn_id: &str,
        inbox_rx: &mut mpsc::UnboundedReceiver<Inbound>,
        transcript: &mut Vec<Message>,
    ) -> Result<bool, Error> {
        let mut delivered = false;
        while let Ok(inbound) = inbox_rx.try_recv() {
            self.record(
                inbound.source,
                session_event::Event::MessageAppended(MessageAppended {
                    session_id: session_id.to_owned(),
                    role: Role::User as i32,
                    content: inbound.content.clone(),
                    partial: false,
                    turn_id: turn_id.to_owned(),
                    attachments: inbound.attachments.clone(),
                    ..Default::default()
                }),
            )?;
            if inbound.attachments.is_empty() {
                transcript.push(Message::Text {
                    role: Role::User,
                    content: label_authorship(inbound.source as i32, inbound.content),
                    reasoning: None,
                });
            } else {
                transcript.push(Message::UserWithAttachments {
                    content: label_authorship(inbound.source as i32, inbound.content),
                    attachments: inbound.attachments,
                });
            }
            tracing::info!(
                session_id,
                source = ?inbound.source,
                "delivered a queued message at a turn step boundary"
            );
            delivered = true;
        }
        Ok(delivered)
    }

    #[allow(clippy::too_many_arguments)]
    fn append_reply(
        &self,
        session_id: &str,
        turn_id: &str,
        text: &str,
        partial: bool,
        usage: Option<Usage>,
        elapsed_ms: u32,
    ) -> Result<u64, Error> {
        let usage = usage.unwrap_or_default();
        self.record(
            Source::Model,
            session_event::Event::MessageAppended(MessageAppended {
                session_id: session_id.to_owned(),
                role: Role::Assistant as i32,
                content: text.to_owned(),
                partial,
                turn_id: turn_id.to_owned(),
                input_tokens: usage.input_tokens,
                output_tokens: usage.output_tokens,
                elapsed_ms,
                ..Default::default()
            }),
        )
    }

    /// Compacts an eligible prefix; failures leave its history untouched.
    #[tracing::instrument(
        name = "session.compact",
        skip_all,
        fields(
            role = provider::role_label(runner.role),
            session_id,
            turn_id = %turn_id,
            through_seq = tracing::field::Empty,
            model = tracing::field::Empty,
            input_tokens = tracing::field::Empty,
            output_tokens = tracing::field::Empty,
            outcome = tracing::field::Empty,
        )
    )]
    pub async fn compact(
        &self,
        runner: &Runner,
        session_id: &str,
        turn_id: &str,
    ) -> Result<bool, Error> {
        self.compact_in(&self.runtime(), runner, session_id, turn_id)
            .await
    }

    pub async fn compact_in(
        &self,
        view: &View,
        _runner: &Runner,
        session_id: &str,
        _turn_id: &str,
    ) -> Result<bool, Error> {
        let span = tracing::Span::current();

        let Some(through_seq) = self.compaction_cutoff(session_id)? else {
            tracing::info!(session_id, "nothing to compact");
            span.record("outcome", "nothing_to_compact");
            return Ok(false);
        };
        span.record("through_seq", through_seq);

        let prefix =
            self.with_store(|store| store.projection().compaction_rows(session_id, through_seq))?;
        if prefix.is_empty() {
            tracing::info!(session_id, "nothing to compact");
            span.record("outcome", "nothing_to_compact");
            return Ok(false);
        }
        let original_rows =
            self.with_store(|store| store.projection().original_lineage_rows(session_id))?;
        let users_words = recent_user_words(&original_rows, through_seq);
        let preserved_bytes = render_compaction_summary("", &users_words).len();

        let choice = self
            .current_choice_in(view, SessionRole::Archivist)?
            .ok_or_else(|| Error::NoRunner {
                role: "archivist".to_owned(),
            })?;
        let compact_runner = view
            .compaction
            .iter()
            .find(|(name, _)| *name == choice.name)
            .map(|(_, runner)| runner)
            .ok_or_else(|| Error::NoRunner {
                role: "archivist compaction".to_owned(),
            })?;
        span.record("model", &compact_runner.model);
        let request = compaction::request(compact_runner, session_id, &prefix);

        let (mut model_text, usage) = self
            .compaction_completion(compact_runner, request)
            .await
            .map_err(|reason| {
                span.record("outcome", "provider_error");
                tracing::warn!(session_id, %reason, "compaction call failed");
                Error::CompactionFailed { reason }
            })?;
        span.record("input_tokens", usage.input_tokens);
        span.record("output_tokens", usage.output_tokens);
        tracing::info!(draft_bytes = model_text.len(), "compaction draft received");

        let mut summary = render_compaction_summary(&model_text, &users_words);
        if let Err(reason) = compaction::validate(&model_text, &summary) {
            if model_text.trim().is_empty() {
                span.record("outcome", "empty_draft");
                return Err(Error::CompactionFailed { reason });
            }
            let mut draft_end = model_text.len().min(MAX_COMPACTION_SUMMARY_BYTES);
            while !model_text.is_char_boundary(draft_end) {
                draft_end -= 1;
            }
            let repair = CompletionRequest {
                model: compact_runner.model.clone(),
                role: compact_runner.role,
                thinking: compact_runner.thinking,
                thinking_updates: Vec::new(),
                system: Some(compaction::REPAIR_PROMPT.to_owned()),
                messages: vec![Message::Text {
                    role: Role::User,
                    content: format!(
                        "Validation error: {reason}\n\
                         Maximum summary bytes before ARC appends user messages: {}\n\n\
                         Draft:\n{}",
                        MAX_COMPACTION_SUMMARY_BYTES - preserved_bytes,
                        &model_text[..draft_end]
                    ),
                    reasoning: None,
                }],
                tools: Vec::new(),
                cache_key: Some(session_id.to_owned()),
            };
            (model_text, _) = self
                .compaction_completion(compact_runner, repair)
                .await
                .map_err(|reason| {
                    span.record("outcome", "repair_error");
                    tracing::warn!(session_id, %reason, "compaction repair failed");
                    Error::CompactionFailed { reason }
                })?;
            tracing::info!(
                repair_bytes = model_text.len(),
                "compaction repair received"
            );
            summary = render_compaction_summary(&model_text, &users_words);
            compaction::validate(&model_text, &summary).map_err(|reason| {
                span.record("outcome", "invalid_repair");
                tracing::warn!(session_id, %reason, "compaction repair failed validation");
                Error::CompactionFailed { reason }
            })?;
        }

        self.record(
            Source::Model,
            session_event::Event::SessionCompacted(SessionCompacted {
                session_id: session_id.to_owned(),
                through_seq,
                summary,
                prompt_version: COMPACTION_PROMPT_VERSION.to_owned(),
                model: compact_runner.model.clone(),
            }),
        )?;
        span.record("outcome", "compacted");
        Ok(true)
    }

    fn compaction_cutoff(&self, session_id: &str) -> Result<Option<u64>, Error> {
        let (own_user_seqs, rows) = self.with_store(|store| {
            Ok::<_, Error>((
                store.projection().own_user_message_seqs(session_id)?,
                store.projection().lineage_messages_with_seq(session_id)?,
            ))
        })?;
        let exchange_cutoff = if own_user_seqs.len() >= 3 {
            own_user_seqs.get(own_user_seqs.len() - 2)
        } else {
            own_user_seqs.last()
        }
        .and_then(|seq| seq.checked_sub(1));
        let mut open = std::collections::HashSet::new();
        let mut batches = Vec::new();
        for (seq, row) in &rows {
            match row {
                MessageRow::ToolCall { call_id, .. } => {
                    open.insert(call_id);
                }
                MessageRow::ToolResult { call_id, .. }
                    if open.remove(call_id) && open.is_empty() =>
                {
                    batches.push(*seq);
                }
                _ => {}
            }
        }
        let batch_cutoff = batches.len().checked_sub(3).map(|i| batches[i]);
        let cutoff = exchange_cutoff.max(batch_cutoff);
        Ok(cutoff.filter(|cutoff| {
            rows.iter()
                .any(|(seq, row)| *seq <= *cutoff && !matches!(row, MessageRow::Checkpoint { .. }))
        }))
    }

    /// A single non-streamed completion for the compaction pass: no tools
    /// offered, so a tool call back is a provider that ignored the system
    /// prompt, not a turn to drive.
    async fn compaction_completion(
        &self,
        runner: &Runner,
        request: CompletionRequest,
    ) -> Result<(String, Usage), String> {
        let mut stream = runner
            .provider
            .complete(request)
            .await
            .map_err(|error| format!("provider refused the request: {error}"))?;
        let mut text = String::new();
        let mut usage = Usage::default();
        let mut finished = false;
        while let Some(item) = stream.next().await {
            match item.map_err(|error| format!("stream failed: {error}"))? {
                CompletionDelta::Text(chunk) => text.push_str(&chunk),
                CompletionDelta::ToolCall(call) => {
                    return Err(format!(
                        "the model called {} with no tools offered",
                        call.name
                    ));
                }
                CompletionDelta::Done {
                    usage: step_usage,
                    stop: Stop::EndTurn,
                } => {
                    usage = step_usage;
                    finished = true;
                }
                CompletionDelta::Done {
                    stop: Stop::ToolCalls,
                    ..
                }
                | CompletionDelta::UnmeasuredDone {
                    stop: Stop::ToolCalls,
                } => {
                    return Err("the model stopped for tool calls with no tools offered".to_owned());
                }
                CompletionDelta::UnmeasuredDone {
                    stop: Stop::EndTurn,
                } => finished = true,
                CompletionDelta::Done { stop, .. } | CompletionDelta::UnmeasuredDone { stop } => {
                    return Err(format!(
                        "the model stopped before completing the summary ({})",
                        stop.outcome()
                    ));
                }
                _ => {}
            }
        }
        if !finished {
            return Err("stream cut before the model finished".to_owned());
        }
        Ok((text, usage))
    }

    fn open_turn(
        &self,
        runner: &Runner,
        session_id: &str,
    ) -> Result<(Vec<Message>, Option<String>), Error> {
        let rows = self.with_store(|store| store.projection().lineage_messages(session_id))?;
        Ok((rebuild_transcript(&rows), runner.system.clone()))
    }

    fn completion_request(
        &self,
        view: &View,
        runner: &Runner,
        session_id: &str,
        system: Option<String>,
        messages: Vec<Message>,
        last_step: bool,
        sources: &[ToolSource],
    ) -> Result<CompletionRequest, Error> {
        let effective = self.session_thinking(session_id, runner.thinking)?;
        let codex = runner.provider.name() == "codex";
        let (thinking, thinking_updates, messages) = if codex {
            let (rows, changes, initial) = self.with_store(|store| {
                Ok::<_, projection::Error>((
                    store.projection().lineage_messages_with_seq(session_id)?,
                    store
                        .projection()
                        .lineage_thinking_changes_with_seq(session_id)?,
                    store.projection().session_thinking_at(session_id, 0)?,
                ))
            })?;
            let messages =
                rebuild_transcript(&rows.iter().map(|(_, row)| row.clone()).collect::<Vec<_>>());
            let thinking = match initial.as_deref() {
                Some(label) => {
                    Thinking::from_label(label).ok_or_else(|| Error::UnsupportedThinking {
                        thinking: label.to_owned(),
                        provider: runner.provider.name().to_owned(),
                        model: runner.model.clone(),
                    })?
                }
                None => runner.thinking,
            };
            let summary_seq = rows.iter().find_map(|(seq, row)| {
                matches!(row, MessageRow::Checkpoint { .. }).then_some(*seq)
            });
            let mut updates = Vec::new();
            let mut current = thinking;
            let mut summary_effort = thinking;
            for (seq, label) in changes {
                let level =
                    Thinking::from_label(&label).ok_or_else(|| Error::UnsupportedThinking {
                        thinking: label,
                        provider: runner.provider.name().to_owned(),
                        model: runner.model.clone(),
                    })?;
                if summary_seq.is_some_and(|summary_seq| seq <= summary_seq) {
                    summary_effort = level;
                    current = level;
                    continue;
                }
                let prefix_rows: Vec<_> = rows
                    .iter()
                    .take_while(|(row_seq, _)| *row_seq < seq)
                    .map(|(_, row)| row.clone())
                    .collect();
                let position = rebuild_transcript(&prefix_rows).len();
                if position > messages.len() {
                    return Err(Error::InvalidThinkingPosition);
                }
                if current != level {
                    updates.push((position, level));
                }
                current = level;
            }
            if summary_seq.is_some() && summary_effort != thinking {
                let summary_position = rows
                    .iter()
                    .position(|(seq, _)| Some(*seq) == summary_seq)
                    .map_or(0, |index| {
                        rebuild_transcript(
                            &rows[..=index]
                                .iter()
                                .map(|(_, row)| row.clone())
                                .collect::<Vec<_>>(),
                        )
                        .len()
                    });
                updates.insert(0, (summary_position, summary_effort));
            }
            // A previous model's effort labels may not exist on this model.
            let supported = runner.provider.supported_efforts(&runner.model);
            if (thinking != Thinking::Default && !supported.contains(&thinking))
                || updates
                    .iter()
                    .any(|(_, level)| *level == Thinking::Default || !supported.contains(level))
            {
                (effective, Vec::new(), messages)
            } else {
                (thinking, updates, messages)
            }
        } else {
            (effective, Vec::new(), messages)
        };
        Ok(CompletionRequest {
            model: runner.model.clone(),
            role: runner.role,
            thinking,
            thinking_updates,
            system,
            messages,
            tools: if last_step {
                Vec::new()
            } else {
                view.registry.definitions(sources)
            },
            cache_key: Some(session_id.to_owned()),
        })
    }
}

pub const COMPACTION_PROMPT_VERSION: &str = compaction::PROMPT_VERSION;

const USERS_WORDS_HEADING: &str = "Recent user's words";

const MAX_COMPACTION_SUMMARY_BYTES: usize = compaction::MAX_SUMMARY_BYTES;
const MAX_COPIED_USER_BYTES: usize = 8 * 1024;

fn tool_sources() -> Vec<ToolSource> {
    vec![
        ToolSource::Workspace,
        ToolSource::Patch,
        ToolSource::Builtin,
    ]
}

fn recent_user_words(rows: &[(u64, MessageRow)], through_seq: u64) -> Vec<&str> {
    let mut words = Vec::new();
    let mut bytes = 0;
    for (_, row) in rows.iter().filter(|(seq, _)| *seq <= through_seq).rev() {
        let MessageRow::Message {
            role,
            content,
            source,
            partial,
            ..
        } = row
        else {
            continue;
        };
        if *role != Role::User as i32 || *source != Source::User as i32 || *partial {
            continue;
        }
        let next = content.len() + 2;
        if bytes + next > MAX_COPIED_USER_BYTES {
            break;
        }
        words.push(content.as_str());
        bytes += next;
        if words.len() == 2 {
            break;
        }
    }
    words.reverse();
    words
}

fn render_compaction_summary(model_text: &str, users_words: &[&str]) -> String {
    let mut summary = model_text.trim().to_owned();
    summary.push_str("\n\n");
    summary.push_str(USERS_WORDS_HEADING);
    summary.push('\n');
    if users_words.is_empty() {
        summary.push_str("(none)\n");
    } else {
        for message in users_words {
            summary.push('\n');
            summary.push_str(message);
            summary.push('\n');
        }
    }
    summary
}

// DeepSeek at long context sometimes thinks in the content channel and
// closes with a bare tag; the head is reasoning, never a reply
fn split_leaked_thinking(text: String, mut reasoning: String) -> (String, String) {
    let Some((head, tail)) = text.split_once("</think>") else {
        return (text, reasoning);
    };
    let head = head.strip_prefix("<think>").unwrap_or(head).trim();
    if !head.is_empty() {
        if !reasoning.is_empty() {
            reasoning.push('\n');
        }
        reasoning.push_str(head);
    }
    (tail.trim_start().to_owned(), reasoning)
}

fn session_id_of(event: &session_event::Event) -> &str {
    match event {
        session_event::Event::SessionCreated(e) => &e.session_id,
        session_event::Event::MessageAppended(e) => &e.session_id,
        session_event::Event::ToolCallIssued(e) => &e.session_id,
        session_event::Event::ToolResultRecorded(e) => &e.session_id,
        session_event::Event::ServerCallRecorded(e) => &e.session_id,
        session_event::Event::BranchMarked(e) => &e.session_id,
        session_event::Event::SessionConsolidated(e) => &e.session_id,
        session_event::Event::SessionTitled(e) => &e.session_id,
        session_event::Event::SessionCompacted(e) => &e.session_id,
        session_event::Event::ContextMeasured(e) => &e.session_id,
        session_event::Event::SessionModelSelected(e) => &e.session_id,
        session_event::Event::SessionThinkingSelected(e) => &e.session_id,
    }
}

fn role_name(role: i32) -> String {
    match SessionRole::try_from(role) {
        Ok(role) => provider::role_label(role).to_owned(),
        Err(_) => format!("unknown role {role}"),
    }
}

fn identity_label(provider: &str, model: &str) -> String {
    if provider.is_empty() {
        model.to_owned()
    } else {
        format!("{provider}/{model}")
    }
}

fn rebuild_transcript(rows: &[MessageRow]) -> Vec<Message> {
    let mut results: HashMap<&str, &str> = HashMap::new();
    let mut issued: HashSet<&str> = HashSet::new();
    for row in rows {
        match row {
            MessageRow::ToolResult {
                call_id, content, ..
            } => {
                results.entry(call_id.as_str()).or_insert(content.as_str());
            }
            MessageRow::ToolCall { call_id, .. } => {
                issued.insert(call_id.as_str());
            }
            MessageRow::Checkpoint { .. }
            | MessageRow::Message { .. }
            | MessageRow::ServerCall { .. } => {}
        }
    }

    let mut messages = Vec::new();
    let mut i = 0;
    while i < rows.len() {
        match &rows[i] {
            MessageRow::Checkpoint { content } => {
                messages.push(checkpoint_replay_message(content));
                i += 1;
            }
            MessageRow::Message {
                role,
                content,
                source,
                attachments,
                ..
            } => {
                if let Ok(mapped @ (Role::User | Role::Assistant)) = Role::try_from(*role) {
                    let content = match mapped {
                        Role::User => label_authorship(*source, content.clone()),
                        _ => content.clone(),
                    };
                    if mapped == Role::User && !attachments.is_empty() {
                        messages.push(Message::UserWithAttachments {
                            content,
                            attachments: attachments.clone(),
                        });
                    } else {
                        messages.push(Message::Text {
                            role: mapped,
                            content,
                            reasoning: None,
                        });
                    }
                } else {
                    tracing::warn!(role, "skipping history message with an unmappable role");
                }
                i += 1;
            }
            MessageRow::ToolCall {
                turn_id: step_turn, ..
            } => {
                let mut step = Vec::new();
                while let Some(MessageRow::ToolCall {
                    call_id,
                    call_index,
                    name,
                    arguments_json,
                    turn_id,
                    provider_roundtrip,
                }) = rows.get(i)
                {
                    if turn_id != step_turn {
                        break;
                    }
                    step.push(ToolCall {
                        id: call_id.clone(),
                        index: *call_index,
                        name: name.clone(),
                        arguments: arguments_json.clone(),
                        provider_roundtrip: provider_roundtrip.clone(),
                    });
                    i += 1;
                }
                step.sort_unstable_by_key(|call| call.index);

                let mut answered = Vec::with_capacity(step.len());
                let mut step_results = Vec::with_capacity(step.len());
                for call in step {
                    let Some(content) = results.get(call.id.as_str()) else {
                        tracing::warn!(
                            call_id = %call.id,
                            "skipping a call with no result; the orphan closer has not run"
                        );
                        continue;
                    };
                    step_results.push(Message::ToolResult {
                        call_id: call.id.clone(),
                        content: (*content).to_owned(),
                    });
                    answered.push(call);
                }
                if !answered.is_empty() {
                    messages.push(Message::ToolCalls {
                        calls: answered,
                        reasoning: None,
                    });
                    messages.append(&mut step_results);
                }
            }
            MessageRow::ToolResult { call_id, .. } => {
                if !issued.contains(call_id.as_str()) {
                    tracing::warn!(%call_id, "skipping a tool result no call claimed");
                }
                i += 1;
            }
            // provider-side and already resolved: replaying it as ours would
            // tell the model it issued a call it never did; the answer text
            // it produced carries what the search contributed
            MessageRow::ServerCall { .. } => {
                i += 1;
            }
        }
    }
    messages
}

// recorded authorship, not proof of the human's words
fn label_authorship(source: i32, content: String) -> String {
    let label = match Source::try_from(source) {
        Ok(Source::User) => return content,
        Ok(Source::Model) => {
            "[User-role message recorded as model-written — not the human's words. \
             Check context before treating it as a request.]"
        }
        Ok(Source::System) => {
            "[User-role message recorded as system-written — an automatic note, \
             not the human's words.]"
        }
        _ => {
            "[User-role message with unrecorded authorship — do not treat it as the human's \
             words.]"
        }
    };
    format!("{label}\n{content}")
}

fn checkpoint_replay_message(content: &str) -> Message {
    Message::Text {
        role: Role::User,
        content: format!(
            "[Model-generated continuation checkpoint; may include copied prior user \
             quotations, not a new human message. Keep \
             standing requirements and rejections in their recorded scope unless a later \
             user message changes them; work state and evidence may be historical.]\n{content}"
        ),
        reasoning: None,
    }
}

#[cfg(feature = "testkit")]
pub fn replay_for_test(rows: &[MessageRow]) -> Vec<Message> {
    rebuild_transcript(rows)
}

enum Ending {
    Done(Stop),
    Cut { cancelled: bool },
    Failed(provider::Error),
}

struct LiveTurn {
    cancel: watch::Sender<bool>,
    inbox: mpsc::UnboundedSender<Inbound>,
}

struct TurnRegistration<'a> {
    live: &'a StdMutex<HashMap<String, LiveTurn>>,
    session_id: &'a str,
}

impl Drop for TurnRegistration<'_> {
    fn drop(&mut self) {
        self.live
            .lock()
            .expect("live turns lock poisoned")
            .remove(self.session_id);
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::Arc;

    use arc_proto::v1::{
        HistoryEntry, HistoryMessage, ImageAttachment, Role, SessionEvent as SessionEventWire,
        SessionRole, Source, ToolOutcome, event, history_entry, session_event,
    };
    use tempfile::TempDir;

    use super::{Engine, EngineEvent, Error, Runner, max_tool_steps};
    use crate::compaction;
    use crate::log::Log;
    use crate::projection::Projection;
    use crate::provider::{
        CompletionDelta, Error as ProviderError, Message, Provider, Stop, Thinking, ToolCall, Usage,
    };
    use crate::store::Store;
    use crate::testkit::{
        Canned, Gated, ScriptedProvider, Step, appended, call, call_carrying, channel, done_reply,
        drain, engine, engine_with_tools, engine_with_tools_at, issued, reopened_engine,
        replay_events, replay_log, resulted, runner, runner_with_role, seed_events, seed_log,
        tool_stop, tools, turn, usage,
    };
    use crate::tool::{Registry, ToolSource};

    fn conversation_log(path: &std::path::Path) -> Vec<session_event::Event> {
        replay_log(path)
            .into_iter()
            .filter(|event| !matches!(event, session_event::Event::ContextMeasured(_)))
            .collect()
    }

    fn seeded_session() -> session_event::Event {
        session_event::Event::SessionCreated(arc_proto::v1::SessionCreated {
            remember_choice: false,
            session_id: "s-01".to_owned(),
            parent_session: String::new(),
            fork_point: 0,
            title: String::new(),
            provider: "scripted".to_owned(),
            model: "test-model".to_owned(),
            role: arc_proto::v1::SessionRole::Unspecified as i32,
            project: String::new(),
            budget: None,
            grants: Vec::new(),
            dispatched_by: String::new(),
            choice: String::new(),
            editing: String::new(),
            working_directory: String::new(),
            thinking: String::new(),
        })
    }

    fn seeded_message(role: Role, content: &str) -> session_event::Event {
        session_event::Event::MessageAppended(arc_proto::v1::MessageAppended {
            session_id: "s-01".to_owned(),
            role: role as i32,
            content: content.to_owned(),
            partial: false,
            turn_id: "t-01".to_owned(),
            ..Default::default()
        })
    }

    // Seeded logs label all events SYSTEM.
    fn human_message(content: &str) -> arc_proto::v1::Event {
        arc_proto::v1::Event {
            seq: 0,
            ts: None,
            source: Source::User as i32,
            payload: Some(event::Payload::Session(SessionEventWire {
                event: Some(seeded_message(Role::User, content)),
            })),
        }
    }

    fn prose_entry(role: i32, content: &str, partial: bool) -> HistoryEntry {
        let source = match Role::try_from(role) {
            Ok(Role::User) => Source::User,
            Ok(Role::Assistant) => Source::Model,
            _ => Source::Unspecified,
        };
        HistoryEntry {
            entry: Some(history_entry::Entry::Message(HistoryMessage {
                role,
                content: content.to_owned(),
                partial,
                source: source as i32,
                ..Default::default()
            })),
            seq: 0,
        }
    }

    fn assistant_entry_with_usage(
        content: &str,
        input_tokens: u32,
        output_tokens: u32,
    ) -> HistoryEntry {
        HistoryEntry {
            entry: Some(history_entry::Entry::Message(HistoryMessage {
                role: Role::Assistant as i32,
                content: content.to_owned(),
                partial: false,
                source: Source::Model as i32,
                input_tokens,
                output_tokens,
                ..Default::default()
            })),
            seq: 0,
        }
    }

    // elapsed_ms is wall time, not worth pinning down in a scripted test
    fn ignoring_elapsed(mut entries: Vec<HistoryEntry>) -> Vec<HistoryEntry> {
        for entry in &mut entries {
            if let Some(history_entry::Entry::Message(message)) = &mut entry.entry {
                message.elapsed_ms = 0;
            }
        }
        entries
    }

    #[tokio::test]
    async fn a_new_session_logs_created_user_and_assistant() {
        let provider = ScriptedProvider::scripted(vec![done_reply("hello there")]);
        let dir = TempDir::new().expect("temp dir");
        let (engine, run) = engine(&provider, &dir);
        let (tx, mut rx) = channel();

        let reply = engine
            .send_message(&run, None, "hi", tx)
            .await
            .expect("send_message");

        assert_eq!(reply.usage, Some(usage()));
        assert!(!reply.partial);
        assert!(!reply.step_capped, "the model finished on its own");
        assert_eq!(reply.seq, 3);

        let events = conversation_log(dir.path());
        assert_eq!(events.len(), 3);
        let session_event::Event::SessionCreated(created) = &events[0] else {
            panic!("expected SessionCreated first, got {:?}", events[0]);
        };
        assert_eq!(created.session_id, reply.session_id);
        assert_eq!(created.provider, "scripted");
        assert_eq!(created.model, "test-model");
        assert_eq!(created.role, SessionRole::Chat as i32);
        assert!(created.project.is_empty());

        let user = appended(&events[1]);
        assert_eq!(
            (user.role, user.content.as_str()),
            (Role::User as i32, "hi")
        );
        assert!(!user.partial);
        let assistant = appended(&events[2]);
        assert_eq!(assistant.role, Role::Assistant as i32);
        assert_eq!(assistant.content, "hello there");
        assert!(!assistant.partial);

        assert_eq!(
            engine
                .with_store(|store| store.projection().last_seq())
                .expect("last_seq"),
            Some(3)
        );
        assert_eq!(
            engine
                .with_store(|store| store.projection().messages(&reply.session_id))
                .expect("messages")
                .len(),
            2
        );

        let events = drain(&mut rx);
        assert_eq!(
            events,
            [
                EngineEvent::Accepted {
                    session_id: reply.session_id.clone()
                },
                EngineEvent::Delta("hello there".to_owned()),
            ]
        );
    }

    #[tokio::test]
    async fn a_session_pinned_to_another_role_refuses_and_logs_nothing() {
        let dir = TempDir::new().expect("temp dir");
        seed_log(
            &dir,
            vec![
                session_event::Event::SessionCreated(arc_proto::v1::SessionCreated {
                    remember_choice: false,
                    session_id: "s-01".to_owned(),
                    parent_session: String::new(),
                    fork_point: 0,
                    title: String::new(),
                    provider: "scripted".to_owned(),
                    model: "test-model".to_owned(),
                    role: SessionRole::Executor as i32,
                    project: String::new(),
                    budget: None,
                    grants: Vec::new(),
                    dispatched_by: String::new(),
                    choice: String::new(),
                    editing: String::new(),
                    working_directory: String::new(),
                    thinking: String::new(),
                }),
                seeded_message(Role::User, "earlier"),
            ],
        );
        let provider = ScriptedProvider::scripted(vec![done_reply("never sent")]);
        let (engine, run) = reopened_engine(&provider, &dir, Registry::new(512));
        let (tx, _rx) = channel();

        let err = engine
            .send_message(&run, Some("s-01"), "continue", tx)
            .await
            .expect_err("a chat engine must refuse an executor session");

        assert!(matches!(err, Error::RoleMismatch { .. }), "got: {err:?}");
        let msg = err.to_string();
        assert!(
            msg.contains("executor") && msg.contains("assistant"),
            "the refusal names both roles: {msg}"
        );
        assert_eq!(
            conversation_log(dir.path()).len(),
            2,
            "the refusal appended nothing"
        );
        assert!(provider.requests().is_empty(), "the provider never ran");
    }

    #[tokio::test]
    async fn a_session_from_before_roles_stays_continuable() {
        let dir = TempDir::new().expect("temp dir");
        seed_events(
            &dir,
            vec![
                arc_proto::v1::Event {
                    seq: 0,
                    ts: None,
                    source: Source::User as i32,
                    payload: Some(event::Payload::Session(SessionEventWire {
                        event: Some(seeded_session()),
                    })),
                },
                human_message("earlier"),
            ],
        );
        let provider = ScriptedProvider::scripted(vec![done_reply("continued")]);
        let (engine, run) = reopened_engine(&provider, &dir, Registry::new(512));
        let (tx, _rx) = channel();

        let reply = engine
            .send_message(&run, Some("s-01"), "again", tx)
            .await
            .expect("a session logged before roles exist pins nothing");

        assert_eq!(reply.session_id, "s-01");
        let requests = provider.requests();
        let turns: Vec<(Role, &str)> = requests[0].messages.iter().map(turn).collect();
        assert_eq!(turns, [(Role::User, "earlier"), (Role::User, "again")]);
    }

    #[tokio::test]
    async fn a_cut_stream_appends_a_partial_reply() {
        let provider = ScriptedProvider::scripted(vec![vec![Ok(CompletionDelta::Text(
            "partial tex".to_owned(),
        ))]]);
        let dir = TempDir::new().expect("temp dir");
        let (engine, run) = engine(&provider, &dir);
        let (tx, _rx) = channel();

        let reply = engine
            .send_message(&run, None, "hi", tx)
            .await
            .expect("send");

        assert!(reply.partial);
        assert_eq!(reply.usage, None);
        let events = conversation_log(dir.path());
        let assistant = appended(&events[2]);
        assert!(assistant.partial);
        assert_eq!(assistant.content, "partial tex");

        assert_eq!(
            ignoring_elapsed(engine.transcript(&reply.session_id).expect("transcript")),
            [
                prose_entry(Role::User as i32, "hi", false),
                prose_entry(Role::Assistant as i32, "partial tex", true),
            ]
        );
    }

    #[tokio::test]
    async fn incomplete_stops_append_partial_replies_without_running_tools() {
        for stop in [Stop::Truncated, Stop::Filtered, Stop::Incomplete] {
            for measured in [false, true] {
                let provider = ScriptedProvider::scripted(vec![vec![
                    Ok(CompletionDelta::Text("partial reply".to_owned())),
                    Ok(call("not-run", 0, "lookup", "{}")),
                    Ok(if measured {
                        CompletionDelta::Done {
                            usage: usage(),
                            stop,
                        }
                    } else {
                        CompletionDelta::UnmeasuredDone { stop }
                    }),
                ]]);
                let dir = TempDir::new().unwrap();
                let (engine, run) =
                    engine_with_tools(&provider, &dir, tools(&[("lookup", "unexpected", true)]));
                let (tx, _rx) = channel();
                let reply = engine.send_message(&run, None, "go", tx).await.unwrap();
                assert!(reply.partial, "{stop:?}");
                assert_eq!(reply.usage, measured.then(usage));
                assert_eq!(provider.requests().len(), 1);
                let events = replay_log(dir.path());
                assert!(!events.iter().any(|event| matches!(
                    event,
                    session_event::Event::ToolCallIssued(_)
                        | session_event::Event::ToolResultRecorded(_)
                )));
                let assistant = events
                    .iter()
                    .find_map(|event| match event {
                        session_event::Event::MessageAppended(message)
                            if message.session_id == reply.session_id
                                && message.role == Role::Assistant as i32 =>
                        {
                            Some(message)
                        }
                        _ => None,
                    })
                    .unwrap();
                assert!(assistant.partial);
                assert_eq!(assistant.content, "partial reply");
                assert_eq!(
                    assistant.input_tokens,
                    if measured { usage().input_tokens } else { 0 }
                );
                assert_eq!(
                    assistant.output_tokens,
                    if measured { usage().output_tokens } else { 0 }
                );
                let expected = engine.transcript(&reply.session_id).unwrap();
                drop(engine);
                let (reopened, _) = reopened_engine(&provider, &dir, Registry::new(512));
                assert_eq!(reopened.transcript(&reply.session_id).unwrap(), expected);
            }
        }
    }

    #[tokio::test]
    async fn incomplete_stops_without_visible_text_surface_the_reason() {
        for stop in [Stop::Truncated, Stop::Filtered, Stop::Incomplete] {
            for measured in [false, true] {
                let provider = ScriptedProvider::scripted(vec![vec![
                    Ok(CompletionDelta::Reasoning("not a reply".to_owned())),
                    Ok(call("not-run", 0, "lookup", "{}")),
                    Ok(if measured {
                        CompletionDelta::Done {
                            usage: usage(),
                            stop,
                        }
                    } else {
                        CompletionDelta::UnmeasuredDone { stop }
                    }),
                ]]);
                let dir = TempDir::new().unwrap();
                let (engine, run) =
                    engine_with_tools(&provider, &dir, tools(&[("lookup", "unexpected", true)]));
                let (tx, _rx) = channel();
                let error = engine.send_message(&run, None, "go", tx).await.unwrap_err();
                assert!(
                    matches!(error, Error::IncompleteReply { reason } if reason == stop.outcome())
                );
                assert!(!replay_log(dir.path()).iter().any(|event| match event {
                    session_event::Event::ToolCallIssued(_)
                    | session_event::Event::ToolResultRecorded(_) => true,
                    session_event::Event::MessageAppended(message) =>
                        message.role == Role::Assistant as i32,
                    _ => false,
                }));
            }
        }
    }

    #[tokio::test]
    async fn incomplete_stops_do_not_drop_queued_steering() {
        for visible in [false, true] {
            let gate = Arc::new(tokio::sync::Notify::new());
            let mut after = Vec::new();
            if visible {
                after.push(Ok(CompletionDelta::Text("partial reply".to_owned())));
            }
            after.push(Ok(CompletionDelta::Done {
                usage: usage(),
                stop: Stop::Truncated,
            }));
            let provider = ScriptedProvider::scripted_steps(vec![
                Step::Gated {
                    before: vec![Ok(CompletionDelta::Reasoning("working".to_owned()))],
                    notify: Arc::clone(&gate),
                    after,
                },
                Step::Immediate(done_reply("answered the correction")),
            ]);
            let dir = TempDir::new().unwrap();
            let (engine, run) = engine(&provider, &dir);
            let engine = Arc::new(engine);
            let (tx, mut rx) = channel();
            let handle = tokio::spawn({
                let engine = Arc::clone(&engine);
                async move { engine.send_message(&run, None, "go", tx).await }
            });
            let id = match rx.recv().await.unwrap() {
                EngineEvent::Accepted { session_id } => session_id,
                other => panic!("{other:?}"),
            };
            assert_eq!(
                rx.recv().await.unwrap(),
                EngineEvent::Reasoning("working".to_owned())
            );
            assert!(engine.queue_message(&id, "use this correction", Source::User));
            gate.notify_one();
            let reply = handle.await.unwrap().unwrap();
            assert!(!reply.partial);
            assert_eq!(provider.requests().len(), 2);
            assert!(provider.requests()[1].messages.iter().any(|message| matches!(
                message,
                Message::Text { role: Role::User, content, .. } if content == "use this correction"
            )));
            let history = replay_log(dir.path());
            assert!(history.iter().any(|event| matches!(
                event,
                session_event::Event::MessageAppended(message) if message.content == "use this correction"
            )));
            assert_eq!(
                history
                    .iter()
                    .filter(|event| matches!(
                        event,
                        session_event::Event::MessageAppended(message) if message.partial
                    ))
                    .count(),
                usize::from(visible)
            );
        }
    }

    #[tokio::test]
    async fn an_error_after_text_appends_partial_and_surfaces_the_error() {
        let provider = ScriptedProvider::scripted(vec![vec![
            Ok(CompletionDelta::Text("some tex".to_owned())),
            Err(ProviderError::MalformedStream("boom".to_owned())),
        ]]);
        let dir = TempDir::new().expect("temp dir");
        let (engine, run) = engine(&provider, &dir);
        let (tx, _rx) = channel();

        let err = engine
            .send_message(&run, None, "hi", tx)
            .await
            .expect_err("must surface");

        assert!(matches!(err, Error::Provider(_)), "got: {err:?}");
        let events = conversation_log(dir.path());
        assert_eq!(events.len(), 3, "the partial text was still appended");
        let assistant = appended(&events[2]);
        assert!(assistant.partial);
        assert_eq!(assistant.content, "some tex");
    }

    #[tokio::test]
    async fn a_message_queued_during_a_tool_step_lands_after_the_result_and_before_the_reply() {
        let gate = Arc::new(tokio::sync::Notify::new());
        let provider = ScriptedProvider::scripted(vec![
            vec![Ok(call("c1", 0, "slow", "{}")), Ok(tool_stop())],
            done_reply("final reply"),
        ]);
        let dir = TempDir::new().expect("temp dir");
        let mut registry = Registry::new(512);
        registry.register(Box::new(Gated {
            name: "slow",
            notify: Arc::clone(&gate),
        }));
        let (engine, run) = engine_with_tools(&provider, &dir, registry);
        let engine = Arc::new(engine);

        let (tx, mut rx) = channel();
        let handle = tokio::spawn({
            let engine = Arc::clone(&engine);
            let run = run.clone();
            async move { engine.send_message(&run, None, "go", tx).await }
        });

        let session_id = loop {
            if let EngineEvent::Accepted { session_id } =
                rx.recv().await.expect("events channel stays open")
            {
                break session_id;
            }
        };
        loop {
            if let EngineEvent::ToolCallStarted { .. } =
                rx.recv().await.expect("events channel stays open")
            {
                break;
            }
        }

        assert!(
            engine.queue_message(&session_id, "queued mid-tool", Source::System),
            "the turn is live"
        );
        gate.notify_one();

        let reply = handle.await.expect("task").expect("a clean reply");
        assert!(!reply.partial);

        let events = conversation_log(dir.path());
        let issued_call = issued(&events[2]);
        assert_eq!(issued_call.call_id, "c1");
        let result = resulted(&events[3]);
        assert_eq!(result.call_id, "c1");
        let injected = appended(&events[4]);
        assert_eq!(injected.content, "queued mid-tool");
        let raw_events = replay_events(dir.path());
        assert_eq!(raw_events[4].source, Source::System as i32);
        let final_reply = appended(&events[5]);
        assert_eq!(final_reply.content, "final reply");
        assert_eq!(events.len(), 6);

        let requests = provider.requests();
        let recorded = super::label_authorship(Source::System as i32, "queued mid-tool".to_owned());
        assert_eq!(
            requests[1].messages.last(),
            Some(&Message::Text {
                role: Role::User,
                content: recorded.clone(),
                reasoning: None,
            }),
            "the next completion request ends with the injected message"
        );
        assert!(
            recorded.starts_with("[User-role message recorded as system-written"),
            "a system-sourced user-role message carries its authorship: {recorded}"
        );
        let replayed = super::rebuild_transcript(&[user_row(Source::System, "queued mid-tool")]);
        assert_eq!(
            replayed.first(),
            requests[1].messages.last(),
            "replay and the live turn frame the same message identically"
        );
    }

    fn user_row(source: Source, content: &str) -> crate::projection::MessageRow {
        crate::projection::MessageRow::Message {
            role: Role::User as i32,
            content: content.to_owned(),
            partial: false,
            turn_id: String::new(),
            source: source as i32,
            input_tokens: 0,
            output_tokens: 0,
            elapsed_ms: 0,
            grounding_json: String::new(),
            attachments: Vec::new(),
        }
    }

    #[test]
    fn only_recorded_human_user_messages_keep_their_exact_bytes() {
        use crate::projection::MessageRow;

        let assistant = MessageRow::Message {
            role: Role::Assistant as i32,
            content: "the reply".to_owned(),
            partial: false,
            turn_id: String::new(),
            source: Source::Model as i32,
            input_tokens: 0,
            output_tokens: 0,
            elapsed_ms: 0,
            grounding_json: String::new(),
            attachments: Vec::new(),
        };
        let image = ImageAttachment {
            name: "shot.png".to_owned(),
            media_type: String::new(),
            data: b"\x89PNG\r\n\x1a\nbytes".to_vec(),
        };
        let with_image = MessageRow::Message {
            role: Role::User as i32,
            content: "look at this".to_owned(),
            partial: false,
            turn_id: String::new(),
            source: Source::Model as i32,
            input_tokens: 0,
            output_tokens: 0,
            elapsed_ms: 0,
            grounding_json: String::new(),
            attachments: vec![image.clone()],
        };
        let messages = super::rebuild_transcript(&[
            user_row(Source::User, "I prefer terse replies"),
            user_row(Source::Model, "fix the failing tests"),
            user_row(Source::System, "the job finished"),
            user_row(Source::Unspecified, "a legacy line"),
            assistant,
            with_image,
        ]);

        assert_eq!(
            messages[0],
            Message::Text {
                role: Role::User,
                content: "I prefer terse replies".to_owned(),
                reasoning: None,
            },
            "a recorded human message reaches the provider unchanged"
        );
        let labelled = |at: usize, label: &str| match &messages[at] {
            Message::Text { content, .. } => assert!(
                content.starts_with(label) && content.contains('\n'),
                "{label} must frame the message, got: {content}"
            ),
            other => panic!("expected text, got {other:?}"),
        };
        match &messages[1] {
            Message::Text { content, .. } => assert!(
                content.starts_with("[User-role message recorded as model-written")
                    && content.ends_with("fix the failing tests"),
                "a model-written user-role message is labelled, not trusted: {content}"
            ),
            other => panic!("expected text, got {other:?}"),
        }
        labelled(2, "[User-role message recorded as system-written");
        match &messages[3] {
            Message::Text { content, .. } => assert!(
                content.starts_with("[User-role message with unrecorded authorship")
                    && content.ends_with("a legacy line"),
                "unrecorded authorship stays unknown: {content}"
            ),
            other => panic!("expected text, got {other:?}"),
        }
        assert_eq!(
            messages[4],
            Message::Text {
                role: Role::Assistant,
                content: "the reply".to_owned(),
                reasoning: None,
            },
            "assistant content is untouched"
        );
        match &messages[5] {
            Message::UserWithAttachments {
                content,
                attachments,
            } => {
                assert!(
                    content.starts_with("[User-role message recorded as model-written"),
                    "a labelled message keeps its framing with pictures: {content}"
                );
                assert_eq!(
                    attachments[0].data, image.data,
                    "pictures survive labelling"
                );
            }
            other => panic!("expected images, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn a_message_queued_as_the_model_stops_continues_the_turn_for_a_second_completion() {
        let gate = Arc::new(tokio::sync::Notify::new());
        let provider = ScriptedProvider::scripted_steps(vec![
            Step::Gated {
                before: vec![Ok(CompletionDelta::Text("stopped".to_owned()))],
                notify: Arc::clone(&gate),
                after: vec![Ok(CompletionDelta::Done {
                    usage: usage(),
                    stop: Stop::EndTurn,
                })],
            },
            Step::Immediate(done_reply("second reply")),
        ]);
        let dir = TempDir::new().expect("temp dir");
        let (engine, run) = engine(&provider, &dir);
        let engine = Arc::new(engine);

        let (tx, mut rx) = channel();
        let handle = tokio::spawn({
            let engine = Arc::clone(&engine);
            let run = run.clone();
            async move { engine.send_message(&run, None, "go", tx).await }
        });

        let session_id = loop {
            if let EngineEvent::Accepted { session_id } =
                rx.recv().await.expect("events channel stays open")
            {
                break session_id;
            }
        };
        loop {
            if let EngineEvent::Delta(text) = rx.recv().await.expect("events channel stays open") {
                assert_eq!(text, "stopped");
                break;
            }
        }

        assert!(
            engine.queue_message(&session_id, "queued at the finish", Source::User),
            "the turn is live"
        );
        gate.notify_one();

        let reply = handle.await.expect("task").expect("a clean reply");
        assert!(!reply.partial);

        let events = conversation_log(dir.path());
        assert_eq!(events.len(), 5);
        let first_reply = appended(&events[2]);
        assert_eq!(first_reply.content, "stopped");
        let injected = appended(&events[3]);
        assert_eq!(injected.content, "queued at the finish");
        let second_reply = appended(&events[4]);
        assert_eq!(second_reply.content, "second reply");
        assert_eq!(reply.seq, 6, "the reply points at the second completion");

        assert_eq!(
            provider.requests().len(),
            2,
            "the queued message forced a second completion"
        );

        assert!(
            !engine.queue_message(&session_id, "too late", Source::User),
            "the turn ended; the inbox is deregistered"
        );
    }

    #[tokio::test]
    async fn cancelling_mid_stream_lands_the_partial_text_durably_and_ends_the_turn() {
        // the first turn only exists to learn a session id ahead of time;
        // the second is the one a background task gets cancelled mid-flight
        let provider = ScriptedProvider::scripted_steps(vec![
            Step::Immediate(done_reply("hi")),
            Step::Gated {
                before: vec![Ok(CompletionDelta::Text("partial".to_owned()))],
                notify: Arc::new(tokio::sync::Notify::new()),
                after: Vec::new(),
            },
        ]);
        let dir = TempDir::new().expect("temp dir");
        let (engine, run) = engine(&provider, &dir);
        let engine = Arc::new(engine);

        let (tx, _rx) = channel();
        let session_id = engine
            .send_message(&run, None, "hi", tx)
            .await
            .expect("first turn")
            .session_id;

        let (tx, mut rx) = channel();
        let handle = tokio::spawn({
            let engine = Arc::clone(&engine);
            let run = run.clone();
            let session_id = session_id.clone();
            async move { engine.send_message(&run, Some(&session_id), "go", tx).await }
        });

        loop {
            if let EngineEvent::Delta(text) = rx.recv().await.expect("events channel stays open") {
                assert_eq!(text, "partial");
                break;
            }
        }
        assert!(engine.cancel_turn(&session_id), "the turn is live");

        let reply = handle
            .await
            .expect("task")
            .expect("a clean partial reply, not an error");
        assert!(reply.partial);

        let events = conversation_log(dir.path());
        let assistant = appended(events.last().expect("an appended event"));
        assert!(assistant.partial);
        assert_eq!(assistant.content, "partial");

        assert!(
            !engine.cancel_turn(&session_id),
            "the turn ended; the registry is clean"
        );
        assert!(!engine.turn_is_live(&session_id));
        assert!(!engine.queue_message(&session_id, "late", Source::User));
    }

    #[tokio::test]
    async fn cancelling_a_tool_step_keeps_completed_results_and_closes_remaining_calls() {
        // never notified: the tool call stalls until the cancel drops it
        let gate = Arc::new(tokio::sync::Notify::new());
        let provider = ScriptedProvider::scripted(vec![vec![
            Ok(call("fast", 0, "fast", "{}")),
            Ok(call("slow", 1, "slow", "{}")),
            Ok(call("later", 2, "fast", "{}")),
            Ok(tool_stop()),
        ]]);
        let dir = TempDir::new().expect("temp dir");
        let mut registry = Registry::new(512);
        registry.register(Box::new(Canned {
            name: "fast",
            content: "done",
            ok: true,
            source: ToolSource::Builtin,
        }));
        registry.register(Box::new(Gated {
            name: "slow",
            notify: Arc::clone(&gate),
        }));
        let (engine, run) = engine_with_tools(&provider, &dir, registry);
        let engine = Arc::new(engine);

        let (tx, mut rx) = channel();
        let handle = tokio::spawn({
            let engine = Arc::clone(&engine);
            let run = run.clone();
            async move { engine.send_message(&run, None, "go", tx).await }
        });

        let session_id = loop {
            if let EngineEvent::Accepted { session_id } =
                rx.recv().await.expect("events channel stays open")
            {
                break session_id;
            }
        };
        loop {
            if matches!(
                rx.recv().await.expect("events channel stays open"),
                EngineEvent::ToolCallEnded { call_id, .. } if call_id == "fast"
            ) {
                break;
            }
        }
        assert!(engine.cancel_turn(&session_id), "the turn is live");

        let reply = handle
            .await
            .expect("task")
            .expect("a clean partial reply, not an error");
        assert!(reply.partial);

        let events = conversation_log(dir.path());
        let results: Vec<_> = events
            .iter()
            .filter_map(|event| match event {
                session_event::Event::ToolResultRecorded(r) if r.session_id == session_id => {
                    Some(r)
                }
                _ => None,
            })
            .collect();
        assert_eq!(results.len(), 3, "every issued call has one result");
        assert_eq!(results[0].call_id, "fast");
        assert_eq!(results[0].outcome, ToolOutcome::Ok as i32);
        assert_eq!(results[0].content, "done");
        for (result, call_id) in results[1..].iter().zip(["slow", "later"]) {
            assert_eq!(result.call_id, call_id);
            assert_eq!(result.outcome, ToolOutcome::Error as i32);
            assert_eq!(result.content, "cancelled by the user");
            assert!(!result.truncated);
        }
    }

    #[tokio::test]
    async fn a_dropped_receiver_does_not_lose_the_append() {
        let provider = ScriptedProvider::scripted(vec![done_reply("nobody watched")]);
        let dir = TempDir::new().expect("temp dir");
        let (engine, run) = engine(&provider, &dir);
        let (tx, rx) = channel();
        drop(rx);

        let reply = engine
            .send_message(&run, None, "hi", tx)
            .await
            .expect("send");

        assert!(!reply.partial);
        let events = conversation_log(dir.path());
        assert_eq!(appended(&events[2]).content, "nobody watched");
    }

    #[tokio::test]
    async fn a_tool_turn_logs_calls_results_and_final_text_in_order() {
        let provider = ScriptedProvider::scripted(vec![
            vec![Ok(call("srv1", 0, "lookup", r#"{"q":1}"#)), Ok(tool_stop())],
            done_reply("answer"),
        ]);
        let dir = TempDir::new().expect("temp dir");
        let (engine, run) =
            engine_with_tools(&provider, &dir, tools(&[("lookup", "found it", true)]));
        let (tx, mut rx) = channel();

        let reply = engine
            .send_message(&run, None, "hi", tx)
            .await
            .expect("send");

        assert_eq!(
            reply.usage,
            Some(Usage {
                input_tokens: 6,
                output_tokens: 10
            })
        );

        let events = conversation_log(dir.path());
        assert_eq!(events.len(), 5);
        let user = appended(&events[1]);
        let issued_call = issued(&events[2]);
        let result = resulted(&events[3]);
        let assistant = appended(&events[4]);

        assert!(!user.turn_id.is_empty(), "the turn has an id");
        for turn_id in [&issued_call.turn_id, &result.turn_id, &assistant.turn_id] {
            assert_eq!(turn_id, &user.turn_id, "one turn, one id");
        }
        assert_eq!(issued_call.call_id, "srv1", "the provider's id, verbatim");
        assert_eq!(issued_call.name, "lookup");
        assert_eq!(issued_call.arguments_json, r#"{"q":1}"#);
        assert_eq!(result.call_id, "srv1");
        assert_eq!(result.outcome, ToolOutcome::Ok as i32);
        assert_eq!(result.content, "found it");
        assert!(!result.truncated);
        assert_eq!(assistant.content, "answer");

        let requests = provider.requests();
        assert_eq!(requests.len(), 2);
        assert!(!requests[1].tools.is_empty(), "tools stay offered");
        assert_eq!(requests[1].messages.len(), 3);
        let Message::ToolCalls { calls, .. } = &requests[1].messages[1] else {
            panic!("expected the calls, got {:?}", requests[1].messages[1]);
        };
        assert_eq!(calls[0].id, "srv1");
        assert_eq!(
            requests[1].messages[2],
            Message::ToolResult {
                call_id: "srv1".to_owned(),
                content: "found it".to_owned(),
            }
        );

        assert_eq!(
            drain(&mut rx),
            [
                EngineEvent::Accepted {
                    session_id: reply.session_id.clone()
                },
                EngineEvent::ToolCallStarted {
                    call_id: "srv1".to_owned(),
                    index: 0,
                    name: "lookup".to_owned(),
                    arguments_json: r#"{"q":1}"#.to_owned(),
                },
                EngineEvent::ToolCallEnded {
                    call_id: "srv1".to_owned(),
                    outcome: ToolOutcome::Ok,
                    content: "found it".to_owned(),
                },
                EngineEvent::Delta("answer".to_owned()),
            ]
        );
    }

    #[tokio::test]
    async fn provider_round_trip_data_survives_the_log_into_the_next_request() {
        let signature = b"opaque-thought-signature".to_vec();
        let provider = ScriptedProvider::scripted(vec![
            vec![
                Ok(call_carrying(
                    "srv1",
                    0,
                    "lookup",
                    r#"{"q":1}"#,
                    signature.clone(),
                )),
                Ok(tool_stop()),
            ],
            done_reply("answer"),
        ]);
        let dir = TempDir::new().expect("temp dir");
        let (engine, run) =
            engine_with_tools_at(&provider, &dir, tools(&[("lookup", "found it", true)]));
        let (tx, _rx) = channel();

        let session_id = engine
            .send_message(&run, None, "hi", tx)
            .await
            .expect("send")
            .session_id;

        let logged = conversation_log(dir.path())
            .into_iter()
            .find_map(|event| match event {
                session_event::Event::ToolCallIssued(call) => Some(call),
                _ => None,
            })
            .expect("a tool call was issued");
        assert_eq!(
            logged.provider_roundtrip, signature,
            "the log kept the bytes"
        );

        let resumed = ScriptedProvider::scripted(vec![done_reply("still here")]);
        let (engine, run) = reopened_engine(&resumed, &dir, tools(&[("lookup", "found it", true)]));
        let (tx, _rx) = channel();
        engine
            .send_message(&run, Some(&session_id), "again", tx)
            .await
            .expect("resume");

        let calls = resumed.requests()[0]
            .messages
            .iter()
            .find_map(|message| match message {
                Message::ToolCalls { calls, .. } => Some(calls.clone()),
                _ => None,
            })
            .expect("the rebuilt transcript replays the call");
        assert_eq!(
            calls[0].provider_roundtrip, signature,
            "the rebuilt transcript handed the bytes back to the provider"
        );
    }

    #[tokio::test]
    async fn parallel_calls_are_written_ahead_and_answered_in_index_order() {
        let provider = ScriptedProvider::scripted(vec![
            vec![
                Ok(call("b", 1, "beta", "{}")),
                Ok(call("a", 0, "alpha", "{}")),
                Ok(tool_stop()),
            ],
            done_reply("done"),
        ]);
        let dir = TempDir::new().expect("temp dir");
        let registry = tools(&[("alpha", "A", true), ("beta", "B", true)]);
        let (engine, run) = engine_with_tools(&provider, &dir, registry);
        let (tx, _rx) = channel();

        engine
            .send_message(&run, None, "hi", tx)
            .await
            .expect("send");

        let events = conversation_log(dir.path());
        let first = issued(&events[2]);
        let second = issued(&events[3]);
        assert_eq!((first.index, first.call_id.as_str()), (0, "a"));
        assert_eq!((second.index, second.call_id.as_str()), (1, "b"));
        assert_eq!(resulted(&events[4]).call_id, "a");
        assert_eq!(resulted(&events[5]).call_id, "b");

        let requests = provider.requests();
        let Message::ToolCalls { calls, .. } = &requests[1].messages[1] else {
            panic!("expected the calls");
        };
        assert_eq!(calls.len(), 2);
        assert_eq!((calls[0].index, calls[1].index), (0, 1));
        assert_eq!(
            &requests[1].messages[2..],
            [
                Message::ToolResult {
                    call_id: "a".to_owned(),
                    content: "A".to_owned(),
                },
                Message::ToolResult {
                    call_id: "b".to_owned(),
                    content: "B".to_owned(),
                },
            ]
        );
    }

    #[tokio::test]
    async fn an_empty_or_colliding_call_id_is_minted() {
        let provider = ScriptedProvider::scripted(vec![
            vec![
                Ok(call("", 0, "alpha", "{}")),
                Ok(call("dup", 1, "alpha", "{}")),
                Ok(tool_stop()),
            ],
            vec![Ok(call("dup", 0, "alpha", "{}")), Ok(tool_stop())],
            done_reply("ok"),
        ]);
        let dir = TempDir::new().expect("temp dir");
        let (engine, run) = engine_with_tools(&provider, &dir, tools(&[("alpha", "A", true)]));
        let (tx, _rx) = channel();

        engine
            .send_message(&run, None, "hi", tx)
            .await
            .expect("send");

        let events = conversation_log(dir.path());
        let ids: Vec<&str> = events
            .iter()
            .filter_map(|event| match event {
                session_event::Event::ToolCallIssued(c) => Some(c.call_id.as_str()),
                _ => None,
            })
            .collect();
        assert_eq!(ids.len(), 3);
        assert!(ids.iter().all(|id| !id.is_empty()), "no empty id survives");
        assert_eq!(ids[1], "dup", "the first use of an id is kept");
        assert_ne!(ids[2], "dup", "the second use is replaced");
        let mut unique = ids.clone();
        unique.sort_unstable();
        unique.dedup();
        assert_eq!(unique.len(), 3, "ids are unique across the session");

        let result_ids: Vec<&str> = events
            .iter()
            .filter_map(|event| match event {
                session_event::Event::ToolResultRecorded(r) => Some(r.call_id.as_str()),
                _ => None,
            })
            .collect();
        assert_eq!(result_ids, [ids[0], ids[1], ids[2]]);
    }

    #[tokio::test]
    async fn a_reopened_engine_still_rejects_logged_call_ids() {
        let provider = ScriptedProvider::scripted(vec![
            vec![Ok(call("dup", 0, "alpha", "{}")), Ok(tool_stop())],
            done_reply("first"),
        ]);
        let dir = TempDir::new().expect("temp dir");
        let (engine, run) = engine_with_tools(&provider, &dir, tools(&[("alpha", "A", true)]));
        let (tx, _rx) = channel();
        let reply = engine
            .send_message(&run, None, "hi", tx)
            .await
            .expect("send");
        drop(engine);

        let provider = ScriptedProvider::scripted(vec![
            vec![Ok(call("dup", 0, "alpha", "{}")), Ok(tool_stop())],
            done_reply("second"),
        ]);
        let (engine, run) = reopened_engine(&provider, &dir, tools(&[("alpha", "A", true)]));
        let (tx, _rx) = channel();
        engine
            .send_message(&run, Some(&reply.session_id), "again", tx)
            .await
            .expect("send after restart");

        let ids: Vec<String> = conversation_log(dir.path())
            .iter()
            .filter_map(|event| match event {
                session_event::Event::ToolCallIssued(c) => Some(c.call_id.clone()),
                _ => None,
            })
            .collect();
        assert_eq!(ids.len(), 2);
        assert_eq!(ids[0], "dup");
        assert_ne!(ids[1], "dup", "the logged id stays taken across restarts");
        assert!(!ids[1].is_empty());
    }

    #[tokio::test]
    async fn a_reopened_session_rebuilds_the_tool_step_into_the_next_request() {
        let provider = ScriptedProvider::scripted(vec![
            vec![Ok(call("c1", 0, "lookup", r#"{"q":1}"#)), Ok(tool_stop())],
            done_reply("final text"),
        ]);
        let dir = TempDir::new().expect("temp dir");
        let (engine, run) =
            engine_with_tools(&provider, &dir, tools(&[("lookup", "found it", true)]));
        let (tx, _rx) = channel();
        let reply = engine
            .send_message(&run, None, "question", tx)
            .await
            .expect("send");
        drop(engine);

        let provider = ScriptedProvider::scripted(vec![done_reply("hello again")]);
        let (engine, run) =
            reopened_engine(&provider, &dir, tools(&[("lookup", "found it", true)]));
        let (tx, _rx) = channel();
        engine
            .send_message(&run, Some(&reply.session_id), "again", tx)
            .await
            .expect("send after restart");

        assert_eq!(
            provider.requests()[0].messages,
            [
                Message::Text {
                    role: Role::User,
                    content: "question".to_owned(),
                    reasoning: None,
                },
                Message::ToolCalls {
                    calls: vec![ToolCall {
                        id: "c1".to_owned(),
                        index: 0,
                        name: "lookup".to_owned(),
                        arguments: r#"{"q":1}"#.to_owned(),
                        provider_roundtrip: Vec::new(),
                    }],
                    reasoning: None,
                },
                Message::ToolResult {
                    call_id: "c1".to_owned(),
                    content: "found it".to_owned(),
                },
                Message::Text {
                    role: Role::Assistant,
                    content: "final text".to_owned(),
                    reasoning: None,
                },
                Message::Text {
                    role: Role::User,
                    content: "again".to_owned(),
                    reasoning: None,
                },
            ],
            "reasoning never survives a reopen: the log-rebuilt transcript has none"
        );
    }

    #[tokio::test]
    async fn a_tool_error_is_a_result_and_the_turn_continues() {
        let provider = ScriptedProvider::scripted(vec![
            vec![Ok(call("x", 0, "fails", "{}")), Ok(tool_stop())],
            done_reply("recovered"),
        ]);
        let dir = TempDir::new().expect("temp dir");
        let registry = tools(&[("fails", "ERROR: nope", false)]);
        let (engine, run) = engine_with_tools(&provider, &dir, registry);
        let (tx, mut rx) = channel();

        let reply = engine
            .send_message(&run, None, "hi", tx)
            .await
            .expect("send");
        assert!(!reply.partial);

        let events = conversation_log(dir.path());
        let result = resulted(&events[3]);
        assert_eq!(result.outcome, ToolOutcome::Error as i32);
        assert_eq!(result.content, "ERROR: nope");
        assert_eq!(appended(&events[4]).content, "recovered");
        assert!(drain(&mut rx).contains(&EngineEvent::ToolCallEnded {
            call_id: "x".to_owned(),
            outcome: ToolOutcome::Error,
            content: "ERROR: nope".to_owned(),
        }));
    }

    #[tokio::test]
    async fn the_step_cap_forces_a_final_completion_without_tools() {
        let steps = max_tool_steps(SessionRole::Archivist);
        let mut script: Vec<Vec<Result<CompletionDelta, ProviderError>>> = (0..steps)
            .map(|step| {
                vec![
                    Ok(call(&format!("c{step}"), 0, "alpha", "{}")),
                    Ok(tool_stop()),
                ]
            })
            .collect();
        script.push(done_reply("enough"));
        let provider = ScriptedProvider::scripted(script);
        let dir = TempDir::new().expect("temp dir");
        let (engine, mut run) = engine_with_tools(&provider, &dir, tools(&[("alpha", "A", true)]));
        run.role = SessionRole::Archivist;
        let (tx, _rx) = channel();

        let reply = engine
            .send_message(&run, None, "hi", tx)
            .await
            .expect("send");

        let requests = provider.requests();
        assert_eq!(requests.len(), steps + 1);
        assert!(requests[..steps].iter().all(|r| !r.tools.is_empty()));
        assert!(
            requests[steps].tools.is_empty(),
            "the final completion offers no tools"
        );
        let events = conversation_log(dir.path());
        assert_eq!(appended(events.last().expect("events")).content, "enough");
        assert!(!reply.partial);
        assert!(
            reply.step_capped,
            "every step was spent wanting to keep going"
        );
    }

    #[tokio::test]
    async fn reasoning_is_forwarded_and_never_stored() {
        let provider = ScriptedProvider::scripted(vec![vec![
            Ok(CompletionDelta::Reasoning("hmm".to_owned())),
            Ok(CompletionDelta::Text("hi there".to_owned())),
            Ok(CompletionDelta::Done {
                usage: usage(),
                stop: Stop::EndTurn,
            }),
        ]]);
        let dir = TempDir::new().expect("temp dir");
        let (engine, run) = engine(&provider, &dir);
        let (tx, mut rx) = channel();

        engine
            .send_message(&run, None, "hi", tx)
            .await
            .expect("send");

        let forwarded = drain(&mut rx);
        assert!(forwarded.contains(&EngineEvent::Reasoning("hmm".to_owned())));
        let events = conversation_log(dir.path());
        assert_eq!(events.len(), 3);
        assert_eq!(appended(&events[2]).content, "hi there");
    }

    #[tokio::test]
    async fn historical_code_sessions_replay_but_cannot_resume_or_fork() {
        let dir = TempDir::new().expect("temp dir");
        let provider = ScriptedProvider::scripted(vec![]);
        let (engine, _run) = engine_with_tools(&provider, &dir, Registry::new(512));
        let code = "historical-code".to_owned();
        engine
            .record(
                Source::User,
                session_event::Event::SessionCreated(arc_proto::v1::SessionCreated {
                    session_id: code.clone(),
                    role: crate::provider::LEGACY_DIRECT_ROLE,
                    provider: "scripted".to_owned(),
                    model: "test-model".to_owned(),
                    ..Default::default()
                }),
            )
            .expect("record historical session");
        drop(engine);
        let (reopened, run) = reopened_engine(&provider, &dir, Registry::new(512));
        let summary = reopened
            .with_store(|store| store.projection().sessions())
            .expect("replay");
        assert_eq!(summary[0].role, crate::provider::LEGACY_DIRECT_ROLE);
        assert!(matches!(
            reopened.session_role(&code),
            Err(super::Error::HistoricalSession { .. })
        ));
        let (tx, _rx) = channel();
        let before = conversation_log(dir.path()).len();
        assert_eq!(
            reopened
                .send_message(&run, Some(&code), "continue", tx)
                .await
                .unwrap_err()
                .to_string(),
            format!("session {code} uses the retired code role; start a new assistant session")
        );
        assert_eq!(
            conversation_log(dir.path()).len(),
            before,
            "refused operations append nothing"
        );
    }

    #[tokio::test]
    async fn create_direct_session_records_source_user_and_no_dispatch_metadata() {
        let dir = TempDir::new().expect("temp dir");
        let provider = ScriptedProvider::scripted(vec![]);
        let (engine, run) = engine_with_tools(&provider, &dir, Registry::new(512));
        let engine = engine.with_role_identities(BTreeMap::from([(
            SessionRole::Chat,
            ("opencode".to_owned(), "deepseek-v4-pro".to_owned()),
        )]));

        let session_id = engine
            .create_direct_session(&run, "", SessionRole::Chat)
            .expect("create a direct session");

        let events = conversation_log(dir.path());
        assert_eq!(events.len(), 1, "no dispatch, so nothing else was appended");
        let session_event::Event::SessionCreated(created) = &events[0] else {
            panic!("expected SessionCreated, got {:?}", events[0]);
        };
        assert_eq!(created.session_id, session_id);
        assert_eq!(created.role, SessionRole::Chat as i32);
        assert_eq!(
            created.provider, "opencode",
            "the chat role's own identity, not the caller's"
        );
        assert_eq!(created.model, "deepseek-v4-pro");
        assert!(created.project.is_empty());
        assert!(created.budget.is_none(), "the user is present; no budget");
        assert_eq!(
            created.dispatched_by, "",
            "a direct session is not a dispatched job"
        );
        assert!(created.grants.is_empty());

        let raw_events = replay_events(dir.path());
        assert_eq!(
            raw_events[0].source,
            Source::User as i32,
            "the user asked for this, not a model"
        );
    }

    fn session_recorded_on(
        id: &str,
        role: SessionRole,
        provider: &str,
        model: &str,
    ) -> session_event::Event {
        session_event::Event::SessionCreated(arc_proto::v1::SessionCreated {
            remember_choice: false,
            session_id: id.to_owned(),
            parent_session: String::new(),
            fork_point: 0,
            title: String::new(),
            provider: provider.to_owned(),
            model: model.to_owned(),
            role: role as i32,
            project: String::new(),
            budget: None,
            grants: Vec::new(),
            dispatched_by: String::new(),
            choice: String::new(),
            editing: String::new(),
            working_directory: String::new(),
            thinking: String::new(),
        })
    }

    #[tokio::test]
    async fn a_pinned_session_refuses_a_different_model_but_resumes_on_its_own() {
        let dir = TempDir::new().expect("temp dir");
        seed_log(
            &dir,
            vec![session_recorded_on(
                "s-01",
                SessionRole::Chat,
                "scripted",
                "model-a",
            )],
        );
        let provider = ScriptedProvider::scripted(vec![done_reply("hi")]);
        let (engine, _) = reopened_engine(&provider, &dir, Registry::new(512));
        let executor_run = Runner {
            role: SessionRole::Chat,
            provider: Arc::clone(&provider) as Arc<dyn Provider>,
            model: "model-b".to_owned(),
            thinking: Thinking::Default,
            system: None,
            compact_at: None,
            context_window: None,
            editing: crate::tool::Editing::Replacement,
        };
        let (tx, _rx) = channel();

        let error = engine
            .send_message(&executor_run, Some("s-01"), "resume", tx)
            .await
            .expect_err("a model mismatch refuses the resume");

        assert!(
            matches!(error, Error::ModelMismatch { .. }),
            "expected ModelMismatch, got {error:?}"
        );
        let message = error.to_string();
        assert!(message.contains("model-a"), "{message}");
        assert!(message.contains("model-b"), "{message}");
        assert!(
            provider.requests().is_empty(),
            "a refused turn never reaches the provider"
        );
        assert_eq!(conversation_log(dir.path()).len(), 1);

        let matching_run = Runner {
            model: "model-a".to_owned(),
            ..executor_run
        };
        let (tx, _rx) = channel();
        engine
            .send_message(&matching_run, Some("s-01"), "resume", tx)
            .await
            .expect("the recorded identity resumes");
        assert_eq!(provider.requests().len(), 1);
    }

    #[tokio::test]
    async fn a_session_recorded_before_model_stamping_stays_resumable() {
        let dir = TempDir::new().expect("temp dir");
        seed_log(
            &dir,
            vec![session_recorded_on("s-01", SessionRole::Chat, "", "")],
        );
        let provider = ScriptedProvider::scripted(vec![done_reply("hi")]);
        let (engine, _) = reopened_engine(&provider, &dir, Registry::new(512));
        let executor_run = Runner {
            role: SessionRole::Chat,
            provider: Arc::clone(&provider) as Arc<dyn Provider>,
            model: "model-b".to_owned(),
            thinking: Thinking::Default,
            system: None,
            compact_at: None,
            context_window: None,
            editing: crate::tool::Editing::Replacement,
        };
        let (tx, _rx) = channel();

        engine
            .send_message(&executor_run, Some("s-01"), "resume", tx)
            .await
            .expect("a session logged before provider/model stamping stays unpinned");
    }

    async fn wait_for_event_count(dir: &std::path::Path, want: usize) {
        for _ in 0..400 {
            if conversation_log(dir).len() >= want {
                return;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        panic!("timed out waiting for {want} events in {}", dir.display());
    }

    #[tokio::test]
    async fn continue_session_runs_a_scripted_turn_over_the_existing_transcript_without_a_user_message()
     {
        let provider =
            ScriptedProvider::scripted(vec![done_reply("first"), done_reply("the chat reacts")]);
        let dir = TempDir::new().expect("temp dir");
        let (engine, run) = engine(&provider, &dir);
        let (tx, _rx) = channel();
        let reply = engine
            .send_message(&run, None, "hi", tx)
            .await
            .expect("send");

        let (tx, mut rx) = channel();
        let continued = engine
            .continue_session(&run, &reply.session_id, tx)
            .await
            .expect("continue_session");

        assert_eq!(continued.session_id, reply.session_id);
        assert!(!continued.partial);

        let events = conversation_log(dir.path());
        assert_eq!(
            events.len(),
            4,
            "SessionCreated, the user message, the first reply, then only the continued reply"
        );
        let last = appended(&events[3]);
        assert_eq!(last.role, Role::Assistant as i32);
        assert_eq!(last.content, "the chat reacts");

        assert_eq!(
            ignoring_elapsed(engine.transcript(&reply.session_id).expect("transcript")),
            [
                prose_entry(Role::User as i32, "hi", false),
                assistant_entry_with_usage("first", 3, 5),
                assistant_entry_with_usage("the chat reacts", 3, 5),
            ],
            "no user message was appended for the handback turn"
        );

        assert_eq!(
            drain(&mut rx),
            [
                EngineEvent::Accepted {
                    session_id: reply.session_id.clone()
                },
                EngineEvent::Delta("the chat reacts".to_owned()),
            ]
        );
    }

    #[tokio::test]
    async fn continue_session_waits_for_a_pending_user_turns_guard_on_the_same_session() {
        let dir = TempDir::new().expect("temp dir");
        seed_log(&dir, vec![seeded_session()]);

        let notify = Arc::new(tokio::sync::Notify::new());
        let provider = ScriptedProvider::scripted_steps(vec![
            Step::Gated {
                before: vec![Ok(CompletionDelta::Text("working".to_owned()))],
                notify: Arc::clone(&notify),
                after: vec![Ok(CompletionDelta::Done {
                    usage: usage(),
                    stop: Stop::EndTurn,
                })],
            },
            Step::Immediate(done_reply("the chat reacts")),
        ]);
        let (engine, run) = reopened_engine(&provider, &dir, Registry::new(512));
        let engine = Arc::new(engine);

        let turn_engine = Arc::clone(&engine);
        let turn_run = run.clone();
        let turn = tokio::spawn(async move {
            let (tx, _rx) = channel();
            turn_engine
                .send_message(&turn_run, Some("s-01"), "go", tx)
                .await
                .expect("send")
        });

        // the user message lands before the provider stalls on the gate:
        // waiting for it proves the user turn genuinely holds the guard
        // when continue_session is asked to run below
        wait_for_event_count(dir.path(), 2).await;

        let continue_engine = Arc::clone(&engine);
        let continue_run = run.clone();
        let continue_handle = tokio::spawn(async move {
            let (tx, _rx) = channel();
            continue_engine
                .continue_session(&continue_run, "s-01", tx)
                .await
                .expect("continue_session")
        });

        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        assert_eq!(
            conversation_log(dir.path()).len(),
            2,
            "continue_session stays blocked while the user turn holds the guard"
        );

        notify.notify_one();
        let sent = turn.await.expect("turn task");
        let continued = continue_handle.await.expect("continue_session task");

        let events = conversation_log(dir.path());
        assert_eq!(
            events.len(),
            4,
            "the user turn's events, then the handback turn's reply"
        );
        let turn_id = appended(&events[1]).turn_id.clone();
        assert_eq!(
            appended(&events[2]).turn_id,
            turn_id,
            "the gated turn's own reply"
        );
        let continued_msg = appended(&events[3]);
        assert_ne!(
            continued_msg.turn_id, turn_id,
            "continue_session ran in its own turn, after the guard released"
        );
        assert_eq!(continued_msg.content, "the chat reacts");
        assert_eq!(sent.session_id, "s-01");
        assert_eq!(continued.session_id, "s-01");
    }

    #[tokio::test]
    async fn a_slow_turn_does_not_block_a_turn_in_a_different_session() {
        let notify = Arc::new(tokio::sync::Notify::new());
        let slow_provider = ScriptedProvider::scripted_steps(vec![Step::Gated {
            before: vec![Ok(CompletionDelta::Text("slow start".to_owned()))],
            notify: Arc::clone(&notify),
            after: done_reply("slow end"),
        }]);
        let fast_provider = ScriptedProvider::scripted(vec![done_reply("fast done")]);
        let dir = TempDir::new().expect("temp dir");
        let log = Log::open(dir.path()).expect("open log");
        let projection = Projection::in_memory().expect("open projection");
        let engine = Arc::new(Engine::new(Store::new(log, projection), Registry::new(512)));
        let slow_run = runner(&slow_provider);
        let fast_run = runner(&fast_provider);

        let (slow_tx, mut slow_rx) = channel();
        let slow_engine = Arc::clone(&engine);
        let slow_handle = tokio::spawn(async move {
            slow_engine
                .send_message(&slow_run, None, "slow please", slow_tx)
                .await
        });

        assert!(
            matches!(
                slow_rx.recv().await.expect("accepted"),
                EngineEvent::Accepted { .. }
            ),
            "the slow turn opens its session before it stalls"
        );
        assert_eq!(
            slow_rx.recv().await.expect("first delta"),
            EngineEvent::Delta("slow start".to_owned()),
            "the slow turn streams some text before it stalls"
        );

        let (fast_tx, _fast_rx) = channel();
        let fast_reply = engine
            .send_message(&fast_run, None, "fast please", fast_tx)
            .await
            .expect("a different session's turn is not blocked by the stall");

        assert_eq!(fast_reply.usage, Some(usage()));
        assert!(
            !slow_handle.is_finished(),
            "the slow turn is still stalled on the gate"
        );

        notify.notify_one();
        let slow_reply = slow_handle
            .await
            .expect("the slow turn's task did not panic")
            .expect("the slow turn completes once released");

        assert_eq!(
            ignoring_elapsed(
                engine
                    .transcript(&fast_reply.session_id)
                    .expect("transcript")
            ),
            [
                prose_entry(Role::User as i32, "fast please", false),
                assistant_entry_with_usage("fast done", 3, 5),
            ]
        );
        assert_eq!(
            ignoring_elapsed(
                engine
                    .transcript(&slow_reply.session_id)
                    .expect("transcript")
            ),
            [
                prose_entry(Role::User as i32, "slow please", false),
                assistant_entry_with_usage("slow startslow end", 3, 5),
            ],
            "the gate held the reply together; nothing from the fast session leaked in"
        );
    }

    #[tokio::test]
    async fn two_sends_to_the_same_session_serialize_into_two_ordered_turns() {
        let notify = Arc::new(tokio::sync::Notify::new());
        let provider = ScriptedProvider::scripted_steps(vec![
            Step::Gated {
                before: vec![Ok(CompletionDelta::Text("first start".to_owned()))],
                notify: Arc::clone(&notify),
                after: done_reply("first end"),
            },
            Step::Immediate(done_reply("second reply")),
        ]);
        let dir = TempDir::new().expect("temp dir");
        let log = Log::open(dir.path()).expect("open log");
        let projection = Projection::in_memory().expect("open projection");
        let engine = Arc::new(Engine::new(Store::new(log, projection), Registry::new(512)));
        let run = runner(&provider);

        let (tx1, mut rx1) = channel();
        let engine_a = Arc::clone(&engine);
        let run1 = run.clone();
        let first_handle =
            tokio::spawn(async move { engine_a.send_message(&run1, None, "one", tx1).await });

        let session_id = match rx1.recv().await.expect("accepted") {
            EngineEvent::Accepted { session_id } => session_id,
            other => panic!("expected Accepted first, got {other:?}"),
        };
        assert_eq!(
            rx1.recv().await.expect("first delta"),
            EngineEvent::Delta("first start".to_owned()),
            "the first turn streams some text before it stalls"
        );

        let (tx2, _rx2) = channel();
        let engine_b = Arc::clone(&engine);
        let run2 = run.clone();
        let second_id = session_id.clone();
        let second_handle = tokio::spawn(async move {
            engine_b
                .send_message(&run2, Some(&second_id), "two", tx2)
                .await
        });

        tokio::task::yield_now().await;
        assert!(
            !second_handle.is_finished(),
            "the second turn waits for the first turn's session guard"
        );

        notify.notify_one();
        let first_reply = first_handle
            .await
            .expect("the first turn's task did not panic")
            .expect("the first turn completes once released");
        let second_reply = second_handle
            .await
            .expect("the second turn's task did not panic")
            .expect("the second turn completes after the first");

        assert_eq!(first_reply.session_id, session_id);
        assert_eq!(second_reply.session_id, session_id);
        assert_eq!(
            ignoring_elapsed(engine.transcript(&session_id).expect("transcript")),
            [
                prose_entry(Role::User as i32, "one", false),
                assistant_entry_with_usage("first startfirst end", 3, 5),
                prose_entry(Role::User as i32, "two", false),
                assistant_entry_with_usage("second reply", 3, 5),
            ],
            "the two turns land whole, in order, with nothing interleaved"
        );
    }

    fn compacted_event(
        events: &[session_event::Event],
    ) -> Option<&arc_proto::v1::SessionCompacted> {
        events.iter().find_map(|event| match event {
            session_event::Event::SessionCompacted(compacted) => Some(compacted),
            _ => None,
        })
    }

    async fn hi_then_more(engine: &Engine, run: &Runner) -> String {
        let (tx, _rx) = channel();
        let reply = engine.send_message(run, None, "hi", tx).await.unwrap();
        let (tx, _rx) = channel();
        engine
            .send_message(run, Some(&reply.session_id), "more", tx)
            .await
            .unwrap();
        reply.session_id
    }

    fn checkpoint(goal: &str) -> String {
        compaction::HEADINGS
            .iter()
            .enumerate()
            .map(|(index, heading)| {
                format!("{heading}\n{}\n", if index == 0 { goal } else { "none" })
            })
            .collect::<Vec<_>>()
            .join("\n")
    }

    #[test]
    fn copied_user_tail_skips_partial_and_non_user_source_messages() {
        let message = |seq, role, source, partial, content: &str| {
            (
                seq,
                crate::projection::MessageRow::Message {
                    role: role as i32,
                    source: source as i32,
                    partial,
                    content: content.to_owned(),
                    turn_id: "turn".to_owned(),
                    input_tokens: 0,
                    output_tokens: 0,
                    elapsed_ms: 0,
                    grounding_json: String::new(),
                    attachments: Vec::new(),
                },
            )
        };
        let rows = [
            message(1, Role::User, Source::User, false, "first original"),
            message(2, Role::User, Source::Model, false, "model brief"),
            message(3, Role::User, Source::System, false, "job handback"),
            message(4, Role::User, Source::User, true, "partial user text"),
            message(5, Role::Assistant, Source::User, false, "not a request"),
            message(6, Role::User, Source::User, false, "second original"),
            message(7, Role::User, Source::User, false, "after the cutoff"),
        ];
        assert_eq!(
            super::recent_user_words(&rows, 6),
            vec!["first original", "second original"]
        );
    }

    #[tokio::test]
    async fn one_user_request_compacts_twice_without_losing_instructions_or_tool_pairs() {
        const LIMIT: u32 = 42;
        let mut script = Vec::new();
        for step in 0..5 {
            script.push(vec![
                Ok(call(&format!("c{step}-a"), 0, "lookup", "{}")),
                Ok(call(&format!("c{step}-b"), 1, "lookup", "{}")),
                Ok(CompletionDelta::Done {
                    usage: Usage {
                        input_tokens: if step == 2 || step == 4 { LIMIT } else { 1 },
                        output_tokens: 5,
                    },
                    stop: Stop::ToolCalls,
                }),
            ]);
            if step == 2 || step == 4 {
                script.push(done_reply(&checkpoint("Continue the work.")));
            }
        }
        script.push(done_reply("finished"));
        let provider = ScriptedProvider::scripted(script);
        let dir = TempDir::new().expect("temp dir");
        let (engine, _) =
            engine_with_tools(&provider, &dir, tools(&[("lookup", "found it", true)]));
        let run = Runner {
            compact_at: Some(LIMIT),
            context_window: None,
            ..runner_with_role(&provider, SessionRole::Chat)
        };
        let (tx, _rx) = channel();
        let reply = engine
            .send_message(&run, None, "Keep the public API unchanged.", tx)
            .await
            .expect("long turn");
        let events = conversation_log(dir.path());
        let compactions: Vec<_> = events
            .iter()
            .filter_map(|event| match event {
                session_event::Event::SessionCompacted(event) => Some(event),
                _ => None,
            })
            .collect();
        assert_eq!(compactions.len(), 2);
        assert!(compactions[0].through_seq < compactions[1].through_seq);
        for compacted in &compactions {
            assert_eq!(
                compacted
                    .summary
                    .matches("Keep the public API unchanged.")
                    .count(),
                1
            );
        }
        let requests = provider.requests();
        let checkpoints: Vec<_> = requests
            .iter()
            .filter(|request| request.system.as_deref() == Some(compaction::PROMPT))
            .map(|request| {
                let (_, content) = turn(&request.messages[0]);
                serde_json::from_str::<serde_json::Value>(content.split_once('\n').unwrap().1)
                    .unwrap()
            })
            .collect();
        assert_eq!(checkpoints.len(), 2);
        assert!(checkpoints[0]["previous_checkpoint"].is_null());
        assert_eq!(
            checkpoints[1]["previous_checkpoint"]["content"],
            compactions[0].summary
        );
        assert!(
            checkpoints[1]["source_messages"]
                .as_array()
                .unwrap()
                .iter()
                .all(|message| message["content"] != "Keep the public API unchanged."),
            "the older requirement arrives in the previous checkpoint, not as a new request"
        );
        for request in &requests {
            let mut open = std::collections::HashSet::new();
            for message in &request.messages {
                match message {
                    Message::ToolCalls { calls, .. } => {
                        open.extend(calls.iter().map(|call| call.id.as_str()));
                    }
                    Message::ToolResult { call_id, .. } => {
                        assert!(open.remove(call_id.as_str()), "result without call");
                    }
                    Message::Text { .. } | Message::UserWithAttachments { .. } => {}
                }
            }
            assert!(open.is_empty(), "call without result");
        }
        let mut rebuilt = Projection::in_memory().expect("projection");
        for event in replay_events(dir.path()) {
            rebuilt.apply(&event).expect("replay");
        }
        let actual = rebuilt
            .lineage_messages(&reply.session_id)
            .expect("lineage");
        let expected = engine
            .with_store(|store| store.projection().lineage_messages(&reply.session_id))
            .expect("live lineage");
        assert_eq!(actual, expected);
        assert_eq!(requests.len(), 8);
    }

    #[tokio::test]
    async fn an_unstructured_checkpoint_gets_one_draft_only_repair() {
        let provider = ScriptedProvider::scripted(vec![
            done_reply("one"),
            done_reply("two"),
            done_reply("three"),
            done_reply("A status report without a continuation checkpoint."),
            done_reply(&checkpoint("Continue the original task.")),
        ]);
        let dir = TempDir::new().unwrap();
        let (engine, run) = engine(&provider, &dir);
        let (tx, _rx) = channel();
        let id = engine
            .send_message_from_with_attachments(
                &run,
                None,
                "source-only-secret-marker-for-this-test",
                Source::User,
                vec![ImageAttachment {
                    name: "synthetic.png".to_owned(),
                    media_type: "image/png".to_owned(),
                    data: b"\x89PNG\r\n\x1a\nsynthetic bytes".to_vec(),
                }],
                tx,
            )
            .await
            .unwrap()
            .session_id;
        for content in ["more", "third"] {
            let (tx, _rx) = channel();
            engine
                .send_message(&run, Some(&id), content, tx)
                .await
                .unwrap();
        }
        assert!(engine.compact(&run, &id, "manual").await.unwrap());
        let requests = provider.requests();
        assert_eq!(requests.len(), 5);
        assert!(matches!(
            &requests[3].messages[0],
            Message::UserWithAttachments { attachments, .. } if attachments.len() == 1
        ));
        assert!(
            turn(&requests[3].messages[0])
                .1
                .contains("source-only-secret-marker-for-this-test")
        );
        let repair = &requests[4];
        assert_eq!(repair.system.as_deref(), Some(compaction::REPAIR_PROMPT));
        assert_eq!(repair.messages.len(), 1);
        assert!(matches!(repair.messages[0], Message::Text { .. }));
        let (_, content) = turn(&repair.messages[0]);
        assert!(content.contains("missing, empty or out-of-order section:"));
        assert!(content.contains("A status report without a continuation checkpoint."));
        assert!(!content.contains("source-only-secret-marker-for-this-test"));
        assert!(content.contains("Maximum summary bytes"));
        let events = conversation_log(dir.path());
        let compacted = compacted_event(&events).unwrap();
        assert_eq!(compacted.prompt_version, compaction::PROMPT_VERSION);
        assert!(compacted.summary.contains("Continue the original task."));
    }

    #[tokio::test]
    async fn a_structurally_invalid_repair_does_not_replace_history() {
        for draft in ["status without headings", ""] {
            let mut script = vec![done_reply("one"), done_reply("two"), done_reply("three")];
            script.push(done_reply(draft));
            if !draft.is_empty() {
                script.push(done_reply("Still not a checkpoint."));
            }
            let provider = ScriptedProvider::scripted(script);
            let dir = TempDir::new().unwrap();
            let (engine, run) = engine(&provider, &dir);
            let id = hi_then_more(&engine, &run).await;
            let (tx, _rx) = channel();
            engine
                .send_message(&run, Some(&id), "third", tx)
                .await
                .unwrap();
            let before = engine
                .with_store(|store| store.projection().lineage_messages(&id))
                .unwrap();
            assert!(matches!(
                engine.compact(&run, &id, "manual").await.unwrap_err(),
                Error::CompactionFailed { .. }
            ));
            assert_eq!(
                provider.requests().len(),
                if draft.is_empty() { 4 } else { 5 }
            );
            assert!(compacted_event(&conversation_log(dir.path())).is_none());
            assert_eq!(
                engine
                    .with_store(|store| store.projection().lineage_messages(&id))
                    .unwrap(),
                before
            );
            let (reopened, _) = reopened_engine(&provider, &dir, Registry::new(512));
            assert_eq!(
                reopened
                    .with_store(|store| store.projection().lineage_messages(&id))
                    .unwrap(),
                before
            );
        }
    }

    #[tokio::test]
    async fn a_failed_compaction_repairs_once_then_surfaces_an_error() {
        const LIMIT: u32 = 42;
        let provider = ScriptedProvider::scripted(vec![
            done_reply("reply1"),
            done_reply("reply2"),
            vec![
                Ok(call("c1", 0, "lookup", "{}")),
                Ok(CompletionDelta::Done {
                    usage: Usage {
                        input_tokens: LIMIT,
                        output_tokens: 5,
                    },
                    stop: Stop::ToolCalls,
                }),
            ],
            done_reply(&format!(
                "x{}",
                "🦀".repeat(super::MAX_COMPACTION_SUMMARY_BYTES / 4 + 1)
            )),
            done_reply(&"x".repeat(super::MAX_COMPACTION_SUMMARY_BYTES + 1)),
        ]);
        let dir = TempDir::new().expect("temp dir");
        let (engine, _) =
            engine_with_tools(&provider, &dir, tools(&[("lookup", "found it", true)]));
        let run = Runner {
            compact_at: Some(LIMIT),
            context_window: None,
            ..runner_with_role(&provider, SessionRole::Chat)
        };

        let session_id = hi_then_more(&engine, &run).await;
        let (tx, mut rx) = channel();
        let error = engine
            .send_message(&run, Some(&session_id), "third question", tx)
            .await
            .expect_err("the turn stops rather than retrying an expensive prefix");
        drain(&mut rx);

        assert!(matches!(error, Error::CompactionFailed { .. }));
        let requests = provider.requests();
        assert_eq!(requests.len(), 5);
        assert_eq!(
            requests[4].system.as_deref(),
            Some(compaction::REPAIR_PROMPT)
        );
        assert_eq!(requests[4].messages.len(), 1);
        let (_, repair_input) = turn(&requests[4].messages[0]);
        assert!(
            repair_input.len() < super::MAX_COMPACTION_SUMMARY_BYTES + 256,
            "the repair request never repeats the history or an unbounded draft"
        );
        assert!(repair_input.ends_with('🦀'));
        assert!(
            compacted_event(&conversation_log(dir.path())).is_none(),
            "an invalid summary writes nothing to the log"
        );
    }

    #[tokio::test]
    async fn incomplete_compaction_and_repair_leave_context_unchanged() {
        for stop in [
            Some(Stop::Truncated),
            Some(Stop::Filtered),
            Some(Stop::Incomplete),
            Some(Stop::ToolCalls),
            None,
        ] {
            for measured in [false, true] {
                for repair in [false, true] {
                    let mut script =
                        vec![done_reply("one"), done_reply("two"), done_reply("three")];
                    if repair {
                        script.push(done_reply(
                            &"x".repeat(super::MAX_COMPACTION_SUMMARY_BYTES + 1),
                        ));
                    }
                    let mut draft = vec![Ok(CompletionDelta::Text(
                        "a short unfinished checkpoint".to_owned(),
                    ))];
                    if let Some(stop) = stop {
                        draft.push(Ok(if measured {
                            CompletionDelta::Done {
                                usage: usage(),
                                stop,
                            }
                        } else {
                            CompletionDelta::UnmeasuredDone { stop }
                        }));
                    }
                    script.push(draft);
                    let provider = ScriptedProvider::scripted(script);
                    let dir = TempDir::new().unwrap();
                    let (engine, run) = engine(&provider, &dir);
                    let id = hi_then_more(&engine, &run).await;
                    let (tx, _rx) = channel();
                    engine
                        .send_message(&run, Some(&id), "third", tx)
                        .await
                        .unwrap();
                    let before = engine
                        .with_store(|store| store.projection().lineage_messages(&id))
                        .unwrap();
                    let error = engine.compact(&run, &id, "manual").await.unwrap_err();
                    let Error::CompactionFailed { reason } = error else {
                        panic!("{error:?}");
                    };
                    assert!(
                        reason.contains(match stop {
                            Some(Stop::ToolCalls) => "tool calls",
                            Some(stop) => stop.outcome(),
                            None => "stream cut",
                        }),
                        "{reason}"
                    );
                    assert!(compacted_event(&conversation_log(dir.path())).is_none());
                    assert_eq!(
                        engine
                            .with_store(|store| store.projection().lineage_messages(&id))
                            .unwrap(),
                        before,
                        "{stop:?}, measured={measured}, repair={repair}"
                    );
                    assert_eq!(provider.requests().len(), 4 + usize::from(repair));
                    let mut projection = Projection::in_memory().unwrap();
                    for event in replay_events(dir.path()) {
                        projection.apply(&event).unwrap();
                    }
                    assert_eq!(projection.lineage_messages(&id).unwrap(), before);
                }
            }
        }
    }

    #[tokio::test]
    async fn unmeasured_completed_compaction_can_install_a_checkpoint() {
        let provider = ScriptedProvider::scripted(vec![
            done_reply("one"),
            done_reply("two"),
            done_reply("three"),
            vec![
                Ok(CompletionDelta::Text(checkpoint("completed checkpoint"))),
                Ok(CompletionDelta::UnmeasuredDone {
                    stop: Stop::EndTurn,
                }),
            ],
        ]);
        let dir = TempDir::new().unwrap();
        let (engine, run) = engine(&provider, &dir);
        let id = hi_then_more(&engine, &run).await;
        let (tx, _rx) = channel();
        engine
            .send_message(&run, Some(&id), "third", tx)
            .await
            .unwrap();
        assert!(engine.compact(&run, &id, "manual").await.unwrap());
        assert!(
            compacted_event(&conversation_log(dir.path()))
                .unwrap()
                .summary
                .starts_with("## Goal and current request\ncompleted checkpoint")
        );
    }

    #[tokio::test]
    async fn archivist_repairs_compaction_without_changing_the_session_model() {
        const LIMIT: u32 = 42;
        let provider = ScriptedProvider::scripted(vec![
            done_reply("reply1"),
            done_reply("reply2"),
            vec![
                Ok(call("c1", 0, "lookup", "{}")),
                Ok(CompletionDelta::Done {
                    usage: Usage {
                        input_tokens: LIMIT,
                        output_tokens: 5,
                    },
                    stop: Stop::ToolCalls,
                }),
            ],
            done_reply("final answer"),
        ]);
        let archivist = ScriptedProvider::scripted(vec![
            done_reply(&"x".repeat(super::MAX_COMPACTION_SUMMARY_BYTES + 1)),
            done_reply(&checkpoint("Keep working on the open tasks.")),
        ]);
        let unused = ScriptedProvider::scripted(vec![]);
        let dir = TempDir::new().expect("temp dir");
        let (engine, _) =
            engine_with_tools(&provider, &dir, tools(&[("lookup", "found it", true)]));
        let engine = engine
            .with_role_choices(BTreeMap::from([(
                SessionRole::Archivist,
                vec![
                    super::ModelChoice {
                        name: "unused".to_owned(),
                        provider: unused.name().to_owned(),
                        model: "unused-model".to_owned(),
                        thinking: Thinking::Default,
                        editing: crate::tool::Editing::Replacement,
                    },
                    super::ModelChoice {
                        name: "cheap".to_owned(),
                        provider: archivist.name().to_owned(),
                        model: "archivist-model".to_owned(),
                        thinking: Thinking::Low,
                        editing: crate::tool::Editing::Replacement,
                    },
                ],
            )]))
            .with_compaction_runners(vec![
                (
                    "unused".to_owned(),
                    runner_with_role(&unused, SessionRole::Archivist),
                ),
                (
                    "cheap".to_owned(),
                    Runner {
                        model: "archivist-model".to_owned(),
                        thinking: Thinking::Low,
                        ..runner_with_role(&archivist, SessionRole::Archivist)
                    },
                ),
            ]);
        engine
            .select_model(SessionRole::Archivist, "cheap")
            .expect("selected archivist is used at compaction time");
        let run = Runner {
            compact_at: Some(LIMIT),
            ..runner_with_role(&provider, SessionRole::Chat)
        };
        let session_id = hi_then_more(&engine, &run).await;
        let (tx, _rx) = channel();
        engine
            .send_message(&run, Some(&session_id), "third", tx)
            .await
            .expect("repair succeeded");

        assert_eq!(provider.requests().len(), 4, "only turns use executor");
        assert!(unused.requests().is_empty());
        assert_eq!(archivist.requests().len(), 2);
        let repair = &archivist.requests()[1];
        assert_eq!(repair.role, SessionRole::Archivist);
        assert_eq!(repair.model, "archivist-model");
        assert_eq!(repair.messages.len(), 1, "repair does not resend history");
        let compacted = compacted_event(&conversation_log(dir.path()))
            .expect("repaired compaction is durable")
            .clone();
        assert_eq!(compacted.model, "archivist-model");
        assert!(compacted.summary.contains("hi"));
        let (provider_name, model) = engine.session_identity(&session_id).unwrap().unwrap();
        assert_eq!(provider_name, provider.name());
        assert_eq!(model, "test-model");
    }
}
