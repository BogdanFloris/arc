pub(crate) mod prompt;
mod turn;

use std::collections::HashMap;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arc_core::provider::role_label;
use arc_core::runtime::View;
use arc_core::session::{Engine, EngineEvent, Error as SessionError, Inbound, Reply, Runner};
use arc_proto::v1::{ImageAttachment, Notification, SessionRole, Source, notification};
use tokio::sync::{broadcast, mpsc};
use tokio::task::JoinHandle;
use tracing::warn;

use turn::{EVENT_BUFFER, Task, run_task};

const SHUTDOWN_GRACE: Duration = Duration::from_secs(10);

struct LiveSession {
    inbox: mpsc::UnboundedSender<Inbound>,
}

type LiveMap = Mutex<HashMap<String, LiveSession>>;
type Handles = Mutex<Vec<JoinHandle<()>>>;

pub enum TurnEvent {
    Engine(EngineEvent),
    Ended(Result<Reply, SessionError>),
}

pub enum SendOutcome {
    Started {
        session_id: String,
        events: Option<mpsc::Receiver<TurnEvent>>,
    },
    Queued {
        session_id: String,
    },
}

#[derive(Clone)]
pub(crate) struct Shared {
    engine: Arc<Engine>,
    identity: Option<String>,
    live: Arc<LiveMap>,
    notifier: Option<broadcast::Sender<Notification>>,
    handles: Arc<Handles>,
}

pub struct Supervisor {
    shared: Shared,
}

impl Supervisor {
    pub fn new(engine: Arc<Engine>) -> Self {
        Self {
            shared: Shared {
                engine,
                identity: None,
                live: Arc::new(Mutex::new(HashMap::new())),
                notifier: None,
                handles: Arc::new(Mutex::new(Vec::new())),
            },
        }
    }

    #[must_use]
    pub fn with_notifier(mut self, notifier: broadcast::Sender<Notification>) -> Self {
        self.shared.notifier = Some(notifier);
        self
    }

    #[must_use]
    pub fn with_identity(mut self, identity: Option<String>) -> Self {
        self.shared.identity = identity;
        self
    }

    pub fn send(
        &self,
        session_id: Option<&str>,
        content: &str,
        mut attachments: Vec<ImageAttachment>,
        attach: bool,
    ) -> Result<SendOutcome, SessionError> {
        if content.trim().is_empty() && attachments.is_empty() {
            return Err(SessionError::EmptyMessage);
        }
        arc_core::attachment::validate(&mut attachments)?;
        let view = self.shared.engine.runtime();
        let runner = match session_id {
            Some(session_id) => runner_for(&self.shared, &view, session_id)?,
            None => chat_runner(&self.shared, &view)?,
        };
        if !attachments.is_empty() && !runner.provider.supports_images() {
            return Err(SessionError::AttachmentsUnsupported {
                provider: runner.provider.name().to_owned(),
            });
        }

        let mut live = self.shared.live.lock().expect("live");
        if let Some(session_id) = session_id {
            if let Some(outcome) =
                deliver_live(&self.shared, &live, session_id, content, &attachments)
            {
                return Ok(outcome);
            }
        }

        let session_id = match session_id {
            Some(session_id) => session_id.to_owned(),
            None => self
                .shared
                .engine
                .create_session_with_directory_in(&view, &runner, "", "", "")?,
        };
        let (attached, receiver) = if attach {
            let (events, receiver) = mpsc::channel(EVENT_BUFFER);
            (Some(events), Some(receiver))
        } else {
            (None, None)
        };
        let task = Task {
            session_id: session_id.clone(),
            inbound: Inbound {
                content: content.to_owned(),
                source: Source::User,
                attachments,
            },
            attached,
        };
        spawn_task(&self.shared, &mut live, view, runner, task);
        Ok(SendOutcome::Started {
            session_id,
            events: receiver,
        })
    }

    pub fn cancel(&self, session_id: &str) -> bool {
        self.shared.engine.cancel_turn(session_id)
    }

    pub(crate) fn turn_running(&self, session_id: &str) -> bool {
        self.shared
            .live
            .lock()
            .expect("live")
            .contains_key(session_id)
    }

    pub(crate) fn turn_runner(&self, session_id: &str) -> Result<Runner, SessionError> {
        runner_for(&self.shared, &self.shared.engine.runtime(), session_id)
    }

    pub(crate) fn chat_runner_in(&self, view: &View) -> Option<Runner> {
        selected_runner(&self.shared, view, SessionRole::Chat)
    }

    pub(crate) fn status_runner(
        &self,
        role: SessionRole,
        provider: &str,
        model: &str,
    ) -> Option<Runner> {
        status_runner(&self.shared.engine.runtime(), role, provider, model)
    }

    pub async fn shutdown(&self) {
        let draining = async {
            loop {
                let handles: Vec<_> = self
                    .shared
                    .handles
                    .lock()
                    .expect("handles")
                    .drain(..)
                    .collect();
                if handles.is_empty() {
                    return;
                }
                futures::future::join_all(handles).await;
            }
        };
        if tokio::time::timeout(SHUTDOWN_GRACE, draining)
            .await
            .is_err()
        {
            warn!("shutdown grace expired; abandoning outstanding tasks");
        }
    }
}

fn deliver_live(
    shared: &Shared,
    live: &HashMap<String, LiveSession>,
    session_id: &str,
    content: &str,
    attachments: &[ImageAttachment],
) -> Option<SendOutcome> {
    let session = live.get(session_id)?;
    if shared.engine.queue_message_with_attachments(
        session_id,
        content,
        Source::User,
        attachments.to_vec(),
    ) {
        return Some(SendOutcome::Queued {
            session_id: session_id.to_owned(),
        });
    }
    session
        .inbox
        .send(Inbound {
            content: content.to_owned(),
            source: Source::User,
            attachments: attachments.to_vec(),
        })
        .ok()
        .map(|()| SendOutcome::Queued {
            session_id: session_id.to_owned(),
        })
}

fn selected_runner(shared: &Shared, view: &View, role: SessionRole) -> Option<Runner> {
    let menu = view.menus.get(&role)?;
    let picked = shared.engine.selected_choice_in(view, role).ok().flatten();
    picked
        .and_then(|name| menu.iter().find(|(choice, _)| *choice == name))
        .or_else(|| menu.first())
        .map(|(_, runner)| runner.clone())
}

fn status_runner(view: &View, role: SessionRole, provider: &str, model: &str) -> Option<Runner> {
    let mut matches = view
        .menus
        .get(&role)?
        .iter()
        .map(|(_, runner)| runner)
        .filter(|runner| runner.provider.name() == provider && runner.model == model);
    let runner = matches.next()?;
    if matches.any(|other| !Arc::ptr_eq(&runner.provider, &other.provider)) {
        return None;
    }
    Some(runner.clone())
}

fn chat_runner(shared: &Shared, view: &View) -> Result<Runner, SessionError> {
    selected_runner(shared, view, SessionRole::Chat).ok_or_else(|| SessionError::NoRunner {
        role: role_label(SessionRole::Chat).to_owned(),
    })
}

pub(super) fn runner_for(
    shared: &Shared,
    view: &View,
    session_id: &str,
) -> Result<Runner, SessionError> {
    let role =
        shared
            .engine
            .session_role(session_id)?
            .ok_or_else(|| SessionError::UnknownSession {
                session_id: session_id.to_owned(),
            })?;
    if !matches!(role, SessionRole::Chat | SessionRole::Unspecified) {
        return Err(SessionError::HistoricalSession {
            session_id: session_id.to_owned(),
        });
    }
    let (provider, model) = shared.engine.session_identity(session_id)?.ok_or_else(|| {
        SessionError::UnknownSession {
            session_id: session_id.to_owned(),
        }
    })?;
    let choice = shared.engine.session_choice(session_id)?;
    let mut runner = if provider.is_empty() && model.is_empty() && choice.is_none() {
        chat_runner(shared, view)?
    } else {
        let mut matches = view
            .menus
            .get(&SessionRole::Chat)
            .into_iter()
            .flatten()
            .filter(|(name, runner)| {
                if provider.is_empty() && model.is_empty() {
                    Some(name) == choice.as_ref()
                } else {
                    runner.provider.name() == provider && runner.model == model
                }
            });
        let (_, runner) = matches.next().ok_or_else(|| SessionError::MissingChoice {
            session_id: session_id.to_owned(),
            choice: choice
                .clone()
                .unwrap_or_else(|| format!("{provider}/{model}")),
        })?;
        if matches.next().is_some() {
            return Err(SessionError::AmbiguousChoice {
                session_id: session_id.to_owned(),
                provider,
                model,
            });
        }
        runner.clone()
    };
    if let Some(directory) = shared.engine.session_working_directory(session_id)? {
        if !directory.is_empty() {
            runner.system = Some(prompt::directory_context(
                Path::new(&directory),
                shared.identity.as_deref(),
            ));
        }
    }
    Ok(runner)
}

fn spawn_task(
    shared: &Shared,
    live: &mut HashMap<String, LiveSession>,
    view: Arc<View>,
    runner: Runner,
    task: Task,
) {
    let session_id = task.session_id.clone();
    let (inbox, inbox_rx) = mpsc::unbounded_channel();
    live.insert(session_id.clone(), LiveSession { inbox });
    notify_session_activity(shared, &session_id, true);
    let handle = spawn_watched(shared.clone(), view, runner, task, inbox_rx);
    let mut handles = shared.handles.lock().expect("handles");
    // reap finished wrappers so a long-lived daemon's history stays bounded
    handles.retain(|held| !held.is_finished());
    handles.push(handle);
}

fn spawn_watched(
    shared: Shared,
    view: Arc<View>,
    runner: Runner,
    task: Task,
    inbox_rx: mpsc::UnboundedReceiver<Inbound>,
) -> JoinHandle<()> {
    let session_id = task.session_id.clone();
    tokio::spawn(async move {
        let inner = tokio::spawn(run_task(shared.clone(), view, runner, task, inbox_rx));
        if let Err(error) = inner.await {
            if !error.is_panic() {
                return;
            }
            warn!(%session_id, "session task panicked; dropping its live entry");
            finish_live(&shared, &session_id);
        }
    })
}

pub(super) fn finish_live(shared: &Shared, session_id: &str) {
    let mut live = shared.live.lock().expect("live");
    live.remove(session_id);
    notify_session_activity(shared, session_id, false);
}

pub(crate) fn notify_session_activity(shared: &Shared, session_id: &str, running: bool) {
    if let Some(notifier) = &shared.notifier {
        let _ = notifier.send(Notification {
            event: Some(notification::Event::SessionActivity(
                arc_proto::v1::SessionActivity {
                    session_id: session_id.to_owned(),
                    running,
                },
            )),
        });
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::Arc;
    use std::time::Duration;

    use arc_core::log::Log;
    use arc_core::projection::Projection;
    use arc_core::provider::{
        CompletionDelta, CompletionRequest, CompletionStream, Error as ProviderError, Provider,
        Stop, Thinking,
    };
    use arc_core::runtime::View;
    use arc_core::session::{Engine, Runner};
    use arc_core::store::Store;
    use arc_core::testkit::{ScriptedProvider, Step, done_reply, replay_log, runner, usage};
    use arc_core::tool::Registry;
    use arc_proto::v1::{ImageAttachment, Role, SessionRole, notification};
    use futures::future::BoxFuture;
    use tempfile::TempDir;
    use tokio::sync::broadcast;

    use super::*;
    use crate::turns::turn::EVENT_BUFFER;

    fn chat_runner(provider: Arc<dyn Provider>) -> Runner {
        Runner {
            role: SessionRole::Chat,
            provider,
            model: "test-model".to_owned(),
            thinking: Thinking::Default,
            system: Some("be terse".to_owned()),
            compact_at: None,
            context_window: None,
            editing: arc_core::tool::Editing::Replacement,
        }
    }

    fn engine_with_provider(provider: Arc<dyn Provider>, dir: &TempDir) -> Arc<Engine> {
        let view = View {
            registry: Arc::new(Registry::new(512)),
            ..View::default()
        }
        .with_menus(BTreeMap::from([(
            SessionRole::Chat,
            vec![("test-model".to_owned(), chat_runner(provider))],
        )]));
        Arc::new(Engine::with_view(
            Store::new(
                Log::open(dir.path()).expect("log"),
                Projection::in_memory().expect("projection"),
            ),
            view,
        ))
    }

    fn scripted_engine(provider: &Arc<ScriptedProvider>, dir: &TempDir) -> Arc<Engine> {
        let chat = runner(provider);
        let view = View {
            registry: Arc::new(Registry::new(512)),
            ..View::default()
        }
        .with_menus(BTreeMap::from([(
            SessionRole::Chat,
            vec![(chat.model.clone(), chat)],
        )]));
        Arc::new(Engine::with_view(
            Store::new(
                Log::open(dir.path()).expect("log"),
                Projection::in_memory().expect("projection"),
            ),
            view,
        ))
    }

    fn messages(dir: &std::path::Path, session_id: &str) -> Vec<(Role, String, bool)> {
        replay_log(dir)
            .into_iter()
            .filter_map(|event| match event {
                arc_proto::v1::session_event::Event::MessageAppended(m)
                    if m.session_id == session_id =>
                {
                    Some((Role::try_from(m.role).expect("role"), m.content, m.partial))
                }
                _ => None,
            })
            .collect()
    }

    async fn wait_until_stopped(supervisor: &Supervisor, session_id: &str) {
        for _ in 0..400 {
            if !supervisor.turn_running(session_id) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        panic!("timed out waiting for session {session_id} to stop");
    }

    fn counted_text(deltas: usize) -> String {
        (0..deltas).fold(String::new(), |mut text, index| {
            let _ = std::fmt::Write::write_fmt(&mut text, format_args!("{index} "));
            text
        })
    }

    #[tokio::test]
    async fn a_full_display_queue_detaches_the_connection_and_the_reply_still_lands() {
        const DELTAS: usize = EVENT_BUFFER * 3;

        let dir = TempDir::new().expect("temp dir");
        let mut script: Vec<_> = (0..DELTAS)
            .map(|index| Ok(CompletionDelta::Text(format!("{index} "))))
            .collect();
        script.push(Ok(CompletionDelta::Done {
            usage: usage(),
            stop: Stop::EndTurn,
        }));
        let provider = ScriptedProvider::scripted_steps(vec![Step::Immediate(script)]);
        let engine = scripted_engine(&provider, &dir);
        let supervisor = Supervisor::new(Arc::clone(&engine));

        let SendOutcome::Started { session_id, events } = supervisor
            .send(None, "count", Vec::new(), true)
            .expect("send the turn")
        else {
            panic!("a new session starts its turn");
        };
        let mut events = events.expect("an attached turn");

        wait_until_stopped(&supervisor, &session_id).await;

        let expected = counted_text(DELTAS);
        assert_eq!(
            messages(dir.path(), &session_id),
            [
                (Role::User, "count".to_owned(), false),
                (Role::Assistant, expected, false),
            ],
            "the model finished the whole reply without its display"
        );
        let mut delivered = 0;
        while events.try_recv().is_ok() {
            delivered += 1;
        }
        assert_eq!(
            delivered, EVENT_BUFFER,
            "the display held a bounded queue and was then detached"
        );
        assert!(
            events.is_closed(),
            "the detached display's channel is closed, not merely idle"
        );

        supervisor.shutdown().await;
    }

    #[tokio::test]
    async fn a_queue_full_at_the_turn_end_loses_only_the_ending() {
        const DELTAS: usize = EVENT_BUFFER - 1;

        let dir = TempDir::new().expect("temp dir");
        let mut script: Vec<_> = (0..DELTAS)
            .map(|index| Ok(CompletionDelta::Text(format!("{index} "))))
            .collect();
        script.push(Ok(CompletionDelta::Done {
            usage: usage(),
            stop: Stop::EndTurn,
        }));
        let provider = ScriptedProvider::scripted_steps(vec![Step::Immediate(script)]);
        let engine = scripted_engine(&provider, &dir);
        let supervisor = Supervisor::new(Arc::clone(&engine));

        let SendOutcome::Started { session_id, events } = supervisor
            .send(None, "count", Vec::new(), true)
            .expect("send the turn")
        else {
            panic!("a new session starts its turn");
        };
        let mut events = events.expect("an attached turn");

        wait_until_stopped(&supervisor, &session_id).await;

        let expected = counted_text(DELTAS);
        assert_eq!(
            messages(dir.path(), &session_id),
            [
                (Role::User, "count".to_owned(), false),
                (Role::Assistant, expected, false),
            ],
            "the reply landed whole without its ending"
        );
        for _ in 0..400 {
            if events.is_closed() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert!(
            events.is_closed(),
            "the stream ends by closing for the client to refetch"
        );
        let mut delivered = Vec::new();
        while let Ok(event) = events.try_recv() {
            delivered.push(event);
        }
        assert_eq!(delivered.len(), EVENT_BUFFER, "every event fit");
        assert!(
            delivered
                .iter()
                .all(|event| !matches!(event, TurnEvent::Ended(_))),
            "the ending did not fit a saturated queue"
        );

        supervisor.shutdown().await;
    }

    #[tokio::test]
    async fn a_cancelled_turn_is_not_held_up_by_a_stalled_display() {
        let dir = TempDir::new().expect("temp dir");
        let before: Vec<_> = (0..EVENT_BUFFER * 2)
            .map(|index| Ok(CompletionDelta::Text(format!("{index} "))))
            .collect();
        let provider = ScriptedProvider::scripted_steps(vec![Step::Gated {
            before,
            notify: Arc::new(tokio::sync::Notify::new()),
            after: done_reply("never reached"),
        }]);
        let engine = scripted_engine(&provider, &dir);
        let supervisor = Supervisor::new(Arc::clone(&engine));

        let SendOutcome::Started { session_id, events } = supervisor
            .send(None, "count", Vec::new(), true)
            .expect("send the turn")
        else {
            panic!("a new session starts its turn");
        };
        let events = events.expect("an attached turn");

        for _ in 0..400 {
            if events.is_closed() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert!(events.is_closed(), "the stalled display was detached");
        assert!(
            supervisor.turn_running(&session_id),
            "the turn is still live while its display is gone"
        );

        assert!(supervisor.cancel(&session_id));
        wait_until_stopped(&supervisor, &session_id).await;

        let expected = counted_text(EVENT_BUFFER * 2);
        assert_eq!(
            messages(dir.path(), &session_id),
            [
                (Role::User, "count".to_owned(), false),
                (Role::Assistant, expected, true),
            ],
            "cancellation retains the partial reply without the display"
        );

        supervisor.shutdown().await;
    }

    #[tokio::test]
    async fn a_failed_turn_drops_queued_steers_and_removes_the_live_entry() {
        let dir = TempDir::new().expect("temp dir");
        let notify = Arc::new(tokio::sync::Notify::new());
        let provider = ScriptedProvider::scripted_steps(vec![Step::Gated {
            before: Vec::new(),
            notify: Arc::clone(&notify),
            after: vec![Err(ProviderError::InvalidRequest("boom".to_owned()))],
        }]);
        let engine = scripted_engine(&provider, &dir);
        let (notifier, mut notifications) = broadcast::channel(16);
        let supervisor = Supervisor::new(Arc::clone(&engine)).with_notifier(notifier);

        let SendOutcome::Started { session_id, .. } = supervisor
            .send(None, "first", Vec::new(), false)
            .expect("send the turn")
        else {
            panic!("a new session starts its turn");
        };
        let SendOutcome::Queued { .. } = supervisor
            .send(Some(&session_id), "too late", Vec::new(), false)
            .expect("queue before the task runs")
        else {
            panic!("the live session queues");
        };
        assert!(supervisor.turn_running(&session_id));
        notify.notify_one();
        wait_until_stopped(&supervisor, &session_id).await;

        assert_eq!(
            messages(dir.path(), &session_id),
            [(Role::User, "first".to_owned(), false)],
            "the queued steer was dropped after the turn failed"
        );
        let activities: Vec<_> = std::iter::from_fn(|| notifications.try_recv().ok())
            .filter_map(|notification| match notification.event {
                Some(notification::Event::SessionActivity(activity))
                    if activity.session_id == session_id =>
                {
                    Some(activity.running)
                }
                _ => None,
            })
            .collect();
        assert_eq!(activities, [true, false]);

        supervisor.shutdown().await;
    }

    #[tokio::test]
    async fn a_queued_turn_uses_the_view_and_runner_it_resolves_together() {
        let dir = TempDir::new().expect("temp dir");
        let gate = Arc::new(tokio::sync::Notify::new());
        let old_provider = ScriptedProvider::scripted_steps(vec![Step::Gated {
            before: vec![Ok(CompletionDelta::Text("old".to_owned()))],
            notify: Arc::clone(&gate),
            after: done_reply(" answer"),
        }]);
        let new_provider =
            ScriptedProvider::scripted_steps(vec![Step::Immediate(done_reply("new"))]);
        let engine = scripted_engine(&old_provider, &dir);
        let supervisor = Supervisor::new(Arc::clone(&engine));

        let SendOutcome::Started { session_id, events } = supervisor
            .send(None, "first", Vec::new(), true)
            .expect("send the turn")
        else {
            panic!("a new session starts its turn");
        };
        let events = events.expect("an attached turn");
        let SendOutcome::Queued { .. } = supervisor
            .send(Some(&session_id), "second", Vec::new(), false)
            .expect("queue the steer")
        else {
            panic!("the live session queues");
        };

        let mut view = (*engine.runtime()).clone();
        let new_runner = runner(&new_provider);
        view.set_menus(BTreeMap::from([(
            SessionRole::Chat,
            vec![(new_runner.model.clone(), new_runner)],
        )]));
        engine.publish(view);
        gate.notify_one();

        wait_until_stopped(&supervisor, &session_id).await;

        assert_eq!(
            old_provider.requests().len(),
            1,
            "the running turn kept the generation it began with"
        );
        assert_eq!(
            new_provider.requests().len(),
            1,
            "the queued turn resolved its runner from the newer generation"
        );
        assert_eq!(
            messages(dir.path(), &session_id),
            [
                (Role::User, "first".to_owned(), false),
                (Role::Assistant, "old answer".to_owned(), false),
                (Role::User, "second".to_owned(), false),
                (Role::Assistant, "new".to_owned(), false),
            ]
        );
        assert!(events.is_closed(), "the display saw the task end");

        supervisor.shutdown().await;
    }

    #[tokio::test]
    async fn a_missing_recorded_choice_never_falls_back_to_the_new_default() {
        let dir = TempDir::new().expect("temp dir");
        let provider = ScriptedProvider::scripted(vec![]);
        let mut old = runner(&provider);
        old.model = "old-model".to_owned();
        let mut new = old.clone();
        new.model = "new-model".to_owned();
        let view = View {
            registry: Arc::new(Registry::new(512)),
            ..View::default()
        }
        .with_menus(BTreeMap::from([(
            SessionRole::Chat,
            vec![("old".to_owned(), old.clone())],
        )]));
        let engine = Arc::new(Engine::with_view(
            Store::new(
                Log::open(dir.path()).expect("log"),
                Projection::in_memory().expect("projection"),
            ),
            view,
        ));
        let session_id = engine
            .create_session_with_choice(&old, "old")
            .expect("session");
        let supervisor = Supervisor::new(Arc::clone(&engine));
        let mut renamed = (*engine.runtime()).clone();
        renamed.set_menus(BTreeMap::from([(
            SessionRole::Chat,
            vec![("old-model".to_owned(), old)],
        )]));
        engine.publish(renamed);
        assert_eq!(
            supervisor.turn_runner(&session_id).unwrap().model,
            "old-model"
        );
        let mut view = (*engine.runtime()).clone();
        view.set_menus(BTreeMap::from([(
            SessionRole::Chat,
            vec![("new".to_owned(), new)],
        )]));
        engine.publish(view);
        assert!(
            matches!(
                supervisor.turn_runner(&session_id),
                Err(SessionError::MissingChoice { .. })
            ),
            "a removed choice must not silently run another"
        );
        supervisor.shutdown().await;
    }

    #[tokio::test]
    async fn legacy_pin_refuses_ambiguous_thinking_presets() {
        let dir = TempDir::new().expect("temp dir");
        let provider = ScriptedProvider::scripted(vec![]);
        let first = runner(&provider);
        let session = Engine::new(
            Store::new(
                Log::open(dir.path()).expect("log"),
                Projection::in_memory().expect("projection"),
            ),
            Registry::new(512),
        );
        let id = session.create_session(&first).expect("legacy session");
        let engine = Arc::new(session);
        let mut high = first.clone();
        high.thinking = Thinking::High;
        let mut view = (*engine.runtime()).clone();
        view.set_menus(BTreeMap::from([(
            SessionRole::Chat,
            vec![("default".to_owned(), first), ("high".to_owned(), high)],
        )]));
        engine.publish(view);
        let supervisor = Supervisor::new(Arc::clone(&engine));
        assert!(matches!(
            supervisor.turn_runner(&id),
            Err(SessionError::AmbiguousChoice { .. })
        ));
        supervisor.shutdown().await;
    }

    #[derive(Debug)]
    struct NoImages;

    impl Provider for NoImages {
        fn name(&self) -> &'static str {
            "noimages"
        }

        fn complete(
            &self,
            _request: CompletionRequest,
        ) -> BoxFuture<'_, Result<CompletionStream, ProviderError>> {
            Box::pin(async { Ok(Box::pin(futures::stream::empty()) as CompletionStream) })
        }
    }

    #[tokio::test]
    async fn an_unsupported_picture_does_not_create_a_session() {
        let dir = TempDir::new().expect("temp dir");
        let engine = engine_with_provider(Arc::new(NoImages), &dir);
        let supervisor = Supervisor::new(Arc::clone(&engine));
        let image = ImageAttachment {
            name: "picture.png".to_owned(),
            media_type: String::new(),
            data: b"\x89PNG\r\n\x1a\nbody".to_vec(),
        };

        let Err(error) = supervisor.send(None, "", vec![image], false) else {
            panic!("the provider has no image support");
        };

        assert!(matches!(
            error,
            SessionError::AttachmentsUnsupported { provider } if provider == "noimages"
        ));
        assert!(replay_log(dir.path()).is_empty());
        supervisor.shutdown().await;
    }
}
