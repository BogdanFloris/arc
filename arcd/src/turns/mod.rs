pub(crate) mod prompt;
mod turn;

use std::collections::HashMap;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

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
    live: Arc<LiveMap>,
    notifier: Option<broadcast::Sender<Notification>>,
    handles: Arc<Handles>,
    auto_title: bool,
}

pub struct Supervisor {
    shared: Shared,
}

impl Supervisor {
    pub fn new(engine: Arc<Engine>) -> Self {
        Self {
            shared: Shared {
                engine,
                live: Arc::new(Mutex::new(HashMap::new())),
                notifier: None,
                handles: Arc::new(Mutex::new(Vec::new())),
                auto_title: false,
            },
        }
    }

    #[must_use]
    pub fn with_notifier(mut self, notifier: broadcast::Sender<Notification>) -> Self {
        self.shared.notifier = Some(notifier);
        self
    }

    #[must_use]
    pub fn with_titles(mut self) -> Self {
        self.shared.auto_title = true;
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
        let runner = match session_id {
            Some(session_id) => runner_for(&self.shared, session_id)?,
            None => self.shared.engine.chat_runner()?.clone(),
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
            None => self.shared.engine.create_session(&runner)?,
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
        spawn_task(&self.shared, &mut live, runner, task);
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
        runner_for(&self.shared, session_id)
    }

    pub(crate) fn status_runner(
        &self,
        role: SessionRole,
        provider: &str,
        model: &str,
    ) -> Option<Runner> {
        let mut matches = self
            .shared
            .engine
            .catalog()
            .iter()
            .map(|(_, runner)| runner)
            .filter(|runner| {
                runner.role == role && runner.provider.name() == provider && runner.model == model
            });
        let runner = matches.next()?;
        if matches.any(|other| !Arc::ptr_eq(&runner.provider, &other.provider)) {
            return None;
        }
        Some(runner.clone())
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

pub(super) fn runner_for(shared: &Shared, session_id: &str) -> Result<Runner, SessionError> {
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
        shared.engine.chat_runner()?.clone()
    } else {
        let mut matches = shared
            .engine
            .catalog()
            .iter()
            .filter(|(_, runner)| runner.role == SessionRole::Chat)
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
                runner.system.as_deref(),
            ));
        }
    }
    Ok(runner)
}

fn spawn_task(
    shared: &Shared,
    live: &mut HashMap<String, LiveSession>,
    runner: Runner,
    task: Task,
) {
    let session_id = task.session_id.clone();
    let (inbox, inbox_rx) = mpsc::unbounded_channel();
    live.insert(session_id.clone(), LiveSession { inbox });
    notify_session_activity(shared, &session_id, true);
    let handle = spawn_watched(shared.clone(), runner, task, inbox_rx);
    let mut handles = shared.handles.lock().expect("handles");
    // reap finished wrappers so a long-lived daemon's history stays bounded
    handles.retain(|held| !held.is_finished());
    handles.push(handle);
}

fn spawn_watched(
    shared: Shared,
    runner: Runner,
    task: Task,
    inbox_rx: mpsc::UnboundedReceiver<Inbound>,
) -> JoinHandle<()> {
    let session_id = task.session_id.clone();
    tokio::spawn(async move {
        let inner = tokio::spawn(run_task(shared.clone(), runner, task, inbox_rx));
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
    use std::sync::Arc;
    use std::time::Duration;

    use arc_core::log::Log;
    use arc_core::projection::Projection;
    use arc_core::provider::{
        CompletionDelta, CompletionRequest, CompletionStream, Error as ProviderError, Provider,
        Stop, Thinking,
    };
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
        let chat = chat_runner(provider);
        Arc::new(
            Engine::new(
                Store::new(
                    Log::open(dir.path()).expect("log"),
                    Projection::in_memory().expect("projection"),
                ),
                Registry::new(512),
            )
            .with_catalog(vec![(chat.model.clone(), chat)]),
        )
    }

    fn scripted_engine(provider: &Arc<ScriptedProvider>, dir: &TempDir) -> Arc<Engine> {
        let chat = runner(provider);
        Arc::new(
            Engine::new(
                Store::new(
                    Log::open(dir.path()).expect("log"),
                    Projection::in_memory().expect("projection"),
                ),
                Registry::new(512),
            )
            .with_catalog(vec![(chat.model.clone(), chat)]),
        )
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
    async fn title_is_generated_once_without_holding_the_turn_open() {
        let dir = TempDir::new().unwrap();
        let gate = Arc::new(tokio::sync::Notify::new());
        let provider = ScriptedProvider::scripted_steps(vec![
            Step::Immediate(done_reply("first answer")),
            Step::Gated {
                before: vec![],
                notify: gate.clone(),
                after: done_reply("Fix stale sessions"),
            },
            Step::Immediate(done_reply("second answer")),
        ]);
        let engine = scripted_engine(&provider, &dir);
        let supervisor = Supervisor::new(engine.clone()).with_titles();
        let SendOutcome::Started { session_id, .. } =
            supervisor.send(None, "why stale?", vec![], false).unwrap()
        else {
            panic!("expected a turn")
        };
        wait_until_stopped(&supervisor, &session_id).await;
        assert!(engine.sessions().unwrap()[0].title.is_empty());
        gate.notify_one();
        supervisor.shutdown().await;
        assert_eq!(engine.sessions().unwrap()[0].title, "Fix stale sessions");
        let requests = provider.requests();
        assert!(requests[1].tools.is_empty());
        assert_eq!(requests[0].model, requests[1].model);
        assert_eq!(requests[1].messages.len(), 1);
        assert!(!requests[1].system.as_ref().unwrap().contains("be terse"));
        supervisor
            .send(Some(&session_id), "next", vec![], false)
            .unwrap();
        supervisor.shutdown().await;
        assert_eq!(provider.requests().len(), 3);
        assert_eq!(messages(dir.path(), &session_id).len(), 4);
        assert_eq!(
            replay_log(dir.path())
                .iter()
                .filter(|e| matches!(e, arc_proto::v1::session_event::Event::SessionTitled(_)))
                .count(),
            1
        );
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
    async fn a_missing_recorded_choice_never_falls_back_to_the_new_default() {
        let dir = TempDir::new().expect("temp dir");
        let provider = ScriptedProvider::scripted(vec![]);
        let mut old = runner(&provider);
        old.model = "old-model".to_owned();
        let mut new = old.clone();
        new.model = "new-model".to_owned();
        let open = |choice: &str, runner| {
            let log = Log::open(dir.path()).expect("log");
            let mut projection = Projection::in_memory().expect("projection");
            arc_core::projection::replay(log.reader().expect("reader"), &mut projection)
                .expect("replay");
            Engine::new(Store::new(log, projection), Registry::new(512))
                .with_catalog(vec![(choice.to_owned(), runner)])
        };
        let session_id = open("old", old.clone())
            .create_session_with_choice(&old, "old")
            .expect("session");
        {
            let supervisor = Supervisor::new(Arc::new(open("old-model", old)));
            assert_eq!(
                supervisor.turn_runner(&session_id).unwrap().model,
                "old-model"
            );
        }
        let supervisor = Supervisor::new(Arc::new(open("new", new)));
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
        let mut high = first.clone();
        high.thinking = Thinking::High;
        let engine = session.with_catalog(vec![
            ("default".to_owned(), first),
            ("high".to_owned(), high),
        ]);
        let supervisor = Supervisor::new(Arc::new(engine));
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
