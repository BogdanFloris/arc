use anyhow::{Context as _, Result};
use arc_core::archive::Archive;
use arc_core::consolidation::extract::{ModelExtractor, PROMPT_VERSION};
use arc_core::consolidation::{self, Extractor};
use arc_core::log::Log;
use arc_core::orphan;
use arc_core::projection::{self, Projection, Reader};
use arc_core::provider::role_label;
use arc_core::runtime::View;
use arc_core::secrets::Secrets;
use arc_core::session::{Engine, Runner};
use arc_core::store::Store;
use arc_proto::v1::{Notification, ReviewChanged, SessionRole, notification};
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::net::TcpListener;
use tokio::signal::unix::{SignalKind, signal};
use tokio::sync::broadcast;
use tokio::task::JoinHandle;
use tracing::{error, info, warn};

use crate::config::Config;
use crate::dirs::DataDirs;
use crate::identity;
use crate::jobs::Supervisor;
use crate::llama::Sidecar;
use crate::reload::{self, Inputs};
use crate::server;

/// What the process learns once at startup and cannot reload.
pub struct Launch {
    pub config: Config,
    pub path: PathBuf,
    pub identity: Option<String>,
    pub sidecar_endpoint: Option<String>,
}

pub async fn run(mut launch: Launch, dirs: DataDirs) -> Result<()> {
    let sidecar = if launch.config.needs_sidecar() {
        Some(Sidecar::start(&launch.config.llama, &launch.config.model()).await?)
    } else {
        info!("no local roles configured; llama-server disabled");
        None
    };
    let identity = identity::load(dirs.identity()).context("loading the identity file")?;
    if let Some(text) = &identity {
        info!(chars = text.len(), "identity file loaded");
    } else {
        info!("no identity file, running without one");
    }
    launch.identity = identity;
    launch.sidecar_endpoint = sidecar
        .as_ref()
        .map(|started| started.endpoint().to_owned());
    let served = Daemon::start(launch, dirs).map(Daemon::serve);
    let served = match served {
        Ok(served) => served.await,
        Err(error) => Err(error),
    };
    if let Some(sidecar) = sidecar {
        sidecar.stop().await;
    }
    served
}

const NOTIFICATION_CAPACITY: usize = 256;

pub struct Daemon {
    config: Config,
    dirs: DataDirs,
    engine: Arc<Engine>,
    reads: Arc<Reader>,
    inputs: Inputs,
    notifier: broadcast::Sender<Notification>,
    identity: Option<String>,
}

impl Daemon {
    #[tracing::instrument(name = "daemon.start", skip_all, fields(data_dir = %dirs.root().display()))]
    pub fn start(launch: Launch, dirs: DataDirs) -> Result<Self> {
        let Launch {
            config,
            path,
            identity,
            sidecar_endpoint,
        } = launch;
        dirs.create()
            .with_context(|| format!("preparing {}", dirs.root().display()))?;

        let log = Log::open(dirs.log())
            .with_context(|| format!("opening the event log at {}", dirs.log().display()))?;
        info!(
            next_seq = log.next_seq(),
            segment = %log.current_segment().display(),
            "event log ready"
        );

        let mut projection = open_index(dirs.index())?;
        let reader = log.reader().context("listing log segments for replay")?;
        let stats = projection::replay(reader, &mut projection)
            .context("replaying the event log into the index")?;
        info!(
            applied = stats.applied,
            skipped = stats.skipped,
            "index caught up with the log"
        );

        let mut store = Store::new(log, projection);
        let reader = store
            .reader()
            .context("listing log segments for the orphan scan")?;
        let closed =
            orphan::close_orphans(reader, &mut store).context("closing orphaned tool calls")?;
        for orphan in &closed {
            info!(
                session_id = %orphan.session_id,
                call_id = %orphan.call_id,
                "closed an orphaned tool call as UNKNOWN"
            );
        }

        let archive = Arc::new(
            Archive::open(dirs.index())
                .with_context(|| format!("opening {} read-only", dirs.index().display()))?,
        );
        let reads = Arc::new(
            Reader::open(dirs.index())
                .with_context(|| format!("opening {} for reads", dirs.index().display()))?,
        );

        let inputs = Inputs {
            path,
            secrets: Secrets::new(dirs.secrets()),
            archive,
            identity: identity.clone(),
            sidecar_endpoint,
        };
        let view = reload::startup(&config, &inputs).map_err(anyhow::Error::new)?;
        let (notifier, _receiver) = broadcast::channel(NOTIFICATION_CAPACITY);
        let engine = Engine::with_view(store, view).with_notifier(notifier.clone());
        let seeded = engine
            .seed_boundaries()
            .context("baselining the sessions that predate this process")?;
        info!(sessions = seeded, "loaded sessions");

        Ok(Self {
            config,
            dirs,
            engine: Arc::new(engine),
            reads,
            inputs,
            notifier,
            identity,
        })
    }

    pub async fn serve(self) -> Result<()> {
        let listener = TcpListener::bind(self.config.bind)
            .await
            .with_context(|| format!("binding {}", self.config.bind))?;
        let bound = listener.local_addr().unwrap_or(self.config.bind);

        let view = self.engine.runtime();
        for (role, menu) in &view.menus {
            for (name, runner) in menu {
                info!(
                    role = role_label(*role),
                    choice = name,
                    provider = runner.provider.name(),
                    model = runner.model,
                    thinking = runner.thinking.label(),
                    "role resolved"
                );
            }
        }
        info!(
            bind = %bound,
            data_dir = %self.dirs.root().display(),
            version = env!("CARGO_PKG_VERSION"),
            "arcd ready"
        );
        if !view.consolidation.enabled {
            info!("consolidation disabled");
        }

        let titles = title_task(Arc::clone(&self.engine));
        let consolidation = consolidation_task(
            Arc::clone(&self.engine),
            self.identity.clone(),
            self.notifier.clone(),
        );
        let supervisor = Arc::new(
            Supervisor::new(Arc::clone(&self.engine))
                .with_notifier(self.notifier.clone())
                .with_identity(self.identity.clone()),
        );
        // after orphan repair (already done in `start`), before serving
        supervisor.repair_restart_handbacks();
        reload::warn_missing_selections(&self.reads, &view);
        let watcher = tokio::spawn(reload::watch(
            self.inputs,
            Arc::clone(&self.engine),
            Arc::clone(&self.reads),
            self.notifier.clone(),
            self.config.clone(),
        ));

        server::serve(
            listener,
            self.engine,
            self.reads,
            Arc::clone(&supervisor),
            self.notifier,
            shutdown(),
        )
        .await;

        titles.abort();
        consolidation.abort();
        watcher.abort();
        supervisor.shutdown().await;

        info!("stopped");
        Ok(())
    }
}

const TITLE_TIMEOUT: Duration = Duration::from_secs(30);

/// The role's effective runner in one published generation.
fn archivist(engine: &Engine, view: &View) -> Option<Runner> {
    let menu = view.menus.get(&SessionRole::Archivist)?;
    let picked = engine
        .selected_choice_in(view, SessionRole::Archivist)
        .ok()
        .flatten();
    picked
        .and_then(|name| menu.iter().find(|(choice, _)| *choice == name))
        .or_else(|| menu.first())
        .map(|(_, runner)| runner.clone())
}

fn title_extractor(engine: &Engine, view: &View) -> Option<ModelExtractor> {
    let archivist = archivist(engine, view)?;
    Some(ModelExtractor::new(
        Arc::clone(&archivist.provider),
        &archivist.model,
        archivist.thinking,
        TITLE_TIMEOUT,
        None,
        Vec::new(),
    ))
}

fn title_task(engine: Arc<Engine>) -> JoinHandle<()> {
    let mut completed = engine.completed_turns();
    tokio::spawn(async move {
        let mut titles = consolidation::Titles::default();
        let mut recover = true;
        loop {
            if recover {
                let view = engine.runtime();
                if let Some(extractor) = title_extractor(&engine, &view) {
                    if let Err(error) = titles.run(&engine, &extractor).await {
                        warn!(%error, "title recovery failed");
                    }
                } else {
                    warn!("no archivist is configured; skipping title recovery");
                }
                recover = false;
            }
            let mut pending = HashSet::new();
            match completed.recv().await {
                Ok(id) => {
                    pending.insert(id);
                }
                Err(broadcast::error::RecvError::Lagged(_)) => recover = true,
                Err(broadcast::error::RecvError::Closed) => break,
            }
            loop {
                match completed.try_recv() {
                    Ok(id) => {
                        pending.insert(id);
                    }
                    Err(broadcast::error::TryRecvError::Lagged(_)) => recover = true,
                    Err(_) => break,
                }
            }
            if recover {
                continue;
            }
            for session_id in pending {
                let view = engine.runtime();
                let Some(extractor) = title_extractor(&engine, &view) else {
                    warn!(%session_id, "no archivist is configured; skipping a title");
                    continue;
                };
                if let Err(error) = titles.run_session(&engine, &extractor, &session_id).await {
                    warn!(%error, %session_id, "title generation failed");
                }
            }
        }
    })
}

const CONSOLIDATION_TICK: Duration = Duration::from_secs(60);

fn consolidation_task(
    engine: Arc<Engine>,
    identity: Option<String>,
    notifier: broadcast::Sender<Notification>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(CONSOLIDATION_TICK);
        // a slow pass must not make the missed ticks fire back to back
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut strikes = Strikes::default();
        let mut announced = None;
        loop {
            tick.tick().await;
            let view = engine.runtime();
            let timing = view.consolidation;
            if !timing.enabled {
                continue;
            }
            if announced != Some(timing) {
                info!(
                    idle_seconds = timing.idle.as_secs(),
                    timeout_seconds = timing.timeout.as_secs(),
                    prompt_version = PROMPT_VERSION,
                    "consolidation enabled"
                );
                announced = Some(timing);
            }
            let Some(archivist) = archivist(&engine, &view) else {
                warn!("no archivist is configured; skipping this consolidation tick");
                continue;
            };
            let Some(cutoff) = idle_cutoff_micros(timing.idle) else {
                warn!("no usable clock reading; skipping this consolidation tick");
                continue;
            };
            let extractor = ModelExtractor::new(
                Arc::clone(&archivist.provider),
                &archivist.model,
                archivist.thinking,
                timing.timeout,
                identity.clone(),
                view.namespaces.clone(),
            );
            tick_once(&engine, &extractor, cutoff, &mut strikes, &notifier).await;
        }
    })
}

async fn tick_once<E: Extractor>(
    engine: &Engine,
    extractor: &E,
    cutoff: i64,
    strikes: &mut Strikes,
    notifier: &broadcast::Sender<Notification>,
) {
    let pass = consolidation::run_pass(engine, extractor, cutoff, PROMPT_VERSION, strikes.skip());
    match pass.await {
        Ok(consolidation::Outcome::Consolidated {
            session_id,
            records,
            ..
        }) => {
            strikes.succeeded(&session_id);
            if records > 0 {
                notify_review_changed(engine, notifier);
            }
        }
        Ok(_) => {}
        Err(consolidation::Error::Extractor { session_id, source }) => {
            warn!(%session_id, error = %source, "extraction failed; yielding until the next tick");
            if strikes.strike(session_id.clone()) {
                warn!(
                    %session_id,
                    limit = STRIKE_LIMIT,
                    "session hit the strike limit; skipping it until the daemon restarts"
                );
            }
        }
        Err(error) => warn!(%error, "consolidation pass failed; yielding until the next tick"),
    }
}

fn notify_review_changed(engine: &Engine, notifier: &broadcast::Sender<Notification>) {
    match engine.review_pending() {
        Ok(pending) => {
            let _ = notifier.send(Notification {
                event: Some(notification::Event::ReviewChanged(ReviewChanged {
                    pending,
                })),
            });
        }
        Err(error) => warn!(%error, "reading the review queue after consolidation failed"),
    }
}

const STRIKE_LIMIT: u32 = 3;

#[derive(Default)]
struct Strikes {
    failures: HashMap<String, u32>,
    skip: HashSet<String>,
}

impl Strikes {
    fn skip(&self) -> &HashSet<String> {
        &self.skip
    }

    fn strike(&mut self, session_id: String) -> bool {
        let count = self.failures.entry(session_id.clone()).or_insert(0);
        *count += 1;
        *count >= STRIKE_LIMIT && self.skip.insert(session_id)
    }

    fn succeeded(&mut self, session_id: &str) {
        self.failures.remove(session_id);
    }
}

fn idle_cutoff_micros(idle: Duration) -> Option<i64> {
    let now = SystemTime::now().duration_since(UNIX_EPOCH).ok()?;
    let now = i64::try_from(now.as_micros()).ok()?;
    let idle = i64::try_from(idle.as_micros()).unwrap_or(i64::MAX);
    Some(now.saturating_sub(idle))
}

fn open_index(path: &Path) -> Result<Projection> {
    let opening = || format!("opening the index at {}", path.display());
    match Projection::open(path) {
        Ok(projection) => Ok(projection),
        Err(projection::Error::SchemaVersion {
            found, expected, ..
        }) => {
            warn!(
                found,
                expected,
                path = %path.display(),
                "index written by another schema version; deleting it to rebuild from the log"
            );
            for suffix in ["", "-wal", "-shm"] {
                let mut file = path.as_os_str().to_owned();
                file.push(suffix);
                if let Err(error) = std::fs::remove_file(Path::new(&file)) {
                    if error.kind() != std::io::ErrorKind::NotFound {
                        return Err(error)
                            .with_context(|| format!("deleting stale index file {file:?}"));
                    }
                }
            }
            Projection::open(path).with_context(opening)
        }
        Err(error) => Err(error).with_context(opening),
    }
}

async fn shutdown() {
    let mut terminate = match signal(SignalKind::terminate()) {
        Ok(terminate) => terminate,
        Err(error) => {
            error!(%error, "the SIGTERM handler could not be installed; stopping");
            return;
        }
    };

    tokio::select! {
        result = tokio::signal::ctrl_c() => match result {
            Ok(()) => info!("interrupted"),
            Err(error) => error!(%error, "the shutdown signal handler failed; stopping"),
        },
        _ = terminate.recv() => info!("terminated"),
    }
}

#[cfg(test)]
mod tests {
    use arc_proto::v1::{Event, SessionCreated, SessionEvent, SessionRole, event, session_event};
    use tempfile::TempDir;

    use super::*;
    use crate::config::ProjectConfig;
    use crate::dirs::DataDirs;

    /// The archivist menu a standalone pass picks its runner from.
    fn with_archivist(engine: &Engine, provider: &Arc<arc_core::testkit::ScriptedProvider>) {
        let mut view = (*engine.runtime()).clone();
        let mut menus = view.menus.clone();
        menus.insert(
            SessionRole::Archivist,
            vec![(
                "test-archivist".to_owned(),
                arc_core::testkit::runner_with_role(provider, SessionRole::Archivist),
            )],
        );
        view.set_menus(menus);
        engine.publish(view);
    }

    // port 1 refuses every connection: startup must not reach a provider
    fn launch(config: Config) -> Launch {
        Launch {
            config,
            path: PathBuf::from("data/arc.toml"),
            identity: None,
            sidecar_endpoint: Some("http://127.0.0.1:1".to_owned()),
        }
    }

    #[tokio::test]
    async fn a_foreign_schema_version_index_is_deleted_and_rebuilt() {
        let temp = TempDir::new().expect("temp dir");
        let dirs = DataDirs::new(&temp.path().join("data"));
        dirs.create().expect("create dirs");

        let mut log = Log::open(dirs.log()).expect("open log");
        log.append(Event {
            seq: 0,
            ts: None,
            source: arc_proto::v1::Source::User as i32,
            payload: Some(event::Payload::Session(SessionEvent {
                event: Some(session_event::Event::SessionCreated(SessionCreated {
                    session_id: "s-01".to_owned(),
                    parent_session: String::new(),
                    fork_point: 0,
                    title: String::new(),
                    provider: "never".to_owned(),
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
                })),
            })),
        })
        .expect("append");
        drop(log);

        drop(Projection::open(dirs.index()).expect("create index"));
        let conn = rusqlite::Connection::open(dirs.index()).expect("open raw");
        conn.execute(
            "UPDATE projection_meta SET value = 1 WHERE key = 'schema_version'",
            [],
        )
        .expect("age the version");
        drop(conn);

        let daemon =
            Daemon::start(launch(Config::default()), dirs).expect("start over a stale index");

        let sessions = daemon.engine.sessions().expect("sessions");
        assert_eq!(sessions.len(), 1);
        assert_eq!(sessions[0].id, "s-01");
    }

    async fn wait_for_title(engine: &Engine, id: &str, expected: &str) {
        tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                if engine.session_title(id).expect("title").as_deref() == Some(expected) {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("background title");
    }

    async fn wait_for_requests(provider: &arc_core::testkit::ScriptedProvider, count: usize) {
        tokio::time::timeout(Duration::from_secs(3), async {
            while provider.requests().len() < count {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("title request");
    }

    #[tokio::test]
    async fn completed_hosted_exchange_titles_in_background_and_keeps_memory_idle() {
        use arc_core::provider::CompletionDelta;
        use arc_core::testkit::{
            ScriptedProvider, Step, channel, done_reply, engine, replay_events,
        };

        let mut hosted = vec![Ok(CompletionDelta::ServerCall {
            name: "web_search".to_owned(),
            payload_json: "{}".to_owned(),
        })];
        hosted.extend(done_reply("found the fix"));
        let provider = ScriptedProvider::scripted(vec![hosted]);
        let dir = TempDir::new().expect("temp dir");
        let (engine, run) = engine(&provider, &dir);
        let (notifier, mut notifications) = broadcast::channel(32);
        let engine = Arc::new(engine.with_notifier(notifier));
        let release = Arc::new(tokio::sync::Notify::new());
        let title_provider = ScriptedProvider::scripted_steps(vec![Step::Gated {
            before: Vec::new(),
            notify: Arc::clone(&release),
            after: done_reply("Hosted search fix"),
        }]);
        with_archivist(&engine, &title_provider);
        let task = title_task(Arc::clone(&engine));
        let (tx, _rx) = channel();
        let reply = engine
            .send_message(&run, None, "find the search fix", tx)
            .await
            .expect("turn ends without title");
        wait_for_requests(&title_provider, 1).await;
        assert_eq!(
            engine.session_title(&reply.session_id).expect("title"),
            None
        );
        assert_eq!(
            consolidation::run_pass(&engine, &Scripted(Vec::new()), 0, "", &HashSet::new())
                .await
                .expect("idle gate"),
            consolidation::Outcome::NothingDue
        );
        let events = replay_events(dir.path());
        assert!(matches!(
            &events.last().expect("hosted tail").payload,
            Some(event::Payload::Session(SessionEvent {
                event: Some(session_event::Event::ServerCallRecorded(_))
            }))
        ));
        while notifications.try_recv().is_ok() {}
        release.notify_one();
        wait_for_title(&engine, &reply.session_id, "Hosted search fix").await;
        assert!(
            matches!(notifications.try_recv().expect("saved title notification").event,
            Some(notification::Event::SessionAppended(appended)) if appended.session_id == reply.session_id)
        );
        assert!(notifications.try_recv().is_err());
        assert_eq!(title_provider.requests().len(), 1);
        assert!(replay_events(dir.path()).iter().all(|event| matches!(&event.payload, Some(event::Payload::Session(session)) if !matches!(session.event, Some(session_event::Event::SessionConsolidated(_))))));
        task.abort();
    }

    #[tokio::test]
    async fn title_worker_discards_stale_results_and_processes_the_new_completion() {
        use arc_core::testkit::{ScriptedProvider, Step, channel, done_reply, engine};
        let provider = ScriptedProvider::scripted(vec![done_reply("first"), done_reply("second")]);
        let dir = TempDir::new().expect("temp dir");
        let (engine, run) = engine(&provider, &dir);
        let engine = Arc::new(engine);
        let release = Arc::new(tokio::sync::Notify::new());
        let title_provider = ScriptedProvider::scripted_steps(vec![
            Step::Gated {
                before: Vec::new(),
                notify: Arc::clone(&release),
                after: done_reply("Stale"),
            },
            Step::Immediate(done_reply("Current")),
        ]);
        with_archivist(&engine, &title_provider);
        let task = title_task(Arc::clone(&engine));
        let (tx, _rx) = channel();
        let reply = engine
            .send_message(&run, None, "first task", tx)
            .await
            .expect("first turn");
        wait_for_requests(&title_provider, 1).await;
        let (tx, _rx) = channel();
        tokio::time::timeout(
            Duration::from_secs(3),
            engine.send_message(&run, Some(&reply.session_id), "new task", tx),
        )
        .await
        .expect("title does not block turn")
        .expect("second turn");
        release.notify_one();
        wait_for_title(&engine, &reply.session_id, "Current").await;
        assert_eq!(title_provider.requests().len(), 2);
        task.abort();
    }

    struct AlwaysFailing(std::sync::Mutex<Vec<String>>);

    impl arc_core::consolidation::Extractor for AlwaysFailing {
        async fn extract(
            &self,
            session: &arc_core::consolidation::SessionSnapshot,
        ) -> Result<Vec<arc_proto::v1::memory_event::Event>, arc_core::consolidation::ExtractError>
        {
            self.0
                .lock()
                .expect("seen")
                .push(session.session_id.clone());
            Err(arc_core::consolidation::ExtractError(
                "scripted failure".to_owned(),
            ))
        }
    }

    fn seed_idle_session(log: &mut Log, session_id: &str, at_micros: i64) {
        use arc_proto::v1::{MessageAppended, Role, Source};
        let events = [
            session_event::Event::SessionCreated(SessionCreated {
                session_id: session_id.to_owned(),
                parent_session: String::new(),
                fork_point: 0,
                title: String::new(),
                provider: "never".to_owned(),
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
            }),
            session_event::Event::MessageAppended(MessageAppended {
                session_id: session_id.to_owned(),
                role: Role::User as i32,
                content: "hello".to_owned(),
                partial: false,
                turn_id: format!("{session_id}-t1"),
                ..Default::default()
            }),
        ];
        for event in events {
            log.append(Event {
                seq: 0,
                ts: Some(prost_types::Timestamp {
                    seconds: at_micros / 1_000_000,
                    nanos: i32::try_from(at_micros % 1_000_000).expect("micros") * 1_000,
                }),
                source: Source::User as i32,
                payload: Some(event::Payload::Session(SessionEvent { event: Some(event) })),
            })
            .expect("append");
        }
    }

    #[tokio::test]
    async fn three_strikes_skip_the_session_and_the_next_due_proceeds() {
        let temp = TempDir::new().expect("temp dir");
        let dirs = DataDirs::new(&temp.path().join("data"));
        dirs.create().expect("create dirs");
        let mut log = Log::open(dirs.log()).expect("open log");
        seed_idle_session(&mut log, "s-a", 1_000_000);
        seed_idle_session(&mut log, "s-b", 2_000_000);
        drop(log);
        let daemon = Daemon::start(launch(Config::default()), dirs).expect("start");

        let extractor = AlwaysFailing(std::sync::Mutex::new(Vec::new()));
        let mut strikes = Strikes::default();
        for _ in 0..4 {
            tick_once(
                &daemon.engine,
                &extractor,
                i64::MAX,
                &mut strikes,
                &daemon.notifier,
            )
            .await;
        }

        let seen = extractor.0.lock().expect("seen").clone();
        assert_eq!(
            seen,
            ["s-a", "s-a", "s-a", "s-b"],
            "three failures park s-a; the fourth tick moves on to s-b"
        );
        assert!(strikes.skip().contains("s-a"));
        assert!(!strikes.skip().contains("s-b"), "s-b has strikes to spare");
    }

    struct Scripted(Vec<arc_proto::v1::memory_event::Event>);

    impl arc_core::consolidation::Extractor for Scripted {
        async fn extract(
            &self,
            _session: &arc_core::consolidation::SessionSnapshot,
        ) -> Result<Vec<arc_proto::v1::memory_event::Event>, arc_core::consolidation::ExtractError>
        {
            Ok(self.0.clone())
        }
    }

    fn created_record(id: &str) -> arc_proto::v1::memory_event::Event {
        use arc_proto::v1::{MemoryRecord, MemoryRecordCreated, memory_record};
        arc_proto::v1::memory_event::Event::RecordCreated(MemoryRecordCreated {
            record: Some(MemoryRecord {
                id: id.to_owned(),
                kind: memory_record::Kind::Fact as i32,
                namespace: "global".to_owned(),
                title: "extracted".to_owned(),
                summary: "an extracted fact".to_owned(),
                body: "the body".to_owned(),
                links: Vec::new(),
                provenance: None,
                status: memory_record::Status::Active as i32,
            }),
        })
    }

    #[tokio::test]
    async fn a_consolidation_pass_that_lands_a_record_broadcasts_review_changed() {
        let temp = TempDir::new().expect("temp dir");
        let dirs = DataDirs::new(&temp.path().join("data"));
        dirs.create().expect("create dirs");
        let mut log = Log::open(dirs.log()).expect("open log");
        seed_idle_session(&mut log, "s-a", 1_000_000);
        drop(log);
        let daemon = Daemon::start(launch(Config::default()), dirs).expect("start");
        let mut notifications = daemon.notifier.subscribe();

        let extractor = Scripted(vec![created_record("m-1")]);
        let mut strikes = Strikes::default();
        tick_once(
            &daemon.engine,
            &extractor,
            i64::MAX,
            &mut strikes,
            &daemon.notifier,
        )
        .await;

        let notification = notifications
            .try_recv()
            .expect("a review_changed notification was pushed");
        match notification.event {
            Some(notification::Event::ReviewChanged(changed)) => {
                assert_eq!(changed.pending, 1, "the landed record is pending review");
            }
            other => panic!("expected ReviewChanged, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn a_project_session_records_its_name_without_permissions() {
        let temp = TempDir::new().expect("temp dir");
        let project_root = temp.path().join("proj");
        std::fs::create_dir_all(&project_root).expect("mkdir proj");

        let mut config = Config::default();
        config.projects.insert(
            "arc".to_owned(),
            ProjectConfig {
                root: project_root.clone(),
                description: String::new(),
            },
        );
        let dirs = DataDirs::new(&temp.path().join("data"));
        let log_dir = dirs.log().to_path_buf();
        let daemon = Daemon::start(launch(config), dirs).expect("start");

        let view = daemon.engine.runtime();
        let runner = view.menus[&SessionRole::Chat][0].1.clone();
        let session_id = daemon
            .engine
            .create_bound_session_in(&view, &runner, "arc", SessionRole::Chat, None)
            .expect("create a bound session");

        let log = Log::open(&log_dir).expect("reopen log");
        let created = log
            .reader()
            .expect("reader")
            .map(|result| result.expect("event"))
            .find_map(|event| match event.payload {
                Some(event::Payload::Session(SessionEvent {
                    event: Some(session_event::Event::SessionCreated(created)),
                })) if created.session_id == session_id => Some(created),
                _ => None,
            })
            .expect("the bound session was recorded");

        assert_eq!(created.project, "arc");
        assert!(created.grants.is_empty());
    }
}
