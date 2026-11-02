use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use arc_core::archive::Archive;
use arc_core::projection::Reader;
use arc_core::provider::role_label;
use arc_core::runtime::{Consolidation, View};
use arc_core::secrets::Secrets;
use arc_core::session::{Engine, ProjectSpec};
use arc_core::tool::Registry;
use arc_core::tool::builtin;
use arc_core::tool::workspace::{self, Grant, Mode, Workspace};
use arc_proto::v1::{Notification, ProjectInfo, ProjectList, notification};
use tokio::sync::broadcast;
use tracing::{info, warn};

use crate::config::{Config, Invalid, ProjectConfig};
use crate::roles::{MissingChoice, Roles, Unavailable};

const POLL: Duration = Duration::from_secs(1);
const SETTLE: Duration = Duration::from_millis(500);

/// Everything preparation needs, fixed at startup.
pub struct Inputs {
    pub path: PathBuf,
    pub secrets: Secrets,
    pub archive: Arc<Archive>,
    pub identity: Option<String>,
    /// The endpoint of the sidecar this process started, if it started one.
    pub sidecar_endpoint: Option<String>,
}

/// Why an attempt published nothing. `describe` is safe to log; the cause is not.
pub enum Reject {
    Read(std::io::ErrorKind),
    Encoding,
    Parse { line: usize, column: usize },
    Invalid(Invalid),
    Provider(Unavailable),
    RestartOnly(Vec<&'static str>),
    Sidecar,
}

impl Reject {
    /// A category and key names: never a value, a URL, or a parser message.
    pub fn describe(&self) -> String {
        match self {
            Self::Read(kind) => format!("reading the file failed ({kind})"),
            Self::Encoding => "the file is not UTF-8".to_owned(),
            Self::Parse { line, column } => format!("invalid TOML at line {line}, column {column}"),
            Self::Invalid(invalid) => {
                format!("invalid configuration: {}", invalid.keys().join(", "))
            }
            Self::Provider(unavailable) => format!(
                "a provider could not be prepared: {}",
                unavailable.keys().join(", ")
            ),
            Self::RestartOnly(keys) => {
                format!("a restart is required: {} changed", keys.join(", "))
            }
            Self::Sidecar => {
                "the configuration needs the llama sidecar this process did not start".to_owned()
            }
        }
    }
}

impl std::fmt::Display for Reject {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.describe())
    }
}

impl std::fmt::Debug for Reject {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.describe())
    }
}

impl std::error::Error for Reject {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Invalid(error) => Some(error),
            Self::Provider(error) => Some(error),
            _ => None,
        }
    }
}

/// The view a process starts from. A choice that cannot be built drops off the
/// menu; the daemon still starts on the choices that work.
pub fn startup(config: &Config, inputs: &Inputs) -> Result<View, Reject> {
    prepare(config, inputs, None, MissingChoice::Tolerate)
}

/// The view a reload would publish. Every configured choice must prepare.
pub fn candidate(config: &Config, inputs: &Inputs, applied: &Config) -> Result<View, Reject> {
    prepare(config, inputs, Some(applied), MissingChoice::Reject)
}

fn prepare(
    config: &Config,
    inputs: &Inputs,
    applied: Option<&Config>,
    missing: MissingChoice,
) -> Result<View, Reject> {
    if let Some(applied) = applied {
        let changed = config.restart_only_changes(applied);
        if !changed.is_empty() {
            return Err(Reject::RestartOnly(changed));
        }
    }
    if config.needs_sidecar() && inputs.sidecar_endpoint.is_none() {
        return Err(Reject::Sidecar);
    }
    config.validate_for_reload().map_err(Reject::Invalid)?;

    let endpoint = inputs.sidecar_endpoint.as_deref().unwrap_or_default();
    let roles = Roles::resolve(
        config,
        endpoint,
        &inputs.secrets,
        inputs.identity.clone(),
        missing,
    )
    .map_err(Reject::Provider)?;

    let (project_names, scratch) = dispatch_projects(config);
    let mut registry = Registry::new(config.max_tool_result_bytes);
    for tool in builtin::tools(Arc::clone(&inputs.archive), project_names, scratch) {
        registry.register(tool);
    }
    for tool in workspace::tools(Arc::new(Workspace::new())) {
        registry.register(tool);
    }

    Ok(View {
        registry: Arc::new(registry),
        projects: config
            .projects
            .iter()
            .map(|(name, project)| (name.clone(), project_spec(project)))
            .collect(),
        namespaces: namespaces(config),
        allowed_origins: config.allowed_origins.clone(),
        consolidation: Consolidation {
            enabled: config.consolidation.enabled,
            idle: Duration::from_secs(config.consolidation.idle_seconds),
            timeout: Duration::from_secs(config.consolidation.timeout_seconds),
        },
        ..View::default()
    }
    .with_menus(roles.menus()))
}

/// The dispatch enum and the memory tools read the same list.
fn dispatch_projects(config: &Config) -> (Vec<(String, String)>, Option<String>) {
    let names = config
        .projects
        .iter()
        .map(|(name, project)| (name.clone(), project.description.clone()))
        .collect();
    let scratch = config
        .projects
        .contains_key("scratch")
        .then(|| "scratch".to_owned());
    (names, scratch)
}

fn namespaces(config: &Config) -> Vec<String> {
    let mut namespaces = vec!["global".to_owned()];
    namespaces.extend(config.projects.keys().cloned());
    namespaces
}

pub fn project_spec(project: &ProjectConfig) -> ProjectSpec {
    ProjectSpec {
        sources: vec![
            arc_core::tool::ToolSource::Builtin,
            arc_core::tool::ToolSource::Workspace,
        ],
        grants: vec![Grant::new(project.root.clone(), Mode::ReadWrite)],
        command_prefix: Vec::new(),
        description: project.description.clone(),
    }
}

pub fn project_list(view: &View) -> ProjectList {
    ProjectList {
        projects: view
            .projects
            .iter()
            .map(|(name, project)| ProjectInfo {
                name: name.clone(),
                description: project.description.clone(),
                root: project
                    .root()
                    .map(|root| root.display().to_string())
                    .unwrap_or_default(),
            })
            .collect(),
    }
}

/// Names a recorded selection the published menu no longer offers, once.
pub fn warn_missing_selections(reads: &Reader, view: &View) {
    for (role, menu) in &view.choices {
        let Some(first) = menu.first() else {
            continue;
        };
        let Ok(Some(choice)) = reads.role_selection(*role) else {
            continue;
        };
        if !menu.iter().any(|entry| entry.name == choice) {
            warn!(
                role = role_label(*role),
                choice,
                fallback = first.name,
                "the selected model is not in the configuration; the first choice serves instead"
            );
        }
    }
}

/// Follows the config file and publishes complete generations.
pub async fn watch(
    inputs: Inputs,
    engine: Arc<Engine>,
    reads: Arc<Reader>,
    notifier: broadcast::Sender<Notification>,
    applied: Config,
) {
    let mut applied = applied;
    let mut last_read: Option<Vec<u8>> = None;
    let mut standing = Standing::default();
    let mut tick = tokio::time::interval(POLL);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tick.tick().await;
        let bytes = match std::fs::read(&inputs.path) {
            Ok(bytes) => {
                standing.clear();
                bytes
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                last_read = None;
                let line = "the file is missing; keeping the last good configuration";
                if standing.is_new(line) {
                    warn!(
                        path = %inputs.path.display(),
                        outcome = "absent",
                        detail = %line,
                        "config reload"
                    );
                }
                continue;
            }
            Err(error) => {
                let line = Reject::Read(error.kind()).describe();
                if standing.is_new(&line) {
                    warn!(
                        path = %inputs.path.display(),
                        outcome = "unreadable",
                        detail = %line,
                        "config reload"
                    );
                }
                continue;
            }
        };
        if last_read.is_none() && applied_content(&bytes, &applied) {
            // an edit can land between the startup read and this watcher
            last_read = Some(bytes);
            continue;
        }
        if last_read.as_ref().is_some_and(|last| *last == bytes) {
            continue;
        }
        tokio::time::sleep(SETTLE).await;
        match std::fs::read(&inputs.path) {
            Ok(again) if again == bytes => {}
            _ => continue,
        }
        last_read = Some(bytes.clone());
        let span = tracing::info_span!(
            "config.reload",
            path = %inputs.path.display(),
            outcome = tracing::field::Empty,
            generation = tracing::field::Empty,
            changed = tracing::field::Empty,
            detail = tracing::field::Empty,
        );
        let _entered = span.enter();
        match attempt(&bytes, &inputs, &applied) {
            Ok((config, view)) => {
                let changed = changed_keys(&applied, &config);
                let view = engine.publish(view);
                if config.projects != applied.projects {
                    let _ = notifier.send(Notification {
                        event: Some(notification::Event::ProjectsChanged(project_list(&view))),
                    });
                }
                if config.models != applied.models
                    || config.roles != applied.roles
                    || config.compaction != applied.compaction
                {
                    if let Ok(list) = engine.model_list_in(&view) {
                        let _ = notifier.send(Notification {
                            event: Some(notification::Event::ModelsChanged(list)),
                        });
                    }
                }
                if config.models != applied.models || config.roles != applied.roles {
                    warn_missing_selections(&reads, &view);
                }
                let changed = changed.join(", ");
                applied = config;
                span.record("outcome", "published");
                span.record("generation", engine.runtime_handle().generation());
                span.record("changed", changed.as_str());
                info!(generation = engine.runtime_handle().generation(), %changed, "config reload published");
            }
            Err(reject) => {
                let line = reject.describe();
                span.record("outcome", "rejected");
                span.record("detail", line.as_str());
                warn!(
                    path = %inputs.path.display(),
                    outcome = "rejected",
                    detail = %line,
                    "config reload"
                );
            }
        }
    }
}

/// The file already holds what startup loaded, so it is not a pending edit.
fn applied_content(bytes: &[u8], applied: &Config) -> bool {
    std::str::from_utf8(bytes)
        .ok()
        .and_then(|text| toml::from_str::<Config>(text).ok())
        .is_some_and(|config| &config == applied)
}

fn attempt(bytes: &[u8], inputs: &Inputs, applied: &Config) -> Result<(Config, View), Reject> {
    let text = std::str::from_utf8(bytes).map_err(|_| Reject::Encoding)?;
    let config: Config = toml::from_str(text).map_err(|error| {
        let (line, column) = error
            .span()
            .map_or((0, 0), |span| line_column(text, span.start));
        Reject::Parse { line, column }
    })?;
    let view = candidate(&config, inputs, applied)?;
    Ok((config, view))
}

/// Dotted names of the top-level entries that differ.
fn changed_keys(applied: &Config, candidate: &Config) -> Vec<String> {
    let (Ok(before), Ok(after)) = (
        toml::Value::try_from(applied),
        toml::Value::try_from(candidate),
    ) else {
        return Vec::new();
    };
    let mut keys = Vec::new();
    diff_values("", &before, &after, &mut keys);
    keys
}

fn diff_values(prefix: &str, before: &toml::Value, after: &toml::Value, keys: &mut Vec<String>) {
    match (before, after) {
        (toml::Value::Table(before), toml::Value::Table(after)) => {
            for (name, value) in after {
                let path = if prefix.is_empty() {
                    name.clone()
                } else {
                    format!("{prefix}.{name}")
                };
                match before.get(name) {
                    Some(previous) if previous == value => {}
                    Some(previous) => diff_values(&path, previous, value, keys),
                    None => keys.push(path),
                }
            }
            for name in before.keys() {
                if !after.contains_key(name) {
                    keys.push(if prefix.is_empty() {
                        name.clone()
                    } else {
                        format!("{prefix}.{name}")
                    });
                }
            }
        }
        _ => keys.push(prefix.to_owned()),
    }
}

fn line_column(text: &str, offset: usize) -> (usize, usize) {
    let mut line = 1;
    let mut column = 1;
    for (index, character) in text.char_indices() {
        if index >= offset {
            break;
        }
        if character == '\n' {
            line += 1;
            column = 1;
        } else {
            column += 1;
        }
    }
    (line, column)
}

/// The one read problem already reported, so a poll does not repeat it.
#[derive(Default)]
struct Standing(Option<String>);

impl Standing {
    fn is_new(&mut self, line: &str) -> bool {
        if self.0.as_deref() == Some(line) {
            return false;
        }
        self.0 = Some(line.to_owned());
        true
    }

    fn clear(&mut self) {
        self.0 = None;
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arc_core::log::Log;
    use arc_core::projection::Projection;
    use arc_core::store::Store;
    use arc_core::testkit::archive_at;
    use tempfile::TempDir;

    use arc_proto::v1::SessionRole;

    use super::*;

    const SECRET: &str = "sk-secret-ascii";

    const ROLES: &str = "\
        [roles.assistant]\nprovider = \"local\"\n\
        [roles.executor]\nprovider = \"local\"\n\
        [roles.archivist]\nprovider = \"local\"\n";

    fn config(text: &str) -> Config {
        let config = parse(text);
        config.validate_for_reload().expect("valid");
        config
    }

    fn parse(text: &str) -> Config {
        toml::from_str(text).expect("parses")
    }

    struct Fixture {
        dir: TempDir,
        inputs: Inputs,
    }

    impl Fixture {
        fn new() -> Self {
            let dir = TempDir::new().expect("temp dir");
            let inputs = Inputs {
                path: dir.path().join("arc.toml"),
                secrets: Secrets::new(&dir.path().join("secrets")),
                archive: archive_at(&dir),
                identity: Some("You are ARC.\n".to_owned()),
                sidecar_endpoint: Some("http://127.0.0.1:8080".to_owned()),
            };
            Self { dir, inputs }
        }

        fn engine(&self, view: View) -> Arc<Engine> {
            let log = Log::open(self.dir.path()).expect("log");
            let projection = Projection::in_memory().expect("projection");
            Arc::new(Engine::with_view(Store::new(log, projection), view))
        }

        fn file_engine(&self) -> Arc<Engine> {
            let log = Log::open(self.dir.path()).expect("log");
            let projection = Projection::open(&self.dir.path().join("index.db")).expect("index");
            Arc::new(Engine::new(
                Store::new(log, projection),
                Registry::new(1024),
            ))
        }

        fn reads(&self) -> Arc<Reader> {
            Arc::new(Reader::open(&self.dir.path().join("index.db")).expect("reads"))
        }
    }

    #[test]
    fn a_candidate_builds_every_part_of_the_view_from_one_file() {
        let fixture = Fixture::new();
        let applied = config(ROLES);
        let candidate = config(&format!(
            "allowed_origins = [\"https://one.example\"]\n{ROLES}\
             [consolidation]\nenabled = true\nidle_seconds = 60\ntimeout_seconds = 15\n\
             [projects.arc]\nroot = \"/tmp\"\ndescription = \"ARC\"\n\
             [projects.scratch]\nroot = \"/var/tmp\"\ndescription = \"Scratch\"\n"
        ));

        let view = candidate_view(&candidate, &fixture.inputs, &applied);

        assert_eq!(
            view.projects.keys().collect::<Vec<_>>(),
            ["arc", "scratch"],
            "projects come from the file"
        );
        assert_eq!(view.projects["arc"].description, "ARC");
        assert_eq!(view.namespaces, ["global", "arc", "scratch"]);
        assert_eq!(view.allowed_origins, ["https://one.example"]);
        assert_eq!(
            view.consolidation,
            Consolidation {
                enabled: true,
                idle: Duration::from_secs(60),
                timeout: Duration::from_secs(15),
            }
        );
        assert_eq!(view.menus[&SessionRole::Chat].len(), 1);
        assert_eq!(
            view.choices[&SessionRole::Chat][0].model,
            Config::default().model(),
            "the sidecar names its own model"
        );
        assert_eq!(
            view.compaction.len(),
            view.menus[&SessionRole::Archivist].len(),
            "compaction runs the archivist menu"
        );
        assert_eq!(project_list(&view).projects.len(), 2);
    }

    fn candidate_view(config: &Config, inputs: &Inputs, applied: &Config) -> View {
        super::candidate(config, inputs, applied).expect("a complete candidate")
    }

    #[test]
    fn a_removed_project_leaves_no_namespace_and_no_dispatch_option() {
        let fixture = Fixture::new();
        let applied = config(&format!("{ROLES}[projects.arc]\nroot = \"/tmp\"\n"));
        let candidate = config(&format!("{ROLES}[projects.scratch]\nroot = \"/var/tmp\"\n"));

        let view = candidate_view(&candidate, &fixture.inputs, &applied);

        assert_eq!(view.namespaces, ["global", "scratch"]);
        let (projects, scratch) = dispatch_projects(&candidate);
        assert_eq!(
            projects
                .iter()
                .map(|(name, _)| name.as_str())
                .collect::<Vec<_>>(),
            ["scratch"],
            "the dispatch tool offers only configured projects"
        );
        assert_eq!(scratch.as_deref(), Some("scratch"));
    }

    #[test]
    fn a_restart_only_edit_rejects_the_whole_candidate() {
        let fixture = Fixture::new();
        let applied = config(ROLES);
        let mut edits = Vec::new();

        let mut bound = applied.clone();
        bound.bind = "0.0.0.0:9999".parse().expect("addr");
        edits.push(bound);

        let mut dir = applied.clone();
        dir.data_dir = PathBuf::from("/elsewhere");
        edits.push(dir);

        let mut llama = applied.clone();
        llama.llama.port = 9999;
        edits.push(llama);

        for edited in edits {
            let reject = super::candidate(&edited, &fixture.inputs, &applied)
                .expect_err("a restart-only edit publishes nothing");
            let line = reject.describe();
            assert!(line.contains("a restart is required"), "{line}");
            assert!(
                !line.contains("9999") && !line.contains("elsewhere"),
                "{line}"
            );
        }
    }

    #[test]
    fn a_bundle_that_needs_an_unstarted_sidecar_is_rejected() {
        let fixture = Fixture::new();
        let mut inputs = fixture.inputs;
        inputs.sidecar_endpoint = None;
        let applied = config("[roles.assistant]\nprovider = \"local\"\n");

        let reject =
            super::candidate(&applied, &inputs, &applied).expect_err("no sidecar was started");
        assert!(
            reject.describe().contains("sidecar"),
            "{}",
            reject.describe()
        );
    }

    #[test]
    fn reload_rejects_any_choice_it_cannot_prepare_while_startup_keeps_the_rest() {
        let fixture = Fixture::new();
        let text = "\
            [models.good]\nprovider = \"local\"\n\
            [models.unkeyed]\nprovider = \"gemini\"\nmodel = \"gemini-3\"\nkey = \"absent\"\n\
            [roles.assistant]\nchoices = [\"good\", \"unkeyed\"]\n\
            [roles.executor]\nchoices = [\"good\"]\n\
            [roles.archivist]\nchoices = [\"good\"]\n";
        let candidate = config(text);
        let applied = config(ROLES);

        let reject = super::candidate(&candidate, &fixture.inputs, &applied)
            .expect_err("an unbuildable choice rejects the bundle");
        let line = reject.describe();
        assert!(line.contains("models.unkeyed"), "{line}");
        assert!(
            !line.contains("absent"),
            "a key name is not a value: {line}"
        );

        let view = startup(&candidate, &fixture.inputs).expect("startup tolerates it");
        assert_eq!(
            view.menus[&SessionRole::Chat]
                .iter()
                .map(|(name, _)| name.as_str())
                .collect::<Vec<_>>(),
            ["good"],
            "startup keeps serving the choice it could build"
        );
    }

    #[test]
    fn no_rejection_line_carries_a_value_from_the_file() {
        let fixture = Fixture::new();
        let applied = config(ROLES);

        let bad_origin = parse(&format!("allowed_origins = [\"{SECRET}\"]\n{ROLES}"));
        let reject = super::candidate(&bad_origin, &fixture.inputs, &applied)
            .expect_err("an origin with no scheme is invalid");
        assert!(reject.describe().contains("allowed_origins"));
        assert!(!reject.describe().contains(SECRET), "{}", reject.describe());
        assert!(!format!("{reject:?}").contains(SECRET));

        let bad_endpoint = config(&format!(
            "[models.hosted]\nprovider = \"openai_compat\"\nmodel = \"m\"\n\
             endpoint = \"https://{SECRET}.example\"\nkey = \"absent\"\n\
             [roles.assistant]\nchoices = [\"hosted\"]\n\
             [roles.executor]\nchoices = [\"hosted\"]\n\
             [roles.archivist]\nchoices = [\"hosted\"]\n"
        ));
        let reject = super::candidate(&bad_endpoint, &fixture.inputs, &applied)
            .expect_err("the key is missing");
        assert!(reject.describe().contains("models.hosted"));
        assert!(!reject.describe().contains(SECRET), "{}", reject.describe());
        assert!(!format!("{reject:?}").contains(SECRET));
    }

    #[test]
    fn unparseable_content_is_reported_by_position_only() {
        let fixture = Fixture::new();
        let applied = config(ROLES);
        let reject = attempt(
            format!("allowed_origins = [\n  \"{SECRET}\"\n").as_bytes(),
            &fixture.inputs,
            &applied,
        )
        .expect_err("invalid TOML");
        let line = reject.describe();
        assert!(line.contains("invalid TOML at line"), "{line}");
        assert!(!line.contains(SECRET), "{line}");
    }

    #[tokio::test]
    async fn the_watcher_keeps_the_last_good_generation_through_bad_edits() {
        tokio::time::pause();
        let fixture = Fixture::new();
        let applied = config(ROLES);
        let view = startup(&applied, &fixture.inputs).expect("startup view");
        let engine = fixture.engine(view);
        let (notifier, mut notifications) = broadcast::channel(32);
        std::fs::write(&fixture.inputs.path, ROLES).expect("write the applied file");
        let reads = fixture.reads();
        let watcher = tokio::spawn(super::watch(
            fixture.inputs,
            Arc::clone(&engine),
            reads,
            notifier,
            applied,
        ));
        let generation = engine.runtime_handle().generation();

        // invalid TOML
        std::fs::write(fixture.dir.path().join("arc.toml"), "roles = [\n").expect("write");
        settle(&engine, generation).await;

        // a restart-only edit riding with a live one
        std::fs::write(
            fixture.dir.path().join("arc.toml"),
            format!("{ROLES}bind = \"0.0.0.0:9999\"\n[projects.arc]\nroot = \"/tmp\"\n"),
        )
        .expect("write");
        settle(&engine, generation).await;

        // a missing file is not a reload to defaults
        std::fs::remove_file(fixture.dir.path().join("arc.toml")).expect("remove");
        settle(&engine, generation).await;
        assert_eq!(
            engine.runtime_handle().generation(),
            generation,
            "nothing was published"
        );
        assert!(engine.runtime().projects.is_empty());

        // valid content returns and reloads normally
        std::fs::write(
            fixture.dir.path().join("arc.toml"),
            format!("{ROLES}[projects.arc]\nroot = \"/tmp\"\ndescription = \"ARC\"\n"),
        )
        .expect("write");
        wait_for_generation(&engine, generation + 1).await;
        let published = engine.runtime();
        assert!(published.projects.contains_key("arc"));
        assert_eq!(published.namespaces, ["global", "arc"]);
        let heard = std::iter::from_fn(|| notifications.try_recv().ok()).any(|notification| {
            matches!(
                notification.event,
                Some(notification::Event::ProjectsChanged(list))
                    if list.projects.iter().any(|project| project.name == "arc")
            )
        });
        assert!(heard, "clients hear about the new project list");
        watcher.abort();
    }

    #[tokio::test]
    async fn an_edit_between_the_startup_read_and_the_watcher_is_not_missed() {
        tokio::time::pause();
        let fixture = Fixture::new();
        let applied = config(ROLES);
        let view = startup(&applied, &fixture.inputs).expect("startup view");
        let engine = fixture.engine(view);
        let (notifier, _receiver) = broadcast::channel(32);
        let generation = engine.runtime_handle().generation();
        std::fs::write(
            &fixture.inputs.path,
            format!("{ROLES}[projects.arc]\nroot = \"/tmp\"\n"),
        )
        .expect("the edit landed after startup");
        let reads = fixture.reads();
        let watcher = tokio::spawn(super::watch(
            fixture.inputs,
            Arc::clone(&engine),
            reads,
            notifier,
            applied,
        ));

        wait_for_generation(&engine, generation + 1).await;
        assert!(engine.runtime().projects.contains_key("arc"));
        watcher.abort();
    }

    #[test]
    fn a_recorded_selection_survives_a_reorder_and_warns_when_its_choice_is_gone() {
        let fixture = Fixture::new();
        let capture = warnings();
        let engine = fixture.file_engine();

        let two = |order: &str| {
            parse(&format!(
                "[models.one]\nprovider = \"local\"\n\
                 [models.two]\nprovider = \"local\"\n\
                 [roles.assistant]\nchoices = [{order}]\n"
            ))
        };
        engine.publish(startup(&two("\"one\", \"two\""), &fixture.inputs).expect("view"));
        engine
            .select_model(SessionRole::Chat, "two")
            .expect("select a configured choice");

        let reordered = two("\"two\", \"one\"");
        engine.publish(startup(&reordered, &fixture.inputs).expect("view"));
        let reads = fixture.reads();
        warn_missing_selections(&reads, &engine.runtime());
        assert_eq!(
            engine
                .selected_choice_in(&engine.runtime(), SessionRole::Chat)
                .expect("selection"),
            Some("two".to_owned()),
            "a recorded selection outlives a reorder"
        );
        assert!(
            !captured(&capture).contains("not in the configuration"),
            "{}",
            captured(&capture)
        );

        let trimmed = parse(
            "[models.one]\nprovider = \"local\"\n\
             [roles.assistant]\nchoices = [\"one\"]\n",
        );
        engine.publish(startup(&trimmed, &fixture.inputs).expect("view"));
        warn_missing_selections(&reads, &engine.runtime());
        assert_eq!(
            engine
                .selected_choice_in(&engine.runtime(), SessionRole::Chat)
                .expect("selection"),
            Some("one".to_owned()),
            "the first remaining choice serves instead"
        );
        let logged = captured(&capture);
        assert!(logged.contains("not in the configuration"), "{logged}");
        assert!(
            logged.contains("two"),
            "the warning names the choice: {logged}"
        );
    }

    fn captured(sink: &Arc<std::sync::Mutex<Vec<u8>>>) -> String {
        String::from_utf8_lossy(
            &sink
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .clone(),
        )
        .into_owned()
    }

    /// A process-wide sink, so the watcher's log lines are visible from any
    /// thread it runs on. A thread-local subscriber only sees its own thread.
    fn warnings() -> Arc<std::sync::Mutex<Vec<u8>>> {
        #[derive(Clone)]
        struct Sink(Arc<std::sync::Mutex<Vec<u8>>>);

        impl std::io::Write for Sink {
            fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
                self.0
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .extend_from_slice(bytes);
                Ok(bytes.len())
            }

            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }

        static SINK: std::sync::OnceLock<Arc<std::sync::Mutex<Vec<u8>>>> =
            std::sync::OnceLock::new();
        let sink = Arc::clone(SINK.get_or_init(|| {
            let sink = Arc::new(std::sync::Mutex::new(Vec::new()));
            let writer = Sink(Arc::clone(&sink));
            let _ = tracing::subscriber::set_global_default(
                tracing_subscriber::fmt()
                    .with_max_level(tracing::Level::WARN)
                    .with_ansi(false)
                    .with_writer(move || writer.clone())
                    .finish(),
            );
            sink
        }));
        sink.lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clear();
        sink
    }

    #[tokio::test]
    async fn the_watcher_logs_no_secret_from_a_rejected_edit() {
        tokio::time::pause();
        let capture = warnings();
        let fixture = Fixture::new();
        let applied = config(ROLES);
        let view = startup(&applied, &fixture.inputs).expect("startup view");
        let engine = fixture.engine(view);
        let (notifier, _receiver) = broadcast::channel(32);
        std::fs::write(&fixture.inputs.path, ROLES).expect("write the applied file");
        let generation = engine.runtime_handle().generation();
        let reads = fixture.reads();
        let watcher = tokio::spawn(super::watch(
            fixture.inputs,
            Arc::clone(&engine),
            reads,
            notifier,
            applied,
        ));

        std::fs::write(
            fixture.dir.path().join("arc.toml"),
            format!("allowed_origins = [\"{SECRET}\"]\n{ROLES}"),
        )
        .expect("write");
        settle(&engine, generation).await;

        let warnings = String::from_utf8_lossy(
            &capture
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        )
        .into_owned();
        assert!(warnings.contains("allowed_origins"), "{warnings}");
        assert!(
            !warnings.contains(SECRET),
            "a value reached the log: {warnings}"
        );
        watcher.abort();
    }

    /// Advances the watcher's poll and settle timers without moving the file.
    async fn settle(engine: &Engine, generation: u64) {
        for _ in 0..60 {
            tokio::time::advance(Duration::from_millis(200)).await;
            tokio::task::yield_now().await;
            if engine.runtime_handle().generation() != generation {
                return;
            }
        }
        assert_eq!(engine.runtime_handle().generation(), generation);
    }

    async fn wait_for_generation(engine: &Engine, want: u64) {
        for _ in 0..600 {
            if engine.runtime_handle().generation() == want {
                return;
            }
            tokio::time::advance(Duration::from_millis(200)).await;
            tokio::task::yield_now().await;
        }
        panic!(
            "the watcher did not reach generation {want}; it stands at {}",
            engine.runtime_handle().generation()
        );
    }
}
