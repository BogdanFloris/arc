use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};

use arc_proto::v1::SessionRole;

use crate::session::{ModelChoice, ProjectSpec, Runner};
use crate::tool::Registry;

/// One prepared configuration generation, read instead of a startup copy.
#[derive(Clone, Default)]
pub struct View {
    pub registry: Arc<Registry>,
    pub projects: BTreeMap<String, ProjectSpec>,
    pub choices: BTreeMap<SessionRole, Vec<ModelChoice>>,
    pub menus: BTreeMap<SessionRole, Vec<(String, Runner)>>,
    pub compaction: Vec<(String, Runner)>,
    pub namespaces: Vec<String>,
    pub allowed_origins: Vec<String>,
    pub consolidation: Consolidation,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Consolidation {
    pub enabled: bool,
    pub idle: std::time::Duration,
    pub timeout: std::time::Duration,
}

impl View {
    /// The only place role menus become choices and compaction runners.
    #[must_use]
    pub fn with_menus(mut self, menus: BTreeMap<SessionRole, Vec<(String, Runner)>>) -> Self {
        self.set_menus(menus);
        self
    }

    pub fn set_menus(&mut self, menus: BTreeMap<SessionRole, Vec<(String, Runner)>>) {
        self.choices = menus
            .iter()
            .map(|(role, menu)| {
                (
                    *role,
                    menu.iter()
                        .map(|(name, runner)| ModelChoice {
                            name: name.clone(),
                            provider: runner.provider.name().to_owned(),
                            model: runner.model.clone(),
                            thinking: runner.thinking,
                            editing: runner.editing,
                        })
                        .collect(),
                )
            })
            .collect();
        self.compaction = menus
            .get(&SessionRole::Archivist)
            .cloned()
            .unwrap_or_default();
        self.menus = menus;
    }

    pub fn project_names(&self) -> Vec<String> {
        self.projects.keys().cloned().collect()
    }

    pub fn root(&self, project: &str) -> Option<&std::path::Path> {
        self.projects.get(project).and_then(ProjectSpec::root)
    }
}

impl std::fmt::Debug for View {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("View")
            .field("projects", &self.projects.keys().collect::<Vec<_>>())
            .field(
                "choices",
                &self
                    .choices
                    .iter()
                    .map(|(role, menu)| {
                        (
                            *role,
                            menu.iter().map(|c| c.name.as_str()).collect::<Vec<_>>(),
                        )
                    })
                    .collect::<BTreeMap<_, _>>(),
            )
            .field("namespaces", &self.namespaces)
            .finish_non_exhaustive()
    }
}

#[derive(Clone)]
pub struct Handle(Arc<Inner>);

struct Inner {
    view: RwLock<Arc<View>>,
    generation: AtomicU64,
}

impl Handle {
    pub fn new(view: View) -> Self {
        Self(Arc::new(Inner {
            view: RwLock::new(Arc::new(view)),
            generation: AtomicU64::new(1),
        }))
    }

    pub fn snapshot(&self) -> Arc<View> {
        Arc::clone(&self.0.view.read().expect("runtime view lock poisoned"))
    }

    /// Swaps in a complete generation; readers holding the old one keep it.
    pub fn publish(&self, view: View) -> Arc<View> {
        let view = Arc::new(view);
        *self.0.view.write().expect("runtime view lock poisoned") = Arc::clone(&view);
        self.0.generation.fetch_add(1, Ordering::Relaxed);
        view
    }

    pub fn generation(&self) -> u64 {
        self.0.generation.load(Ordering::Relaxed)
    }

    pub(crate) fn update(&self, f: impl FnOnce(&mut View)) {
        let mut view = self.snapshot();
        f(Arc::make_mut(&mut view));
        *self.0.view.write().expect("runtime view lock poisoned") = view;
    }
}

impl std::fmt::Debug for Handle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Handle")
            .field("generation", &self.generation())
            .finish_non_exhaustive()
    }
}

/// What a session's next turn could do at its last model call. Not durable.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Boundary {
    projects: BTreeMap<String, ProjectBoundary>,
    roles: BTreeMap<SessionRole, RoleBoundary>,
    namespaces: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct ProjectBoundary {
    description: String,
    root: std::path::PathBuf,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct RoleBoundary {
    menu: Vec<ChoiceBoundary>,
    default: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct ChoiceBoundary {
    name: String,
    provider: String,
    model: String,
    thinking: String,
    editing: String,
}

impl Boundary {
    /// Each role's effective pick, as the engine resolves it.
    pub fn of(view: &View, defaults: &BTreeMap<SessionRole, String>) -> Self {
        Self {
            projects: view
                .projects
                .iter()
                .map(|(name, spec)| {
                    (
                        name.clone(),
                        ProjectBoundary {
                            description: spec.description.clone(),
                            root: spec
                                .root()
                                .map(std::path::Path::to_path_buf)
                                .unwrap_or_default(),
                        },
                    )
                })
                .collect(),
            roles: view
                .choices
                .iter()
                .map(|(role, menu)| {
                    (
                        *role,
                        RoleBoundary {
                            menu: menu
                                .iter()
                                .map(|choice| ChoiceBoundary {
                                    name: choice.name.clone(),
                                    provider: choice.provider.clone(),
                                    model: choice.model.clone(),
                                    thinking: choice.thinking.label().to_owned(),
                                    editing: choice.editing.as_str().to_owned(),
                                })
                                .collect(),
                            default: defaults.get(role).cloned().unwrap_or_default(),
                        },
                    )
                })
                .collect(),
            namespaces: view.namespaces.clone(),
        }
    }

    /// The net change since this boundary, worded for the session it affects.
    pub fn notice(
        &self,
        now: &Boundary,
        project: Option<&str>,
        dispatch: bool,
        role: SessionRole,
    ) -> Option<String> {
        let mut lines = Vec::new();

        if let Some(name) = project {
            match (self.projects.get(name), now.projects.get(name)) {
                (Some(_), None) => lines.push(format!(
                    "The `{name}` project was removed. This session keeps the working directory it \
                     recorded and loses its project context."
                )),
                (Some(before), Some(after)) => {
                    if before.description != after.description {
                        lines.push(format!("The `{name}` project's description changed."));
                    }
                    if before.root != after.root {
                        lines.push(format!(
                            "The `{name}` project's root changed. This session keeps the working \
                             directory it recorded."
                        ));
                    }
                }
                (None, _) => {}
            }
        }

        if dispatch {
            let added: Vec<&str> = now
                .projects
                .keys()
                .filter(|name| !self.projects.contains_key(*name) && Some(name.as_str()) != project)
                .map(String::as_str)
                .collect();
            let removed: Vec<&str> = self
                .projects
                .keys()
                .filter(|name| !now.projects.contains_key(*name) && Some(name.as_str()) != project)
                .map(String::as_str)
                .collect();
            if !added.is_empty() {
                lines.push(format!(
                    "The dispatch tool can now choose these projects: {}.",
                    added.join(", ")
                ));
            }
            if !removed.is_empty() {
                lines.push(format!(
                    "The dispatch tool can no longer choose these projects: {}.",
                    removed.join(", ")
                ));
            }
            let described: Vec<&str> = now
                .projects
                .iter()
                .filter(|(name, after)| {
                    Some(name.as_str()) != project
                        && self
                            .projects
                            .get(*name)
                            .is_some_and(|before| before.description != after.description)
                })
                .map(|(name, _)| name.as_str())
                .collect();
            if !described.is_empty() {
                lines.push(format!(
                    "These projects' descriptions changed: {}.",
                    described.join(", ")
                ));
            }
        }

        let archivist = crate::provider::role_label(SessionRole::Archivist);
        if let Some(line) = role_change(
            self.roles.get(&SessionRole::Archivist),
            now.roles.get(&SessionRole::Archivist),
            archivist,
        ) {
            lines.push(line);
        }
        if dispatch {
            let executor = crate::provider::role_label(SessionRole::Executor);
            if let Some(line) = role_change(
                self.roles.get(&SessionRole::Executor),
                now.roles.get(&SessionRole::Executor),
                executor,
            ) {
                lines.push(line);
            }
        }
        if role != SessionRole::Archivist && !(dispatch && role == SessionRole::Executor) {
            let own = crate::provider::role_label(role);
            if let Some(line) = role_change(self.roles.get(&role), now.roles.get(&role), own) {
                lines.push(line);
            }
        }

        let lost: Vec<&str> = self
            .namespaces
            .iter()
            .filter(|namespace| !now.namespaces.contains(namespace))
            .map(String::as_str)
            .collect();
        if !lost.is_empty() {
            lines.push(format!(
                "Memory writes to these namespaces are no longer allowed: {}.",
                lost.join(", ")
            ));
        }

        (!lines.is_empty()).then(|| lines.join("\n"))
    }
}

fn role_change(
    before: Option<&RoleBoundary>,
    after: Option<&RoleBoundary>,
    label: &str,
) -> Option<String> {
    let after = after?;
    let names: Vec<&str> = after
        .menu
        .iter()
        .map(|choice| choice.name.as_str())
        .collect();
    let Some(before) = before else {
        return Some(format!(
            "The `{label}` role now offers these models: {} (default `{}`).",
            names.join(", "),
            after.default
        ));
    };
    if before
        .menu
        .iter()
        .map(|choice| &choice.name)
        .ne(after.menu.iter().map(|choice| &choice.name))
    {
        return Some(format!(
            "The `{label}` role's available models changed: {} (default `{}`).",
            names.join(", "),
            after.default
        ));
    }
    let mut lines = Vec::new();
    for choice in &after.menu {
        let Some(previous) = before.menu.iter().find(|it| it.name == choice.name) else {
            continue;
        };
        if previous.provider != choice.provider || previous.model != choice.model {
            lines.push(format!(
                "The `{label}` role's `{}` preset now runs {}/{}.",
                choice.name, choice.provider, choice.model
            ));
        } else if previous.thinking != choice.thinking {
            lines.push(format!(
                "The `{label}` role's `{}` preset now runs at {} effort.",
                choice.name, choice.thinking
            ));
        } else if previous.editing != choice.editing {
            lines.push(format!(
                "The `{label}` role's `{}` preset now edits with {}.",
                choice.name, choice.editing
            ));
        }
    }
    if before.default != after.default {
        lines.push(format!(
            "The `{label}` role's default model is now `{}`.",
            after.default
        ));
    }
    (!lines.is_empty()).then(|| lines.join("\n"))
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use arc_proto::v1::SessionRole;

    use super::{Boundary, Handle, View};
    use crate::provider::Thinking;
    use crate::session::{ModelChoice, ProjectSpec, Runner};
    use crate::tool::workspace::{Grant, Mode};

    fn project(description: &str, root: &str) -> ProjectSpec {
        ProjectSpec {
            sources: Vec::new(),
            grants: vec![Grant::new(root, Mode::ReadWrite)],
            command_prefix: Vec::new(),
            description: description.to_owned(),
        }
    }

    fn choice(name: &str, model: &str) -> ModelChoice {
        ModelChoice {
            name: name.to_owned(),
            provider: "scripted".to_owned(),
            model: model.to_owned(),
            thinking: Thinking::Default,
            editing: crate::tool::Editing::Replacement,
        }
    }

    fn view() -> View {
        let mut view = View::default();
        view.projects
            .insert("arc".to_owned(), project("ARC", "/srv/arc"));
        view.choices.insert(
            SessionRole::Chat,
            vec![choice("sol", "gpt-sol"), choice("astra", "gpt-astra")],
        );
        view.namespaces = vec!["global".to_owned(), "arc".to_owned()];
        view
    }

    fn defaults(name: &str) -> BTreeMap<SessionRole, String> {
        BTreeMap::from([(SessionRole::Chat, name.to_owned())])
    }

    #[test]
    fn a_published_view_leaves_earlier_snapshots_intact() {
        let handle = Handle::new(view());
        let held = handle.snapshot();

        let mut replaced = (*held).clone();
        replaced.projects.clear();
        handle.publish(replaced);

        assert!(
            held.projects.contains_key("arc"),
            "a held snapshot never changes"
        );
        assert!(handle.snapshot().projects.is_empty());
        assert_eq!(handle.generation(), 2);
    }

    #[test]
    fn a_removed_project_is_reported_to_the_bound_session() {
        let before = Boundary::of(&view(), &defaults("sol"));
        let mut after_view = view();
        after_view.projects.clear();
        let after = Boundary::of(&after_view, &defaults("sol"));

        let notice = before
            .notice(&after, Some("arc"), false, SessionRole::Chat)
            .expect("a notice");
        assert!(notice.contains("`arc` project was removed"), "{notice}");
    }

    #[test]
    fn a_preset_running_a_different_model_under_the_same_name_is_reported() {
        let before = Boundary::of(&view(), &defaults("sol"));
        let mut after_view = view();
        after_view.choices.insert(
            SessionRole::Chat,
            vec![choice("sol", "gpt-other"), choice("astra", "gpt-astra")],
        );
        let after = Boundary::of(&after_view, &defaults("sol"));

        let notice = before
            .notice(&after, Some("arc"), false, SessionRole::Chat)
            .expect("a notice");
        assert!(
            notice.contains("`sol` preset now runs scripted/gpt-other"),
            "{notice}"
        );
        assert!(
            !notice.contains("http"),
            "no endpoint reaches a notice: {notice}"
        );
    }

    #[test]
    fn the_recorded_selection_is_the_default_not_the_first_choice() {
        let before = Boundary::of(&view(), &defaults("astra"));
        let after = Boundary::of(&view(), &defaults("sol"));

        let notice = before
            .notice(&after, None, false, SessionRole::Chat)
            .expect("a notice");
        assert!(notice.contains("default model is now `sol`"), "{notice}");
        assert_eq!(
            Boundary::of(&view(), &defaults("astra")),
            before,
            "an unchanged menu and default is no notice"
        );
    }

    #[test]
    fn a_session_without_dispatch_hears_only_its_own_role() {
        let mut before_view = view();
        before_view
            .projects
            .insert("other".to_owned(), project("Other", "/srv/other"));
        let before = Boundary::of(&before_view, &defaults("sol"));
        let mut after_view = before_view.clone();
        after_view.projects.remove("other");
        after_view
            .choices
            .insert(SessionRole::Executor, vec![choice("flash", "m")]);
        let after = Boundary::of(&after_view, &defaults("sol"));

        let job = before
            .notice(&after, Some("arc"), false, SessionRole::Executor)
            .expect("its own role changed");
        assert!(!job.contains("can no longer choose"), "{job}");
        assert!(!job.contains("project was removed"), "{job}");
        assert!(job.contains("`executor` role"), "{job}");

        let listing = before
            .notice(&after, Some("arc"), true, SessionRole::Chat)
            .expect("a dispatch-capable session hears the project list");
        assert!(
            listing.contains("dispatch tool can no longer choose these projects: other"),
            "{listing}"
        );
    }

    #[test]
    fn a_lost_namespace_is_reported_and_a_gained_one_is_not() {
        let before = Boundary::of(&view(), &defaults("sol"));
        let mut after_view = view();
        after_view.namespaces = vec!["global".to_owned(), "otros".to_owned()];
        let after = Boundary::of(&after_view, &defaults("sol"));

        let notice = before
            .notice(&after, None, false, SessionRole::Chat)
            .expect("a notice");
        assert!(notice.contains("no longer allowed: arc"), "{notice}");
        assert!(!notice.contains("otros"), "a new namespace needs no notice");
    }

    #[test]
    fn a_runner_never_reaches_a_boundary() {
        let mut view = view();
        view.menus.insert(
            SessionRole::Chat,
            vec![(
                "sol".to_owned(),
                Runner {
                    role: SessionRole::Chat,
                    provider: crate::testkit::ScriptedProvider::scripted(vec![]),
                    model: "gpt-sol".to_owned(),
                    thinking: Thinking::Default,
                    system: None,
                    compact_at: None,
                    context_window: None,
                    editing: crate::tool::Editing::Replacement,
                },
            )],
        );
        let boundary = Boundary::of(&view, &defaults("sol"));
        assert!(!format!("{boundary:?}").contains("ScriptedProvider"));
    }

    #[test]
    fn with_menus_derives_choices_and_compaction_from_one_map() {
        let runner = |role| Runner {
            role,
            provider: crate::testkit::ScriptedProvider::scripted(vec![]),
            model: "gpt-sol".to_owned(),
            thinking: Thinking::High,
            system: None,
            compact_at: None,
            context_window: None,
            editing: crate::tool::Editing::Patch,
        };
        let menus = BTreeMap::from([
            (
                SessionRole::Chat,
                vec![("sol".to_owned(), runner(SessionRole::Chat))],
            ),
            (
                SessionRole::Archivist,
                vec![("reader".to_owned(), runner(SessionRole::Archivist))],
            ),
        ]);
        let view = View::default().with_menus(menus.clone());

        assert_eq!(view.choices[&SessionRole::Chat][0].name, "sol");
        assert_eq!(view.choices[&SessionRole::Chat][0].thinking, Thinking::High);
        assert_eq!(
            view.choices[&SessionRole::Chat][0].editing,
            crate::tool::Editing::Patch
        );
        assert_eq!(view.compaction.len(), 1);
        assert_eq!(view.compaction[0].0, "reader");
        assert_eq!(
            view.menus[&SessionRole::Archivist][0].0,
            "reader",
            "the map itself is kept for runner lookup"
        );
    }

    #[test]
    fn a_preset_report_names_the_provider_when_only_it_changed() {
        let before = Boundary::of(&view(), &defaults("sol"));
        let mut after_view = view();
        let mut moved = choice("sol", "gpt-sol");
        moved.provider = "other".to_owned();
        after_view
            .choices
            .insert(SessionRole::Chat, vec![moved, choice("astra", "gpt-astra")]);
        let after = Boundary::of(&after_view, &defaults("sol"));

        let notice = before
            .notice(&after, Some("arc"), false, SessionRole::Chat)
            .expect("a notice");
        assert!(
            notice.contains("`sol` preset now runs other/gpt-sol"),
            "{notice}"
        );
    }

    #[test]
    fn a_new_default_and_a_changed_preset_are_both_reported() {
        let mut before_view = view();
        before_view.choices.insert(
            SessionRole::Chat,
            vec![choice("sol", "gpt-sol"), choice("astra", "gpt-astra")],
        );
        let before = Boundary::of(&before_view, &defaults("sol"));
        let mut after_view = before_view.clone();
        after_view.choices.insert(
            SessionRole::Chat,
            vec![choice("sol", "gpt-sol"), choice("astra", "gpt-new")],
        );
        let after = Boundary::of(&after_view, &defaults("astra"));

        let notice = before
            .notice(&after, Some("arc"), false, SessionRole::Chat)
            .expect("a notice");
        assert!(
            notice.contains("`astra` preset now runs scripted/gpt-new"),
            "{notice}"
        );
        assert!(
            notice.contains("default model is now `astra`"),
            "a changed default is never dropped: {notice}"
        );
    }
}
