use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};

use arc_proto::v1::SessionRole;

use crate::session::{ModelChoice, Runner};
use crate::tool::Registry;

/// One prepared configuration generation; nothing here is durable.
#[derive(Clone, Default)]
pub struct View {
    pub registry: Arc<Registry>,
    pub choices: BTreeMap<SessionRole, Vec<ModelChoice>>,
    pub menus: BTreeMap<SessionRole, Vec<(String, Runner)>>,
    pub compaction: Vec<(String, Runner)>,
}

impl View {
    /// Menus become choices and compaction runners here only.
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
}

impl std::fmt::Debug for View {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("View")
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

    /// Swaps in a complete generation; old readers keep theirs.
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

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::Arc;

    use arc_proto::v1::SessionRole;

    use super::{Handle, View};
    use crate::provider::Thinking;
    use crate::session::{ModelChoice, Runner};

    fn view() -> View {
        let mut view = View::default();
        view.choices.insert(
            SessionRole::Chat,
            vec![ModelChoice {
                name: "sol".to_owned(),
                provider: "scripted".to_owned(),
                model: "gpt-sol".to_owned(),
                thinking: Thinking::Default,
                editing: crate::tool::Editing::Replacement,
            }],
        );
        view
    }

    #[test]
    fn a_published_view_leaves_earlier_snapshots_intact() {
        let handle = Handle::new(view());
        let held = handle.snapshot();

        let mut replaced = (*held).clone();
        replaced.choices.clear();
        handle.publish(replaced);

        assert!(
            held.choices.contains_key(&SessionRole::Chat),
            "a held snapshot never changes"
        );
        assert!(handle.snapshot().choices.is_empty());
        assert_eq!(handle.generation(), 2);
    }

    #[test]
    fn with_menus_derives_choices_and_compaction_from_one_map() {
        let runner = |role| Runner {
            role,
            provider: {
                let provider: Arc<dyn crate::provider::Provider> =
                    crate::testkit::ScriptedProvider::scripted(vec![]);
                provider
            },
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
}
