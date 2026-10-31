use std::collections::BTreeSet;

use crate::app::ReviewEntry;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Row {
    Namespace(String),
    Record(String),
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Browser {
    pub items: Vec<ReviewEntry>,
    pub expanded: BTreeSet<String>,
    pub query: String,
    pub editing: bool,
    pub selected: usize,
    pub loaded: bool,
    pub refreshing: bool,
    pub error: Option<String>,
    pub pending_delete: bool,
    pub removing: Option<String>,
}

impl Browser {
    pub fn namespaces(&self) -> Vec<&str> {
        let mut names: Vec<_> = self
            .items
            .iter()
            .map(|item| item.namespace.as_str())
            .collect();
        names.sort_unstable_by_key(|name| (*name != "global", *name));
        names.dedup();
        names
    }

    pub fn rows(&self) -> Vec<Row> {
        let query = self.query.to_lowercase();
        let mut rows = Vec::new();
        for namespace in self.namespaces() {
            if query.is_empty() {
                rows.push(Row::Namespace(namespace.to_owned()));
                if !self.expanded.contains(namespace) {
                    continue;
                }
            }
            for item in self.items.iter().filter(|item| item.namespace == namespace) {
                if query.is_empty()
                    || [&item.title, &item.summary, &item.body, &item.namespace]
                        .iter()
                        .any(|text| text.to_lowercase().contains(&query))
                {
                    rows.push(Row::Record(item.id.clone()));
                }
            }
        }
        rows
    }

    pub fn selected_row(&self) -> Option<Row> {
        self.rows().get(self.selected).cloned()
    }

    pub fn selected_record(&self) -> Option<&ReviewEntry> {
        let Row::Record(id) = self.selected_row()? else {
            return None;
        };
        self.items.iter().find(|item| item.id == id)
    }

    pub fn refresh(&mut self, mut items: Vec<ReviewEntry>) {
        let anchor = self.selected_row();
        items.sort_by_cached_key(|item| {
            (
                item.namespace.clone(),
                item.title.to_lowercase(),
                item.id.clone(),
            )
        });
        self.items = items;
        if !self.loaded {
            if let Some(namespace) = self.namespaces().first() {
                self.expanded.insert((*namespace).to_owned());
            }
        }
        self.restore(anchor);
        if !self.loaded && self.query.is_empty() && self.rows().len() > 1 {
            self.selected = 1;
        }
        self.loaded = true;
        self.refreshing = false;
        self.error = None;
        self.pending_delete = false;
    }

    pub fn remove(&mut self, id: &str) {
        self.pending_delete = false;
        let anchor = self.selected_row();
        self.items.retain(|item| item.id != id);
        self.restore(anchor);
        if self.removing.as_deref() == Some(id) {
            self.removing = None;
        }
    }

    pub fn move_selection(&mut self, up: bool, amount: usize) {
        self.pending_delete = false;
        self.selected = if up {
            self.selected.saturating_sub(amount)
        } else {
            self.selected
                .saturating_add(amount)
                .min(self.rows().len().saturating_sub(1))
        };
    }

    pub fn right(&mut self) {
        if let Some(Row::Namespace(namespace)) = self.selected_row() {
            if !self.expanded.insert(namespace) {
                self.move_selection(false, 1);
            }
        }
    }

    pub fn left(&mut self) {
        match self.selected_row() {
            Some(Row::Namespace(namespace)) => {
                self.expanded.remove(&namespace);
            }
            Some(Row::Record(id)) if self.query.is_empty() => {
                let namespace = self
                    .items
                    .iter()
                    .find(|item| item.id == id)
                    .expect("visible record")
                    .namespace
                    .clone();
                self.selected = self
                    .rows()
                    .iter()
                    .position(|row| row == &Row::Namespace(namespace.clone()))
                    .expect("record parent");
            }
            _ => {}
        }
    }

    pub fn toggle(&mut self) {
        if let Some(Row::Namespace(namespace)) = self.selected_row() {
            if !self.expanded.remove(&namespace) {
                self.expanded.insert(namespace);
            }
        }
    }

    pub fn edit_query(&mut self, code: crossterm::event::KeyCode) {
        use crossterm::event::KeyCode;
        match code {
            KeyCode::Esc | KeyCode::Enter => self.editing = false,
            KeyCode::Backspace => {
                self.query.pop();
                self.selected = 0;
            }
            KeyCode::Char(character) => {
                self.query.push(character);
                self.selected = 0;
            }
            _ => {}
        }
    }

    fn restore(&mut self, anchor: Option<Row>) {
        let rows = self.rows();
        self.selected = anchor
            .and_then(|anchor| rows.iter().position(|row| row == &anchor))
            .unwrap_or_else(|| self.selected.min(rows.len().saturating_sub(1)));
    }
}

#[cfg(test)]
mod tests {
    use super::{Browser, Row};
    use crate::app::ReviewEntry;

    fn entry(id: &str, namespace: &str, title: &str) -> ReviewEntry {
        ReviewEntry {
            id: id.to_owned(),
            namespace: namespace.to_owned(),
            title: title.to_owned(),
            kind: 3,
            summary: "A durable preference.".to_owned(),
            body: "Full body.".to_owned(),
            supersedes: Vec::new(),
        }
    }

    #[test]
    fn namespaces_are_literal_global_first_and_records_are_title_sorted() {
        let mut browser = Browser::default();
        browser.refresh(vec![
            entry("z", "global", "Zulu"),
            entry("a", "global", "Alpha"),
            entry("p", "arc", "Tools"),
            entry("h", "homelab", "CAD"),
        ]);
        assert_eq!(browser.namespaces(), ["global", "arc", "homelab"]);
        assert_eq!(
            browser.rows(),
            [
                Row::Namespace("global".into()),
                Row::Record("a".into()),
                Row::Record("z".into()),
                Row::Namespace("arc".into()),
                Row::Namespace("homelab".into()),
            ]
        );
        assert_eq!(browser.selected_record().expect("initial record").id, "a");
        browser.left();
        browser.toggle();
        assert_eq!(browser.rows().len(), 3);
        browser.right();
        browser.right();
        assert_eq!(browser.selected_record().expect("expanded record").id, "a");
    }

    #[test]
    fn search_crosses_collapsed_namespaces_without_changing_expansion() {
        let mut browser = Browser::default();
        browser.refresh(vec![
            entry("g", "global", "Guitar"),
            entry("a", "arc", "Tools"),
        ]);
        browser.query = "tools".into();
        browser.selected = 0;
        assert_eq!(browser.rows(), [Row::Record("a".into())]);
        assert_eq!(browser.selected_record().expect("match").namespace, "arc");
        assert!(!browser.expanded.contains("arc"));
        browser.query = "FULL BODY".into();
        assert_eq!(browser.rows().len(), 2);
        browser.query = "no match".into();
        assert!(browser.rows().is_empty());
    }

    #[test]
    fn refresh_preserves_expansion_filter_and_selected_id() {
        let mut browser = Browser::default();
        browser.refresh(vec![
            entry("a", "global", "Alpha"),
            entry("z", "global", "Zulu"),
        ]);
        browser.query = "global".into();
        browser.selected = 1;
        browser.expanded.insert("arc".into());
        browser.refresh(vec![
            entry("a", "global", "Alpha"),
            entry("b", "global", "Beta"),
            entry("z", "global", "Zulu"),
            entry("p", "arc", "Tools"),
        ]);
        assert_eq!(browser.selected_record().expect("same record").id, "z");
        assert_eq!(browser.query, "global");
        assert!(browser.expanded.contains("arc"));
        browser.remove("z");
        assert_eq!(browser.selected_record().expect("clamped").id, "b");
    }
}
