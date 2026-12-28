use std::path::Path;
use std::time::{Duration, Instant};

use crate::app::{Block, Entry};

pub struct Live {
    pub first: usize,
    pub started: Instant,
    since: Instant,
    current: Option<(usize, usize)>,
    label: String,
}

impl Live {
    pub fn new(first: usize) -> Self {
        let started = Instant::now();
        Self {
            first,
            started,
            since: started,
            current: None,
            label: String::new(),
        }
    }

    pub fn running(&self) -> bool {
        self.current.is_some()
    }

    pub fn label(&mut self, group: &[Entry], now: Instant) -> &str {
        // The daemon announces a whole batch before executing it in order.
        let current = group.iter().position(|e| {
            matches!(
                e.block,
                Block::Tool { outcome: None, .. } | Block::Thought { done: false, .. }
            )
        });
        let Some(i) = current else {
            self.current = None;
            self.label = last_result(group);
            return &self.label;
        };
        // A heading may finish streaming without a new block arriving.
        let size = match &group[i].block {
            Block::Thought { text, .. } => text.len(),
            _ => 0,
        };
        if self.current == Some((i, size))
            || (self.running()
                && self.label != "Thinking"
                && now.duration_since(self.since) < Duration::from_millis(600))
        {
            return &self.label;
        }
        self.current = Some((i, size));
        let heading = group[..=i]
            .iter()
            .rev()
            .find_map(|entry| match &entry.block {
                Block::Thought { text, done, .. } => Some((text, *done)),
                _ => None,
            })
            .and_then(|(text, done)| summary_heading(text, done));
        let next = heading.unwrap_or_else(|| match &group[i].block {
            Block::Tool { name, args, .. } => action(name, args, false),
            _ => "Thinking".into(),
        });
        if self.label != next {
            self.label = next;
            self.since = now;
        }
        &self.label
    }
}

// Only a standalone heading, never an arbitrary excerpt from the body.
fn summary_heading(text: &str, done: bool) -> Option<String> {
    text.rsplit('\n').enumerate().find_map(|(index, line)| {
        let line = line.trim();
        let title = if let Some(rest) = line.strip_prefix("**") {
            rest.strip_suffix("**")?
        } else {
            if index == 0 && !done {
                return None;
            }
            let (hashes, title) = line.split_once(' ')?;
            if hashes.len() > 6 || !hashes.chars().all(|c| c == '#') {
                return None;
            }
            title
        };
        let title = title.trim().trim_end_matches(':');
        if title.contains(['*', '[', ']', '<', '>', '|']) || title.chars().any(char::is_control) {
            return None;
        }
        let title = title.replace('`', "");
        ((2..=10).contains(&title.split_whitespace().count()) && title.chars().count() <= 80)
            .then_some(title)
    })
}

fn last_result(group: &[Entry]) -> String {
    for entry in group.iter().rev() {
        if let Block::Tool {
            name,
            args,
            outcome,
            ..
        } = &entry.block
        {
            return match outcome {
                Some("ok") => action(name, args, true),
                Some("error") => {
                    let mut label = action(name, args, false);
                    label[..1].make_ascii_lowercase();
                    format!("Failed while {label}")
                }
                _ => format!("Unknown outcome: {}", name.replace('_', " ")),
            };
        }
    }
    "Thought".into()
}

fn action(name: &str, args: &str, done: bool) -> String {
    let verb = |active, past| if done { past } else { active };
    if name == "bash" {
        let (active, past) = shell_action(args);
        if !done {
            return active.into();
        }
        let mut label = if past == "ran" { "ran a command" } else { past }.to_owned();
        label[..1].make_ascii_uppercase();
        return label;
    }
    let args = serde_json::from_str::<serde_json::Value>(args).unwrap_or_default();
    let field = |key: &str| args[key].as_str();
    let (verb, path) = match name {
        "read" => (
            verb("Reading", "Read"),
            field("path").or_else(|| field("file_path")),
        ),
        "apply_patch" => (
            verb("Editing", "Edited"),
            field("input").and_then(|s| {
                s.lines().find_map(|line| {
                    line.strip_prefix("*** ")?
                        .split_once(" File: ")
                        .map(|(_, path)| path)
                })
            }),
        ),
        "memory_read" => (verb("Reading memory", "Read memory"), field("id")),
        "memory_write" => (verb("Updating memory", "Updated memory"), field("id")),
        "memory_delete" => (verb("Removing memory", "Removed memory"), field("id")),
        "session_read" => return verb("Reading conversation", "Read conversation").into(),
        "session_search" => {
            return verb("Searching conversations", "Searched conversations").into();
        }
        "web_search" | "google_search" => {
            return verb("Searching the web", "Searched the web").into();
        }
        _ => return format!("{} {}", verb("Running", "Ran"), name.replace('_', " ")),
    };
    match path.and_then(|p| Path::new(p).file_name()?.to_str()) {
        Some(file) => format!("{verb} {file}"),
        None => format!("{verb} file"),
    }
}

fn shell_action(args: &str) -> (&'static str, &'static str) {
    let args = serde_json::from_str::<serde_json::Value>(args).unwrap_or_default();
    let command = args["command"].as_str().unwrap_or_default();
    let fallback = ("Running command", "ran");
    for part in command.split([';', '&', '|', '\n']) {
        let mut words = part.split_whitespace();
        let Some(program) = words.next() else {
            continue;
        };
        return match program.rsplit('/').next().unwrap_or_default() {
            "cd" | "export" | "set" => continue,
            "rg" | "grep" | "find" | "fd" => ("Searching files", "searched files"),
            "ls" | "tree" => ("Listing files", "listed files"),
            "cat" | "head" | "tail" | "sed" => ("Inspecting files", "inspected files"),
            "jj" | "git" => ("Checking changes", "checked changes"),
            "pytest" | "jest" | "vitest" => ("Running tests", "ran tests"),
            "cargo" | "go" | "npm" | "just" | "make" | "pnpm" => match words.next() {
                Some("test") => ("Running tests", "ran tests"),
                Some("fmt" | "format") => ("Checking formatting", "checked formatting"),
                Some("clippy" | "lint" | "check") => ("Checking code", "checked code"),
                Some("build") => ("Building project", "built project"),
                _ => fallback,
            },
            _ => fallback,
        };
    }
    fallback
}

pub fn summary(group: &[Entry]) -> (String, String) {
    let mut counts: Vec<(&str, usize)> = Vec::new();
    let (mut failed, mut unknown, mut pending) = (0, 0, 0);
    for entry in group {
        let Block::Tool {
            name,
            args,
            outcome,
            ..
        } = &entry.block
        else {
            continue;
        };
        match outcome {
            Some("ok") => (),
            Some("error") => {
                failed += 1;
                continue;
            }
            None => {
                pending += 1;
                continue;
            }
            _ => {
                unknown += 1;
                continue;
            }
        }
        let (operation, added) = match name.as_str() {
            "read" => ("read", 1),
            "apply_patch" => {
                let args = serde_json::from_str::<serde_json::Value>(args).unwrap_or_default();
                let paths = args["input"]
                    .as_str()
                    .unwrap_or_default()
                    .lines()
                    .filter(|line| line.starts_with("*** ") && line.contains(" File: "))
                    .count();
                ("edited", paths.max(1))
            }
            "bash" => (shell_action(args).1, 1),
            "session_read" => ("read conversation", 1),
            "session_search" => ("searched conversations", 1),
            "memory_read" => ("read memory", 1),
            "memory_write" => ("updated memory", 1),
            "memory_delete" => ("removed memory", 1),
            "web_search" | "google_search" => ("searched the web", 1),
            _ => ("called", 1),
        };
        if let Some((_, count)) = counts.iter_mut().find(|(label, _)| *label == operation) {
            *count += added;
        } else {
            counts.push((operation, added));
        }
    }
    let mut label = counts
        .into_iter()
        .map(|(verb, n)| {
            let plural = if n == 1 { "" } else { "s" };
            match verb {
                "read" | "edited" => format!("{verb} {n} file{plural}"),
                "ran" => format!("ran {n} command{plural}"),
                "called" => format!("called {n} tool{plural}"),
                _ if n == 1 => verb.to_owned(),
                _ => format!("{verb} {n} times"),
            }
        })
        .collect::<Vec<_>>()
        .join(", ");
    if let Some(first) = label.get_mut(..1) {
        first.make_ascii_uppercase();
    }
    let mut issues = Vec::new();
    if failed > 0 {
        issues.push(format!("{failed} failed"));
    }
    if unknown > 0 {
        issues.push(format!("{unknown} unknown"));
    }
    if pending > 0 {
        issues.push(format!("{pending} pending"));
    }
    if label.is_empty() && issues.is_empty() && !group.is_empty() {
        label = "Thought".into();
    }
    (label, issues.join(" · "))
}
