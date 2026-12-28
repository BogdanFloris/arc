use std::path::Path;
use std::time::{Duration, Instant};

use crate::app::{Block, Entry};

pub struct Live {
    pub first: usize,
    pub started: Instant,
    since: Instant,
    current: Option<usize>,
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

    pub fn label(&mut self, group: &[Entry], now: Instant) -> &str {
        if !self.label.is_empty() && now.duration_since(self.since) < Duration::from_millis(600) {
            return &self.label;
        }
        // The daemon announces a whole batch before executing it in order.
        let current = group.iter().position(|e| {
            matches!(
                e.block,
                Block::Tool { outcome: None, .. } | Block::Thought { done: false, .. }
            )
        });
        if self.label.is_empty() || self.current != current {
            self.current = current;
            self.since = now;
            self.label = match current.map(|i| &group[i].block) {
                Some(Block::Tool { name, args, .. }) => action(name, args),
                Some(Block::Thought { .. }) => "Thinking".into(),
                _ => "Waiting for reply".into(),
            };
        }
        &self.label
    }
}

fn action(name: &str, args: &str) -> String {
    if name == "bash" {
        return shell_action(args).0.into();
    }
    let args = serde_json::from_str::<serde_json::Value>(args).unwrap_or_default();
    let field = |key: &str| args[key].as_str();
    let (verb, path) = match name {
        "read" => ("Reading", field("path").or_else(|| field("file_path"))),
        "apply_patch" => (
            "Editing",
            field("input").and_then(|s| {
                s.lines().find_map(|line| {
                    line.strip_prefix("*** ")?
                        .split_once(" File: ")
                        .map(|(_, path)| path)
                })
            }),
        ),
        "memory_read" => ("Reading memory", field("id")),
        "memory_write" => ("Updating memory", field("id")),
        "memory_delete" => ("Removing memory", field("id")),
        "session_read" => return "Reading conversation".into(),
        "session_search" => return "Searching conversations".into(),
        "web_search" | "google_search" => return "Searching the web".into(),
        _ => return format!("Running {}", name.replace('_', " ")),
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
            "cd" | "export" => continue,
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
