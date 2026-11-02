use std::borrow::Cow;
use std::collections::HashMap;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;

use serde::Deserialize;

use super::{Workspace, resolve_path, to_crlf, to_lf, uses_crlf};
use crate::provider::ToolDefinition;
use crate::tool::{Tool, ToolReply, ToolSource, TurnContext};

pub const NAME: &str = "apply_patch";

/// The freeform patch tool GPT-5 class models are trained on, in Codex's
/// grammar: one `*** Begin Patch` block of add, delete, and update hunks.
pub struct ApplyPatch {
    workspace: Arc<Workspace>,
}

impl ApplyPatch {
    pub fn new(workspace: Arc<Workspace>) -> Self {
        Self { workspace }
    }
}

#[derive(Deserialize)]
struct PatchArgs {
    input: String,
}

impl Tool for ApplyPatch {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: NAME.to_owned(),
            description: "Edit files with a patch. The patch starts with `*** Begin Patch` and \
                          ends with `*** End Patch`; each hunk is `*** Add File: path` followed \
                          by `+` lines, `*** Delete File: path`, or `*** Update File: path` \
                          (optionally `*** Move to: path`) followed by `@@ context` headers and \
                          ` `, `-`, `+` lines. Paths are absolute or relative to the project \
                          root (the daemon's current directory if none). A hunk's context and \
                          removed lines must match the file's current content, ignoring \
                          surrounding whitespace and typing variants of dashes, quotes and \
                          spaces; no prior read is \
                          required. A file whose newlines are all CRLF keeps them. Hunks for the \
                          same path apply in order, each seeing the \
                          earlier ones. All hunks are checked before any write; filesystem \
                          errors during sequential writes may leave earlier changes applied. \
                          A failed result lists completed operations; a failed write may also \
                          have modified its target."
                .to_owned(),
            parameters: serde_json::json!({
                "type": "object",
                "properties": {
                    "input": {"type": "string", "description": "The patch text."}
                },
                "required": ["input"]
            }),
        }
    }

    fn source(&self) -> ToolSource {
        ToolSource::Patch
    }

    fn execute(
        &self,
        arguments_json: String,
        ctx: TurnContext,
    ) -> Pin<Box<dyn Future<Output = ToolReply> + Send + '_>> {
        Box::pin(async move {
            let args: PatchArgs = match serde_json::from_str(&arguments_json) {
                Ok(args) => args,
                Err(error) => {
                    return ToolReply::error(format!(
                        "ERROR: bad apply_patch arguments ({error}). Pass {{\"input\": \"*** Begin Patch ... *** End Patch\"}}."
                    ));
                }
            };
            let hunks = match parse(&args.input) {
                Ok(hunks) => hunks,
                Err(reason) => return ToolReply::error(format!("ERROR: {reason}")),
            };

            let mut planned = Vec::with_capacity(hunks.len());
            let mut overlay = Overlay::default();
            for hunk in hunks {
                match Self::plan(hunk, &ctx, &mut overlay) {
                    Ok(change) => planned.push(change),
                    Err(reason) => return ToolReply::error(format!("ERROR: {reason}")),
                }
            }

            let mut reply = ToolReply::ok("Applied the patch:".to_owned());
            for change in planned {
                if let Err(reason) = self.commit(&change, &ctx.session_id, &mut reply.changed_paths)
                {
                    reply.ok = false;
                    reply.content = format!(
                        "ERROR: {reason} This patch may be partly applied. The changed paths \
                         list contains completed writes and deletes, but a failed write may also \
                         have modified its target. Read files again before retrying."
                    );
                    return reply;
                }
                reply.content.push('\n');
                reply.content.push_str(&change.line());
            }
            reply
        })
    }
}

enum Change {
    Add {
        path: PathBuf,
        content: Vec<u8>,
    },
    Delete {
        path: PathBuf,
    },
    Update {
        path: PathBuf,
        moved_to: Option<PathBuf>,
        content: Vec<u8>,
    },
}

impl Change {
    fn line(&self) -> String {
        match self {
            Change::Add { path, .. } => format!("A {}", path.display()),
            Change::Delete { path } => format!("D {}", path.display()),
            Change::Update {
                path,
                moved_to: Some(dest),
                ..
            } => format!("R {} -> {}", path.display(), dest.display()),
            Change::Update { path, .. } => format!("M {}", path.display()),
        }
    }
}

impl ApplyPatch {
    fn plan(hunk: Hunk, ctx: &TurnContext, overlay: &mut Overlay) -> Result<Change, String> {
        let resolve = |path: &str| {
            let absolute = if Path::new(path).is_absolute() {
                PathBuf::from(path)
            } else {
                let root = ctx
                    .grants
                    .as_ref()
                    .and_then(|grants| grants.project_root().map(Path::to_path_buf))
                    .map_or_else(std::env::current_dir, Ok)
                    .map_err(|error| format!("could not determine working directory ({error})."))?;
                root.join(path)
            };
            resolve_path(&absolute.to_string_lossy())
        };
        match hunk {
            Hunk::Add { path, content } => {
                let resolved = resolve(&path)?;
                if overlay.presence(&resolved) != Presence::Missing {
                    return Err(format!(
                        "{} already exists; use an Update hunk.",
                        resolved.display()
                    ));
                }
                overlay.set(&resolved, Some(content.clone()));
                Ok(Change::Add {
                    path: resolved,
                    content: content.into_bytes(),
                })
            }
            Hunk::Delete { path } => {
                let resolved = resolve(&path)?;
                match overlay.presence(&resolved) {
                    Presence::File => {}
                    Presence::Directory => {
                        return Err(format!(
                            "{} is a directory, not a file.",
                            resolved.display()
                        ));
                    }
                    Presence::Missing => {
                        return Err(format!("{} does not exist.", resolved.display()));
                    }
                }
                overlay.set(&resolved, None);
                Ok(Change::Delete { path: resolved })
            }
            Hunk::Update {
                path,
                move_to,
                chunks,
            } => {
                let resolved = resolve(&path)?;
                let raw = overlay
                    .text(&resolved)?
                    .ok_or_else(|| format!("{} does not exist.", resolved.display()))?;
                let crlf = uses_crlf(&raw);
                let text = if crlf {
                    to_lf(&raw)
                } else {
                    Cow::Borrowed(raw.as_str())
                };
                let updated = apply_chunks(text.as_ref(), &chunks, &path)?;
                let updated = if crlf {
                    to_crlf(&updated).into_owned()
                } else {
                    updated
                };
                let moved_to = match move_to.as_deref() {
                    None => None,
                    Some(dest) => {
                        let dest = resolve(dest)?;
                        if overlay.presence(&dest) != Presence::Missing {
                            return Err(format!(
                                "cannot move to {}: it already exists.",
                                dest.display()
                            ));
                        }
                        overlay.set(&dest, Some(updated.clone()));
                        Some(dest)
                    }
                };
                overlay.set(
                    &resolved,
                    if moved_to.is_some() {
                        None
                    } else {
                        Some(updated.clone())
                    },
                );
                Ok(Change::Update {
                    path: resolved,
                    moved_to,
                    content: updated.into_bytes(),
                })
            }
        }
    }

    fn commit(
        &self,
        change: &Change,
        session_id: &str,
        changed_paths: &mut Vec<String>,
    ) -> Result<(), String> {
        let mut write = |path: &Path, bytes: &[u8]| {
            if let Some(parent) = path.parent() {
                std::fs::create_dir_all(parent)
                    .map_err(|error| format!("could not create {} ({error}).", parent.display()))?;
            }
            std::fs::write(path, bytes)
                .map_err(|error| format!("could not write {} ({error}).", path.display()))?;
            record_path(changed_paths, path);
            self.workspace.record_read(session_id, path, bytes);
            Ok::<(), String>(())
        };
        match change {
            Change::Add { path, content }
            | Change::Update {
                path,
                moved_to: None,
                content,
            } => write(path, content),
            Change::Delete { path } => {
                std::fs::remove_file(path)
                    .map_err(|error| format!("could not delete {} ({error}).", path.display()))?;
                record_path(changed_paths, path);
                Ok(())
            }
            Change::Update {
                path,
                moved_to: Some(dest),
                content,
            } => {
                write(dest, content)?;
                std::fs::remove_file(path).map_err(|error| {
                    format!(
                        "could not remove {} after moving it ({error}).",
                        path.display()
                    )
                })?;
                record_path(changed_paths, path);
                Ok(())
            }
        }
    }
}

#[derive(Default)]
struct Overlay {
    entries: HashMap<PathBuf, Option<String>>,
}

#[derive(PartialEq, Eq)]
enum Presence {
    File,
    Directory,
    Missing,
}

impl Overlay {
    fn presence(&self, path: &Path) -> Presence {
        if let Some(entry) = self.entries.get(path) {
            return match entry {
                Some(_) => Presence::File,
                None => Presence::Missing,
            };
        }
        if path.is_dir() {
            Presence::Directory
        } else if path.exists() {
            Presence::File
        } else {
            Presence::Missing
        }
    }

    fn text(&self, path: &Path) -> Result<Option<String>, String> {
        if let Some(entry) = self.entries.get(path) {
            return Ok(entry.clone());
        }
        if path.is_dir() {
            return Err(format!("{} is a directory, not a file.", path.display()));
        }
        if !path.exists() {
            return Ok(None);
        }
        let bytes = std::fs::read(path)
            .map_err(|error| format!("could not read {} ({error}).", path.display()))?;
        String::from_utf8(bytes)
            .map(Some)
            .map_err(|_| format!("{} is not text (not valid UTF-8).", path.display()))
    }

    fn set(&mut self, path: &Path, content: Option<String>) {
        self.entries.insert(path.to_path_buf(), content);
    }
}

fn record_path(changed_paths: &mut Vec<String>, path: &Path) {
    let path = path.to_string_lossy().into_owned();
    if !changed_paths.contains(&path) {
        changed_paths.push(path);
    }
}

const BEGIN: &str = "*** Begin Patch";
const END: &str = "*** End Patch";
const ADD: &str = "*** Add File: ";
const DELETE: &str = "*** Delete File: ";
const UPDATE: &str = "*** Update File: ";
const MOVE_TO: &str = "*** Move to: ";
const END_OF_FILE: &str = "*** End of File";

#[derive(Debug, PartialEq, Eq)]
enum Hunk {
    Add {
        path: String,
        content: String,
    },
    Delete {
        path: String,
    },
    Update {
        path: String,
        move_to: Option<String>,
        chunks: Vec<Chunk>,
    },
}

#[derive(Debug, Default, PartialEq, Eq)]
struct Chunk {
    context: Option<String>,
    old: Vec<String>,
    new: Vec<String>,
    at_end_of_file: bool,
}

fn parse(patch: &str) -> Result<Vec<Hunk>, String> {
    let lines: Vec<&str> = patch.trim().lines().collect();
    let (Some(first), Some(last)) = (lines.first(), lines.last()) else {
        return Err("the patch is empty.".to_owned());
    };
    if first.trim_end() != BEGIN {
        return Err(format!("the patch must start with `{BEGIN}`."));
    }
    if last.trim_end() != END {
        return Err(format!("the patch must end with `{END}`."));
    }
    let body = &lines[1..lines.len() - 1];

    let mut hunks = Vec::new();
    let mut i = 0;
    while i < body.len() {
        let line = body[i];
        i += 1;
        if let Some(path) = line.strip_prefix(ADD) {
            let mut content = String::new();
            while let Some(added) = body.get(i).and_then(|l| l.strip_prefix('+')) {
                content.push_str(added);
                content.push('\n');
                i += 1;
            }
            hunks.push(Hunk::Add {
                path: path.trim().to_owned(),
                content,
            });
        } else if let Some(path) = line.strip_prefix(DELETE) {
            hunks.push(Hunk::Delete {
                path: path.trim().to_owned(),
            });
        } else if let Some(path) = line.strip_prefix(UPDATE) {
            let move_to = body
                .get(i)
                .and_then(|l| l.strip_prefix(MOVE_TO))
                .map(|dest| dest.trim().to_owned());
            if move_to.is_some() {
                i += 1;
            }
            let mut chunks: Vec<Chunk> = Vec::new();
            while let Some(&line) = body.get(i) {
                if line.starts_with("*** ") && line != END_OF_FILE {
                    break;
                }
                i += 1;
                if line == "@@" || line == "@@ " {
                    chunks.push(Chunk::default());
                    continue;
                }
                if let Some(context) = line.strip_prefix("@@ ") {
                    chunks.push(Chunk {
                        context: Some(context.to_owned()),
                        ..Chunk::default()
                    });
                    continue;
                }
                if chunks.is_empty() {
                    chunks.push(Chunk::default());
                }
                let chunk = chunks.last_mut().expect("a chunk was just ensured");
                if line == END_OF_FILE {
                    chunk.at_end_of_file = true;
                } else if let Some(removed) = line.strip_prefix('-') {
                    chunk.old.push(removed.to_owned());
                } else if let Some(added) = line.strip_prefix('+') {
                    chunk.new.push(added.to_owned());
                } else if let Some(kept) = line.strip_prefix(' ') {
                    chunk.old.push(kept.to_owned());
                    chunk.new.push(kept.to_owned());
                } else if line.is_empty() {
                    // a blank context line usually arrives without its leading space
                    chunk.old.push(String::new());
                    chunk.new.push(String::new());
                } else {
                    return Err(format!(
                        "line {} of the patch is not a hunk line: {line}",
                        i + 1
                    ));
                }
            }
            if chunks.is_empty() {
                return Err(format!("the update for {path} has no changes."));
            }
            hunks.push(Hunk::Update {
                path: path.trim().to_owned(),
                move_to,
                chunks,
            });
        } else {
            return Err(format!(
                "line {} of the patch is not a hunk header: {line}",
                i + 1
            ));
        }
    }
    if hunks.is_empty() {
        return Err("the patch has no hunks.".to_owned());
    }
    Ok(hunks)
}

fn apply_chunks(text: &str, chunks: &[Chunk], path: &str) -> Result<String, String> {
    let mut lines: Vec<String> = text.split('\n').map(str::to_owned).collect();
    // the split's trailing empty element stands for the final newline
    let ends_with_newline = text.ends_with('\n');
    if ends_with_newline {
        lines.pop();
    }

    let mut replacements: Vec<(usize, usize, Vec<String>)> = Vec::new();
    let mut cursor = 0;
    for chunk in chunks {
        if let Some(context) = &chunk.context {
            let found = seek(&lines, std::slice::from_ref(context), cursor, false)
                .ok_or_else(|| format!("could not find the context line `{context}` in {path}."))?;
            cursor = found + 1;
        }
        if chunk.old.is_empty() {
            replacements.push((lines.len(), 0, chunk.new.clone()));
            continue;
        }
        let mut old: &[String] = &chunk.old;
        let mut new: &[String] = &chunk.new;
        let mut found = seek(&lines, old, cursor, chunk.at_end_of_file);
        if found.is_none() && old.last().is_some_and(String::is_empty) {
            old = &old[..old.len() - 1];
            if new.last().is_some_and(String::is_empty) {
                new = &new[..new.len() - 1];
            }
            found = seek(&lines, old, cursor, chunk.at_end_of_file);
        }
        let start = found.ok_or_else(|| {
            format!(
                "could not find these lines in {path}:\n{}",
                chunk.old.join("\n")
            )
        })?;
        replacements.push((start, old.len(), new.to_vec()));
        cursor = start + old.len();
    }

    replacements.sort_by_key(|(start, _, _)| *start);
    for (start, removed, added) in replacements.into_iter().rev() {
        let end = (start + removed).min(lines.len());
        lines.splice(start..end, added);
    }
    let mut out = lines.join("\n");
    if ends_with_newline || text.is_empty() {
        out.push('\n');
    }
    Ok(out)
}

fn ascii_punctuation(c: char) -> char {
    match c {
        '\u{2010}'..='\u{2015}' | '\u{2212}' => '-',
        '\u{2018}'..='\u{201b}' => '\'',
        '\u{201c}'..='\u{201f}' => '"',
        '\u{00a0}' | '\u{2002}'..='\u{200a}' | '\u{202f}' | '\u{205f}' | '\u{3000}' => ' ',
        other => other,
    }
}

fn seek(lines: &[String], pattern: &[String], start: usize, at_end: bool) -> Option<usize> {
    if pattern.is_empty() {
        return Some(start);
    }
    if pattern.len() > lines.len() {
        return None;
    }
    let last_start = lines.len() - pattern.len();
    let from = if at_end { last_start } else { start };
    let matches = |equal: &dyn Fn(&str, &str) -> bool| {
        (from..=last_start).find(|&i| {
            pattern
                .iter()
                .enumerate()
                .all(|(k, want)| equal(&lines[i + k], want))
        })
    };
    matches(&|a, b| a == b)
        .or_else(|| matches(&|a, b| a.trim_end() == b.trim_end()))
        .or_else(|| matches(&|a, b| a.trim() == b.trim()))
        .or_else(|| matches(&|a, b| typed(a.trim()) == typed(b.trim())))
}

fn typed(line: &str) -> String {
    line.chars().map(ascii_punctuation).collect()
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::sync::Arc;

    use tempfile::TempDir;

    use super::{ApplyPatch, parse};
    use crate::tool::workspace::read::Read;
    use crate::tool::workspace::{Grant, Grants, Mode, Workspace};
    use crate::tool::{Tool as _, TurnContext};

    fn ctx(root: &std::path::Path, mode: Mode) -> TurnContext {
        let grants = Grants::new(vec![Grant::new(root, mode)]).expect("grants");
        TurnContext {
            session_id: "s-1".to_owned(),
            turn_id: String::new(),
            grants: Some(Arc::new(grants)),
            command_prefix: Vec::new(),
            namespaces: None,
        }
    }

    fn args(patch: &str) -> String {
        serde_json::json!({ "input": patch }).to_string()
    }

    async fn read(ws: &Arc<Workspace>, root: &std::path::Path, path: &std::path::Path) {
        let reply = Read::new(Arc::clone(ws))
            .execute(
                serde_json::json!({ "path": path }).to_string(),
                ctx(root, Mode::ReadWrite),
            )
            .await;
        assert!(reply.ok, "{}", reply.content);
    }

    #[tokio::test]
    async fn updating_a_line_in_a_crlf_file_keeps_every_line_crlf() {
        let dir = TempDir::new().expect("tmp");
        let root = dir.path();
        fs::write(root.join("f.txt"), "a\r\nb\r\nc\r\n").expect("write");
        let tool = ApplyPatch::new(Arc::new(Workspace::new()));

        let reply = tool
            .execute(
                args("*** Begin Patch\n*** Update File: f.txt\n-b\n+B\n*** End Patch"),
                ctx(root, Mode::ReadWrite),
            )
            .await;

        assert!(reply.ok, "{}", reply.content);
        assert_eq!(
            fs::read_to_string(root.join("f.txt")).unwrap(),
            "a\r\nB\r\nc\r\n"
        );
    }

    #[tokio::test]
    async fn two_hunks_on_a_crlf_file_keep_their_line_endings() {
        let dir = TempDir::new().expect("tmp");
        let root = dir.path();
        fs::write(root.join("f.txt"), "a\r\nb\r\nc\r\n").expect("write");
        let tool = ApplyPatch::new(Arc::new(Workspace::new()));

        let reply = tool
            .execute(
                args(
                    "*** Begin Patch\n*** Update File: f.txt\n-a\n+A\n*** Update File: f.txt\n-c\n+C\n*** End Patch",
                ),
                ctx(root, Mode::ReadWrite),
            )
            .await;

        assert!(reply.ok, "{}", reply.content);
        assert_eq!(
            fs::read_to_string(root.join("f.txt")).unwrap(),
            "A\r\nb\r\nC\r\n"
        );
    }

    #[tokio::test]
    async fn a_moved_crlf_file_keeps_its_line_endings() {
        let dir = TempDir::new().expect("tmp");
        let root = dir.path();
        fs::write(root.join("m.txt"), "a\r\nb\r\n").expect("write");
        let tool = ApplyPatch::new(Arc::new(Workspace::new()));

        let reply = tool
            .execute(
                args(
                    "*** Begin Patch\n*** Update File: m.txt\n*** Move to: new.txt\n-a\n+A\n*** End Patch",
                ),
                ctx(root, Mode::ReadWrite),
            )
            .await;

        assert!(reply.ok, "{}", reply.content);
        assert_eq!(
            fs::read_to_string(root.join("new.txt")).unwrap(),
            "A\r\nb\r\n"
        );
    }

    #[tokio::test]
    async fn mixed_line_endings_are_patched_as_before() {
        let dir = TempDir::new().expect("tmp");
        let root = dir.path();
        fs::write(root.join("f.txt"), "a\nb\r\nc\r\n").expect("write");
        let tool = ApplyPatch::new(Arc::new(Workspace::new()));

        let reply = tool
            .execute(
                args("*** Begin Patch\n*** Update File: f.txt\n-a\n+A\n*** End Patch"),
                ctx(root, Mode::ReadWrite),
            )
            .await;

        assert!(reply.ok, "{}", reply.content);
        assert_eq!(
            fs::read_to_string(root.join("f.txt")).unwrap(),
            "A\nb\r\nc\r\n"
        );
    }

    #[tokio::test]
    async fn ascii_dash_context_matches_an_em_dash_line() {
        let dir = TempDir::new().expect("tmp");
        let root = dir.path();
        fs::write(root.join("f.txt"), "a — b\nsecond\n").expect("write");
        let tool = ApplyPatch::new(Arc::new(Workspace::new()));

        let reply = tool
            .execute(
                args(
                    "*** Begin Patch\n*** Update File: f.txt\n@@ a - b\n-second\n+SECOND\n*** End Patch",
                ),
                ctx(root, Mode::ReadWrite),
            )
            .await;

        assert!(reply.ok, "{}", reply.content);
        assert_eq!(
            fs::read_to_string(root.join("f.txt")).unwrap(),
            "a — b\nSECOND\n"
        );
    }

    #[tokio::test]
    async fn ascii_quote_context_matches_curly_quotes() {
        let dir = TempDir::new().expect("tmp");
        let root = dir.path();
        fs::write(root.join("f.txt"), "“quoted”\nsecond\n").expect("write");
        let tool = ApplyPatch::new(Arc::new(Workspace::new()));

        let reply = tool
            .execute(
                args(
                    "*** Begin Patch\n*** Update File: f.txt\n@@ \"quoted\"\n-second\n+SECOND\n*** End Patch",
                ),
                ctx(root, Mode::ReadWrite),
            )
            .await;

        assert!(reply.ok, "{}", reply.content);
        assert_eq!(
            fs::read_to_string(root.join("f.txt")).unwrap(),
            "“quoted”\nSECOND\n"
        );
    }

    #[test]
    fn unicode_punctuation_maps_to_ascii() {
        assert_eq!(super::ascii_punctuation('—'), '-');
        assert_eq!(super::ascii_punctuation('–'), '-');
        assert_eq!(super::ascii_punctuation('−'), '-');
        assert_eq!(super::ascii_punctuation('’'), '\'');
        assert_eq!(super::ascii_punctuation('“'), '"');
        assert_eq!(super::ascii_punctuation('”'), '"');
        assert_eq!(super::ascii_punctuation('\u{a0}'), ' ');
        assert_eq!(super::ascii_punctuation('\u{2009}'), ' ');
        assert_eq!(super::ascii_punctuation('\u{3000}'), ' ');
        assert_eq!(super::ascii_punctuation('a'), 'a');
    }

    #[test]
    fn a_patch_without_its_markers_or_hunks_is_refused() {
        assert!(parse("").unwrap_err().contains("empty"));
        assert!(
            parse("*** Update File: x\n-a\n+b")
                .unwrap_err()
                .contains("Begin Patch")
        );
        assert!(
            parse("*** Begin Patch\n*** End Patch")
                .unwrap_err()
                .contains("no hunks")
        );
        assert!(
            parse("*** Begin Patch\nhello\n*** End Patch")
                .unwrap_err()
                .contains("hunk header")
        );
        assert!(
            parse("*** Begin Patch\n*** Update File: x\n?what\n*** End Patch")
                .unwrap_err()
                .contains("hunk line")
        );
    }

    #[tokio::test]
    async fn a_patch_adds_updates_moves_and_deletes_under_the_root() {
        let dir = TempDir::new().expect("tmp");
        let root = dir.path();
        fs::write(root.join("keep.txt"), "hello world\n").expect("write");
        fs::write(root.join("gone.txt"), "bye\n").expect("write");
        fs::write(root.join("old.txt"), "moving\n").expect("write");
        let ws = Arc::new(Workspace::new());
        for name in ["keep.txt", "gone.txt", "old.txt"] {
            read(&ws, root, &root.join(name)).await;
        }
        let tool = ApplyPatch::new(Arc::clone(&ws));
        let patch = format!(
            "*** Begin Patch\n\
             *** Add File: sub/new.txt\n\
             +fresh\n\
             *** Update File: keep.txt\n\
             -hello world\n\
             +hello there\n\
             *** Update File: {}\n\
             *** Move to: moved.txt\n\
             -moving\n\
             +moved\n\
             *** Delete File: gone.txt\n\
             *** End Patch",
            root.join("old.txt").display()
        );

        let reply = tool.execute(args(&patch), ctx(root, Mode::ReadWrite)).await;

        assert!(reply.ok, "{}", reply.content);
        assert_eq!(
            reply.changed_paths,
            [
                "sub/new.txt",
                "keep.txt",
                "moved.txt",
                "old.txt",
                "gone.txt"
            ]
            .map(|name| root.join(name).to_string_lossy().into_owned())
        );
        assert_eq!(
            fs::read_to_string(root.join("sub/new.txt")).unwrap(),
            "fresh\n"
        );
        assert_eq!(
            fs::read_to_string(root.join("keep.txt")).unwrap(),
            "hello there\n"
        );
        assert_eq!(
            fs::read_to_string(root.join("moved.txt")).unwrap(),
            "moved\n"
        );
        assert!(!root.join("old.txt").exists());
        assert!(!root.join("gone.txt").exists());
        assert!(
            reply.content.starts_with("Applied the patch:"),
            "{}",
            reply.content
        );
        assert!(
            reply.content.contains("A ")
                && reply.content.contains("M ")
                && reply.content.contains("R ")
                && reply.content.contains("D "),
            "{}",
            reply.content
        );

        let again = tool
            .execute(
                args("*** Begin Patch\n*** Update File: keep.txt\n-hello there\n+hello again\n*** End Patch"),
                ctx(root, Mode::ReadWrite),
            )
            .await;
        assert!(
            again.ok,
            "a patch counts as a fresh read: {}",
            again.content
        );
    }

    #[tokio::test]
    async fn a_later_patch_failure_keeps_completed_file_operations() {
        let dir = TempDir::new().unwrap();
        let root = dir.path();
        let tool = ApplyPatch::new(Arc::new(Workspace::new()));
        let patch = "*** Begin Patch\n*** Add File: a\n+first\n*** Add File: a/child\n+second\n*** End Patch";
        let reply = tool.execute(args(patch), ctx(root, Mode::ReadWrite)).await;
        assert!(!reply.ok);
        assert!(reply.content.contains("partly applied"));
        assert!(
            tool.definition()
                .description
                .contains("failed write may also")
        );
        assert_eq!(fs::read_to_string(root.join("a")).unwrap(), "first\n");
        assert_eq!(reply.changed_paths, [root.join("a").to_string_lossy()]);
    }

    #[test]
    fn a_failed_move_retains_the_destination_write() {
        let dir = TempDir::new().unwrap();
        let source = dir.path().join("missing");
        let destination = dir.path().join("destination");
        let tool = ApplyPatch::new(Arc::new(Workspace::new()));
        let mut paths = Vec::new();
        let result = tool.commit(
            &super::Change::Update {
                path: source,
                moved_to: Some(destination.clone()),
                content: b"saved\n".to_vec(),
            },
            "child",
            &mut paths,
        );
        assert!(result.is_err());
        assert_eq!(paths, [destination.to_string_lossy()]);
    }

    #[tokio::test]
    async fn an_unread_file_is_updated_when_the_context_lines_match() {
        let dir = TempDir::new().expect("tmp");
        let root = dir.path();
        fs::write(root.join("a.txt"), "one\ntwo\nthree\n").expect("write");
        let ws = Arc::new(Workspace::new());
        let tool = ApplyPatch::new(Arc::clone(&ws));

        let reply = tool
            .execute(
                args(
                    "*** Begin Patch\n*** Update File: a.txt\n@@\n two\n-three\n+THREE\n*** End Patch",
                ),
                ctx(root, Mode::ReadWrite),
            )
            .await;

        assert!(reply.ok, "{}", reply.content);
        assert_eq!(
            fs::read_to_string(root.join("a.txt")).unwrap(),
            "one\ntwo\nTHREE\n"
        );
    }

    #[tokio::test]
    async fn an_unread_file_is_deleted() {
        let dir = TempDir::new().expect("tmp");
        let root = dir.path();
        fs::write(root.join("gone.txt"), "bye\n").expect("write");
        let tool = ApplyPatch::new(Arc::new(Workspace::new()));

        let reply = tool
            .execute(
                args("*** Begin Patch\n*** Delete File: gone.txt\n*** End Patch"),
                ctx(root, Mode::ReadWrite),
            )
            .await;

        assert!(reply.ok, "{}", reply.content);
        assert!(!root.join("gone.txt").exists());
    }

    #[tokio::test]
    async fn a_mismatching_removed_line_is_refused_before_any_write() {
        let dir = TempDir::new().expect("tmp");
        let root = dir.path();
        fs::write(root.join("a.txt"), "a\n").expect("write");
        let tool = ApplyPatch::new(Arc::new(Workspace::new()));

        let reply = tool
            .execute(
                args("*** Begin Patch\n*** Add File: b.txt\n+b\n*** Update File: a.txt\n-nope\n+A\n*** End Patch"),
                ctx(root, Mode::ReadWrite),
            )
            .await;

        assert!(!reply.ok);
        assert!(
            reply.content.contains("could not find these lines"),
            "{}",
            reply.content
        );
        assert!(
            !root.join("b.txt").exists(),
            "the add hunk before it was not applied"
        );
        assert_eq!(fs::read_to_string(root.join("a.txt")).unwrap(), "a\n");
    }

    #[tokio::test]
    async fn hunks_for_one_path_apply_in_order() {
        let dir = TempDir::new().expect("tmp");
        let root = dir.path();
        fs::write(root.join("f.txt"), "a\nb\nc\n").expect("write");
        let tool = ApplyPatch::new(Arc::new(Workspace::new()));

        let reply = tool
            .execute(
                args(
                    "*** Begin Patch\n*** Update File: f.txt\n-a\n+A\n*** Update File: f.txt\n-c\n+C\n*** End Patch",
                ),
                ctx(root, Mode::ReadWrite),
            )
            .await;

        assert!(reply.ok, "{}", reply.content);
        assert_eq!(fs::read_to_string(root.join("f.txt")).unwrap(), "A\nb\nC\n");
        assert_eq!(reply.changed_paths, [root.join("f.txt").to_string_lossy()]);
    }

    #[tokio::test]
    async fn an_added_file_can_be_updated_later_in_the_same_patch() {
        let dir = TempDir::new().expect("tmp");
        let root = dir.path();
        let tool = ApplyPatch::new(Arc::new(Workspace::new()));

        let reply = tool
            .execute(
                args(
                    "*** Begin Patch\n*** Add File: n.txt\n+one\n*** Update File: n.txt\n-one\n+two\n*** End Patch",
                ),
                ctx(root, Mode::ReadWrite),
            )
            .await;

        assert!(reply.ok, "{}", reply.content);
        assert_eq!(fs::read_to_string(root.join("n.txt")).unwrap(), "two\n");
    }

    #[tokio::test]
    async fn an_updated_file_can_be_deleted_later_in_the_same_patch() {
        let dir = TempDir::new().expect("tmp");
        let root = dir.path();
        fs::write(root.join("g.txt"), "x\n").expect("write");
        let tool = ApplyPatch::new(Arc::new(Workspace::new()));

        let reply = tool
            .execute(
                args(
                    "*** Begin Patch\n*** Update File: g.txt\n-x\n+y\n*** Delete File: g.txt\n*** End Patch",
                ),
                ctx(root, Mode::ReadWrite),
            )
            .await;

        assert!(reply.ok, "{}", reply.content);
        assert!(!root.join("g.txt").exists());
    }

    #[tokio::test]
    async fn a_deleted_file_can_be_added_again_in_the_same_patch() {
        let dir = TempDir::new().expect("tmp");
        let root = dir.path();
        fs::write(root.join("d.txt"), "old\n").expect("write");
        let tool = ApplyPatch::new(Arc::new(Workspace::new()));

        let reply = tool
            .execute(
                args(
                    "*** Begin Patch\n*** Delete File: d.txt\n*** Add File: d.txt\n+new\n*** End Patch",
                ),
                ctx(root, Mode::ReadWrite),
            )
            .await;

        assert!(reply.ok, "{}", reply.content);
        assert_eq!(fs::read_to_string(root.join("d.txt")).unwrap(), "new\n");
    }

    #[tokio::test]
    async fn a_moved_file_can_be_updated_at_its_destination() {
        let dir = TempDir::new().expect("tmp");
        let root = dir.path();
        fs::write(root.join("m.txt"), "a\n").expect("write");
        let tool = ApplyPatch::new(Arc::new(Workspace::new()));

        let reply = tool
            .execute(
                args(
                    "*** Begin Patch\n*** Update File: m.txt\n*** Move to: new.txt\n-a\n+b\n*** Update File: new.txt\n-b\n+c\n*** End Patch",
                ),
                ctx(root, Mode::ReadWrite),
            )
            .await;

        assert!(reply.ok, "{}", reply.content);
        assert_eq!(fs::read_to_string(root.join("new.txt")).unwrap(), "c\n");
        assert!(!root.join("m.txt").exists());
    }

    #[tokio::test]
    async fn adding_the_same_path_twice_is_refused_before_writing() {
        let dir = TempDir::new().expect("tmp");
        let root = dir.path();
        let tool = ApplyPatch::new(Arc::new(Workspace::new()));

        let reply = tool
            .execute(
                args(
                    "*** Begin Patch\n*** Add File: b.txt\n+one\n*** Add File: b.txt\n+two\n*** End Patch",
                ),
                ctx(root, Mode::ReadWrite),
            )
            .await;

        assert!(!reply.ok);
        assert!(
            reply.content.contains("already exists"),
            "{}",
            reply.content
        );
        assert!(!root.join("b.txt").exists(), "nothing was written");
    }

    #[tokio::test]
    async fn deleting_a_binary_file_needs_no_text() {
        let dir = TempDir::new().expect("tmp");
        let root = dir.path();
        fs::write(root.join("blob.bin"), [0xff, 0xfe, 0x00]).expect("write");
        let tool = ApplyPatch::new(Arc::new(Workspace::new()));

        let reply = tool
            .execute(
                args("*** Begin Patch\n*** Delete File: blob.bin\n*** End Patch"),
                ctx(root, Mode::ReadWrite),
            )
            .await;

        assert!(reply.ok, "{}", reply.content);
        assert!(!root.join("blob.bin").exists());
    }

    #[tokio::test]
    async fn deleting_a_directory_is_refused() {
        let dir = TempDir::new().expect("tmp");
        let root = dir.path();
        fs::create_dir(root.join("sub")).expect("mkdir");
        let tool = ApplyPatch::new(Arc::new(Workspace::new()));

        let reply = tool
            .execute(
                args("*** Begin Patch\n*** Delete File: sub\n*** End Patch"),
                ctx(root, Mode::ReadWrite),
            )
            .await;

        assert!(
            !reply.ok && reply.content.contains("is a directory, not a file"),
            "{}",
            reply.content
        );
    }

    #[tokio::test]
    async fn adding_over_a_binary_file_reports_that_it_already_exists() {
        let dir = TempDir::new().expect("tmp");
        let root = dir.path();
        let blob = root.join("blob.bin");
        fs::write(&blob, [0xff, 0xfe]).expect("write");
        let tool = ApplyPatch::new(Arc::new(Workspace::new()));

        let reply = tool
            .execute(
                args("*** Begin Patch\n*** Add File: blob.bin\n+x\n*** End Patch"),
                ctx(root, Mode::ReadWrite),
            )
            .await;

        assert!(
            !reply.ok && reply.content.contains("already exists"),
            "{}",
            reply.content
        );
        assert_eq!(fs::read(&blob).unwrap(), [0xff, 0xfe]);
    }

    #[tokio::test]
    async fn adding_a_path_that_is_a_directory_reports_that_it_already_exists() {
        let dir = TempDir::new().expect("tmp");
        let root = dir.path();
        fs::create_dir(root.join("sub")).expect("mkdir");
        let tool = ApplyPatch::new(Arc::new(Workspace::new()));

        let reply = tool
            .execute(
                args("*** Begin Patch\n*** Add File: sub\n+x\n*** End Patch"),
                ctx(root, Mode::ReadWrite),
            )
            .await;

        assert!(
            !reply.ok && reply.content.contains("already exists"),
            "{}",
            reply.content
        );
    }

    #[tokio::test]
    async fn moving_onto_a_binary_file_is_refused() {
        let dir = TempDir::new().expect("tmp");
        let root = dir.path();
        fs::write(root.join("m.txt"), "a\n").expect("write");
        let blob = root.join("blob.bin");
        fs::write(&blob, [0xff, 0xfe]).expect("write");
        let tool = ApplyPatch::new(Arc::new(Workspace::new()));

        let reply = tool
            .execute(
                args(
                    "*** Begin Patch\n*** Update File: m.txt\n*** Move to: blob.bin\n-a\n+b\n*** End Patch",
                ),
                ctx(root, Mode::ReadWrite),
            )
            .await;

        assert!(
            !reply.ok && reply.content.contains("already exists"),
            "{}",
            reply.content
        );
        assert_eq!(fs::read_to_string(root.join("m.txt")).unwrap(), "a\n");
        assert_eq!(fs::read(&blob).unwrap(), [0xff, 0xfe]);
    }

    #[tokio::test]
    async fn updating_a_binary_file_is_refused_as_not_text() {
        let dir = TempDir::new().expect("tmp");
        let root = dir.path();
        fs::write(root.join("blob.bin"), [0xff, 0xfe]).expect("write");
        let tool = ApplyPatch::new(Arc::new(Workspace::new()));

        let reply = tool
            .execute(
                args("*** Begin Patch\n*** Update File: blob.bin\n-a\n+b\n*** End Patch"),
                ctx(root, Mode::ReadWrite),
            )
            .await;

        assert!(
            !reply.ok && reply.content.contains("is not text"),
            "{}",
            reply.content
        );
    }

    #[tokio::test]
    async fn absolute_paths_work_without_grants_and_existing_adds_fail() {
        let dir = TempDir::new().unwrap();
        let root = dir.path();
        let file = root.join("a.txt");
        fs::write(&file, "a\n").unwrap();
        let ws = Arc::new(Workspace::new());
        Read::new(Arc::clone(&ws))
            .execute(
                serde_json::json!({"path": file}).to_string(),
                TurnContext::default(),
            )
            .await;
        let tool = ApplyPatch::new(ws);
        let patch = format!(
            "*** Begin Patch\n*** Update File: {}\n-a\n+A\n*** End Patch",
            file.display()
        );
        let reply = tool.execute(args(&patch), TurnContext::default()).await;
        assert!(reply.ok, "{}", reply.content);
        assert_eq!(fs::read_to_string(&file).unwrap(), "A\n");

        let patch = format!(
            "*** Begin Patch\n*** Add File: {}\n+x\n*** End Patch",
            file.display()
        );
        let reply = tool.execute(args(&patch), TurnContext::default()).await;
        assert!(
            !reply.ok && reply.content.contains("already exists"),
            "{}",
            reply.content
        );
    }
}
