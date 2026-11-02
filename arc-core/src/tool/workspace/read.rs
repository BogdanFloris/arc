use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use serde::Deserialize;

use super::{Workspace, resolve_path};
use crate::provider::ToolDefinition;
use crate::tool::{DEFAULT_MAX_RESULT_BYTES, Tool, ToolReply, ToolSource, TurnContext};

const DEFAULT_LIMIT: usize = 2000;
// longest footer, with 20-digit numbers
const FOOTER_BYTES: usize = 192;

pub struct Read {
    workspace: Arc<Workspace>,
    output_budget: usize,
}

impl Read {
    pub fn new(workspace: Arc<Workspace>) -> Self {
        Self {
            workspace,
            output_budget: DEFAULT_MAX_RESULT_BYTES,
        }
    }
}

#[derive(Deserialize)]
struct ReadArgs {
    #[serde(alias = "file_path")]
    path: String,
    offset: Option<usize>,
    limit: Option<usize>,
}

impl Tool for Read {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: "read".to_owned(),
            description: "Read a file by absolute path (or file_path), recording the version \
                          for later edits. \
                          Returns up to limit lines, within one page of output; a truncated \
                          page ends with its next offset, and a line longer than a page is \
                          cut and marked."
                .to_owned(),
            parameters: serde_json::json!({
                "type": "object",
                "properties": {
                    "path": {"type": "string", "description": "Absolute path to the file."},
                    "offset": {"type": "integer", "description": "1-based first line to return."},
                    "limit": {"type": "integer", "description": "Max lines to return. Default 2000."}
                },
                "required": ["path"]
            }),
        }
    }

    fn source(&self) -> ToolSource {
        ToolSource::Workspace
    }

    fn set_output_budget(&mut self, bytes: usize) {
        self.output_budget = bytes;
    }

    fn execute(
        &self,
        arguments_json: String,
        ctx: TurnContext,
    ) -> Pin<Box<dyn Future<Output = ToolReply> + Send + '_>> {
        Box::pin(async move {
            let args: ReadArgs = match serde_json::from_str(&arguments_json) {
                Ok(args) => args,
                Err(error) => {
                    return ToolReply::error(format!(
                        "ERROR: bad read arguments ({error}). Pass {{\"path\": \"/abs/path\"}}."
                    ));
                }
            };

            let resolved = match resolve_path(&args.path) {
                Ok(path) => path,
                Err(reason) => return ToolReply::error(format!("ERROR: {reason}")),
            };

            if resolved.is_dir() {
                return ToolReply::error(format!(
                    "ERROR: {} is a directory, not a file.",
                    resolved.display()
                ));
            }

            let bytes = match std::fs::read(&resolved) {
                Ok(bytes) => bytes,
                Err(error) => {
                    return ToolReply::error(format!(
                        "ERROR: could not read {} ({error}).",
                        resolved.display()
                    ));
                }
            };

            let Ok(text) = std::str::from_utf8(&bytes) else {
                return ToolReply::error(format!(
                    "ERROR: {} is not text (not valid UTF-8).",
                    resolved.display()
                ));
            };

            let window = match page(text, args.offset, args.limit, self.output_budget) {
                Ok(window) => window,
                Err(reason) => return ToolReply::error(format!("ERROR: {reason}")),
            };

            self.workspace
                .record_read(&ctx.session_id, &resolved, &bytes);
            ToolReply::ok(window)
        })
    }
}

fn page(
    text: &str,
    offset: Option<usize>,
    limit: Option<usize>,
    budget: usize,
) -> Result<String, String> {
    let total = text.lines().count();
    if total == 0 {
        return Ok(String::new());
    }

    let first = offset.unwrap_or(1).max(1);
    if first > total {
        return Err(format!(
            "offset {first} is beyond the file's {total} lines."
        ));
    }
    if budget <= FOOTER_BYTES {
        return Err("output budget is too small for read pagination.".to_owned());
    }
    let body_bytes = budget - FOOTER_BYTES;
    let mut body = String::new();
    let mut last = first - 1;
    let mut cut = false;
    let mut lines = text
        .lines()
        .skip(last)
        .take(limit.unwrap_or(DEFAULT_LIMIT).max(1));
    if let Some(line) = lines.next() {
        let shown = floor_char_boundary(line, body_bytes);
        cut = shown < line.len();
        body.push_str(&line[..shown]);
        last += 1;
    }
    for line in lines {
        if cut || body.len() + 1 + line.len() > body_bytes {
            break;
        }
        body.push('\n');
        body.push_str(line);
        last += 1;
    }

    if first == 1 && last == total && !cut {
        return Ok(body);
    }
    let cut_note = if cut {
        format!("; line {last} cut; use bash for the rest")
    } else {
        String::new()
    };
    let next_note = if last < total {
        format!("; continue with offset={}", last + 1)
    } else {
        String::new()
    };
    Ok(format!(
        "{body}\n[lines {first}-{last} of {total}{cut_note}{next_note}]"
    ))
}

fn floor_char_boundary(text: &str, mut bytes: usize) -> usize {
    bytes = bytes.min(text.len());
    while !text.is_char_boundary(bytes) {
        bytes -= 1;
    }
    bytes
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::sync::Arc;

    use tempfile::TempDir;

    use super::Read;
    use crate::tool::workspace::{Grant, Grants, Mode, Workspace};
    use crate::tool::{DEFAULT_MAX_RESULT_BYTES, Tool as _, TurnContext};

    fn workspace() -> Arc<Workspace> {
        Arc::new(Workspace::new())
    }

    fn ctx(session_id: &str, root: &std::path::Path, mode: Mode) -> TurnContext {
        let grants = Grants::new(vec![Grant::new(root, mode)]).expect("grants");
        TurnContext {
            session_id: session_id.to_owned(),
            turn_id: String::new(),
            grants: Some(Arc::new(grants)),
            command_prefix: Vec::new(),
            namespaces: None,
        }
    }

    fn args(path: &std::path::Path) -> String {
        serde_json::json!({ "path": path }).to_string()
    }

    #[tokio::test]
    async fn file_path_is_accepted_as_the_path_alias() {
        let dir = TempDir::new().expect("tmp");
        let path = dir.path().join("f.txt");
        fs::write(&path, "hello").expect("write");

        let reply = Read::new(workspace())
            .execute(
                serde_json::json!({ "file_path": path }).to_string(),
                ctx("s-1", dir.path(), Mode::ReadOnly),
            )
            .await;

        assert!(reply.ok, "{}", reply.content);
        assert_eq!(reply.content, "hello");
    }

    #[tokio::test]
    async fn a_paginated_window_ends_with_the_continue_marker() {
        let dir = TempDir::new().expect("tmp");
        let lines: Vec<String> = (1..=10).map(|n| format!("line {n}")).collect();
        fs::write(dir.path().join("f.txt"), lines.join("\n")).expect("write");
        let ws = workspace();
        let tool = Read::new(ws);

        let request = serde_json::json!({
            "path": dir.path().join("f.txt"),
            "offset": 1,
            "limit": 3
        })
        .to_string();
        let reply = tool
            .execute(request, ctx("s-1", dir.path(), Mode::ReadOnly))
            .await;

        assert!(reply.ok, "{}", reply.content);
        assert_eq!(
            reply.content,
            "line 1\nline 2\nline 3\n[lines 1-3 of 10; continue with offset=4]"
        );
    }

    #[tokio::test]
    async fn a_page_stops_before_the_output_cap_on_a_line_boundary() {
        let dir = TempDir::new().expect("tmp");
        // each line is 1KiB; 100 lines is well past the cap
        let lines: Vec<String> = (1..=100)
            .map(|n| format!("{n:04}-{}", "x".repeat(1020)))
            .collect();
        fs::write(dir.path().join("f.txt"), lines.join("\n")).expect("write");
        let ws = workspace();
        let tool = Read::new(ws);

        let request = serde_json::json!({
            "path": dir.path().join("f.txt"),
            "offset": 1,
            "limit": 100
        })
        .to_string();
        let reply = tool
            .execute(request, ctx("s-1", dir.path(), Mode::ReadOnly))
            .await;

        assert!(reply.ok, "{}", reply.content);
        assert!(
            reply.content.len() <= DEFAULT_MAX_RESULT_BYTES,
            "the page and its footer fit the budget: {}",
            reply.content.len()
        );
        assert!(
            reply.content.starts_with("0001-"),
            "cuts on a line boundary, not mid-line"
        );
        assert!(
            reply.content.contains("of 100; continue with offset="),
            "{}",
            reply.content
        );
    }

    #[tokio::test]
    async fn a_line_longer_than_a_page_is_cut_and_marked() {
        let dir = TempDir::new().expect("tmp");
        let line = "é".repeat(40_000);
        fs::write(dir.path().join("f.txt"), &line).expect("write");

        let reply = Read::new(workspace())
            .execute(
                args(&dir.path().join("f.txt")),
                ctx("s-1", dir.path(), Mode::ReadOnly),
            )
            .await;

        assert!(reply.ok, "{}", reply.content);
        assert!(
            reply.content.len() <= DEFAULT_MAX_RESULT_BYTES,
            "the page and its footer fit the budget: {}",
            reply.content.len()
        );
        assert!(!reply.content.contains('\u{FFFD}'), "no split characters");
        assert!(
            reply
                .content
                .trim_end()
                .ends_with("[lines 1-1 of 1; line 1 cut; use bash for the rest]"),
            "{}",
            reply.content
        );
    }

    #[tokio::test]
    async fn an_offset_past_the_end_of_file_is_a_named_error() {
        let dir = TempDir::new().expect("tmp");
        fs::write(dir.path().join("f.txt"), "only line").expect("write");
        let ws = workspace();
        let tool = Read::new(ws);

        let request = serde_json::json!({
            "path": dir.path().join("f.txt"),
            "offset": 50
        })
        .to_string();
        let reply = tool
            .execute(request, ctx("s-1", dir.path(), Mode::ReadOnly))
            .await;

        assert!(!reply.ok);
        assert!(reply.content.contains("beyond"), "{}", reply.content);
        assert!(reply.content.contains('1'), "{}", reply.content);
    }

    #[tokio::test]
    async fn non_utf8_bytes_are_a_named_error() {
        let dir = TempDir::new().expect("tmp");
        fs::write(dir.path().join("f.bin"), [0xff, 0xfe, 0x00, 0xff]).expect("write");
        let ws = workspace();
        let tool = Read::new(ws);

        let reply = tool
            .execute(
                args(&dir.path().join("f.bin")),
                ctx("s-1", dir.path(), Mode::ReadOnly),
            )
            .await;

        assert!(!reply.ok);
        assert!(reply.content.contains("text"), "{}", reply.content);
    }
}
