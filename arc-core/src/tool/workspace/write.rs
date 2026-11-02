use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use serde::Deserialize;

use super::{Workspace, ensure_fresh, resolve_path};
use crate::provider::ToolDefinition;
use crate::tool::{Tool, ToolReply, ToolSource, TurnContext};

pub struct Write {
    workspace: Arc<Workspace>,
}

impl Write {
    pub fn new(workspace: Arc<Workspace>) -> Self {
        Self { workspace }
    }
}

#[derive(Deserialize)]
struct WriteArgs {
    #[serde(alias = "file_path")]
    path: String,
    content: String,
}

impl Tool for Write {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: "write".to_owned(),
            description: "Write a file's full contents, creating it if it does not exist. \
                          path (or file_path) must be absolute. Missing parent directories are \
                          created. \
                          Overwriting a file that already exists \
                          requires having read it using the `read` tool in this session, \
                          with no changes since. Reading through Bash does not count."
                .to_owned(),
            parameters: serde_json::json!({
                "type": "object",
                "properties": {
                    "path": {"type": "string", "description": "Absolute path to the file."},
                    "content": {"type": "string", "description": "The file's new full content."}
                },
                "required": ["path", "content"]
            }),
        }
    }

    fn source(&self) -> ToolSource {
        ToolSource::Replacement
    }

    fn execute(
        &self,
        arguments_json: String,
        ctx: TurnContext,
    ) -> Pin<Box<dyn Future<Output = ToolReply> + Send + '_>> {
        Box::pin(async move {
            let args: WriteArgs = match serde_json::from_str(&arguments_json) {
                Ok(args) => args,
                Err(error) => {
                    return ToolReply::error(format!(
                        "ERROR: bad write arguments ({error}). Pass {{\"path\": \"/abs/path\", \
                         \"content\": \"...\"}}."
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

            if resolved.exists() {
                let existing = match std::fs::read(&resolved) {
                    Ok(bytes) => bytes,
                    Err(error) => {
                        return ToolReply::error(format!(
                            "ERROR: could not read {} ({error}).",
                            resolved.display()
                        ));
                    }
                };
                if let Err(reason) =
                    ensure_fresh(&self.workspace, &ctx.session_id, &resolved, &existing)
                {
                    return ToolReply::error(format!("ERROR: {reason}"));
                }
            }

            if let Some(parent) = resolved.parent() {
                if let Err(error) = std::fs::create_dir_all(parent) {
                    return ToolReply::error(format!(
                        "ERROR: could not create {} ({error}).",
                        parent.display()
                    ));
                }
            }

            let bytes = args.content.into_bytes();
            if let Err(error) = std::fs::write(&resolved, &bytes) {
                return ToolReply::error(format!(
                    "ERROR: could not write {} ({error}).",
                    resolved.display()
                ));
            }

            self.workspace
                .record_read(&ctx.session_id, &resolved, &bytes);
            ToolReply {
                changed_paths: vec![resolved.to_string_lossy().into_owned()],
                ..ToolReply::ok(format!(
                    "Wrote {} bytes to {}.",
                    bytes.len(),
                    resolved.display()
                ))
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::sync::Arc;

    use tempfile::TempDir;

    use super::Write;
    use crate::tool::workspace::read::Read;
    use crate::tool::workspace::{Grant, Grants, Mode, Workspace};
    use crate::tool::{Tool as _, TurnContext};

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

    fn write_args(path: &std::path::Path, content: &str) -> String {
        serde_json::json!({ "path": path, "content": content }).to_string()
    }

    fn read_args(path: &std::path::Path) -> String {
        serde_json::json!({ "path": path }).to_string()
    }

    #[tokio::test]
    async fn overwriting_without_a_prior_read_is_refused_with_the_read_first_message() {
        let dir = TempDir::new().expect("tmp");
        fs::write(dir.path().join("f.txt"), "original").expect("write");
        let ws = workspace();
        let tool = Write::new(ws);

        let path = dir.path().join("f.txt");
        let reply = tool
            .execute(
                write_args(&path, "new"),
                ctx("s-1", dir.path(), Mode::ReadWrite),
            )
            .await;

        assert!(!reply.ok);
        assert!(
            reply.content.contains("has not been read"),
            "{}",
            reply.content
        );
        assert_eq!(fs::read_to_string(&path).expect("unchanged"), "original");
    }

    #[tokio::test]
    async fn overwriting_after_a_read_succeeds() {
        let dir = TempDir::new().expect("tmp");
        fs::write(dir.path().join("f.txt"), "original").expect("write");
        let ws = workspace();
        let read_tool = Read::new(Arc::clone(&ws));
        let write_tool = Write::new(Arc::clone(&ws));

        let path = dir.path().join("f.txt");
        let read_reply = read_tool
            .execute(read_args(&path), ctx("s-1", dir.path(), Mode::ReadWrite))
            .await;
        assert!(read_reply.ok, "{}", read_reply.content);

        let write_reply = write_tool
            .execute(
                write_args(&path, "updated"),
                ctx("s-1", dir.path(), Mode::ReadWrite),
            )
            .await;

        assert!(write_reply.ok, "{}", write_reply.content);
        assert_eq!(fs::read_to_string(&path).expect("read back"), "updated");
    }

    #[tokio::test]
    async fn overwriting_after_a_read_but_the_file_changed_underneath_is_refused() {
        let dir = TempDir::new().expect("tmp");
        let path = dir.path().join("f.txt");
        fs::write(&path, "original").expect("write");
        let ws = workspace();
        let read_tool = Read::new(Arc::clone(&ws));
        let write_tool = Write::new(Arc::clone(&ws));

        let read_reply = read_tool
            .execute(read_args(&path), ctx("s-1", dir.path(), Mode::ReadWrite))
            .await;
        assert!(read_reply.ok, "{}", read_reply.content);

        fs::write(&path, "changed by someone else").expect("write underneath");

        let write_reply = write_tool
            .execute(
                write_args(&path, "my update"),
                ctx("s-1", dir.path(), Mode::ReadWrite),
            )
            .await;

        assert!(!write_reply.ok);
        assert!(
            write_reply.content.contains("changed since"),
            "{}",
            write_reply.content
        );
        assert_eq!(
            fs::read_to_string(&path).expect("unchanged"),
            "changed by someone else"
        );
    }

    #[tokio::test]
    async fn file_path_is_accepted_as_the_path_alias() {
        let dir = TempDir::new().expect("tmp");
        let path = dir.path().join("f.txt");

        let reply = Write::new(workspace())
            .execute(
                serde_json::json!({ "file_path": path, "content": "hello" }).to_string(),
                ctx("s-1", dir.path(), Mode::ReadWrite),
            )
            .await;

        assert!(reply.ok, "{}", reply.content);
        assert_eq!(fs::read_to_string(&path).unwrap(), "hello");
    }

    #[tokio::test]
    async fn a_write_creates_missing_parent_directories() {
        let dir = TempDir::new().expect("tmp");
        let path = dir.path().join("new/dir/f.txt");

        let reply = Write::new(workspace())
            .execute(
                write_args(&path, "fresh"),
                ctx("s-1", dir.path(), Mode::ReadWrite),
            )
            .await;

        assert!(reply.ok, "{}", reply.content);
        assert_eq!(fs::read_to_string(&path).unwrap(), "fresh");
    }

    #[tokio::test]
    async fn writing_without_grants_is_allowed() {
        let dir = TempDir::new().unwrap();
        let ws = workspace();
        let tool = Write::new(ws);

        let path = dir.path().join("f.txt");
        let reply = tool
            .execute(write_args(&path, "y"), TurnContext::default())
            .await;

        assert!(reply.ok, "{}", reply.content);
        assert_eq!(fs::read_to_string(path).unwrap(), "y");
    }

    #[tokio::test]
    async fn a_read_only_root_does_not_limit_writes_elsewhere() {
        let root = TempDir::new().unwrap();
        let elsewhere = TempDir::new().unwrap();
        let path = elsewhere.path().join("new.txt");
        let reply = Write::new(workspace())
            .execute(
                write_args(&path, "outside"),
                ctx("s-1", root.path(), Mode::ReadOnly),
            )
            .await;
        assert!(reply.ok, "{}", reply.content);
        assert_eq!(fs::read_to_string(path).unwrap(), "outside");
    }

    #[tokio::test]
    async fn writing_then_immediately_editing_succeeds_off_the_re_recorded_hash() {
        let dir = TempDir::new().expect("tmp");
        let ws = workspace();
        let write_tool = Write::new(Arc::clone(&ws));
        let edit_tool = crate::tool::workspace::edit::Edit::new(Arc::clone(&ws));

        let path = dir.path().join("f.txt");
        let write_reply = write_tool
            .execute(
                write_args(&path, "hello"),
                ctx("s-1", dir.path(), Mode::ReadWrite),
            )
            .await;
        assert!(write_reply.ok, "{}", write_reply.content);
        assert_eq!(write_reply.changed_paths, [path.to_string_lossy()]);
        assert_eq!(fs::read_to_string(&path).unwrap(), "hello");

        let edit_request = serde_json::json!({
            "path": path,
            "old": "hello",
            "new": "goodbye"
        })
        .to_string();
        let edit_reply = edit_tool
            .execute(edit_request, ctx("s-1", dir.path(), Mode::ReadWrite))
            .await;

        assert!(edit_reply.ok, "{}", edit_reply.content);
        assert_eq!(fs::read_to_string(&path).expect("read back"), "goodbye");
    }
}
