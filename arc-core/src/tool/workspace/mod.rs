pub mod bash;
pub mod patch;
pub mod read;

use std::borrow::Cow;
use std::io;
use std::path::{Path, PathBuf};

use crate::tool::Tool;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mode {
    ReadOnly,
    ReadWrite,
}

#[derive(Debug, Clone)]
pub struct Grant {
    pub root: PathBuf,
    pub mode: Mode,
}

impl Grant {
    pub fn new(root: impl Into<PathBuf>, mode: Mode) -> Self {
        Self {
            root: root.into(),
            mode,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Access {
    Read,
    Write,
}

#[derive(Debug)]
pub struct Grants {
    roots: Vec<(PathBuf, Mode)>,
}

impl Grants {
    pub fn new(grants: Vec<Grant>) -> io::Result<Self> {
        let roots = grants
            .into_iter()
            .map(|grant| std::fs::canonicalize(&grant.root).map(|root| (root, grant.mode)))
            .collect::<io::Result<Vec<_>>>()?;
        Ok(Self { roots })
    }

    pub fn from_recorded(roots: Vec<(PathBuf, Mode)>) -> Grants {
        Self { roots }
    }

    pub fn canonical_roots(&self) -> &[(PathBuf, Mode)] {
        &self.roots
    }

    pub fn resolve(&self, path: &str, _access: Access) -> Result<PathBuf, String> {
        resolve_path(path)
    }

    pub fn project_root(&self) -> Option<&Path> {
        self.roots.first().map(|(root, _)| root.as_path())
    }
}

pub(crate) fn resolve_path(path: &str) -> Result<PathBuf, String> {
    let requested = Path::new(path);
    if !requested.is_absolute() {
        return Err(format!(
            "\"{path}\" is not an absolute path. Use an absolute path."
        ));
    }
    if path.ends_with("/.") || path.ends_with("/..") || requested.file_name().is_none() {
        return Err(format!("{path} does not name a file."));
    }
    let mut ancestor = requested;
    let mut remainder = Vec::new();
    loop {
        match std::fs::canonicalize(ancestor) {
            Ok(mut resolved) => {
                for name in remainder.iter().rev() {
                    resolved.push(name);
                }
                return Ok(resolved);
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                let name = ancestor
                    .file_name()
                    .ok_or_else(|| format!("could not resolve {path} ({error})."))?;
                if name == ".." || name == "." {
                    return Err(format!("could not resolve {path} ({error})."));
                }
                remainder.push(name.to_owned());
                ancestor = ancestor
                    .parent()
                    .ok_or_else(|| format!("could not resolve {path} ({error})."))?;
            }
            Err(error) => return Err(format!("could not resolve {path} ({error}).")),
        }
    }
}

pub(crate) fn uses_crlf(text: &str) -> bool {
    let newlines = text.matches('\n').count();
    newlines > 0 && text.matches("\r\n").count() == newlines
}

pub(crate) fn to_lf(text: &str) -> Cow<'_, str> {
    if text.contains("\r\n") {
        Cow::Owned(text.replace("\r\n", "\n"))
    } else {
        Cow::Borrowed(text)
    }
}

pub(crate) fn to_crlf(text: &str) -> Cow<'_, str> {
    if text.contains('\n') {
        Cow::Owned(text.replace('\n', "\r\n"))
    } else {
        Cow::Borrowed(text)
    }
}

pub fn tools() -> Vec<Box<dyn Tool>> {
    vec![
        Box::new(bash::Bash::new()),
        Box::new(read::Read::default()),
        Box::new(patch::ApplyPatch),
    ]
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::os::unix::fs::symlink;

    use tempfile::TempDir;

    use super::{resolve_path, to_crlf, to_lf, uses_crlf};
    use crate::tool::ToolSource;

    #[test]
    fn only_all_crlf_files_are_converted() {
        assert!(uses_crlf("a\r\nb\r\n"));
        assert!(!uses_crlf(""));
        assert!(!uses_crlf("abc"));
        assert!(!uses_crlf("a\rb"));
        assert!(!uses_crlf("a\nb"));
        assert!(!uses_crlf("a\r\nb\nc\r\n"));
        assert_eq!(to_lf("a\r\nb\r\n"), "a\nb\n");
        assert_eq!(to_crlf("a\nb\n"), "a\r\nb\r\n");
        assert!(matches!(to_lf("a\nb"), std::borrow::Cow::Borrowed(_)));
    }

    #[test]
    fn the_workspace_tools_have_distinct_editing_sources() {
        let tools = super::tools();

        let names: Vec<String> = tools.iter().map(|tool| tool.definition().name).collect();
        assert_eq!(names, ["bash", "read", "apply_patch"]);
        assert_eq!(
            tools.iter().map(|tool| tool.source()).collect::<Vec<_>>(),
            [
                ToolSource::Workspace,
                ToolSource::Workspace,
                ToolSource::Patch,
            ]
        );
    }

    #[test]
    fn paths_are_absolute_and_resolve_symlinks_outside_any_root() {
        let dir = TempDir::new().unwrap();
        let outside = TempDir::new().unwrap();
        let file = outside.path().join("file.txt");
        fs::write(&file, "hello").unwrap();
        symlink(&file, dir.path().join("link")).unwrap();
        symlink(outside.path(), dir.path().join("linked_dir")).unwrap();
        assert_eq!(resolve_path(file.to_str().unwrap()).unwrap(), file);
        assert_eq!(
            resolve_path(dir.path().join("link").to_str().unwrap()).unwrap(),
            file
        );
        assert_eq!(
            resolve_path(dir.path().join("linked_dir/new.txt").to_str().unwrap()).unwrap(),
            outside.path().join("new.txt")
        );
        assert!(resolve_path("relative").unwrap_err().contains("absolute"));
        assert!(resolve_path("").unwrap_err().contains("absolute"));
    }

    #[test]
    fn missing_ancestors_resolve_but_missing_dotdot_is_rejected() {
        let dir = TempDir::new().unwrap();
        let nested = dir.path().join("new/child.txt");
        assert_eq!(resolve_path(nested.to_str().unwrap()).unwrap(), nested);
        assert!(resolve_path(dir.path().join("new/../child.txt").to_str().unwrap()).is_err());
    }
}
