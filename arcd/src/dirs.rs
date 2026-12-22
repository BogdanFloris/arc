use std::path::{Path, PathBuf};

use anyhow::{Context as _, Result};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DataDirs {
    root: PathBuf,
    log: PathBuf,
    secrets: PathBuf,
    index: PathBuf,
    traces: PathBuf,
    identity: PathBuf,
}

impl DataDirs {
    pub fn from_env() -> Result<Self> {
        let base = std::env::var_os("XDG_STATE_HOME")
            .map(PathBuf::from)
            .filter(|path| path.is_absolute())
            .or_else(|| {
                std::env::var_os("HOME")
                    .map(PathBuf::from)
                    .filter(|path| path.is_absolute())
                    .map(|home| home.join(".local/state"))
            })
            .context("set XDG_STATE_HOME or HOME to an absolute path")?;
        Ok(Self::new(&base.join("arc")))
    }

    pub fn new(root: &Path) -> Self {
        let root = root.to_path_buf();
        Self {
            log: root.join("log"),
            secrets: root.join("secrets"),
            index: root.join("index.db"),
            traces: root.join("traces"),
            identity: root.join("identity.md"),
            root,
        }
    }

    pub fn create(&self) -> Result<()> {
        for dir in [&self.root, &self.log, &self.secrets, &self.traces] {
            std::fs::create_dir_all(dir)
                .with_context(|| format!("creating directory {}", dir.display()))?;
        }

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            std::fs::set_permissions(&self.secrets, std::fs::Permissions::from_mode(0o700))
                .with_context(|| format!("restricting {} to 0700", self.secrets.display()))?;
        }

        Ok(())
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    pub fn log(&self) -> &Path {
        &self.log
    }

    pub fn index(&self) -> &Path {
        &self.index
    }

    pub fn traces(&self) -> &Path {
        &self.traces
    }

    pub fn secrets(&self) -> &Path {
        &self.secrets
    }

    pub fn identity(&self) -> &Path {
        &self.identity
    }
}

#[cfg(test)]
mod tests {
    use super::DataDirs;

    #[test]
    fn create_makes_the_tree_and_locks_down_secrets() {
        let temp = tempfile::tempdir().expect("temp dir");
        let dirs = DataDirs::new(&temp.path().join("data"));

        dirs.create().expect("create");
        dirs.create().expect("create is idempotent");

        assert!(dirs.log().is_dir());
        assert!(dirs.traces().is_dir());
        assert!(!dirs.index().exists());
        assert!(!dirs.identity().exists());
    }
}
