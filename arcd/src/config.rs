use std::net::SocketAddr;
use std::path::{Path, PathBuf};

use anyhow::{Context as _, Result};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Deserialize, Serialize)]
#[serde(default)]
pub struct Config {
    pub data_dir: PathBuf,
    pub bind: SocketAddr,
    pub max_tool_result_bytes: usize,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            data_dir: default_data_dir(),
            bind: SocketAddr::from(([127, 0, 0, 1], 8787)),
            max_tool_result_bytes: 32 * 1024,
        }
    }
}

impl Config {
    pub fn load(path: &Path) -> Result<Self> {
        let text = match std::fs::read_to_string(path) {
            Ok(text) => text,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(Self::default()),
            Err(err) => {
                return Err(err).with_context(|| format!("reading config {}", path.display()));
            }
        };
        let config: Self =
            toml::from_str(&text).with_context(|| format!("parsing config {}", path.display()))?;
        config
            .validate()
            .with_context(|| format!("in config {}", path.display()))?;
        Ok(config)
    }

    fn validate(&self) -> Result<()> {
        if !self.bind.ip().is_loopback() {
            anyhow::bail!(
                "bind {} is not a loopback address; this service serves only local clients",
                self.bind
            );
        }
        Ok(())
    }
}

fn default_data_dir() -> PathBuf {
    default_data_dir_from(std::env::var_os("XDG_STATE_HOME"), std::env::var_os("HOME"))
}

fn default_data_dir_from(
    xdg_state: Option<std::ffi::OsString>,
    home: Option<std::ffi::OsString>,
) -> PathBuf {
    if let Some(base) = xdg_state.filter(|value| !value.is_empty()) {
        return PathBuf::from(base).join("arc");
    }
    if let Some(home) = home.filter(|value| !value.is_empty()) {
        return PathBuf::from(home).join(".local/state/arc");
    }
    PathBuf::from("data")
}

#[cfg(test)]
mod tests {
    use super::{Config, default_data_dir_from};
    use std::ffi::OsString;
    use std::path::PathBuf;

    #[test]
    fn a_missing_file_is_the_defaults_and_a_present_one_wins() {
        let dir = tempfile::tempdir().expect("temp dir");
        let path = dir.path().join("arc.toml");
        assert_eq!(
            Config::load(&path).expect("missing is fine"),
            Config::default()
        );

        std::fs::write(
            &path,
            "data_dir = \"/tmp/arc-state\"\nmax_tool_result_bytes = 1024\n",
        )
        .expect("write config");
        let config = Config::load(&path).expect("present config loads");
        assert_eq!(config.data_dir, PathBuf::from("/tmp/arc-state"));
        assert_eq!(config.max_tool_result_bytes, 1024);
        assert_eq!(config.bind, Config::default().bind);
    }

    #[test]
    fn old_sections_and_fields_are_ignored() {
        let dir = tempfile::tempdir().expect("temp dir");
        let path = dir.path().join("arc.toml");
        std::fs::write(
            &path,
            r#"
data_dir = "/tmp/arc-state"
bind = "127.0.0.1:9999"
allowed_origins = ["https://example.com"]

[roles.assistant]
choices = ["sol", "deepseek"]

[models.sol]
provider = "codex"
model = "gpt-6.1-sol"
key = "codex"

[models.deepseek]
provider = "openai_compat"
model = "deepseek-v4.1-flash"
endpoint = "https://opencode.ai/zen/go"
key = "opencode-go"

[consolidation]
enabled = true

[llama]
server = "llama-server"

[projects.arc]
root = "/home/bogdan/arc"
description = "ARC"
"#,
        )
        .expect("write config");
        let config = Config::load(&path).expect("old config still starts");
        assert_eq!(config.data_dir, PathBuf::from("/tmp/arc-state"));
        assert_eq!(config.bind, "127.0.0.1:9999".parse().expect("addr"));
        assert_eq!(
            config.max_tool_result_bytes,
            Config::default().max_tool_result_bytes
        );
    }

    #[test]
    fn a_non_loopback_bind_is_rejected() {
        let dir = tempfile::tempdir().expect("temp dir");
        let path = dir.path().join("arc.toml");
        std::fs::write(&path, "bind = \"0.0.0.0:8787\"\n").expect("write config");
        let err = Config::load(&path).expect_err("must not listen off-loopback");
        let chain = format!("{err:#}");
        assert!(chain.contains("loopback"), "{chain}");
    }

    #[test]
    fn the_default_state_directory_follows_xdg() {
        assert_eq!(
            default_data_dir_from(
                Some(OsString::from("/state")),
                Some(OsString::from("/home/u"))
            ),
            PathBuf::from("/state/arc")
        );
        assert_eq!(
            default_data_dir_from(Some(OsString::new()), Some(OsString::from("/home/u"))),
            PathBuf::from("/home/u/.local/state/arc")
        );
        assert_eq!(
            default_data_dir_from(None, Some(OsString::from("/home/u"))),
            PathBuf::from("/home/u/.local/state/arc")
        );
    }
}
