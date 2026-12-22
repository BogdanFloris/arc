use std::collections::BTreeMap;
use std::path::PathBuf;
use std::time::Duration;

use anyhow::{Context as _, Result};
use arc_core::provider::codex::auth::{
    DEFAULT_AUTH_ENDPOINT, DEVICE_CODE_TIMEOUT, request_device_code, wait_for_device_approval,
};
use arc_core::secrets::Secrets;
use serde::Deserialize;

use crate::config::Config;
use crate::dirs::DataDirs;

const DEFAULT_CREDENTIAL: &str = "codex";

/// The credential name an older config recorded, or `codex`.
pub fn credential_name() -> String {
    legacy_config_path()
        .and_then(|path| std::fs::read_to_string(path).ok())
        .and_then(|text| credential_name_from(&text))
        .unwrap_or_else(|| DEFAULT_CREDENTIAL.to_owned())
}

fn legacy_config_path() -> Option<PathBuf> {
    std::env::var_os("HOME")
        .filter(|value| !value.is_empty())
        .map(|home| PathBuf::from(home).join(".config/arc/arc.toml"))
}

#[derive(Debug, Default, Deserialize)]
struct LegacyConfig {
    #[serde(default)]
    models: BTreeMap<String, LegacyEntry>,
    #[serde(default)]
    roles: LegacyRoles,
}

#[derive(Debug, Default, Deserialize)]
struct LegacyRoles {
    assistant: Option<LegacyEntry>,
    executor: Option<LegacyEntry>,
    archivist: Option<LegacyEntry>,
}

#[derive(Debug, Default, Deserialize)]
struct LegacyEntry {
    provider: Option<String>,
    key: Option<String>,
    #[serde(default)]
    choices: Vec<String>,
}

fn credential_name_from(text: &str) -> Option<String> {
    let legacy: LegacyConfig = toml::from_str(text).ok()?;
    let inline = [
        legacy.roles.assistant.as_ref(),
        legacy.roles.executor.as_ref(),
        legacy.roles.archivist.as_ref(),
    ];
    if let Some(name) = inline.into_iter().flatten().find_map(codex_key) {
        return Some(name.to_owned());
    }
    for role in inline.into_iter().flatten() {
        for choice in &role.choices {
            if let Some(name) = legacy.models.get(choice).and_then(codex_key) {
                return Some(name.to_owned());
            }
        }
    }
    legacy
        .models
        .values()
        .find_map(codex_key)
        .map(str::to_owned)
}

fn codex_key(entry: &LegacyEntry) -> Option<&str> {
    if entry.provider.as_deref() != Some("codex") {
        return None;
    }
    entry.key.as_deref().filter(|key| !key.is_empty())
}

pub async fn codex(_config: &Config, dirs: &DataDirs) -> Result<()> {
    dirs.create()
        .with_context(|| format!("preparing {}", dirs.root().display()))?;
    let secrets = Secrets::new(dirs.secrets());
    let name = credential_name();
    let http = reqwest::Client::new();

    let device = request_device_code(&http, DEFAULT_AUTH_ENDPOINT)
        .await
        .context("requesting a device code")?;
    println!("Open {} and enter the code:", device.verification_url);
    println!();
    println!("    {}", device.user_code);
    println!();
    println!(
        "Waiting for approval (the code expires in {} minutes)...",
        DEVICE_CODE_TIMEOUT.as_secs() / 60
    );

    let credential = wait_for_device_approval(&http, DEFAULT_AUTH_ENDPOINT, &device, timeout())
        .await
        .context("waiting for the device code to be approved")?;
    secrets
        .write(&name, &credential.to_json())
        .with_context(|| format!("saving the credential as `{name}`"))?;
    println!(
        "Signed in. Credential saved to {}; restart arcd to use it.",
        secrets.path(&name).display()
    );
    Ok(())
}

fn timeout() -> Duration {
    DEVICE_CODE_TIMEOUT
}

#[cfg(test)]
mod tests {
    use super::credential_name_from;

    #[test]
    fn the_old_credential_name_comes_from_codex_entries_only() {
        assert_eq!(credential_name_from(""), None);

        let text = r#"
[roles.assistant]
choices = ["deepseek", "sol"]

[roles.executor]
choices = ["deepseek"]

[models.deepseek]
provider = "openai_compat"
model = "deepseek-v4.1-flash"
endpoint = "https://opencode.ai/zen/go"
key = "opencode-go"

[models.sol]
provider = "codex"
model = "gpt-6.1-sol"
key = "plan"
"#;
        assert_eq!(credential_name_from(text).as_deref(), Some("plan"));
    }

    #[test]
    fn an_inline_codex_role_key_still_names_the_credential() {
        let text = r#"
[roles.executor]
provider = "codex"
model = "gpt-5.5"
key = "chatgpt-pro"
"#;
        assert_eq!(credential_name_from(text).as_deref(), Some("chatgpt-pro"));

        let text = r#"
[models.sol]
provider = "codex"
model = "gpt-5.6-sol"
key = "code-plan"
"#;
        assert_eq!(credential_name_from(text).as_deref(), Some("code-plan"));
    }
}
