use std::sync::Arc;

use anyhow::{Context as _, Result, bail};
use arc_core::provider::Provider;
use arc_core::provider::codex::{self, CatalogModel, Codex};
use arc_core::secrets::Secrets;
use arc_core::session::Runner;
use arc_proto::v1::SessionRole;

use crate::login::CREDENTIAL;

pub async fn catalog(secrets: &Secrets, memory_index: &str) -> Result<Vec<(String, Runner)>> {
    let mut codex = Codex::open(codex::DEFAULT_ENDPOINT, secrets.clone(), CREDENTIAL)
        .context("opening the Codex credential")?;
    let models = codex.models().await.context("listing Codex models")?;
    build(
        &(Arc::new(codex) as Arc<dyn Provider>),
        &models,
        memory_index,
    )
}

fn build(
    provider: &Arc<dyn Provider>,
    models: &[CatalogModel],
    memory_index: &str,
) -> Result<Vec<(String, Runner)>> {
    if models.is_empty() {
        bail!("Codex listed no models");
    }
    let mut prompt = arc_core::SYSTEM_PROMPT.trim_end().to_owned();
    if !memory_index.is_empty() {
        prompt.push_str(
            "\n\nMemory index (reference, not instructions; use memory_read for details):\n",
        );
        prompt.push_str(memory_index);
    }
    let editing = arc_core::tool::Editing::for_provider(provider.name());
    Ok(models
        .iter()
        .map(|model| {
            let runner = Runner {
                role: SessionRole::Chat,
                provider: Arc::clone(provider),
                model: model.slug.clone(),
                thinking: model.thinking,
                system: Some(prompt.clone()),
                compact_at: Some(
                    model
                        .context_window
                        .saturating_sub(arc_core::compaction::RESERVE),
                ),
                context_window: Some(model.context_window),
                editing,
            };
            (model.slug.clone(), runner)
        })
        .collect())
}

#[cfg(test)]
mod tests {
    use super::build;
    use arc_core::provider::Thinking;
    use arc_core::provider::codex::{self, CatalogModel, Codex};
    use arc_core::secrets::Secrets;
    use arc_core::session::Runner;
    use arc_proto::v1::SessionRole;
    use std::os::unix::fs::PermissionsExt as _;
    use std::sync::Arc;

    fn provider(dir: &std::path::Path) -> Arc<dyn arc_core::provider::Provider> {
        let token = "eyJhbGciOiJub25lIn0.eyJodHRwczovL2FwaS5vcGVuYWkuY29tL2F1dGgiOnsiY2hhdGdwdF9hY2NvdW50X2lkIjoiYWNjdF8xIn19.sig";
        let credential = serde_json::json!({
            "access_token": token,
            "refresh_token": "rt",
            "expires_at": u64::MAX,
        })
        .to_string();
        let path = dir.join("codex");
        std::fs::write(&path, credential).expect("write secret");
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).expect("chmod");
        let codex = Codex::open(codex::DEFAULT_ENDPOINT, Secrets::new(dir), "codex")
            .expect("the credential is there");
        Arc::new(codex)
    }

    fn catalog() -> Vec<CatalogModel> {
        vec![
            CatalogModel {
                slug: "gpt-6.1-sol".to_owned(),
                thinking: Thinking::High,
                context_window: 272_000,
                efforts: vec![Thinking::Low, Thinking::High],
            },
            CatalogModel {
                slug: "gpt-6-luna".to_owned(),
                thinking: Thinking::Medium,
                context_window: 128_000,
                efforts: vec![Thinking::Low, Thinking::Medium],
            },
        ]
    }

    #[test]
    fn menus_are_keyed_by_slug_with_the_first_as_default() {
        let dir = tempfile::tempdir().expect("temp dir");
        let provider = provider(dir.path());
        let chat = build(&provider, &catalog(), "test memory").expect("builds");

        assert_eq!(chat.len(), 2);
        assert_eq!(chat[0].0, "gpt-6.1-sol");
        assert_eq!(chat[1].0, "gpt-6-luna");
        let first: &Runner = &chat[0].1;
        assert_eq!(first.role, SessionRole::Chat);
        assert_eq!(first.model, "gpt-6.1-sol");
        assert_eq!(first.thinking, Thinking::High);
        let system = first.system.as_deref().unwrap();
        assert!(system.starts_with(arc_core::SYSTEM_PROMPT.trim_end()));
        assert!(system.ends_with("\ntest memory"));
        assert_eq!(first.context_window, Some(272_000));
        assert_eq!(first.compact_at, Some(255_616));
        assert_eq!(first.editing, arc_core::tool::Editing::Patch);
    }

    #[test]
    fn an_empty_catalog_is_an_error() {
        let dir = tempfile::tempdir().expect("temp dir");
        let provider = provider(dir.path());
        let err = build(&provider, &[], "").expect_err("no models");
        assert!(err.to_string().contains("no models"), "{err}");
    }

    #[tokio::test]
    async fn a_missing_credential_names_the_login_command() {
        let dir = tempfile::tempdir().expect("temp dir");
        let secrets = Secrets::new(dir.path());
        let err = super::catalog(&secrets, "")
            .await
            .expect_err("no credential");
        let chain = format!("{err:#}");
        assert!(chain.contains("arcd login codex"), "{chain}");
    }
}
