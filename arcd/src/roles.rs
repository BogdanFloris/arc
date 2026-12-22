use std::collections::BTreeMap;
use std::sync::Arc;

use anyhow::{Context as _, Result, bail};
use arc_core::provider::Provider;
use arc_core::provider::codex::{self, CatalogModel, Codex};
use arc_core::secrets::Secrets;
use arc_core::session::Runner;
use arc_proto::v1::SessionRole;

use crate::config::Config;

const COMPACT_FRACTION: f64 = 0.9;

#[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
fn compact_at_for(context_window: u32, fraction: f64) -> u32 {
    (f64::from(context_window) * fraction).round() as u32
}

/// Codex's discovered models, keyed by slug, for the assistant and compaction.
pub async fn menus(
    _config: &Config,
    secrets: &Secrets,
    identity: Option<String>,
) -> Result<BTreeMap<SessionRole, Vec<(String, Runner)>>> {
    let credential = crate::login::credential_name();
    let (provider, catalog) = load(secrets, &credential).await?;
    build(&provider, &catalog, identity.as_deref())
}

async fn load(
    secrets: &Secrets,
    credential: &str,
) -> Result<(Arc<dyn Provider>, Vec<CatalogModel>)> {
    let mut codex = Codex::open(codex::DEFAULT_ENDPOINT, secrets.clone(), credential)
        .with_context(|| format!("opening the Codex credential `{credential}`"))?;
    let models = codex.models().await.context("listing Codex models")?;
    Ok((Arc::new(codex) as Arc<dyn Provider>, models))
}

fn build(
    provider: &Arc<dyn Provider>,
    catalog: &[CatalogModel],
    identity: Option<&str>,
) -> Result<BTreeMap<SessionRole, Vec<(String, Runner)>>> {
    if catalog.is_empty() {
        bail!("Codex listed no models");
    }
    let editing = arc_core::tool::Editing::for_provider(provider.name());
    let runner =
        |role: SessionRole, model: &CatalogModel, system: Option<String>| -> (String, Runner) {
            let name = model.slug.clone();
            let runner = Runner {
                role,
                provider: Arc::clone(provider),
                model: model.slug.clone(),
                thinking: model.thinking,
                system,
                compact_at: Some(compact_at_for(model.context_window, COMPACT_FRACTION)),
                context_window: Some(model.context_window),
                editing,
            };
            (name, runner)
        };
    let chat = catalog
        .iter()
        .map(|model| runner(SessionRole::Chat, model, identity.map(str::to_owned)))
        .collect();
    let archivist = catalog
        .iter()
        .map(|model| runner(SessionRole::Archivist, model, None))
        .collect();
    Ok(BTreeMap::from([
        (SessionRole::Chat, chat),
        (SessionRole::Archivist, archivist),
    ]))
}

#[cfg(test)]
mod tests {
    use super::{build, compact_at_for, load};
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
        let menus = build(&provider, &catalog(), Some("You are ARC.\n")).expect("builds");

        assert!(!menus.contains_key(&SessionRole::Executor));
        let chat = &menus[&SessionRole::Chat];
        assert_eq!(chat[0].0, "gpt-6.1-sol");
        assert_eq!(chat[1].0, "gpt-6-luna");
        let first: &Runner = &chat[0].1;
        assert_eq!(first.role, SessionRole::Chat);
        assert_eq!(first.model, "gpt-6.1-sol");
        assert_eq!(first.thinking, Thinking::High);
        assert_eq!(first.system.as_deref(), Some("You are ARC.\n"));
        assert_eq!(first.context_window, Some(272_000));
        assert_eq!(first.compact_at, Some(244_800));
        assert_eq!(first.editing, arc_core::tool::Editing::Patch);

        let archivist = &menus[&SessionRole::Archivist];
        assert_eq!(archivist[0].0, "gpt-6.1-sol");
        assert_eq!(archivist[0].1.role, SessionRole::Archivist);
        assert_eq!(archivist[0].1.system, None);
        assert!(Arc::ptr_eq(&first.provider, &archivist[0].1.provider));
        assert_eq!(compact_at_for(100_000, 0.9), 90_000);
    }

    #[test]
    fn an_empty_catalog_is_an_error() {
        let dir = tempfile::tempdir().expect("temp dir");
        let provider = provider(dir.path());
        let err = build(&provider, &[], None).expect_err("no models");
        assert!(err.to_string().contains("no models"), "{err}");
    }

    #[tokio::test]
    async fn a_missing_credential_names_the_login_command() {
        let dir = tempfile::tempdir().expect("temp dir");
        let secrets = Secrets::new(dir.path());
        let err = load(&secrets, "codex").await.expect_err("no credential");
        let chain = format!("{err:#}");
        assert!(chain.contains("arcd login codex"), "{chain}");
    }
}
