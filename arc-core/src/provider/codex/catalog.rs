use std::time::Duration;

use reqwest::StatusCode;
use serde::Deserialize;

use super::{ACCOUNT_HEADER, Codex, Error, Thinking, failure};

#[derive(Clone, Debug)]
pub struct CatalogModel {
    pub slug: String,
    pub thinking: Thinking,
    pub context_window: u32,
    pub efforts: Vec<Thinking>,
}

#[derive(Deserialize)]
struct Catalog {
    models: Vec<Model>,
}

#[derive(Deserialize)]
struct Model {
    slug: String,
    visibility: String,
    #[serde(default)]
    priority: i32,
    context_window: Option<u32>,
    default_reasoning_level: Option<String>,
    #[serde(default)]
    supported_reasoning_levels: Vec<Level>,
}

#[derive(Deserialize)]
struct Level {
    effort: String,
}

impl Codex {
    async fn fetch_models(&self) -> Result<reqwest::Response, Error> {
        let (token, account) = self.tokens.bearer().await?;
        Ok(self
            .http
            .get(format!(
                "{}/codex/models?client_version={}",
                self.endpoint,
                crate::VERSION
            ))
            .bearer_auth(token)
            .header(ACCOUNT_HEADER, account)
            .header("originator", "arc")
            .header("user-agent", format!("arc/{}", crate::VERSION))
            .timeout(Duration::from_secs(20))
            .send()
            .await?)
    }

    #[tracing::instrument(name = "codex.models", skip_all)]
    pub async fn models(&mut self) -> Result<Vec<CatalogModel>, Error> {
        let mut response = self.fetch_models().await?;
        if response.status() == StatusCode::UNAUTHORIZED {
            self.tokens.refresh().await?;
            response = self.fetch_models().await?;
        }
        if !response.status().is_success() {
            return Err(failure(response).await);
        }
        let Catalog { mut models } = response.json().await?;
        let received = models.len();
        models.retain(|m| m.visibility == "list" && !m.slug.is_empty());
        let listed = models.len();
        models.sort_by_key(|m| m.priority);
        self.catalog = models
            .into_iter()
            .filter_map(|m| {
                Some(CatalogModel {
                    slug: m.slug,
                    thinking: m
                        .default_reasoning_level
                        .as_deref()
                        .and_then(Thinking::from_label)
                        .unwrap_or_default(),
                    context_window: m.context_window.filter(|n| *n > 0)?,
                    efforts: m
                        .supported_reasoning_levels
                        .iter()
                        .filter_map(|level| Thinking::from_label(&level.effort))
                        .collect(),
                })
            })
            .collect();
        if self.catalog.is_empty() {
            return Err(Error::EmptyCatalog { received, listed });
        }
        Ok(self.catalog.clone())
    }
}
