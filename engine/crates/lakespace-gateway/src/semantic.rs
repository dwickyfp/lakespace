//! The app owns the active version and visibility. The gateway resolves current
//! catalog identities and authorizes every source under the executing role.
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use datafusion::common::TableReference;
use lakespace_sql::error::{ErrorCode, LakeSpaceError, Result};
use lakespace_sql::plan::semantic::{SemanticModel, SemanticResolver};

use crate::ai_functions::TOKEN_HEADER;
use crate::config::SemanticViewsConfig;
use crate::iceberg_source::IcebergDdl;

pub(crate) struct AppSemanticResolver {
    client: reqwest::Client,
    url: String,
    token: zeroize::Zeroizing<String>,
    ddl: Arc<IcebergDdl>,
}

fn unavailable() -> LakeSpaceError {
    LakeSpaceError::new(
        ErrorCode::StorageUnavailable,
        "semantic metadata is unavailable",
    )
}

pub(crate) fn source(name: &str) -> Option<TableReference> {
    let mut parts = name.split('.');
    let (db, schema, table) = (parts.next()?, parts.next()?, parts.next()?);
    if parts.next().is_some()
        || ![db, schema, table].iter().all(|s| {
            s.len() <= 128
                && matches!(s.as_bytes().first(), Some(b'a'..=b'z' | b'_'))
                && s.bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
        })
    {
        return None;
    }
    Some(TableReference::full(db, schema, table))
}

impl AppSemanticResolver {
    pub(crate) fn open(
        config: &SemanticViewsConfig,
        ddl: Arc<IcebergDdl>,
    ) -> std::result::Result<Self, String> {
        let token = config
            .token
            .read()
            .map_err(|e| format!("semantic_views token: {e}"))?;
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(10))
            .connect_timeout(Duration::from_secs(3))
            .redirect(reqwest::redirect::Policy::none())
            .no_proxy()
            .build()
            .map_err(|_| "semantic_views: could not build HTTP client".to_owned())?;
        Ok(Self {
            client,
            url: format!(
                "{}/api/v1/internal/semantic-views/resolve",
                config.endpoint.trim_end_matches('/')
            ),
            token,
            ddl,
        })
    }
}

#[async_trait]
impl SemanticResolver for AppSemanticResolver {
    async fn resolve(
        &self,
        user: &str,
        role: &str,
        database: &str,
        schema: &str,
        name: &str,
    ) -> Result<SemanticModel> {
        let mut response = self.client.post(&self.url)
            .header(TOKEN_HEADER,self.token.as_str())
            .json(&serde_json::json!({"user":user,"role":role,"database":database,"schema":schema,"name":name}))
            .send().await.map_err(|_| unavailable())?;
        match response.status().as_u16() {
            200 => {}
            404 | 409 | 422 => {
                return Err(LakeSpaceError::new(
                    ErrorCode::ObjectNotFound,
                    "semantic view is unavailable",
                )
                .with_hint("publish the active model with verified source bindings"));
            }
            403 => {
                return Err(LakeSpaceError::new(
                    ErrorCode::PermissionDenied,
                    "semantic view access denied",
                ));
            }
            _ => return Err(unavailable()),
        }
        let mut bytes = vec![];
        while let Some(chunk) = response.chunk().await.map_err(|_| unavailable())? {
            if bytes.len() + chunk.len() > 2 * 1024 * 1024 {
                return Err(unavailable());
            }
            bytes.extend_from_slice(&chunk);
        }
        let mut model: SemanticModel = serde_json::from_slice(&bytes).map_err(|_| unavailable())?;
        if model.datasets.is_empty() || model.datasets.len() > 256 {
            return Err(unavailable());
        }
        for dataset in &mut model.datasets {
            let original = source(&dataset.source).ok_or_else(unavailable)?;
            dataset.source = self
                .ddl
                .semantic_source(&original, &dataset.object_id)
                .await?;
        }
        Ok(model)
    }
}
