use std::{env, net::SocketAddr, path::PathBuf};

use anyhow::{Context, Result, ensure};
use reqwest::Url;

use crate::storage::MetadataMode;

pub struct Config {
    pub bind: SocketAddr,
    pub public_link_base: Option<String>,
    pub public_link_bind: SocketAddr,
    pub database: String,
    pub root: PathBuf,
    pub storage_metadata: MetadataMode,
    pub max_upload: i64,
    pub jwt_secret: String,
    pub ai: Option<AiConfig>,
}

pub struct AiConfig {
    pub chat: Model,
    pub chat_context_tokens: usize,
    pub embeddings: Model,
    pub qdrant: String,
    pub qdrant_key: Option<String>,
    pub collection: String,
}

pub struct Model {
    pub base: String,
    pub key: Option<String>,
    pub model: String,
}

fn setting(key: &str, default: &str) -> String {
    env::var(key).unwrap_or_else(|_| default.into())
}

fn secret(key: &str) -> Option<String> {
    env::var(key).ok().filter(|v| !v.is_empty())
}

fn endpoint(key: &str, default: &str) -> Result<String> {
    let value = setting(key, default);
    let url = Url::parse(&value).with_context(|| format!("invalid {key}"))?;
    ensure!(
        matches!(url.scheme(), "http" | "https")
            && url.host().is_some()
            && url.username().is_empty()
            && url.password().is_none()
            && url.query().is_none()
            && url.fragment().is_none(),
        "invalid {key}"
    );
    Ok(value.trim_end_matches('/').to_owned())
}

fn link_origin(value: String) -> Result<String> {
    let url = Url::parse(&value).context("invalid PUBLIC_LINK_BASE_URL")?;
    ensure!(
        url.scheme() == "https"
            && url.host().is_some()
            && url.username().is_empty()
            && url.password().is_none()
            && url.query().is_none()
            && url.fragment().is_none()
            && url.path() == "/",
        "PUBLIC_LINK_BASE_URL must be an HTTPS origin"
    );
    Ok(url.origin().ascii_serialization())
}

impl Model {
    fn load(prefix: &str, default_model: &str) -> Result<Self> {
        Ok(Self {
            base: endpoint(&format!("{prefix}_BASE_URL"), "http://127.0.0.1:11434/v1")?,
            key: secret(&format!("{prefix}_API_KEY")),
            model: setting(&format!("{prefix}_MODEL"), default_model),
        })
    }
}

impl AiConfig {
    fn load() -> Result<Self> {
        let collection = setting("QDRANT_COLLECTION", "storage_chunks");
        ensure!(
            !collection.is_empty()
                && collection
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-')),
            "invalid QDRANT_COLLECTION"
        );
        let chat_context_tokens = setting("CHAT_CONTEXT_TOKENS", "8192")
            .parse()
            .context("invalid CHAT_CONTEXT_TOKENS")?;
        ensure!(
            chat_context_tokens >= 1024,
            "CHAT_CONTEXT_TOKENS must be at least 1024"
        );
        Ok(Self {
            chat: Model::load("CHAT", "qwen2.5:3b")?,
            chat_context_tokens,
            embeddings: Model::load("EMBEDDING", "nomic-embed-text")?,
            qdrant: endpoint("QDRANT_URL", "http://127.0.0.1:6333")?,
            qdrant_key: secret("QDRANT_API_KEY"),
            collection,
        })
    }
}

impl Config {
    pub fn load() -> Result<Self> {
        let ai_enabled: bool = setting("AI_ENABLED", "true")
            .parse()
            .context("AI_ENABLED must be true or false")?;
        let max_upload = setting("MAX_UPLOAD_BYTES", "10737418240")
            .parse()
            .context("invalid MAX_UPLOAD_BYTES")?;
        ensure!(max_upload > 0, "MAX_UPLOAD_BYTES must be positive");
        let storage_metadata = match setting("STORAGE_METADATA", "postgres").as_str() {
            "postgres" => MetadataMode::Postgres,
            "json" => MetadataMode::Json,
            _ => anyhow::bail!("STORAGE_METADATA must be postgres or json"),
        };
        Ok(Self {
            public_link_base: secret("PUBLIC_LINK_BASE_URL")
                .map(link_origin)
                .transpose()?,
            public_link_bind: setting("PUBLIC_LINK_BIND_ADDR", "127.0.0.1:3001")
                .parse()
                .context("invalid PUBLIC_LINK_BIND_ADDR")?,
            bind: setting("BIND_ADDR", "127.0.0.1:3000")
                .parse()
                .context("invalid BIND_ADDR")?,
            database: env::var("DATABASE_URL")
                .context("set DATABASE_URL to a PostgreSQL database")?,
            root: setting("STORAGE_ROOT", "data").into(),
            storage_metadata,
            max_upload,
            jwt_secret: env::var("JWT_SECRET")
                .context("set JWT_SECRET to a private random secret")?,
            ai: ai_enabled.then(AiConfig::load).transpose()?,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn public_links_require_dedicated_https_origin() {
        assert_eq!(
            link_origin("https://downloads.test:444/".into()).unwrap(),
            "https://downloads.test:444"
        );
        for bad in [
            "http://downloads.test",
            "https://user:pass@downloads.test",
            "https://downloads.test/subpath",
            "https://downloads.test/?key=x",
            "https://downloads.test/#fragment",
            "downloads.test",
        ] {
            assert!(link_origin(bad.into()).is_err());
        }
    }
}
