use std::{env, net::SocketAddr, path::PathBuf};

use anyhow::{Context, Result, ensure};
use reqwest::Url;

pub struct Config {
    pub bind: SocketAddr,
    pub database: String,
    pub root: PathBuf,
    pub max_upload: i64,
    pub chat: Model,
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

impl Model {
    fn load(prefix: &str, default_model: &str) -> Result<Self> {
        Ok(Self {
            base: endpoint(&format!("{prefix}_BASE_URL"), "http://127.0.0.1:11434/v1")?,
            key: secret(&format!("{prefix}_API_KEY")),
            model: setting(&format!("{prefix}_MODEL"), default_model),
        })
    }
}

impl Config {
    pub fn load() -> Result<Self> {
        let collection = setting("QDRANT_COLLECTION", "storage_chunks");
        ensure!(
            !collection.is_empty()
                && collection
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-')),
            "invalid QDRANT_COLLECTION"
        );
        let max_upload = setting("MAX_UPLOAD_BYTES", "10737418240")
            .parse()
            .context("invalid MAX_UPLOAD_BYTES")?;
        ensure!(max_upload > 0, "MAX_UPLOAD_BYTES must be positive");
        Ok(Self {
            bind: setting("BIND_ADDR", "127.0.0.1:3000")
                .parse()
                .context("invalid BIND_ADDR")?,
            database: env::var("DATABASE_URL")
                .context("set DATABASE_URL to a PostgreSQL database")?,
            root: setting("STORAGE_ROOT", "data").into(),
            max_upload,
            chat: Model::load("CHAT", "qwen2.5:3b")?,
            embeddings: Model::load("EMBEDDING", "nomic-embed-text")?,
            qdrant: endpoint("QDRANT_URL", "http://127.0.0.1:6333")?,
            qdrant_key: secret("QDRANT_API_KEY"),
            collection,
        })
    }
}
