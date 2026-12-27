mod clone;
mod paging;

use anyhow::{Result, ensure};
use reqwest::{Client, Method, RequestBuilder, StatusCode};
use serde::{Deserialize, Serialize};
use serde_json::json;
use tokio::sync::OnceCell;
use uuid::Uuid;

pub(super) const VERSION_BATCH: usize = 4096;

pub(crate) struct Vectors {
    http: Client,
    url: String,
    key: Option<String>,
    dimension: OnceCell<usize>,
}

#[derive(Deserialize)]
pub(super) struct Scored {
    pub id: Uuid,
    pub score: f32,
}

impl Vectors {
    pub fn new(http: Client, base: String, collection: String, key: Option<String>) -> Self {
        Self {
            http,
            url: format!("{base}/collections/{collection}"),
            key,
            dimension: OnceCell::new(),
        }
    }

    fn request(&self, method: Method, path: &str) -> RequestBuilder {
        let request = self.http.request(method, format!("{}{path}", self.url));
        match &self.key {
            Some(key) => request.header("api-key", key),
            None => request,
        }
    }

    async fn initialize(&self, dimension: usize) -> Result<usize> {
        let response = self.request(Method::GET, "").send().await?;
        if response.status() == StatusCode::NOT_FOUND {
            let response = self
                .request(Method::PUT, "")
                .json(&json!({
                    "vectors": {"size": dimension, "distance": "Cosine"}
                }))
                .send()
                .await?;
            if response.status() != StatusCode::CONFLICT {
                response.error_for_status()?;
            }
        } else {
            let metadata: serde_json::Value = response.error_for_status()?.json().await?;
            let vectors = &metadata["result"]["config"]["params"]["vectors"];
            ensure!(
                vectors["size"] == dimension && vectors["distance"] == "Cosine",
                "Qdrant collection does not match embedding model"
            );
        }
        for field in ["file", "version"] {
            self.request(Method::PUT, "/index?wait=true")
                .json(&json!({"field_name": field, "field_schema": "keyword"}))
                .send()
                .await?
                .error_for_status()?;
        }
        Ok(dimension)
    }

    pub async fn clear(&self, file: Uuid) -> Result<()> {
        let response = self
            .request(Method::POST, "/points/delete?wait=true")
            .json(&json!({"filter":{"must":[{"key":"file", "match":{"value":file}}]}}))
            .send()
            .await?;
        if response.status() != StatusCode::NOT_FOUND {
            response.error_for_status()?;
        }
        Ok(())
    }

    pub async fn store(
        &self,
        file: Uuid,
        version: Uuid,
        ids: &[Uuid],
        vectors: Vec<Vec<f32>>,
    ) -> Result<()> {
        #[derive(Serialize)]
        struct Payload {
            file: Uuid,
            version: Uuid,
        }
        #[derive(Serialize)]
        struct Batch<'a> {
            ids: &'a [Uuid],
            vectors: Vec<Vec<f32>>,
            payloads: Vec<Payload>,
        }
        #[derive(Serialize)]
        struct Request<'a> {
            batch: Batch<'a>,
        }

        let size = vectors[0].len();
        let dimension = self
            .dimension
            .get_or_try_init(|| self.initialize(size))
            .await?;
        ensure!(*dimension == size, "embedding dimension changed");
        let payloads = ids.iter().map(|_| Payload { file, version }).collect();
        self.request(Method::PUT, "/points?wait=true")
            .json(&Request {
                batch: Batch {
                    ids,
                    vectors,
                    payloads,
                },
            })
            .send()
            .await?
            .error_for_status()?;
        Ok(())
    }

    pub(super) async fn query(
        &self,
        vector: &[f32],
        versions: &[Uuid],
        limit: usize,
    ) -> Result<Vec<Scored>> {
        #[derive(Deserialize)]
        struct ResultSet {
            points: Vec<Scored>,
        }
        #[derive(Deserialize)]
        struct Response {
            result: ResultSet,
        }

        // Bound each allow-list and merge the best scores across batches. An
        // empty permission set must never become an unfiltered Qdrant request.
        let mut hits = Vec::new();
        for allowed in versions.chunks(VERSION_BATCH) {
            let response: Response = self
                .request(Method::POST, "/points/query")
                .json(&json!({
                    "query": vector, "limit": limit, "with_payload": false,
                    "filter": {"must":[{"key":"version", "match":{"any":allowed}}]}
                }))
                .send()
                .await?
                .error_for_status()?
                .json()
                .await?;
            hits.extend(response.result.points);
            if hits.len() > limit {
                hits.sort_unstable_by(|a, b| b.score.total_cmp(&a.score));
                hits.truncate(limit);
            }
        }
        Ok(hits)
    }
}
