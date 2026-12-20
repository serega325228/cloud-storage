mod index;
mod inference;
mod vectors;

use std::time::Duration;

use axum::{Json, Router, extract::State, routing::post};
use reqwest::{Client, redirect::Policy};
use serde::{Deserialize, Serialize};
use sqlx::{FromRow, PgPool};
use uuid::Uuid;

use crate::{
    auth::User,
    config::Model,
    error::{Result, ServiceError as Error},
    state::Shared,
};
pub use index::worker;
use inference::Turn;
use vectors::Vectors;

pub struct Rag {
    http: Client,
    embeddings: Model,
    chat: Model,
    vectors: Vectors,
}

impl Rag {
    pub fn new(
        embeddings: Model,
        chat: Model,
        qdrant: String,
        collection: String,
        key: Option<String>,
    ) -> anyhow::Result<Self> {
        let http = Client::builder()
            .connect_timeout(Duration::from_secs(5))
            .timeout(Duration::from_secs(120))
            .redirect(Policy::none())
            .build()?;
        let vectors = Vectors::new(http.clone(), qdrant, collection, key);
        Ok(Self {
            http,
            embeddings,
            chat,
            vectors,
        })
    }
}

pub fn routes() -> Router<Shared> {
    Router::new()
        .route("/search", post(search))
        .route("/chat", post(chat))
}

#[derive(Deserialize)]
struct Query {
    query: String,
    file_id: Option<Uuid>,
    limit: Option<usize>,
}

#[derive(FromRow, Serialize)]
struct Hit {
    file_id: Uuid,
    name: String,
    text: String,
    score: f32,
    #[serde(skip)]
    version: Uuid,
}

#[derive(Deserialize)]
struct Chat {
    #[serde(flatten)]
    query: Query,
    #[serde(default)]
    history: Vec<Turn>,
}

#[derive(Serialize)]
struct Reply {
    answer: String,
    sources: Vec<Hit>,
}

async fn versions(pool: &PgPool, user: Uuid, file: Option<Uuid>) -> Result<Vec<Uuid>> {
    if let Some(id) = file {
        let version: Option<Uuid> = sqlx::query_scalar(
            "SELECT CASE WHEN index_status = 'ready' THEN index_version END
            FROM visible_nodes($1) WHERE id = $2 AND kind = 'file'",
        )
        .bind(user)
        .bind(id)
        .fetch_optional(pool)
        .await?
        .ok_or(Error::NotFound)?;
        return Ok(version.into_iter().collect());
    }
    Ok(sqlx::query_scalar(
        "SELECT index_version FROM visible_nodes($1) WHERE index_status = 'ready'",
    )
    .bind(user)
    .fetch_all(pool)
    .await?)
}

async fn retrieve(state: &Shared, user: Uuid, query: &Query) -> Result<Vec<Hit>> {
    let limit = query.limit.unwrap_or(5);
    if !(1..=20).contains(&limit) || query.query.trim().is_empty() || query.query.len() > 4096 {
        return Err(Error::Invalid(
            "expected a question of 1-4096 bytes and limit 1-20",
        ));
    }
    let allowed = versions(&state.pool, user, query.file_id).await?;
    if allowed.is_empty() {
        return Ok(Vec::new());
    }
    let rag = &state.rag;
    let vector = rag
        .embeddings
        .embed(&rag.http, &[&query.query])
        .await
        .map_err(Error::Provider)?;
    let points = rag
        .vectors
        .query(&vector[0], &allowed, limit)
        .await
        .map_err(Error::Provider)?;
    let (ids, scores): (Vec<_>, Vec<_>) = points.into_iter().map(|p| (p.id, p.score)).unzip();
    // The vector service never authorizes reads. Materialize text only after
    // checking the current ACL and generation, including after a slow query.
    Ok(sqlx::query_as(
        "SELECT n.id AS file_id, n.name, c.content AS text, h.score, c.version
        FROM unnest($2::uuid[], $3::real[]) WITH ORDINALITY AS h(point, score, position)
        JOIN file_chunks c ON c.id = h.point
        JOIN visible_nodes($1) n ON n.id = c.file_id AND n.index_version = c.version
        WHERE n.index_status = 'ready' AND ($4::uuid IS NULL OR n.id = $4) ORDER BY h.position",
    )
    .bind(user)
    .bind(&ids)
    .bind(&scores)
    .bind(query.file_id)
    .fetch_all(&state.pool)
    .await?)
}

async fn search(
    State(state): State<Shared>,
    user: User,
    Json(query): Json<Query>,
) -> Result<Json<Vec<Hit>>> {
    Ok(Json(retrieve(&state, user.id, &query).await?))
}

async fn chat(
    State(state): State<Shared>,
    user: User,
    Json(input): Json<Chat>,
) -> Result<Json<Reply>> {
    if input.history.len() > 8
        || input
            .history
            .iter()
            .any(|turn| turn.question.len() + turn.answer.len() > 4096)
    {
        return Err(Error::Invalid("maximum 8 history turns of 4096 bytes each"));
    }
    let sources = retrieve(&state, user.id, &input.query).await?;
    let rag = &state.rag;
    let answer = rag
        .chat
        .answer(&rag.http, &input.query.query, &input.history, &sources)
        .await
        .map_err(Error::Provider)?;
    if !sources.is_empty() {
        // If a grant was revoked while inference was running, do not release
        // either the generated answer or its now-inaccessible context.
        let versions: Vec<_> = sources.iter().map(|hit| hit.version).collect();
        let revoked: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT unnest($2::uuid[]) EXCEPT
            SELECT index_version FROM visible_nodes($1) WHERE index_status = 'ready')",
        )
        .bind(user.id)
        .bind(&versions)
        .fetch_one(&state.pool)
        .await?;
        if revoked {
            return Err(Error::NotFound);
        }
    }
    Ok(Json(Reply { answer, sources }))
}
