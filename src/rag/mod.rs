mod chat;
mod index;
mod inference;
mod scoped;
mod v2;
mod vectors;

use axum::{Json, Router, extract::State, routing::post};
use rig::providers::openai::wire;
use serde::{Deserialize, Serialize};
use sqlx::{FromRow, PgExecutor};
use uuid::Uuid;

use crate::{
    auth::User,
    error::{Result, ServiceError as Error},
    state::Shared,
};
pub use index::worker;
use inference::Turn;
pub(crate) use v2::expire_cursors;
use vectors::Vectors;

pub struct Rag {
    embeddings: rig::Model<wire::Embeddings>,
    chat: rig::Model<wire::Chat>,
    chat_context_tokens: usize,
    pub(crate) vectors: Vectors,
}

pub fn routes() -> Router<Shared> {
    Router::new()
        .route("/search", post(search))
        .route("/search/scoped", post(scoped::search))
        .route("/chat", post(chat))
        .route("/v2/search", post(v2::search))
        .route("/v2/chat", post(chat::chat))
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

async fn versions<'e>(
    pool: impl PgExecutor<'e>,
    user: Uuid,
    file: Option<Uuid>,
) -> Result<Vec<Uuid>> {
    if let Some(id) = file {
        let version: Option<Uuid> = sqlx::query_scalar(
            "SELECT CASE WHEN complete AND index_status = 'ready' THEN index_version END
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
        "SELECT index_version FROM visible_nodes($1) WHERE kind='file' AND complete
         AND index_status = 'ready' AND index_version IS NOT NULL",
    )
    .bind(user)
    .fetch_all(pool)
    .await?)
}

fn validate_query(query: &str) -> Result<()> {
    if query.trim().is_empty() || query.len() > 4096 {
        return Err(Error::Invalid("expected a question of 1-4096 bytes"));
    }
    Ok(())
}

fn validate(query: &str, limit: usize) -> Result<()> {
    if !(1..=20).contains(&limit) || validate_query(query).is_err() {
        return Err(Error::Invalid(
            "expected a question of 1-4096 bytes and limit 1-20",
        ));
    }
    Ok(())
}

async fn rank(
    rag: &Rag,
    query: &str,
    allowed: &[Uuid],
    limit: usize,
) -> Result<(Vec<Uuid>, Vec<f32>)> {
    let vector = rag.embed(&[query]).await.map_err(Error::Provider)?;
    let points = rag
        .vectors
        .query(&vector[0], allowed, limit)
        .await
        .map_err(Error::Provider)?;
    Ok(points.into_iter().map(|p| (p.id, p.score)).unzip())
}

async fn retrieve(state: &Shared, user: Uuid, query: &Query) -> Result<Vec<Hit>> {
    let rag = state.rag()?;
    let limit = query.limit.unwrap_or(5);
    validate(&query.query, limit)?;
    let allowed = versions(&state.pool, user, query.file_id).await?;
    if allowed.is_empty() {
        return Ok(Vec::new());
    }
    let (ids, scores) = rank(rag, &query.query, &allowed, limit).await?;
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

fn validate_history(history: &[Turn]) -> Result<()> {
    if history.len() > 8
        || history
            .iter()
            .any(|turn| turn.question.len() + turn.answer.len() > 4096)
    {
        return Err(Error::Invalid("maximum 8 history turns of 4096 bytes each"));
    }
    Ok(())
}

async fn recheck(state: &Shared, user: Uuid, sources: &[Hit]) -> Result<()> {
    if !sources.is_empty() {
        // If a grant was revoked while inference was running, do not release
        // either the generated answer or its now-inaccessible context.
        let versions: Vec<_> = sources.iter().map(|hit| hit.version).collect();
        let revoked: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT unnest($2::uuid[]) EXCEPT
            SELECT index_version FROM visible_nodes($1) WHERE index_status = 'ready')",
        )
        .bind(user)
        .bind(&versions)
        .fetch_one(&state.pool)
        .await?;
        if revoked {
            return Err(Error::NotFound);
        }
    }
    Ok(())
}

async fn chat(
    State(state): State<Shared>,
    user: User,
    Json(input): Json<Chat>,
) -> Result<Json<Reply>> {
    let rag = state.rag()?;
    validate_history(&input.history)?;
    let sources = retrieve(&state, user.id, &input.query).await?;
    let answer = rag
        .answer(&input.query.query, input.history, &sources)
        .await
        .map_err(Error::Provider)?;
    recheck(&state, user.id, &sources).await?;
    Ok(Json(Reply { answer, sources }))
}
