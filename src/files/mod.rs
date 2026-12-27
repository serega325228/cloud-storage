mod copies;
pub(crate) mod links;
mod models;
mod sharing;
mod transfer;

use axum::{
    Json, Router,
    extract::{Path, Query, State},
    http::StatusCode,
    routing::{delete, get, post},
};
use fileloft_core::chunk::ChunkOptions;
use serde::Deserialize;
use serde_json::{Value, json};
use sqlx::PgConnection;
use uuid::Uuid;

use crate::{
    auth::User,
    error::{Result, ServiceError as Error},
    extract,
    state::Shared,
};
pub(crate) use copies::worker as copy_worker;
pub(crate) use models::MAX_INDEX_BYTES;
use models::{Edit, NewFile, NewFolder, Node, NodeView, validate_index, validate_name};

pub fn routes() -> Router<Shared> {
    Router::new()
        .merge(copies::routes())
        .merge(links::owner_routes())
        .route("/folders", post(create_folder))
        .route("/files", post(create_file))
        .route("/files/index-method", get(index_method))
        .route(
            "/files/{id}/content",
            get(transfer::download)
                .head(transfer::head)
                .patch(transfer::patch),
        )
        .route("/files/{id}/index", post(queue_index))
        .route("/nodes", get(list))
        .route("/nodes/{id}", get(details).patch(edit).delete(remove))
        .route(
            "/nodes/{id}/shares",
            get(sharing::list).post(sharing::grant),
        )
        .route("/nodes/{id}/shares/{user_id}", delete(sharing::revoke))
}

#[derive(Deserialize)]
struct Suggestion {
    name: String,
}

async fn index_method(
    State(state): State<Shared>,
    _user: User,
    Query(query): Query<Suggestion>,
) -> Json<Value> {
    let method = state
        .rag
        .as_ref()
        .and_then(|_| extract::method(&query.name));
    Json(json!({"index_method": method}))
}

#[derive(Deserialize)]
struct Listing {
    parent_id: Option<Uuid>,
}

const READ_NODES: &str = include_str!("read_nodes.sql");

async fn list(
    State(state): State<Shared>,
    user: User,
    Query(query): Query<Listing>,
) -> Result<Json<Vec<NodeView>>> {
    let rows = sqlx::query_as(READ_NODES)
        .bind(user.id)
        .bind(None::<Uuid>)
        .bind(query.parent_id);
    let Some(parent) = query.parent_id else {
        return Ok(Json(rows.fetch_all(&state.pool).await?));
    };
    // Parent access and contents must agree even across a move or revocation.
    let mut tx = state.pool.begin().await?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        .execute(&mut *tx)
        .await?;
    sqlx::query("SELECT FROM visible_nodes($1) WHERE id = $2 AND kind = 'folder'")
        .bind(user.id)
        .bind(parent)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(Error::NotFound)?;
    let children = rows.fetch_all(&mut *tx).await?;
    tx.commit().await?;
    Ok(Json(children))
}

async fn details(
    State(state): State<Shared>,
    user: User,
    Path(id): Path<Uuid>,
) -> Result<Json<NodeView>> {
    sqlx::query_as(READ_NODES)
        .bind(user.id)
        .bind(id)
        .bind(None::<Uuid>)
        .fetch_optional(&state.pool)
        .await?
        .map(Json)
        .ok_or(Error::NotFound)
}

async fn check_parent(db: &mut PgConnection, owner: Uuid, parent: Option<Uuid>) -> Result<()> {
    if let Some(id) = parent {
        sqlx::query("SELECT id FROM nodes WHERE id = $1 AND owner_id = $2 AND kind = 'folder' FOR KEY SHARE")
            .bind(id).bind(owner).fetch_optional(db).await?.ok_or(Error::NotFound)?;
    }
    Ok(())
}

async fn create_folder(
    State(state): State<Shared>,
    user: User,
    Json(input): Json<NewFolder>,
) -> Result<(StatusCode, Json<Node>)> {
    validate_name(&input.name)?;
    let mut tx = state.pool.begin().await?;
    check_parent(&mut tx, user.id, input.parent_id).await?;
    let folder = sqlx::query_as(
        "INSERT INTO nodes(id, owner_id, parent_id, name, kind, complete)
        VALUES ($1, $2, $3, $4, 'folder', true) RETURNING *",
    )
    .bind(Uuid::new_v4())
    .bind(user.id)
    .bind(input.parent_id)
    .bind(input.name)
    .fetch_one(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok((StatusCode::CREATED, Json(folder)))
}

async fn create_file(
    State(state): State<Shared>,
    user: User,
    Json(input): Json<NewFile>,
) -> Result<(StatusCode, Json<Node>)> {
    validate_name(&input.name)?;
    if input.size < 0 {
        return Err(Error::Invalid("negative file size"));
    }
    if input.size > state.storage.max_upload {
        return Err(Error::TooLarge);
    }
    let method = extract::method(&input.name);
    if input.index {
        state.rag()?;
        validate_index(method, input.size)?;
    }
    let mut tx = state.pool.begin().await?;
    check_parent(&mut tx, user.id, input.parent_id).await?;
    let mut node: Node = sqlx::query_as("INSERT INTO nodes(id, owner_id, parent_id, name, kind, size, complete, index_method, index_status)
        VALUES ($1, $2, $3, $4, 'file', $5, false, $6, $7) RETURNING *")
        .bind(Uuid::new_v4()).bind(user.id).bind(input.parent_id).bind(input.name).bind(input.size)
        .bind(method).bind(if input.index { "pending" } else { "disabled" }).fetch_one(&mut *tx).await?;
    tx.commit().await?;
    if input.size == 0 {
        state
            .storage
            .write(
                &state.pool,
                node.id,
                0,
                0,
                &mut tokio::io::empty(),
                ChunkOptions::default(),
            )
            .await?;
        node.complete = true;
    }
    Ok((StatusCode::CREATED, Json(node)))
}

async fn edit(
    State(state): State<Shared>,
    user: User,
    Path(id): Path<Uuid>,
    Json(input): Json<Edit>,
) -> Result<Json<Node>> {
    let mut tx = state.pool.begin().await?;
    // Serialize moves for this tree: simultaneous A -> B and B -> A must
    // not both validate against the old ancestry.
    if input.parent_id.is_some() {
        sqlx::query("SELECT id FROM users WHERE id = $1 FOR UPDATE")
            .bind(user.id)
            .execute(&mut *tx)
            .await?;
    }
    let node: Node =
        sqlx::query_as("SELECT * FROM nodes WHERE id = $1 AND owner_id = $2 FOR UPDATE")
            .bind(id)
            .bind(user.id)
            .fetch_optional(&mut *tx)
            .await?
            .ok_or(Error::NotFound)?;
    let parent = input.parent_id.unwrap_or(node.parent_id);
    if parent != node.parent_id {
        check_parent(&mut tx, user.id, parent).await?;
        if node.kind == "folder" && parent.is_some() {
            let cycle: bool = sqlx::query_scalar(
                "WITH RECURSIVE ancestors AS (
                SELECT id, parent_id FROM nodes WHERE id = $1 UNION ALL
                SELECT n.id, n.parent_id FROM nodes n JOIN ancestors a ON n.id = a.parent_id
            ) SELECT EXISTS (SELECT FROM ancestors WHERE id = $2)",
            )
            .bind(parent)
            .bind(id)
            .fetch_one(&mut *tx)
            .await?;
            if cycle {
                return Err(Error::Conflict("folder cannot contain itself"));
            }
        }
    }
    let name = input.name.as_deref().unwrap_or(&node.name);
    validate_name(name)?;
    let method = if node.kind == "file" {
        extract::method(name)
    } else {
        None
    };
    if node.index_status != "disabled"
        && (method != node.index_method.as_deref()
            || !name
                .rsplit('.')
                .next()
                .unwrap_or_default()
                .eq_ignore_ascii_case(node.name.rsplit('.').next().unwrap_or_default()))
    {
        return Err(Error::Conflict("cannot change format of an indexed file"));
    }
    let updated = sqlx::query_as(
        "UPDATE nodes SET parent_id = $2, name = $3, index_method = $4 WHERE id = $1 RETURNING *",
    )
    .bind(id)
    .bind(parent)
    .bind(name)
    .bind(method)
    .fetch_one(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(Json(updated))
}

async fn remove(
    State(state): State<Shared>,
    user: User,
    Path(id): Path<Uuid>,
) -> Result<StatusCode> {
    let mut tx = state.pool.begin().await?;
    let deleted =
        sqlx::query_as::<_, Node>("DELETE FROM nodes WHERE id = $1 AND owner_id = $2 RETURNING *")
            .bind(id)
            .bind(user.id)
            .fetch_optional(&mut *tx)
            .await;
    if let Err(sqlx::Error::Database(e)) = &deleted
        && e.is_foreign_key_violation()
    {
        return Err(Error::Conflict("folder is not empty"));
    }
    let node = deleted?.ok_or(Error::NotFound)?;
    if node.kind == "file" {
        sqlx::query("INSERT INTO purge_queue(file_id, vectors) VALUES ($1, $2)")
            .bind(node.id)
            .bind(node.index_status != "disabled")
            .execute(&mut *tx)
            .await?;
    }
    tx.commit().await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn queue_index(
    State(state): State<Shared>,
    user: User,
    Path(id): Path<Uuid>,
) -> Result<StatusCode> {
    state.rag()?;
    let mut tx = state.pool.begin().await?;
    let node: Node = sqlx::query_as(
        "SELECT * FROM nodes WHERE id = $1 AND owner_id = $2 AND kind = 'file' FOR UPDATE",
    )
    .bind(id)
    .bind(user.id)
    .fetch_optional(&mut *tx)
    .await?
    .ok_or(Error::NotFound)?;
    if !node.complete || matches!(node.index_status.as_str(), "queued" | "processing") {
        return Err(Error::Conflict("upload or indexing in progress"));
    }
    validate_index(node.index_method.as_deref(), node.file_size()? as i64)?;
    sqlx::query("UPDATE nodes SET index_status = 'queued', index_error = NULL WHERE id = $1")
        .bind(id)
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    state.work.notify_one();
    Ok(StatusCode::ACCEPTED)
}
