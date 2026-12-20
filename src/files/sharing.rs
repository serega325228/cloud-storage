use axum::{
    Json,
    extract::{Path, State},
    http::StatusCode,
};
use serde::{Deserialize, Serialize};
use sqlx::FromRow;
use uuid::Uuid;

use super::models::visible;
use crate::{
    auth::User,
    error::{Result, ServiceError as Error},
    state::Shared,
};

#[derive(Deserialize)]
pub struct Grant {
    username: String,
}

#[derive(FromRow, Serialize)]
pub struct Recipient {
    user_id: Uuid,
    username: String,
}

pub async fn list(
    State(state): State<Shared>,
    user: User,
    Path(id): Path<Uuid>,
) -> Result<Json<Vec<Recipient>>> {
    visible(&state.pool, user.id, id).await?.owner(user.id)?;
    let rows = sqlx::query_as(
        "SELECT u.id AS user_id, u.username FROM users u
        JOIN shares s ON s.user_id = u.id WHERE s.node_id = $1 ORDER BY u.username",
    )
    .bind(id)
    .fetch_all(&state.pool)
    .await?;
    Ok(Json(rows))
}

pub async fn grant(
    State(state): State<Shared>,
    user: User,
    Path(id): Path<Uuid>,
    Json(input): Json<Grant>,
) -> Result<Json<Recipient>> {
    let mut tx = state.pool.begin().await?;
    let complete: bool = sqlx::query_scalar(
        "SELECT complete FROM nodes WHERE id = $1 AND owner_id = $2 FOR KEY SHARE",
    )
    .bind(id)
    .bind(user.id)
    .fetch_optional(&mut *tx)
    .await?
    .ok_or(Error::NotFound)?;
    if !complete {
        return Err(Error::Conflict("upload incomplete"));
    }
    let recipient: Recipient =
        sqlx::query_as("SELECT id AS user_id, username FROM users WHERE username = $1")
            .bind(input.username.to_ascii_lowercase())
            .fetch_optional(&mut *tx)
            .await?
            .ok_or(Error::NotFound)?;
    if recipient.user_id == user.id {
        return Err(Error::Invalid("cannot grant access to yourself"));
    }
    sqlx::query("INSERT INTO shares(user_id, node_id) VALUES ($1, $2) ON CONFLICT DO NOTHING")
        .bind(recipient.user_id)
        .bind(id)
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(Json(recipient))
}

pub async fn revoke(
    State(state): State<Shared>,
    user: User,
    Path((id, recipient)): Path<(Uuid, Uuid)>,
) -> Result<StatusCode> {
    let removed = sqlx::query(
        "DELETE FROM shares s USING nodes n WHERE n.id = $1
        AND n.owner_id = $2 AND s.node_id = n.id AND s.user_id = $3",
    )
    .bind(id)
    .bind(user.id)
    .bind(recipient)
    .execute(&state.pool)
    .await?;
    if removed.rows_affected() == 0 {
        return Err(Error::NotFound);
    }
    Ok(StatusCode::NO_CONTENT)
}
