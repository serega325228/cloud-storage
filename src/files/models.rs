use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sqlx::{FromRow, PgPool};
use uuid::Uuid;

use crate::error::{Result, ServiceError as Error};

pub const MAX_INDEX_BYTES: i64 = 32 * 1024 * 1024;

#[derive(FromRow, Serialize)]
pub struct Node {
    pub id: Uuid,
    pub owner_id: Uuid,
    pub parent_id: Option<Uuid>,
    pub name: String,
    pub kind: String,
    pub size: Option<i64>,
    pub complete: bool,
    pub created_at: DateTime<Utc>,
    pub index_method: Option<String>,
    pub index_status: String,
    pub index_error: Option<String>,
}

#[derive(FromRow, Serialize)]
pub(super) struct NodeView {
    #[sqlx(flatten)]
    #[serde(flatten)]
    node: Node,
    owner_username: String,
    folder_size_bytes: Option<i64>,
}

impl Node {
    pub fn file_size(&self) -> Result<u64> {
        self.size.map(|n| n as u64).ok_or(Error::NotFound)
    }

    pub fn owner(&self, user: Uuid) -> Result<()> {
        if self.owner_id != user {
            return Err(Error::NotFound);
        }
        Ok(())
    }
}

pub async fn visible(pool: &PgPool, user: Uuid, id: Uuid) -> Result<Node> {
    sqlx::query_as("SELECT * FROM visible_nodes($1) WHERE id = $2")
        .bind(user)
        .bind(id)
        .fetch_optional(pool)
        .await?
        .ok_or(Error::NotFound)
}

pub fn validate_name(name: &str) -> Result<()> {
    if name.trim().is_empty()
        || name.len() > 255
        || matches!(name, "." | "..")
        || name.contains(['/', '\\'])
        || name.chars().any(char::is_control)
    {
        return Err(Error::Invalid("invalid name"));
    }
    Ok(())
}

pub fn validate_index(method: Option<&str>, size: i64) -> Result<()> {
    if method.is_none() {
        return Err(Error::Invalid("unsupported indexing format"));
    }
    if !(1..=MAX_INDEX_BYTES).contains(&size) {
        return Err(Error::Invalid(
            "indexing requires a nonempty file of at most 32 MiB",
        ));
    }
    Ok(())
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NewFolder {
    pub name: String,
    pub parent_id: Option<Uuid>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NewFile {
    pub name: String,
    pub parent_id: Option<Uuid>,
    pub size: i64,
    #[serde(default)]
    pub index: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Edit {
    pub name: Option<String>,
    // Missing leaves the parent alone; explicit JSON null moves to root.
    #[serde(default, deserialize_with = "parent_change")]
    pub parent_id: Option<Option<Uuid>>,
}

fn parent_change<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Option<Option<Uuid>>, D::Error> {
    Option::<Uuid>::deserialize(d).map(Some)
}
