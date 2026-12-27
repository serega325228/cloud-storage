mod worker;

use std::collections::{HashMap, HashSet};

use axum::{
    Json, Router,
    extract::{Path, Query, State},
    http::StatusCode,
    routing::get,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use sqlx::{FromRow, PgConnection};
use uuid::Uuid;

use super::check_parent;
use crate::{
    auth::User,
    error::{Result, ServiceError as Error},
    state::Shared,
};
pub(crate) use worker::worker;

const MAX_ITEMS: usize = 4096;
const MAX_DEPTH: usize = 64;
const MAX_BYTES: u64 = 10 * 1024 * 1024 * 1024;

pub(super) fn routes() -> Router<Shared> {
    Router::new()
        .route("/copies", get(list).post(create))
        .route("/copies/{id}", get(details).delete(cancel))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Request {
    request_id: Uuid,
    node_ids: Vec<Uuid>,
    #[serde(deserialize_with = "Option::deserialize")]
    parent_id: Option<Uuid>,
    #[serde(default = "legacy_copy_index")]
    copy_index: bool,
}

fn legacy_copy_index() -> bool {
    true
}

impl Request {
    fn fingerprint(&self) -> Result<Vec<u8>> {
        if !(1..=100).contains(&self.node_ids.len())
            || self.node_ids.iter().collect::<HashSet<_>>().len() != self.node_ids.len()
        {
            return Err(Error::Invalid("expected 1-100 distinct shared nodes"));
        }
        let mut digest = Sha256::new();
        digest.update([self.parent_id.is_some() as u8]);
        if let Some(id) = self.parent_id {
            digest.update(id.as_bytes());
        }
        for id in &self.node_ids {
            digest.update(id.as_bytes());
        }
        Ok(digest.finalize().to_vec())
    }
}

#[derive(Serialize, FromRow)]
struct Job {
    id: Uuid,
    request_id: Uuid,
    status: String,
    completed_items: i32,
    total_items: i32,
    root_ids: Vec<Uuid>,
    error_code: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Page {
    limit: Option<i64>,
    offset: Option<i64>,
}

async fn list(
    State(state): State<Shared>,
    user: User,
    Query(page): Query<Page>,
) -> Result<Json<Vec<Job>>> {
    let (limit, offset) = (page.limit.unwrap_or(25), page.offset.unwrap_or(0));
    if !(1..=100).contains(&limit) || !(0..=10000).contains(&offset) {
        return Err(Error::Invalid("invalid copy page"));
    }
    Ok(Json(sqlx::query_as("SELECT * FROM copy_jobs WHERE requester_id=$1 ORDER BY created_at DESC,id DESC LIMIT $2 OFFSET $3")
        .bind(user.id).bind(limit).bind(offset).fetch_all(&state.pool).await?))
}

async fn details(
    State(state): State<Shared>,
    user: User,
    Path(id): Path<Uuid>,
) -> Result<Json<Job>> {
    Ok(Json(
        sqlx::query_as("SELECT * FROM copy_jobs WHERE requester_id=$1 AND id=$2")
            .bind(user.id)
            .bind(id)
            .fetch_optional(&state.pool)
            .await?
            .ok_or(Error::NotFound)?,
    ))
}

async fn cancel(
    State(state): State<Shared>,
    user: User,
    Path(id): Path<Uuid>,
) -> Result<Json<Job>> {
    let mut tx = state.pool.begin().await?;
    let mut job: Job =
        sqlx::query_as("SELECT * FROM copy_jobs WHERE requester_id=$1 AND id=$2 FOR UPDATE")
            .bind(user.id)
            .bind(id)
            .fetch_optional(&mut *tx)
            .await?
            .ok_or(Error::NotFound)?;
    match job.status.as_str() {
        "queued" => {
            job = worker::abandon(&mut tx, id, None).await?;
        }
        "running" => {
            sqlx::query("UPDATE copy_jobs SET cancel_requested=true WHERE id=$1")
                .bind(id)
                .execute(&mut *tx)
                .await?;
        }
        _ => (),
    }
    tx.commit().await?;
    Ok(Json(job))
}

async fn create(
    State(state): State<Shared>,
    user: User,
    Json(request): Json<Request>,
) -> Result<(StatusCode, Json<Job>)> {
    let fingerprint = request.fingerprint()?;
    let mut tx = state.pool.begin().await?;
    let id = Uuid::new_v4();
    let inserted = sqlx::query(
        "INSERT INTO copy_jobs(id,requester_id,request_id,fingerprint,parent_id,copy_index)
         VALUES ($1,$2,$3,$4,$5,$6) ON CONFLICT(requester_id,request_id) DO NOTHING",
    )
    .bind(id)
    .bind(user.id)
    .bind(request.request_id)
    .bind(&fingerprint)
    .bind(request.parent_id)
    .bind(request.copy_index)
    .execute(&mut *tx)
    .await?;
    let job = if inserted.rows_affected() == 0 {
        sqlx::query_as(
            "SELECT * FROM copy_jobs WHERE requester_id=$1 AND request_id=$2
             AND fingerprint=$3 AND copy_index=$4",
        )
        .bind(user.id)
        .bind(request.request_id)
        .bind(fingerprint)
        .bind(request.copy_index)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(Error::Conflict("request ID already used"))?
    } else {
        check_parent(&mut tx, user.id, request.parent_id).await?;
        let count = snapshot(&mut tx, user.id, id, &request.node_ids).await?;
        sqlx::query_as("UPDATE copy_jobs SET total_items=$2 WHERE id=$1 RETURNING *")
            .bind(id)
            .bind(count)
            .fetch_one(&mut *tx)
            .await?
    };
    tx.commit().await?;
    Ok((StatusCode::ACCEPTED, Json(job)))
}

#[derive(FromRow)]
struct Source {
    id: Uuid,
    parent_id: Option<Uuid>,
    name: String,
    size: Option<i64>,
}

fn map_tree(rows: &[Source], roots: &[Uuid]) -> Result<HashMap<Uuid, usize>> {
    let index: HashMap<_, _> = rows
        .iter()
        .enumerate()
        .map(|(i, row)| (row.id, i))
        .collect();
    if !roots.iter().all(|id| index.contains_key(id)) {
        return Err(Error::NotFound);
    }
    let mut bytes = 0u64;
    for row in rows {
        bytes += row.size.unwrap_or_default() as u64;
        if bytes > MAX_BYTES {
            return Err(Error::TooLarge);
        }
        let mut depth = 1;
        let mut parent = row.parent_id;
        while let Some(i) = parent.and_then(|id| index.get(&id)) {
            depth += 1;
            if depth > MAX_DEPTH {
                return Err(Error::TooLarge);
            }
            parent = rows[*i].parent_id;
        }
    }
    Ok(index)
}

async fn snapshot(db: &mut PgConnection, viewer: Uuid, job: Uuid, roots: &[Uuid]) -> Result<i32> {
    // Complete children of a visible folder inherit visibility. UNION collapses
    // overlaps before the outer limit; reject missing explicit roots first.
    let rows: Vec<Source> = sqlx::query_as("WITH RECURSIVE selected AS (
        SELECT id,parent_id,name,size FROM visible_nodes($1) WHERE id=ANY($2) AND owner_id<>$1 AND complete
    ), tree AS (
        SELECT * FROM selected WHERE (SELECT count(*) FROM selected)=cardinality($2)
        UNION SELECT n.id,n.parent_id,n.name,n.size FROM nodes n JOIN tree t ON t.id=n.parent_id WHERE n.complete
    ) SELECT * FROM tree LIMIT $3")
        .bind(viewer).bind(roots).bind((MAX_ITEMS+1) as i64).fetch_all(&mut *db).await?;
    if rows.len() > MAX_ITEMS {
        return Err(Error::TooLarge);
    }
    let index = map_tree(&rows, roots)?;
    let dest: Vec<_> = (0..rows.len()).map(|_| Uuid::new_v4()).collect();
    sqlx::query("INSERT INTO copy_items(job_id,source_id,source_parent,dest_id,dest_parent,name,size)
        SELECT $1,* FROM unnest($2::uuid[],$3::uuid[],$4::uuid[],$5::uuid[],$6::text[],$7::bigint[])")
        .bind(job).bind(rows.iter().map(|r| r.id).collect::<Vec<_>>())
        .bind(rows.iter().map(|r| r.parent_id).collect::<Vec<_>>()).bind(&dest)
        .bind(rows.iter().map(|r| r.parent_id.and_then(|p| index.get(&p).map(|i| dest[*i]))).collect::<Vec<_>>())
        .bind(rows.iter().map(|r| r.name.as_str()).collect::<Vec<_>>())
        .bind(rows.iter().map(|r| r.size).collect::<Vec<_>>()).execute(db).await?;
    Ok(rows.len() as i32)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn requires_explicit_destination_and_unique_roots() {
        let id = Uuid::new_v4();
        let mut input = serde_json::json!({"request_id": id, "node_ids": [id,id]});
        assert!(serde_json::from_value::<Request>(input.clone()).is_err());
        input["parent_id"] = serde_json::Value::Null;
        assert!(
            serde_json::from_value::<Request>(input)
                .unwrap()
                .fingerprint()
                .is_err()
        );
    }
    #[test]
    fn copy_choice_defaults_only_when_absent_and_keeps_legacy_fingerprint() {
        let id = Uuid::new_v4();
        let mut input = serde_json::json!({"request_id": id, "node_ids": [id], "parent_id": null});
        let legacy = serde_json::from_value::<Request>(input.clone()).unwrap();
        assert!(legacy.copy_index);
        let fingerprint = Sha256::new()
            .chain_update([0])
            .chain_update(id.as_bytes())
            .finalize();
        assert_eq!(legacy.fingerprint().unwrap(), &fingerprint[..]);
        input["copy_index"] = false.into();
        let declined = serde_json::from_value::<Request>(input.clone()).unwrap();
        assert!(!declined.copy_index);
        assert_eq!(declined.fingerprint().unwrap(), &fingerprint[..]);
        input["copy_index"] = serde_json::Value::Null;
        assert!(serde_json::from_value::<Request>(input).is_err());
    }

    #[test]
    fn bounds_tree_even_with_overlapping_selections() {
        let mut rows = Vec::new();
        let mut parent = None;
        for _ in 0..MAX_DEPTH {
            let id = Uuid::new_v4();
            rows.push(Source {
                id,
                parent_id: parent,
                name: "x".into(),
                size: None,
            });
            parent = Some(id);
        }
        let roots = [rows[0].id, rows[2].id];
        assert_eq!(map_tree(&rows, &roots).unwrap().len(), MAX_DEPTH);
        rows.push(Source {
            id: Uuid::new_v4(),
            parent_id: parent,
            name: "y".into(),
            size: Some(0),
        });
        assert!(matches!(map_tree(&rows, &roots), Err(Error::TooLarge)));
    }
}
