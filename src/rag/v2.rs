use std::time::Duration;

use axum::{Json, extract::State};
use serde::{Deserialize, Deserializer, Serialize};
use sha2::{Digest, Sha256};
use sqlx::{FromRow, PgExecutor, PgPool};
use uuid::Uuid;

use super::{Hit, User, scoped, vectors::Scored, versions};
use crate::{
    error::{Result, ServiceError as Error},
    state::Shared,
};

const RESTART: Error = Error::Conflict("search expired or changed; restart search");

// Omitted fields use the default; explicit null must not widen a search.
pub(super) fn present<'de, T: Deserialize<'de>, D: Deserializer<'de>>(
    d: D,
) -> Result<Option<T>, D::Error> {
    T::deserialize(d).map(Some)
}

#[derive(Deserialize)]
#[serde(try_from = "u8")]
pub(super) struct SourceLimit(u8);

impl Default for SourceLimit {
    fn default() -> Self {
        Self(5)
    }
}

impl TryFrom<u8> for SourceLimit {
    type Error = &'static str;

    fn try_from(value: u8) -> Result<Self, Self::Error> {
        match value {
            1..=20 => Ok(Self(value)),
            _ => Err("expected source_limit of 1-20 files"),
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Input {
    query: String,
    #[serde(default, deserialize_with = "present")]
    file_id: Option<Uuid>,
    #[serde(default, deserialize_with = "present")]
    node_ids: Option<Vec<Uuid>>,
    #[serde(default)]
    source_limit: SourceLimit,
    #[serde(default, deserialize_with = "present")]
    cursor: Option<Uuid>,
}

#[derive(Serialize)]
struct Ranked {
    rank: i64,
    #[serde(flatten)]
    hit: Hit,
}

#[derive(Serialize)]
pub(super) struct Page {
    hits: Vec<Ranked>,
    next_cursor: Option<Uuid>,
}

struct Scope {
    user: Uuid,
    file: Option<Uuid>,
    roots: Option<Vec<Uuid>>,
}

impl Scope {
    async fn resolve<'e>(&self, db: impl PgExecutor<'e>) -> Result<Vec<Uuid>> {
        let mut allowed = if let Some(roots) = &self.roots {
            scoped::resolve(db, self.user, roots, scoped::Keys::Versions).await?
        } else {
            versions(db, self.user, self.file).await?
        };
        allowed.sort_unstable();
        Ok(allowed)
    }

    fn binding(&self, query: &str, limit: u8, eligible: &[Uuid]) -> Vec<u8> {
        let mut digest = Sha256::new();
        digest.update(self.user.as_bytes());
        digest.update((query.len() as u64).to_be_bytes());
        digest.update(query.as_bytes());
        digest.update([
            limit,
            self.file.is_some() as u8,
            self.roots.as_ref().map_or(0, |v| v.len() as u8),
        ]);
        for id in self
            .file
            .iter()
            .chain(self.roots.iter().flatten())
            .chain(eligible)
        {
            digest.update(id.as_bytes());
        }
        digest.finalize().to_vec()
    }
}

#[derive(FromRow)]
struct Position {
    embedding: Vec<f32>,
    selected: Option<Vec<Uuid>>,
    offsets: Vec<i32>,
    consumed: i64,
    last_score: f32,
    last_point: Uuid,
}

pub(super) struct Retrieval {
    scope: Scope,
    eligible: Vec<Uuid>,
    binding: Vec<u8>,
    pos: Position,
}

impl Retrieval {
    pub(super) async fn new(
        state: &Shared,
        user: Uuid,
        query: &str,
        file: Option<Uuid>,
        mut roots: Option<Vec<Uuid>>,
        SourceLimit(limit): SourceLimit,
        cursor: Option<Uuid>,
    ) -> Result<Self> {
        let rag = state.rag()?;
        super::validate_query(query)?;
        if let Some(ids) = &mut roots {
            if file.is_some() {
                return Err(Error::Invalid("choose file_id or node_ids"));
            }
            scoped::validate_roots(ids)?;
        }
        let scope = Scope { user, file, roots };
        let eligible = scope.resolve(&state.pool).await?;
        let binding = scope.binding(query, limit, &eligible);
        let pos = if let Some(id) = cursor {
            sqlx::query_as("SELECT embedding,selected,offsets,consumed,last_score,last_point FROM search_cursors
                WHERE id=$1 AND user_id=$2 AND binding=$3 AND expires_at>statement_timestamp()")
                .bind(id).bind(user).bind(&binding).fetch_optional(&state.pool).await?.ok_or(RESTART)?
        } else {
            let embedding = if eligible.is_empty() {
                Vec::new()
            } else {
                let mut vectors = rag.embed(&[query]).await.map_err(Error::Provider)?;
                let vector = vectors.remove(0);
                if vector.len() > 16384 {
                    return Err(Error::Provider(anyhow::anyhow!(
                        "unsupported embedding dimension"
                    )));
                }
                vector
            };
            let limit = usize::from(limit);
            let selected = if eligible.len() > limit {
                Some(
                    rag.vectors
                        .select_files(&embedding, &eligible, limit)
                        .await
                        .map_err(Error::Provider)?,
                )
            } else {
                None
            };
            let batches = selected
                .as_ref()
                .unwrap_or(&eligible)
                .len()
                .div_ceil(super::vectors::VERSION_BATCH);
            // Past the cursor's fixed offset budget, use the global score/ID
            // frontier directly. No generation or file is dropped.
            Position {
                embedding,
                selected,
                offsets: vec![0; batches.min(1024)],
                consumed: 0,
                last_score: 0.,
                last_point: Uuid::nil(),
            }
        };
        Ok(Self {
            scope,
            eligible,
            binding,
            pos,
        })
    }

    pub(super) async fn page(&mut self, state: &Shared) -> Result<(Vec<Hit>, bool)> {
        if self.eligible.is_empty() {
            return Ok((Vec::new(), false));
        }
        let pos = &mut self.pos;
        let allowed = pos.selected.as_deref().unwrap_or(&self.eligible);
        let after = (pos.consumed > 0).then_some(Scored {
            id: pos.last_point,
            score: pos.last_score,
        });
        let (points, more) = state
            .rag()?
            .vectors
            .page(
                &state.pool,
                &pos.embedding,
                allowed,
                after.as_ref(),
                &mut pos.offsets,
            )
            .await
            .map_err(Error::Provider)?;
        let (ids, scores): (Vec<_>, Vec<_>) = points.iter().map(|p| (p.id, p.score)).unzip();
        // Re-resolve every explicit root and the entire eligible generation set
        // in the same snapshot that supplies text, after all provider I/O.
        let mut tx = state.pool.begin().await?;
        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
            .execute(&mut *tx)
            .await?;
        if self.scope.resolve(&mut *tx).await? != self.eligible {
            return Err(RESTART);
        }
        let hits: Vec<Hit> = sqlx::query_as("SELECT n.id AS file_id,n.name,c.content AS text,h.score,c.version
            FROM unnest($1::uuid[],$2::real[]) WITH ORDINALITY AS h(point,score,position)
            JOIN file_chunks c ON c.id=h.point JOIN visible_nodes($4) n ON n.id=c.file_id AND n.index_version=c.version
            WHERE n.complete AND n.index_status='ready' AND c.version=ANY($3) ORDER BY h.position")
            .bind(ids).bind(scores).bind(allowed).bind(self.scope.user).fetch_all(&mut *tx).await?;
        tx.commit().await?;
        if hits.len() != points.len() {
            return Err(RESTART);
        }
        if let Some(last) = points.last() {
            pos.last_point = last.id;
            pos.last_score = last.score;
            pos.consumed += points.len() as i64;
        }
        Ok((hits, more))
    }

    async fn save(&self, pool: &PgPool) -> Result<Uuid> {
        let mut tx = pool.begin().await?;
        let user = self.scope.user;
        // Serialize eviction for this account only. Keep prior pages retryable.
        sqlx::query("SELECT pg_advisory_xact_lock(193712,hashtext($1::uuid::text))")
            .bind(user)
            .execute(&mut *tx)
            .await?;
        sqlx::query(
            "DELETE FROM search_cursors WHERE id IN (SELECT id FROM search_cursors
            WHERE user_id=$1 ORDER BY expires_at DESC OFFSET 63)",
        )
        .bind(user)
        .execute(&mut *tx)
        .await?;
        let id = Uuid::new_v4();
        let p = &self.pos;
        sqlx::query("INSERT INTO search_cursors(id,user_id,binding,embedding,selected,offsets,consumed,last_score,last_point)
            VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)")
            .bind(id).bind(user).bind(&self.binding).bind(&p.embedding).bind(&p.selected).bind(&p.offsets)
            .bind(p.consumed).bind(p.last_score).bind(p.last_point).execute(&mut *tx).await?;
        tx.commit().await?;
        Ok(id)
    }
}

pub(super) async fn search(
    State(state): State<Shared>,
    user: User,
    Json(input): Json<Input>,
) -> Result<Json<Page>, crate::error::RetrievalError> {
    let mut search = Retrieval::new(
        &state,
        user.id,
        &input.query,
        input.file_id,
        input.node_ids,
        input.source_limit,
        input.cursor,
    )
    .await?;
    let first = search.pos.consumed + 1;
    let (page, more) = search.page(&state).await?;
    let next_cursor = if more {
        Some(search.save(&state.pool).await?)
    } else {
        None
    };
    let hits = page
        .into_iter()
        .zip(first..)
        .map(|(hit, rank)| Ranked { rank, hit })
        .collect();
    Ok(Json(Page { hits, next_cursor }))
}

pub(crate) async fn expire_cursors(pool: &PgPool) {
    loop {
        if sqlx::query(
            "DELETE FROM search_cursors WHERE id IN (SELECT id FROM search_cursors
            WHERE expires_at<=now() ORDER BY expires_at LIMIT 1024 FOR UPDATE SKIP LOCKED)",
        )
        .execute(pool)
        .await
        .is_err()
        {
            eprintln!("search cursor cleanup failed");
        }
        tokio::time::sleep(Duration::from_secs(60)).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn omitted_filters_are_not_explicit_nulls() {
        for key in ["file_id", "node_ids", "source_limit", "cursor"] {
            let value = serde_json::json!({"query":"x",(key):null});
            assert!(serde_json::from_value::<Input>(value).is_err());
        }
    }

    #[test]
    fn file_limit_defaults_only_when_missing() {
        let input: Input = serde_json::from_str(r#"{"query":"x"}"#).unwrap();
        assert_eq!(input.source_limit.0, 5);
        for n in [1, 2, 5, 20] {
            let value = serde_json::json!({"query":"x","source_limit":n});
            let input: Input = serde_json::from_value(value).unwrap();
            assert_eq!(input.source_limit.0, n);
        }
        for invalid in [
            "null", "0", "-1", "21", "256", "1.5", "true", "false", r#""2""#,
        ] {
            let json = format!(r#"{{"query":"x","source_limit":{invalid}}}"#);
            assert!(serde_json::from_str::<Input>(&json).is_err(), "{json}");
        }
    }

    #[test]
    fn continuation_distinguishes_explicit_file_and_folder_scope() {
        let id = Uuid::new_v4();
        let user = Uuid::new_v4();
        let file = Scope {
            user,
            file: Some(id),
            roots: None,
        };
        let roots = Scope {
            user,
            file: None,
            roots: Some(vec![id]),
        };
        let binding = file.binding("x", SourceLimit::default().0, &[id]);
        assert_ne!(binding, roots.binding("x", 5, &[id]));
        assert_ne!(binding, file.binding("x", 2, &[id]));
        // Older unlimited cursors encoded zero in the limit byte.
        assert_ne!(binding, file.binding("x", 0, &[id]));
    }
}
