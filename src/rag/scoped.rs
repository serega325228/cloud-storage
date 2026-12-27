use axum::{Json, extract::State};
use serde::Deserialize;
use sqlx::{FromRow, PgExecutor};
use uuid::Uuid;

use super::{Error, Hit, Result, Shared, User, rank, validate};

// Even a scope consisting entirely of ready files fits one vector allow-list.
const MAX_NODES: i64 = 4096;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Input {
    query: String,
    node_ids: Vec<Uuid>,
    #[serde(default = "default_limit")]
    limit: usize,
}

fn default_limit() -> usize {
    5
}

impl Input {
    fn validate(&mut self) -> Result<()> {
        validate(&self.query, self.limit)?;
        validate_roots(&mut self.node_ids)
    }
}

pub(super) fn validate_roots(roots: &mut [Uuid]) -> Result<()> {
    if !(1..=100).contains(&roots.len()) {
        return Err(Error::Invalid("expected 1-100 node IDs"));
    }
    roots.sort_unstable();
    if roots.windows(2).any(|pair| pair[0] == pair[1]) {
        return Err(Error::Invalid("expected distinct node IDs"));
    }
    Ok(())
}

pub(super) enum Keys {
    Versions,
    Files,
}

#[derive(FromRow)]
struct Scope {
    roots: i64,
    nodes: i64,
    ready: Vec<Uuid>,
}

impl Scope {
    fn checked(self, requested: usize) -> Result<Vec<Uuid>> {
        if self.roots != requested as i64 {
            return Err(Error::NotFound);
        }
        if self.nodes > MAX_NODES {
            return Err(Error::Invalid("search scope too large"));
        }
        Ok(self.ready)
    }
}

pub(super) async fn resolve<'e>(
    db: impl PgExecutor<'e>,
    user: Uuid,
    roots: &[Uuid],
    keys: Keys,
) -> Result<Vec<Uuid>> {
    // A visible folder grants every complete child; only owners can also see
    // unfinished uploads. Traverse via nodes_parent, not a rescan of the entire
    // visibility function at each depth. UNION deduplicates overlapping roots.
    let scope: Scope = sqlx::query_as(
        "WITH RECURSIVE tree(id, folder, version) AS (
            SELECT id, kind = 'folder',
                CASE WHEN complete AND kind = 'file' AND index_status = 'ready' THEN index_version END
            FROM visible_nodes($1) WHERE id = ANY($2::uuid[])
            UNION
            SELECT n.id, n.kind = 'folder',
                CASE WHEN n.complete AND n.kind = 'file' AND n.index_status = 'ready' THEN n.index_version END
            FROM tree t JOIN nodes n ON t.folder AND n.parent_id = t.id
            WHERE n.owner_id = $1 OR n.complete
        )
        SELECT count(*) FILTER (WHERE id = ANY($2)) AS roots, count(*) AS nodes,
            COALESCE(array_agg(CASE WHEN $4 THEN id ELSE version END)
                FILTER (WHERE version IS NOT NULL), '{}') AS ready
        FROM (SELECT * FROM tree LIMIT $3) bounded",
    )
    .bind(user)
    .bind(roots)
    .bind(MAX_NODES + 1)
    .bind(matches!(keys, Keys::Files))
    .fetch_one(db)
    .await?;
    scope.checked(roots.len())
}

pub(super) async fn search(
    State(state): State<Shared>,
    user: User,
    Json(mut input): Json<Input>,
) -> Result<Json<Vec<Hit>>> {
    let rag = state.rag()?;
    input.validate()?;
    let roots = &input.node_ids;
    let versions = resolve(&state.pool, user.id, roots, Keys::Versions).await?;
    if versions.is_empty() {
        return Ok(Json(Vec::new()));
    }
    let (ids, scores) = rank(rag, &input.query, &versions, input.limit).await?;

    // Take a fresh snapshot after the network round trips. Recheck all roots
    // even for zero points; a revoked selection is not an empty result.
    let mut tx = state.pool.begin().await?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        .execute(&mut *tx)
        .await?;
    let files = resolve(&mut *tx, user.id, roots, Keys::Files).await?;
    let hits = sqlx::query_as(
        "SELECT n.id AS file_id, n.name, c.content AS text, h.score, c.version
        FROM unnest($1::uuid[], $2::real[]) WITH ORDINALITY AS h(point, score, position)
        JOIN file_chunks c ON c.id = h.point
        JOIN nodes n ON n.id = c.file_id AND n.index_version = c.version
        WHERE c.file_id = ANY($3) ORDER BY h.position",
    )
    .bind(ids)
    .bind(scores)
    .bind(files)
    .fetch_all(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(Json(hits))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn rejects_ambiguous_scopes_and_non_byte_limits() {
        let id = Uuid::from_u128(1);
        for value in [
            json!({"query":"q", "node_ids":[id], "file_id":id}),
            json!({"query":"q", "node_ids":["bad"]}),
            json!({"query":"q", "node_ids":[id], "limit":null}),
            json!({"query":"q"}),
        ] {
            assert!(serde_json::from_value::<Input>(value).is_err());
        }
        let mut input = Input {
            query: "é".repeat(2048),
            node_ids: (1..=100).map(Uuid::from_u128).collect(),
            limit: 20,
        };
        input.validate().unwrap();
        input.query.push('x');
        assert!(input.validate().is_err());
        input.query = " \t\n".into();
        assert!(input.validate().is_err());
        input.query = "q".into();
        for limit in [0, 21] {
            input.limit = limit;
            assert!(input.validate().is_err());
        }
        input.limit = 1;
        input.node_ids.push(Uuid::from_u128(101));
        assert!(input.validate().is_err());
        input.node_ids = vec![id, Uuid::nil(), id];
        assert!(input.validate().is_err());
        input.node_ids.clear();
        assert!(input.validate().is_err());
    }

    #[test]
    fn missing_roots_take_precedence_over_expansion_errors() {
        let overflow = || Scope {
            roots: 1,
            nodes: MAX_NODES + 1,
            ready: Vec::new(),
        };
        assert!(matches!(overflow().checked(2), Err(Error::NotFound)));
        assert!(matches!(overflow().checked(1), Err(Error::Invalid(_))));
    }
}
