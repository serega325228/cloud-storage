use std::cmp::Ordering;

use anyhow::{Result, ensure};
use reqwest::Method;
use serde::Deserialize;
use serde_json::json;
use sqlx::PgPool;
use uuid::Uuid;

use super::{Scored, VERSION_BATCH as BATCH, Vectors};
const WINDOW: usize = 256;
const PAGE: usize = 20;

#[derive(Deserialize)]
struct Response<T> {
    result: T,
}

#[derive(Deserialize)]
struct Groups {
    groups: Vec<Group>,
}

#[derive(Deserialize)]
struct Group {
    id: Uuid,
    hits: Vec<Best>,
}

#[derive(Deserialize)]
struct Best {
    score: f32,
    payload: Payload,
}

#[derive(Deserialize)]
struct Payload {
    file: Uuid,
    version: Uuid,
}

#[derive(Deserialize)]
struct Points {
    points: Vec<Scored>,
}

impl Scored {
    fn order(&self, other: &Self) -> Ordering {
        other
            .score
            .total_cmp(&self.score)
            .then(self.id.cmp(&other.id))
    }
}

fn merge(best: &mut Vec<Scored>, points: Vec<Scored>, after: Option<&Scored>) {
    best.extend(
        points
            .into_iter()
            .filter(|p| after.is_none_or(|key| p.order(key).is_gt())),
    );
    best.sort_unstable_by(Scored::order);
    best.truncate(PAGE + 1);
}

impl Vectors {
    // Group before limiting: a single file can occupy every position in a
    // passage query. Keep only the best N groups across version batches.
    pub(in crate::rag) async fn select_files(
        &self,
        vector: &[f32],
        versions: &[Uuid],
        limit: usize,
    ) -> Result<Vec<Uuid>> {
        let mut best: Vec<Best> = Vec::new();
        for allowed in versions.chunks(BATCH) {
            let mut candidates = allowed.to_vec();
            let mut remaining = limit;
            // Grouping may underfill when a dominant file exhausts Qdrant's
            // internal overfetch. Retry only with the remaining generations.
            while remaining != 0 && !candidates.is_empty() {
                let response: Response<Groups> = self.request(Method::POST, "/points/query/groups")
                    .json(&json!({"query":vector, "group_by":"file", "group_size":1,
                        "limit":remaining, "params":{"exact":true}, "with_payload":["file","version"],
                        "filter":{"must":[{"key":"version","match":{"any":candidates}}]}}))
                    .send().await?.error_for_status()?.json().await?;
                let groups = response.result.groups;
                if groups.is_empty() {
                    break;
                }
                ensure!(groups.len() <= remaining, "unexpected group count");
                remaining -= groups.len();
                for group in groups {
                    let mut hits = group.hits;
                    ensure!(hits.len() == 1, "unexpected group size");
                    let hit = hits.remove(0);
                    ensure!(
                        group.id == hit.payload.file && hit.score.is_finite(),
                        "invalid group"
                    );
                    let Some(i) = candidates.iter().position(|v| *v == hit.payload.version) else {
                        anyhow::bail!("unexpected group generation");
                    };
                    candidates.swap_remove(i);
                    best.push(hit);
                }
            }
            best.sort_unstable_by(|a, b| {
                b.score
                    .total_cmp(&a.score)
                    .then(a.payload.file.cmp(&b.payload.file))
            });
            best.truncate(limit);
        }
        Ok(best.into_iter().map(|h| h.payload.version).collect())
    }

    async fn exact(
        &self,
        vector: &[f32],
        allowed: &[Uuid],
        ids: Option<&[Uuid]>,
        limit: usize,
    ) -> Result<Vec<Scored>> {
        let mut filters = vec![json!({"key":"version","match":{"any":allowed}})];
        if let Some(ids) = ids {
            filters.push(json!({"has_id":ids}));
        }
        let response: Response<Points> = self
            .request(Method::POST, "/points/query")
            .json(&json!({"query":vector,"limit":limit,"with_payload":false,
                "params":{"exact":true},"filter":{"must":filters}}))
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        let points = response.result.points;
        ensure!(
            points.len() <= limit && points.iter().all(|p| p.score.is_finite()),
            "invalid vector page"
        );
        Ok(points)
    }

    async fn window(
        &self,
        pool: &PgPool,
        vector: &[f32],
        allowed: &[Uuid],
        after: Option<&Scored>,
        consumed: Option<usize>,
    ) -> Result<Vec<Scored>> {
        // Request a bounded prefix. Never trust a provider offset to break
        // equal-score ties: the heap may return different IDs for different K.
        if let Some(n) = consumed.filter(|n| *n < WINDOW - PAGE) {
            let limit = n + PAGE + 1;
            let mut points = self.exact(vector, allowed, None, limit).await?;
            let exhausted = points.len() < limit;
            points.sort_unstable_by(Scored::order);
            if let Some(key) = after {
                points.retain(|p| p.order(key).is_gt());
            }
            if exhausted || (points.len() > PAGE && points[PAGE - 1].score > points[PAGE].score) {
                points.truncate(PAGE + 1);
                return Ok(points);
            }
        }

        // A tie crosses the provider cutoff, or this is a deep page. Partition
        // by indexed immutable keys; each point belongs to exactly one window.
        // No DB connection is held across an HTTP request.
        let mut start = (Uuid::nil(), Uuid::nil());
        let mut best = Vec::new();
        loop {
            let rows: Vec<(Uuid, Uuid)> = sqlx::query_as(
                "SELECT version,id FROM file_chunks
                WHERE version=ANY($1) AND (version,id)>($2,$3) ORDER BY version,id LIMIT $4",
            )
            .bind(allowed)
            .bind(start.0)
            .bind(start.1)
            .bind(WINDOW as i64)
            .fetch_all(pool)
            .await?;
            let Some(&last) = rows.last() else {
                break;
            };
            start = last;
            let ids: Vec<_> = rows.into_iter().map(|(_, id)| id).collect();
            let points = self.exact(vector, allowed, Some(&ids), ids.len()).await?;
            merge(&mut best, points, after);
            if ids.len() < WINDOW {
                break;
            }
        }
        Ok(best)
    }

    pub(in crate::rag) async fn page(
        &self,
        pool: &PgPool,
        vector: &[f32],
        allowed: &[Uuid],
        after: Option<&Scored>,
        offsets: &mut [i32],
    ) -> Result<(Vec<Scored>, bool)> {
        let mut best = Vec::new();
        for (batch, versions) in allowed.chunks(BATCH).enumerate() {
            let consumed = offsets.get(batch).map(|&n| n as usize);
            let points = self.window(pool, vector, versions, after, consumed).await?;
            best.extend(points.into_iter().map(|p| (p, batch)));
            best.sort_unstable_by(|a, b| a.0.order(&b.0));
            best.truncate(PAGE + 1);
        }
        let more = best.len() > PAGE;
        let points = best
            .into_iter()
            .take(PAGE)
            .map(|(point, batch)| {
                if let Some(offset) = offsets.get_mut(batch) {
                    *offset = (*offset + 1).min(WINDOW as i32);
                }
                point
            })
            .collect();
        Ok((points, more))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stable_ties_across_windows_and_pages() {
        let point = |n| Scored {
            id: Uuid::from_u128(n),
            score: 0.5,
        };
        let mut best = Vec::new();
        for range in [40..90, 1..40] {
            merge(
                &mut best,
                range.rev().map(point).collect(),
                Some(&point(30)),
            );
        }
        assert_eq!(
            best.iter().map(|p| p.id.as_u128()).collect::<Vec<_>>(),
            (31..=51).collect::<Vec<_>>()
        );
    }
}
