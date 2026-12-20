use std::time::Duration;

use anyhow::{Context, Result, ensure};
use fileloft_core::store::SendUpload;
use sqlx::FromRow;
use tokio::{
    io::AsyncReadExt,
    time::{self, timeout},
};
use uuid::Uuid;

use crate::{extract, state::Shared};

#[derive(FromRow)]
struct Job {
    id: Uuid,
    name: String,
    size: i64,
    index_version: Uuid,
}

// Keep a small overlap so queries can find sentences spanning two chunks.
fn chunks(mut text: &str) -> Vec<&str> {
    const MAX: usize = 1024;
    const OVERLAP: usize = 128;
    let mut parts = Vec::new();
    while text.len() > MAX {
        let hard = text.floor_char_boundary(MAX);
        let end = text[..hard]
            .rfind(' ')
            .filter(|i| *i > MAX * 2 / 3)
            .unwrap_or(hard);
        parts.push(&text[..end]);
        let start = text.ceil_char_boundary(end - OVERLAP);
        text = &text[start..];
    }
    parts.push(text);
    parts
}

async fn index(state: &Shared, job: &Job) -> Result<()> {
    let upload = state.storage.open(job.id).await.context("opening file")?;
    let mut data = Vec::with_capacity(job.size as usize);
    upload
        .read_content()
        .await?
        .take(job.size as u64)
        .read_to_end(&mut data)
        .await?;
    ensure!(data.len() == job.size as usize, "incomplete file");
    let text = extract::extract(&job.name, data)
        .await
        .context("text extraction failed")?;
    let parts = chunks(&text);
    let ids: Vec<_> = parts.iter().map(|_| Uuid::new_v4()).collect();
    let rag = &state.rag;
    rag.vectors
        .clear(job.id)
        .await
        .context("unable to clear old vectors")?;
    for (batch, points) in parts.chunks(16).zip(ids.chunks(16)) {
        let embeddings = rag
            .embeddings
            .embed(&rag.http, batch)
            .await
            .context("embedding request failed")?;
        rag.vectors
            .store(job.id, job.index_version, points, embeddings)
            .await
            .context("vector storage failed")?;
    }

    // Only the current generation can publish. Until this transaction commits,
    // even successfully written Qdrant points are invisible to readers.
    let mut tx = state.pool.begin().await?;
    let result = sqlx::query(
        "UPDATE nodes SET index_status = 'ready', index_started_at = NULL
        WHERE id = $1 AND index_version = $2 AND index_status = 'processing'",
    )
    .bind(job.id)
    .bind(job.index_version)
    .execute(&mut *tx)
    .await?;
    if result.rows_affected() == 0 {
        return Ok(()); // node deleted during conversion
    }
    sqlx::query("DELETE FROM file_chunks WHERE file_id = $1")
        .bind(job.id)
        .execute(&mut *tx)
        .await?;
    sqlx::query(
        "INSERT INTO file_chunks(id, file_id, version, content)
        SELECT chunk_id, $1, $2, body FROM unnest($3::uuid[], $4::text[]) AS u(chunk_id, body)",
    )
    .bind(job.id)
    .bind(job.index_version)
    .bind(&ids)
    .bind(&parts)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(())
}

async fn process_one(state: &Shared) -> Result<bool> {
    // The lease outlasts the job deadline. A process crash leaves a recoverable
    // job in PostgreSQL, not a forever-running task in an in-memory queue.
    let job: Option<Job> = sqlx::query_as(
        "UPDATE nodes SET index_status = 'processing', index_started_at = now(), index_version = $1
        WHERE id = (SELECT id FROM nodes WHERE index_status = 'queued'
            OR (index_status = 'processing' AND index_started_at < now() - interval '11 minutes')
            ORDER BY created_at LIMIT 1 FOR UPDATE SKIP LOCKED)
        RETURNING id, name, size, index_version",
    )
    .bind(Uuid::new_v4())
    .fetch_optional(&state.pool)
    .await?;
    let Some(job) = job else { return Ok(false) };
    let result = timeout(Duration::from_secs(600), index(state, &job))
        .await
        .context("indexing timed out")
        .and_then(|r| r);
    if let Err(error) = result {
        eprintln!("indexing {}: {error:#}", job.id);
        sqlx::query(
            "UPDATE nodes SET index_status = 'failed', index_error = $3, index_started_at = NULL
            WHERE id = $1 AND index_version = $2 AND index_status = 'processing'",
        )
        .bind(job.id)
        .bind(job.index_version)
        .bind("Indexing failed; check the file and server logs before retrying.")
        .execute(&state.pool)
        .await?;
    }
    Ok(true)
}

async fn purge_one(state: &Shared) -> Result<bool> {
    let pending: Option<(Uuid, bool)> = sqlx::query_as(
        "UPDATE purge_queue SET retry_at = now() + interval '1 minute'
        WHERE file_id = (SELECT file_id FROM purge_queue WHERE retry_at <= now()
            ORDER BY retry_at LIMIT 1 FOR UPDATE SKIP LOCKED) RETURNING file_id, vectors",
    )
    .fetch_optional(&state.pool)
    .await?;
    let Some((id, vectors)) = pending else {
        return Ok(false);
    };
    state.storage.delete(id).await?;
    if vectors {
        state.rag.vectors.clear(id).await?;
    }
    sqlx::query("DELETE FROM purge_queue WHERE file_id = $1")
        .bind(id)
        .execute(&state.pool)
        .await?;
    Ok(true)
}

pub async fn worker(state: Shared) {
    let mut session_cleanup = time::interval(Duration::from_secs(3600));
    loop {
        let purged = purge_one(&state).await.unwrap_or_else(|e| {
            eprintln!("file cleanup: {e:#}");
            false
        });
        let indexed = process_one(&state).await.unwrap_or_else(|e| {
            eprintln!("index queue: {e:#}");
            false
        });
        if !purged && !indexed {
            tokio::select! {
                _ = session_cleanup.tick() => {
                    if let Err(e) = sqlx::query("DELETE FROM sessions WHERE expires_at <= now()").execute(&state.pool).await {
                        eprintln!("session cleanup: {e}");
                    }
                }
                _ = state.work.notified() => (),
                _ = time::sleep(Duration::from_secs(5)) => (),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn preserves_unicode_and_matches_across_chunk_boundaries() {
        let text = format!(
            "{}needle at the boundary {}",
            "日".repeat(338),
            "é".repeat(1100)
        );
        let parts = chunks(&text);
        assert!(parts.iter().all(|p| p.len() <= 1024));
        assert!(parts.iter().any(|p| p.contains("needle at the boundary")));
        let mut reconstructed = parts[0].to_owned();
        for part in &parts[1..] {
            let overlap = (125..=128)
                .rev()
                .find(|n| part.get(..*n).is_some_and(|s| reconstructed.ends_with(s)))
                .unwrap();
            reconstructed.push_str(&part[overlap..]);
        }
        assert_eq!(reconstructed, text);
    }
}
