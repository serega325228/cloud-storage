use std::time::Duration;

use anyhow::{Context, Result, ensure};
use sqlx::FromRow;
use text_splitter::{ChunkConfig, TextSplitter};
use tokio::{
    io::AsyncReadExt,
    time::{self, timeout},
};
use uuid::Uuid;

use crate::{extract, state::Shared};

use super::Rag;

#[derive(FromRow)]
struct Job {
    id: Uuid,
    name: String,
    size: i64,
    index_version: Uuid,
}

// Leave room for special tokens on the bundled 512-token embedding model.
fn chunks(text: &str) -> Result<Vec<&str>> {
    let splitter = TextSplitter::new(ChunkConfig::new(480).with_overlap(60)?);
    Ok(splitter.chunks(text).collect())
}

async fn index(state: &Shared, rag: &Rag, job: &Job) -> Result<()> {
    let mut data = Vec::with_capacity(job.size as usize);
    state
        .storage
        .read(job.id)
        .await
        .context("opening file")?
        .take(job.size as u64)
        .read_to_end(&mut data)
        .await?;
    ensure!(data.len() == job.size as usize, "incomplete file");
    let text = extract::extract(&job.name, data)
        .await
        .context("text extraction failed")?;
    let parts = chunks(&text)?;
    let ids: Vec<_> = parts.iter().map(|_| Uuid::new_v4()).collect();
    rag.vectors
        .clear(job.id)
        .await
        .context("unable to clear old vectors")?;
    for (batch, points) in parts.chunks(4).zip(ids.chunks(4)) {
        let embeddings = rag.embed(batch).await.context("embedding request failed")?;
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

async fn process_one(state: &Shared, rag: &Rag) -> Result<bool> {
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
    let result = timeout(Duration::from_secs(600), index(state, rag, &job))
        .await
        .context("indexing timed out")
        .and_then(|r| r);
    if result.is_err() {
        eprintln!("indexing failed: {}", job.id);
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

async fn purge_vectors(state: &Shared, rag: &Rag) -> Result<bool> {
    let pending: Option<Uuid> = sqlx::query_scalar(
        "UPDATE purge_queue SET retry_at = now() + interval '1 minute'
        WHERE file_id = (SELECT file_id FROM purge_queue WHERE NOT payload AND vectors AND retry_at <= now()
            ORDER BY retry_at LIMIT 1 FOR UPDATE SKIP LOCKED) RETURNING file_id",
    )
    .fetch_optional(&state.pool)
    .await?;
    let Some(id) = pending else {
        return Ok(false);
    };
    rag.vectors.clear(id).await?;
    sqlx::query("DELETE FROM purge_queue WHERE file_id = $1")
        .bind(id)
        .execute(&state.pool)
        .await?;
    Ok(true)
}

async fn purge_clone(state: &Shared, rag: &Rag) -> Result<bool> {
    let pending: Option<(Uuid, Uuid, Vec<Uuid>, bool)> = sqlx::query_as(
        "UPDATE copy_vector_cleanup SET retry_at = now() + interval '5 minutes'
         WHERE version = (SELECT version FROM copy_vector_cleanup WHERE retry_at <= now()
             ORDER BY retry_at LIMIT 1 FOR UPDATE SKIP LOCKED)
         RETURNING file_id, version, writing, first_pass",
    )
    .fetch_optional(&state.pool)
    .await?;
    let Some((file, version, mut writing, first)) = pending else {
        return Ok(false);
    };
    // A disconnected request has no reliable deadline at a reverse proxy.
    // Probe only its outstanding IDs with backoff; once observed they cannot
    // be sent again (a lease is single-use, with no retries of a PUT).
    let before = writing.len();
    if before > 0 {
        rag.vectors.unobserved(&mut writing).await?;
    }
    if first || writing.len() < before {
        rag.vectors.clear_generation(file, version).await?;
    }
    if writing.is_empty() {
        sqlx::query("DELETE FROM copy_vector_cleanup WHERE version=$1")
            .bind(version)
            .execute(&state.pool)
            .await?;
    } else {
        sqlx::query(
            "UPDATE copy_vector_cleanup SET writing=$2, first_pass=false,
             retry_at=now()+make_interval(secs=>delay_seconds),
             delay_seconds=least(delay_seconds*2,86400) WHERE version=$1",
        )
        .bind(version)
        .bind(&writing)
        .execute(&state.pool)
        .await?;
    }
    Ok(true)
}

async fn cleanup_clones(state: &Shared, rag: &Rag) {
    loop {
        match purge_clone(state, rag).await {
            Ok(true) => continue,
            Ok(false) => (),
            Err(_) => eprintln!("copy vector cleanup failed"),
        }
        time::sleep(Duration::from_secs(5)).await;
    }
}

pub async fn worker(state: Shared) {
    let Some(rag) = &state.rag else {
        return std::future::pending().await;
    };
    // Conversion can run for minutes; do not block recovery behind it.
    tokio::join!(cleanup_clones(&state, rag), index_files(&state, rag));
}

async fn index_files(state: &Shared, rag: &Rag) {
    loop {
        let purged = purge_vectors(state, rag).await.unwrap_or_else(|_| {
            eprintln!("vector cleanup failed");
            false
        });
        let indexed = process_one(state, rag).await.unwrap_or_else(|_| {
            eprintln!("index queue unavailable");
            false
        });
        if !purged && !indexed {
            tokio::select! {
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
    fn preserves_unicode_and_overlapping_context_across_long_runs() {
        let text: String = (0x4e00..0x5300).filter_map(char::from_u32).collect();
        let parts = chunks(&text).unwrap();
        assert!(
            parts
                .iter()
                .all(|p| !p.is_empty() && p.chars().count() <= 480)
        );
        let mut reconstructed = parts[0].to_owned();
        for part in &parts[1..] {
            let start = reconstructed.rfind(part.chars().next().unwrap()).unwrap();
            let overlap = &reconstructed[start..];
            let next = part.strip_prefix(overlap).unwrap();
            reconstructed.push_str(next);
        }
        assert_eq!(reconstructed, text);
    }
}
