use std::time::Duration;

use anyhow::{Context, Result, ensure};
use fileloft_core::store::SendUpload;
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

async fn process_one(state: &Shared) -> Result<bool> {
    let Some(rag) = &state.rag else {
        return Ok(false);
    };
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
    let pending: Option<(Uuid, bool, bool)> = sqlx::query_as(
        "UPDATE purge_queue SET retry_at = now() + interval '1 minute'
        WHERE file_id = (SELECT file_id FROM purge_queue WHERE retry_at <= now() AND (payload OR $1)
            ORDER BY retry_at LIMIT 1 FOR UPDATE SKIP LOCKED) RETURNING file_id, payload, vectors",
    )
    .bind(state.rag.is_some())
    .fetch_optional(&state.pool)
    .await?;
    let Some((id, payload, vectors)) = pending else {
        return Ok(false);
    };
    if payload {
        state.storage.delete(id).await?;
    }
    if vectors {
        // Storage-only mode must still erase the bytes. Keep the vector
        // tombstone until the operator enables AI again.
        if payload {
            sqlx::query("UPDATE purge_queue SET payload = false WHERE file_id = $1")
                .bind(id)
                .execute(&state.pool)
                .await?;
        }
        let Some(rag) = &state.rag else {
            return Ok(true);
        };
        rag.vectors.clear(id).await?;
    }
    sqlx::query("DELETE FROM purge_queue WHERE file_id = $1")
        .bind(id)
        .execute(&state.pool)
        .await?;
    Ok(true)
}

pub async fn worker(state: Shared) {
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
