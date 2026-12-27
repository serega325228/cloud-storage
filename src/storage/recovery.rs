use std::{fmt, time::Duration};

use fileloft_core::{
    SendInfoStore, TusError, UploadId, chunk::ChunkOptions, metadata::Publication,
};
use fileloft_store_fs::{RecoveryCursor, RecoveryOptions};
use sqlx::PgPool;
use tokio::{io, time};
use uuid::Uuid;

use super::{Backend, Storage, project_legacy};
use crate::{
    error::{Result, ServiceError as Error},
    state::Shared,
};

#[cfg(test)]
pub(super) mod tests;

const BATCH: u32 = 32;

#[derive(Default)]
pub(crate) struct Maintenance {
    scan: RecoveryCursor,
    handoff_after: Option<UploadId>,
    node_after: Uuid,
    busy: bool,
}

#[derive(Default)]
struct Pass {
    more: bool,
    notify_index: bool,
    failures: usize,
    last_error: Option<(String, Error)>,
}

impl Pass {
    fn record(&mut self, object: impl fmt::Display, result: Result<bool>) {
        match result {
            Ok(notify) => self.notify_index |= notify,
            Err(error) => {
                self.failures += 1;
                self.last_error = Some((object.to_string(), error));
            }
        }
    }
}

impl Maintenance {
    pub async fn tick(&mut self, state: &Shared) -> Result<()> {
        let pass = self.reconcile(&state.storage, &state.pool).await?;
        self.busy = pass.more;
        if pass.notify_index {
            state.work.notify_one();
        }
        if let Some((id, error)) = pass.last_error {
            eprintln!(
                "storage maintenance: {} failures, last for {id:?}: {error}",
                pass.failures
            );
        }
        Ok(())
    }

    pub async fn run(mut self, state: &Shared) {
        loop {
            time::sleep(Duration::from_secs(if self.busy { 1 } else { 5 })).await;
            if let Err(error) = self.tick(state).await {
                eprintln!("storage maintenance unavailable: {error}");
                self.busy = false;
            }
        }
    }

    async fn reconcile(&mut self, storage: &Storage, pool: &PgPool) -> Result<Pass> {
        let mut pass = Pass::default();
        purge_payloads(storage, pool, &mut pass).await?;
        let opts = RecoveryOptions::default(); // this API does not expire uploads
        let hooks = Default::default();
        let report = match &storage.backend {
            Backend::Postgres(volume) => {
                volume
                    .store
                    .recover_batch(&mut self.scan, opts, &hooks)
                    .await
            }
            Backend::Json(volume) => {
                volume
                    .store
                    .recover_batch(&mut self.scan, opts, &hooks)
                    .await
            }
        }?;
        pass.more |= !report.cycle_complete;
        pass.failures += report.failures;
        if let Some((id, error)) = report.last_error {
            pass.last_error = Some((id, error.into()));
        }
        if let Some(orphan) = report.first_orphan {
            eprintln!(
                "storage maintenance: {} unknown entries retained, first {orphan:?}",
                report.orphans
            );
        }

        if let Backend::Postgres(volume) = &storage.backend {
            let pending = volume
                .metadata
                .pending_handoffs(volume.namespace, self.handoff_after.as_ref(), BATCH)
                .await?;
            let full = pending.len() == BATCH as usize;
            for upload in pending {
                pass.record(
                    &upload.id,
                    volume
                        .apply_handoff(pool, &upload.id, upload.generation)
                        .await,
                );
                self.handoff_after = Some(upload.id);
            }
            // Failed candidates do not hold up the rest of the queue. Retry on
            // the next bounded pass, even when there is no client traffic.
            if !full {
                self.handoff_after = None;
            }
            pass.more |= full;
        }

        self.reconcile_nodes(storage, pool, &mut pass).await?;
        Ok(pass)
    }

    async fn reconcile_nodes(
        &mut self,
        storage: &Storage,
        pool: &PgPool,
        pass: &mut Pass,
    ) -> Result<()> {
        // Zero-byte node creation may have committed before allocating a slot.
        // JSON volumes also need to catch up nodes not projected before exit.
        let query = match &storage.backend {
            Backend::Postgres(_) => {
                "SELECT id, size FROM nodes WHERE kind = 'file' AND NOT complete AND size = 0 AND id > $1 ORDER BY id LIMIT $2"
            }
            Backend::Json(_) => {
                "SELECT id, size FROM nodes WHERE kind = 'file' AND NOT complete AND id > $1 ORDER BY id LIMIT $2"
            }
        };
        let nodes = sqlx::query_as::<_, (Uuid, i64)>(query)
            .bind(self.node_after)
            .bind(i64::from(BATCH))
            .fetch_all(pool)
            .await?;
        let full = nodes.len() == BATCH as usize;
        for (id, size) in nodes {
            pass.record(id, reconcile_node(storage, pool, id, size as u64).await);
            self.node_after = id;
        }
        if !full {
            self.node_after = Uuid::nil();
        }
        pass.more |= full;
        Ok(())
    }
}

async fn reconcile_node(storage: &Storage, pool: &PgPool, id: Uuid, size: u64) -> Result<bool> {
    let key = UploadId(id.to_string());
    match &storage.backend {
        Backend::Postgres(volume) => match volume.metadata.get(&key).await {
            Ok(_) => return Ok(false), // Fileloft recovery and the outbox own it
            Err(TusError::NotFound(_)) => (),
            Err(error) => return Err(error.into()),
        },
        Backend::Json(volume) => match volume.metadata.get(&key).await {
            Ok(state) => {
                if state.deleting || state.publication != Publication::Published {
                    return Ok(false);
                }
                if state
                    .payload_namespace
                    .is_some_and(|namespace| namespace != volume.namespace)
                {
                    return Err(Error::Conflict("wrong payload namespace"));
                }
                if state.size != Some(size) {
                    return Err(Error::Conflict("stored size mismatch"));
                }
                volume.metadata.confirm_durable(&key).await?;
                return project_legacy(pool, id, size).await;
            }
            Err(TusError::NotFound(_)) => (),
            Err(error) => return Err(error.into()),
        },
    }
    if size == 0 {
        match storage
            .write(pool, id, 0, 0, &mut io::empty(), ChunkOptions::default())
            .await
        {
            Ok(_) | Err(Error::NotFound) => (), // the node may have been deleted
            Err(error) => return Err(error),
        }
    }
    Ok(false)
}

async fn purge_payloads(storage: &Storage, pool: &PgPool, pass: &mut Pass) -> Result<()> {
    for _ in 0..BATCH {
        let pending: Option<(Uuid, bool)> = sqlx::query_as(
            "UPDATE purge_queue SET retry_at = now() + interval '1 minute'
             WHERE file_id = (SELECT q.file_id FROM purge_queue q WHERE q.payload AND q.retry_at <= now()
                 AND NOT EXISTS (SELECT FROM copy_items WHERE dest_id = q.file_id)
                 AND NOT EXISTS (SELECT FROM nodes WHERE id = q.file_id)
                 ORDER BY q.retry_at LIMIT 1 FOR UPDATE OF q SKIP LOCKED)
             RETURNING file_id, vectors",
        )
        .fetch_optional(pool)
        .await?;
        let Some((id, vectors)) = pending else {
            return Ok(());
        };
        pass.record(id, purge_payload(storage, pool, id, vectors).await);
    }
    pass.more = true;
    Ok(())
}

async fn purge_payload(storage: &Storage, pool: &PgPool, id: Uuid, vectors: bool) -> Result<bool> {
    storage.delete(id).await?;
    let query = if vectors {
        "UPDATE purge_queue SET payload = false, retry_at = now() WHERE file_id = $1 AND payload"
    } else {
        "DELETE FROM purge_queue WHERE file_id = $1 AND payload"
    };
    sqlx::query(query).bind(id).execute(pool).await?;
    Ok(vectors)
}
