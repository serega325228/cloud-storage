mod copy;
mod recovery;

use std::path::PathBuf;

use anyhow::{Context, ensure};
use fileloft_core::{
    SendDataStore, SendInfoStore, SendUpload, TusError, UploadId, UploadInfo,
    chunk::{ChunkOptions, CompletionMode, complete_upload, write_chunk},
    metadata::UploadIdentity,
    range::{ByteRange, ContentReader, RangeRead},
};
use fileloft_info_postgres::PostgresInfoStore;
use fileloft_store_fs::{FileInfoStore, FileStore, store::FileUpload};
use sqlx::{PgConnection, PgPool, postgres::PgPoolOptions};
use tokio::{fs, io::AsyncRead};
use uuid::Uuid;

use crate::error::{Result, ServiceError as Error};

pub(crate) use recovery::Maintenance;
#[cfg(test)]
pub(crate) use recovery::tests::Database;

pub enum MetadataMode {
    Postgres,
    Json,
}

struct Volume<I> {
    store: FileStore<I>,
    metadata: I,
    namespace: Uuid,
}

enum Backend {
    Postgres(Volume<PostgresInfoStore>),
    Json(Volume<FileInfoStore>),
}

pub struct Storage {
    backend: Backend,
    pool: PgPool,
    root: PathBuf,
    pub max_upload: i64,
}

type ChunkBody<'a> = dyn AsyncRead + Unpin + Send + 'a;

impl Storage {
    pub async fn new(
        root: PathBuf,
        max_upload: i64,
        pool: &PgPool,
        mode: MetadataMode,
    ) -> anyhow::Result<Self> {
        fs::create_dir_all(&root).await?;
        let backend = match mode {
            MetadataMode::Postgres => {
                // Allocation holds a node lock using the application pool.
                // Fileloft must be able to acquire a connection independently.
                let metadata_pool = PgPoolOptions::new()
                    .max_connections(8)
                    .connect_with(pool.connect_options().as_ref().clone())
                    .await?;
                let metadata = PostgresInfoStore::new(metadata_pool).with_publication_handoff();
                let store =
                    FileStore::with_info_store(&root, metadata.clone()).with_single_file_layout();
                let namespace = store.namespace().await.context(
                    "open PostgreSQL-backed volume; existing JSON volumes require STORAGE_METADATA=json and an explicit cutover",
                )?;
                bind_volume(pool, namespace).await?;
                Backend::Postgres(Volume {
                    store,
                    metadata,
                    namespace,
                })
            }
            MetadataMode::Json => {
                let has_binding_table: bool =
                    sqlx::query_scalar("SELECT to_regclass('storage_volume') IS NOT NULL")
                        .fetch_one(pool)
                        .await?;
                if has_binding_table {
                    let bound: bool =
                        sqlx::query_scalar("SELECT EXISTS (SELECT FROM storage_volume)")
                            .fetch_one(pool)
                            .await?;
                    ensure!(
                        !bound,
                        "database is already bound to PostgreSQL upload metadata"
                    );
                }
                let metadata = FileInfoStore::new(&root);
                let store = FileStore::new(&root);
                let namespace = store.namespace().await?;
                Backend::Json(Volume {
                    store,
                    metadata,
                    namespace,
                })
            }
        };
        Ok(Self {
            backend,
            pool: pool.clone(),
            root,
            max_upload,
        })
    }

    pub async fn status(&self, id: Uuid) -> Result<Option<UploadInfo>, TusError> {
        let id = UploadId(id.to_string());
        match &self.backend {
            Backend::Postgres(volume) => volume.status(&id).await,
            Backend::Json(volume) => volume.status(&id).await,
        }
    }

    pub async fn write(
        &self,
        pool: &PgPool,
        id: Uuid,
        size: u64,
        offset: u64,
        body: &mut ChunkBody<'_>,
        mut options: ChunkOptions,
    ) -> Result<u64> {
        options.declared_size = Some(size);
        options.max_size = Some(self.max_upload as u64);
        let info = match &self.backend {
            Backend::Postgres(volume) => {
                let info = volume.write(pool, id, size, offset, body, options).await?;
                if info.is_complete() {
                    volume.apply_handoff(pool, &info.id, None).await?;
                }
                info
            }
            Backend::Json(volume) => {
                let info = volume.write(pool, id, size, offset, body, options).await?;
                if info.is_complete() {
                    project_legacy(pool, id, size).await?;
                }
                info
            }
        };
        Ok(info.offset)
    }

    pub async fn read(&self, id: Uuid) -> Result<ContentReader, TusError> {
        let id = UploadId(id.to_string());
        match &self.backend {
            Backend::Postgres(volume) => volume.store.get_upload(&id).await?.read_content().await,
            Backend::Json(volume) => volume.store.get_upload(&id).await?.read_content().await,
        }
    }

    pub async fn range(&self, id: Uuid, range: ByteRange) -> Result<RangeRead, TusError> {
        let id = UploadId(id.to_string());
        match &self.backend {
            Backend::Postgres(volume) => {
                volume.store.get_upload(&id).await?.read_range(range).await
            }
            Backend::Json(volume) => volume.store.get_upload(&id).await?.read_range(range).await,
        }
    }

    async fn delete(&self, id: Uuid) -> Result<(), TusError> {
        let id = UploadId(id.to_string());
        match &self.backend {
            Backend::Postgres(volume) => volume.delete(&id).await,
            Backend::Json(volume) => volume.delete(&id).await,
        }
    }
}

async fn bind_volume(pool: &PgPool, namespace: Uuid) -> anyhow::Result<()> {
    sqlx::query(
        "INSERT INTO storage_volume(namespace)
         SELECT $1 WHERE NOT EXISTS (SELECT FROM nodes WHERE kind = 'file')
             AND NOT EXISTS (SELECT FROM purge_queue)
             AND NOT EXISTS (SELECT FROM copy_items WHERE size IS NOT NULL)
         ON CONFLICT (singleton) DO NOTHING",
    )
    .bind(namespace)
    .execute(pool)
    .await
    .context(
        "missing or incompatible PostgreSQL storage schema; schema.sql is for empty databases only",
    )?;
    let bound =
        sqlx::query_scalar::<_, Uuid>("SELECT namespace FROM storage_volume WHERE singleton")
            .fetch_optional(pool)
            .await?;
    let bound = bound.context("existing files require explicit cutover; keep using the original JSON-backed volume until then")?;
    ensure!(
        bound == namespace,
        "database belongs to a different payload volume"
    );
    Ok(())
}

impl<I: SendInfoStore + Sync + 'static> Volume<I> {
    async fn status(&self, id: &UploadId) -> Result<Option<UploadInfo>, TusError> {
        match self.store.get_upload(id).await {
            Ok(upload) => upload.status_info().await,
            Err(TusError::NotFound(_)) => Ok(None), // no bytes have been allocated
            Err(error) => Err(error),
        }
    }

    async fn write(
        &self,
        pool: &PgPool,
        id: Uuid,
        size: u64,
        offset: u64,
        body: &mut ChunkBody<'_>,
        options: ChunkOptions,
    ) -> Result<UploadInfo> {
        let mut info = UploadInfo::new(UploadId(id.to_string()), Some(size));
        let mut upload = self.allocate(pool, id, &info).await?;
        info.offset = write_chunk(&mut upload, offset, body, options).await?;
        complete_upload(&mut upload, &info, None, CompletionMode::Write).await?;
        Ok(info)
    }

    async fn allocate(&self, pool: &PgPool, id: Uuid, info: &UploadInfo) -> Result<FileUpload<I>> {
        match self.store.get_upload(&info.id).await {
            Ok(upload) => return Ok(upload),
            Err(TusError::NotFound(_)) => (),
            Err(error) => return Err(error.into()),
        }

        // Lock order: node -> Fileloft writer -> metadata. The task owns the
        // node lock until allocation settles, even if the request disconnects.
        let (store, pool, info) = (self.store.clone(), pool.clone(), info.clone());
        tokio::spawn(async move {
            let mut tx = pool.begin().await?;
            let complete: bool = sqlx::query_scalar(
                "SELECT complete FROM nodes WHERE id = $1 AND kind = 'file' FOR UPDATE",
            )
            .bind(id)
            .fetch_optional(&mut *tx)
            .await?
            .ok_or(Error::NotFound)?;
            let upload = match store.get_upload(&info.id).await {
                Err(TusError::NotFound(_)) if !complete => store.create_upload(info).await?,
                other => other?,
            };
            tx.commit().await?;
            Ok(upload)
        })
        .await
        .map_err(anyhow::Error::from)?
    }

    async fn delete(&self, id: &UploadId) -> Result<(), TusError> {
        let upload = match self.store.get_upload(id).await {
            Err(TusError::NotFound(_)) => {
                // A dead allocator's metadata commit can still be in flight.
                self.metadata.confirm_durable(id).await?;
                self.store.get_upload(id).await
            }
            other => other,
        };
        let deleted = match upload {
            Ok(upload) => upload.delete().await,
            Err(error) => Err(error),
        };
        match deleted {
            Err(TusError::NotFound(_)) => Ok(()), // never started or already reclaimed
            other => other,
        }
    }
}

impl Volume<PostgresInfoStore> {
    async fn apply_handoff(
        &self,
        pool: &PgPool,
        id: &UploadId,
        generation: Option<Uuid>,
    ) -> Result<bool> {
        let state = match self.metadata.get(id).await {
            Ok(state) => state,
            Err(TusError::NotFound(_)) => return Ok(false), // purged concurrently
            Err(error) => return Err(error.into()),
        };
        if !state.handoff_pending
            || state.payload_namespace != Some(self.namespace)
            || generation.is_some() && state.generation != generation
        {
            return Ok(false);
        }
        let node = Uuid::parse_str(id.as_str()).context("publication has a non-node upload ID")?;
        let size = state
            .size
            .context("publication is missing its declared size")?;
        let identity = UploadIdentity {
            id: state.id,
            generation: state.generation,
        };
        let mut tx = pool.begin().await?;
        // Take the node lock first, as allocation does. The visibility change
        // is not committed unless Fileloft claims this exact publication.
        let changed = project_node(&mut tx, node, size).await?;
        if self
            .metadata
            .acknowledge_handoff(&mut tx, self.namespace, &identity)
            .await?
        {
            tx.commit().await?;
            Ok(changed)
        } else {
            tx.rollback().await?;
            Ok(false)
        }
    }
}

async fn project_node(db: &mut PgConnection, id: Uuid, size: u64) -> Result<bool> {
    // A copy handoff only marks the Fileloft payload durable. Recovery may
    // acknowledge it before verification; only the job publishes the tree.
    let updated = sqlx::query_scalar::<_, i64>(
        "UPDATE nodes SET complete = true, index_status = CASE WHEN index_status = 'pending'
         THEN 'queued' ELSE index_status END WHERE id = $1 AND kind = 'file' AND NOT complete
         AND NOT EXISTS (SELECT FROM copy_items WHERE dest_id = $1)
         RETURNING size",
    )
    .bind(id)
    .fetch_optional(db)
    .await?;
    if updated.is_some_and(|actual| actual as u64 != size) {
        return Err(Error::Conflict("stored size mismatch"));
    }
    Ok(updated.is_some())
}

async fn project_legacy(pool: &PgPool, id: Uuid, size: u64) -> Result<bool> {
    let mut tx = pool.begin().await?;
    let changed = project_node(&mut tx, id, size).await?;
    tx.commit().await?;
    Ok(changed)
}
