use std::path::PathBuf;

use fileloft_core::{
    error::TusError,
    info::{UploadId, UploadInfo},
    store::{SendDataStore, SendUpload},
};
use fileloft_store_fs::{FileStore, store::FileUpload};
use sqlx::PgPool;
use tokio::{
    fs::{self, File},
    io::{AsyncSeekExt, SeekFrom},
};
use uuid::Uuid;

use crate::error::{Result, ServiceError as Error};

pub struct Storage {
    root: PathBuf,
    store: FileStore,
    pub max_upload: i64,
}

impl Storage {
    pub async fn new(root: PathBuf, max_upload: i64) -> std::io::Result<Self> {
        fs::create_dir_all(&root).await?;
        let store = FileStore::new(&root);
        Ok(Self {
            root,
            store,
            max_upload,
        })
    }

    pub async fn open(&self, id: Uuid) -> Result<FileUpload, TusError> {
        self.store.get_upload(&UploadId(id.to_string())).await
    }

    // Reserve the DB node before allocating anything on disk. Serialize only
    // first use against deletion, never hold a transaction for the body stream.
    pub async fn upload(&self, pool: &PgPool, id: Uuid, size: u64) -> Result<FileUpload> {
        match self.open(id).await {
            Ok(upload) => return Ok(upload),
            Err(TusError::NotFound(_)) => (),
            Err(e) => return Err(e.into()),
        }
        let mut tx = pool.begin().await?;
        sqlx::query("SELECT id FROM nodes WHERE id = $1 AND NOT complete FOR UPDATE")
            .bind(id)
            .fetch_optional(&mut *tx)
            .await?
            .ok_or(Error::NotFound)?;
        let upload = match self.open(id).await {
            Err(TusError::NotFound(_)) => {
                self.store
                    .create_upload(UploadInfo::new(UploadId(id.to_string()), Some(size)))
                    .await?
            }
            other => other?,
        };
        tx.commit().await?;
        Ok(upload)
    }

    // Fileloft's read_content erases AsyncSeek. Seek in its published UUID file
    // for ranges rather than discarding gigabytes from the beginning of a stream.
    pub async fn range(&self, id: Uuid, size: u64, start: u64) -> Result<File> {
        let info = self.open(id).await?.get_info().await?;
        if !info.is_complete() || info.offset != size {
            return Err(Error::Conflict("upload incomplete"));
        }
        let mut file = File::open(self.root.join(id.to_string())).await?;
        if file.metadata().await?.len() != size {
            return Err(Error::Conflict("stored size mismatch"));
        }
        file.seek(SeekFrom::Start(start)).await?;
        Ok(file)
    }

    pub async fn delete(&self, id: Uuid) -> Result<(), TusError> {
        match self.open(id).await {
            Ok(file) => file.delete().await,
            Err(TusError::NotFound(_)) => Ok(()), // never started or already purged
            Err(e) => Err(e),
        }
    }
}
