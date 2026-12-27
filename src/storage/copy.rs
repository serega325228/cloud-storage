use fileloft_core::{
    SendDataStore, SendInfoStore, SendUpload, UploadId, UploadInfo,
    chunk::{ChunkOptions, write_chunk},
    range::ContentReader,
};
use sha2::{Digest, Sha256};
use sqlx::PgPool;
use tokio::{
    io::{self, AsyncReadExt},
    task,
};
use tokio_util::io::InspectReader;
use uuid::Uuid;

use super::{Backend, Storage, Volume};
use crate::error::{Result, ServiceError as Error};

const CHUNK: u64 = 4 * 1024 * 1024;
const RESERVE: u64 = 16 * 1024 * 1024;

impl Storage {
    pub(crate) async fn check_copy_capacity(&self, bytes: u64) -> Result<()> {
        let root = self.root.clone();
        let stats = task::spawn_blocking(move || rustix::fs::statvfs(root))
            .await
            .map_err(anyhow::Error::from)?
            .map_err(io::Error::from)?;
        let available = stats.f_bavail.saturating_mul(stats.f_frsize);
        // Parts coexist with the assembled file on JSON volumes. Leave room
        // for metadata and recovery; concurrent writes can still exhaust disk.
        let copies = match self.backend {
            Backend::Postgres(_) => 1,
            Backend::Json(_) => 2,
        };
        if available < RESERVE || bytes > (available - RESERVE) / copies {
            return Err(Error::TooLarge);
        }
        Ok(())
    }

    pub(crate) async fn copy_file(&self, source: Uuid, dest: Uuid, size: u64) -> Result<()> {
        if size > self.max_upload as u64 {
            return Err(Error::TooLarge);
        }
        let reader = self.read(source).await?;
        match &self.backend {
            Backend::Postgres(volume) => {
                volume
                    .stage_copy(&self.pool, source, dest, size, reader)
                    .await?;
                volume
                    .apply_handoff(&self.pool, &UploadId(dest.to_string()), None)
                    .await?;
            }
            Backend::Json(volume) => {
                volume
                    .stage_copy(&self.pool, source, dest, size, reader)
                    .await?;
            }
        }
        Ok(())
    }
}

impl<I: SendInfoStore + Sync + 'static> Volume<I> {
    async fn stage_copy(
        &self,
        pool: &PgPool,
        source: Uuid,
        dest: Uuid,
        size: u64,
        reader: ContentReader,
    ) -> Result<()> {
        // Terminal cleanup deletes the item before purge can run. Fence just
        // the allocation against that delete, even if the worker is dropped.
        // From then on Fileloft serializes writes and deletion by generation;
        // never reopen or recreate a missing destination on this path.
        let (store, pool) = (self.store.clone(), pool.clone());
        let upload = task::spawn(async move {
            let mut tx = pool.begin().await?;
            sqlx::query("SELECT FROM copy_items WHERE dest_id = $1 AND source_id = $2 AND size = $3 FOR UPDATE")
                .bind(dest)
                .bind(source)
                .bind(size as i64)
                .fetch_optional(&mut *tx)
                .await?
                .ok_or(Error::NotFound)?;
            let info = UploadInfo::new(UploadId(dest.to_string()), Some(size));
            let upload = store.create_upload(info).await?;
            tx.commit().await?;
            Ok::<_, Error>(upload)
        }).await.map_err(anyhow::Error::from)??;
        copy_payload(upload, reader, size).await
    }
}

async fn copy_payload(mut upload: impl SendUpload, reader: ContentReader, size: u64) -> Result<()> {
    let mut expected = Sha256::new();
    let mut source = InspectReader::new(reader, |bytes: &[u8]| expected.update(bytes));
    let mut offset = 0;
    loop {
        let len = (size - offset).min(CHUNK);
        // Let Fileloft probe for excess bytes on the last chunk, including
        // the empty-file case. Intermediate chunks end at an artificial EOF.
        let last = offset + len == size;
        let options = ChunkOptions {
            declared_size: Some(size),
            exact_length: Some(len),
            ..Default::default()
        };
        offset = write_chunk(
            &mut upload,
            offset,
            &mut (&mut source).take(len + u64::from(last)),
            options,
        )
        .await?;
        if last {
            break;
        }
    }
    upload.finalize().await?;
    verify_copy(upload.read_content().await?, size, expected).await
}

async fn verify_copy(reader: ContentReader, size: u64, expected: Sha256) -> Result<()> {
    let mut actual = Sha256::new();
    let mut payload = InspectReader::new(reader, |bytes: &[u8]| actual.update(bytes));
    let copied = io::copy(&mut payload, &mut io::sink()).await?;
    if copied != size || actual.finalize() != expected.finalize() {
        return Err(Error::Checksum);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::io::Cursor;

    use fileloft_store_fs::FileStore;

    use super::*;

    #[tokio::test]
    async fn copies_empty_and_multi_chunk_files_and_rejects_wrong_lengths() {
        let dir = tempfile::tempdir().unwrap();
        let store = FileStore::new(dir.path());
        for (size, actual) in [(0, 0), (CHUNK + 1, CHUNK + 1), (0, 1), (1, 0), (1, 2)] {
            let id = UploadId(Uuid::new_v4().to_string());
            let info = UploadInfo::new(id.clone(), Some(size));
            let upload = store.create_upload(info).await.unwrap();
            let input = io::repeat(7).take(actual);
            let result = copy_payload(upload, Box::new(input), size).await;
            if size != actual {
                assert!(result.is_err());
                assert!(
                    store
                        .get_upload(&id)
                        .await
                        .unwrap()
                        .read_content()
                        .await
                        .is_err()
                );
            } else {
                result.unwrap();
                let mut output = store
                    .get_upload(&id)
                    .await
                    .unwrap()
                    .read_content()
                    .await
                    .unwrap();
                assert_eq!(io::copy(&mut output, &mut io::sink()).await.unwrap(), size);
            }
        }
    }

    #[tokio::test]
    async fn rejects_equal_length_corruption_on_readback() {
        let reader = Box::new(Cursor::new(b"abc"));
        let expected = Sha256::new_with_prefix(b"abd");
        assert!(matches!(
            verify_copy(reader, 3, expected).await,
            Err(Error::Checksum)
        ));
    }
}
