use std::{io::Cursor, path::Path};

use fileloft_core::{
    SendDataStore, SendUpload, UploadInfo, checksum::ChecksumAlgorithm, metadata::ProgressUpdate,
    range::ByteRange,
};
use sqlx::{
    AssertSqlSafe,
    postgres::{PgConnectOptions, PgPoolOptions},
};
use tokio::{fs, io::AsyncReadExt};

use super::*;
use crate::storage::MetadataMode;

pub(crate) struct Database {
    pub(crate) pool: PgPool,
    admin: PgPool,
    schema: String,
}

impl Database {
    pub(crate) async fn new() -> Self {
        let db = Self::empty().await;
        crate::db::MIGRATOR.run(&db.pool).await.unwrap();
        db
    }

    async fn empty() -> Self {
        let options: PgConnectOptions = std::env::var("CLOUD_STORAGE_TEST_DATABASE_URL")
            .expect("provide a disposable PostgreSQL instance")
            .parse()
            .unwrap();
        let admin = PgPoolOptions::new()
            .connect_with(options.clone())
            .await
            .unwrap();
        let schema = format!("storage_test_{}", Uuid::new_v4().simple());
        sqlx::query(AssertSqlSafe(format!("CREATE SCHEMA {schema}")))
            .execute(&admin)
            .await
            .unwrap();
        let pool = PgPoolOptions::new()
            .connect_with(options.options([("search_path", &schema)]))
            .await
            .unwrap();
        Self {
            pool,
            admin,
            schema,
        }
    }

    pub(crate) async fn close(self) {
        self.pool.close().await;
        sqlx::query(AssertSqlSafe(format!(
            "DROP SCHEMA {} CASCADE",
            self.schema
        )))
        .execute(&self.admin)
        .await
        .unwrap();
    }
}

impl Database {
    pub(crate) async fn reconcile(&self, storage: &Storage) {
        let pass = Maintenance::default()
            .reconcile(storage, &self.pool)
            .await
            .unwrap();
        assert_eq!(pass.failures, 0);
    }
}

#[tokio::test]
#[ignore = "requires CLOUD_STORAGE_TEST_DATABASE_URL pointing to disposable PostgreSQL"]
async fn migrations_adopt_existing_nodes_and_preserve_volume_identity() {
    let db = Database::empty().await;
    let pool = &db.pool;
    sqlx::raw_sql(include_str!(
        "../../../migrations/202612260001_baseline.sql"
    ))
    .execute(pool)
    .await
    .unwrap();
    let owner = new_owner(pool).await;
    let file = new_file(pool, owner, 6, "disabled").await;
    let authority =
        || sqlx::query_scalar::<_, Uuid>("SELECT id FROM fileloft_authority").fetch_one(pool);
    let original = authority().await.unwrap();

    let migrate = || crate::db::MIGRATOR.run(pool);
    tokio::try_join!(migrate(), migrate()).unwrap();
    migrate().await.unwrap();
    assert_eq!(authority().await.unwrap(), original);
    assert_eq!(
        projection(pool, file).await,
        Some((false, "disabled".into()))
    );
    sqlx::query("SELECT j.status, i.dest_id, l.token_digest FROM copy_jobs j
                 JOIN copy_items i ON i.job_id=j.id JOIN share_links l ON l.node_id=i.source_id LIMIT 0")
        .execute(pool)
        .await
        .unwrap();
    db.close().await;
}

async fn new_owner(pool: &PgPool) -> Uuid {
    let id = Uuid::new_v4();
    sqlx::query("INSERT INTO users VALUES ($1, 'owner', '')")
        .bind(id)
        .execute(pool)
        .await
        .unwrap();
    id
}

async fn new_file(pool: &PgPool, owner: Uuid, size: i64, index: &str) -> Uuid {
    let id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO nodes(id, owner_id, name, kind, size, complete, index_method, index_status)
         VALUES ($1, $2, $3, 'file', $4, false, 'text', $5)",
    )
    .bind(id)
    .bind(owner)
    .bind(id.to_string())
    .bind(size)
    .bind(index)
    .execute(pool)
    .await
    .unwrap();
    id
}

async fn projection(pool: &PgPool, id: Uuid) -> Option<(bool, String)> {
    sqlx::query_as("SELECT complete, index_status FROM nodes WHERE id = $1")
        .bind(id)
        .fetch_optional(pool)
        .await
        .unwrap()
}

async fn bytes(storage: &Storage, id: Uuid) -> Vec<u8> {
    let mut result = Vec::new();
    storage
        .read(id)
        .await
        .unwrap()
        .read_to_end(&mut result)
        .await
        .unwrap();
    result
}

async fn open(root: &Path, pool: &PgPool, mode: MetadataMode) -> Storage {
    Storage::new(root.into(), 6, pool, mode).await.unwrap()
}

#[tokio::test]
#[ignore = "requires CLOUD_STORAGE_TEST_DATABASE_URL pointing to disposable PostgreSQL"]
async fn postgres_recovers_publication_and_reclaims_payloads_without_head() {
    let db = Database::new().await;
    let pool = &db.pool;
    let root = tempfile::tempdir().unwrap();
    let storage = open(root.path(), pool, MetadataMode::Postgres).await;
    let owner = new_owner(pool).await;
    let resumed = new_file(pool, owner, 6, "disabled").await;
    let exact = || ChunkOptions {
        exact_length: Some(3),
        ..Default::default()
    };
    assert_eq!(
        storage
            .write(pool, resumed, 6, 0, &mut Cursor::new(b"abc"), exact())
            .await
            .unwrap(),
        3
    );
    assert!(matches!(
        storage
            .write(pool, resumed, 6, 3, &mut Cursor::new(b"d"), exact())
            .await,
        Err(Error::Invalid("chunk length mismatch"))
    ));
    let corrupt = ChunkOptions {
        checksum: Some((ChecksumAlgorithm::Sha256, vec![0; 32])),
        ..exact()
    };
    assert!(matches!(
        storage
            .write(pool, resumed, 6, 3, &mut Cursor::new(b"def"), corrupt)
            .await,
        Err(Error::Checksum)
    ));
    drop(storage);
    let storage = open(root.path(), pool, MetadataMode::Postgres).await;
    assert_eq!(storage.status(resumed).await.unwrap().unwrap().offset, 3);
    assert_eq!(
        storage
            .write(pool, resumed, 6, 3, &mut Cursor::new(b"def"), exact())
            .await
            .unwrap(),
        6
    );
    assert_eq!(
        projection(pool, resumed).await,
        Some((true, "disabled".into()))
    );

    let empty = new_file(pool, owner, 0, "disabled").await;
    let renamed = new_file(pool, owner, 4, "pending").await;
    let published = new_file(pool, owner, 4, "disabled").await;
    let removed = new_file(pool, owner, 4, "pending").await;
    let Backend::Postgres(volume) = &storage.backend else {
        unreachable!()
    };
    for id in [renamed, published, removed] {
        let key = UploadId(id.to_string());
        let mut upload = volume
            .store
            .create_upload(UploadInfo::new(key.clone(), Some(4)))
            .await
            .unwrap();
        upload
            .write_chunk(0, &mut Cursor::new(b"data"))
            .await
            .unwrap();
        if id == renamed {
            // Interruption after rename but before the publication transaction.
            let generation = volume.metadata.get(&key).await.unwrap().generation.unwrap();
            volume
                .metadata
                .mutate_progress(&key, Some(generation), ProgressUpdate::Approve)
                .await
                .unwrap();
            let working = root
                .path()
                .join(".fileloft..state/uploads")
                .join(key.as_str())
                .join(format!("payload-{generation}"));
            fs::rename(working, root.path().join(key.as_str()))
                .await
                .unwrap();
        } else {
            upload.finalize().await.unwrap(); // interruption before projecting the handoff
        }
        assert!(!projection(pool, id).await.unwrap().0);
    }
    let mut tx = pool.begin().await.unwrap();
    sqlx::query("DELETE FROM nodes WHERE id = $1")
        .bind(removed)
        .execute(&mut *tx)
        .await
        .unwrap();
    sqlx::query("INSERT INTO purge_queue(file_id, vectors) VALUES ($1, true)")
        .bind(removed)
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    drop(storage);

    let wrong = tempfile::tempdir().unwrap();
    let wrong_volume = Storage::new(wrong.path().into(), 6, pool, MetadataMode::Postgres).await;
    assert!(
        matches!(wrong_volume, Err(error) if error.to_string().contains("different payload volume"))
    );

    let storage = open(root.path(), pool, MetadataMode::Postgres).await;
    let mut worker = Maintenance::default();
    assert_eq!(worker.reconcile(&storage, pool).await.unwrap().failures, 0);
    assert_eq!(
        projection(pool, renamed).await,
        Some((true, "queued".into()))
    );
    assert_eq!(
        projection(pool, published).await,
        Some((true, "disabled".into()))
    );
    assert_eq!(
        projection(pool, empty).await,
        Some((true, "disabled".into()))
    );
    assert_eq!(projection(pool, removed).await, None);
    assert_eq!(bytes(&storage, renamed).await, b"data");
    assert_eq!(bytes(&storage, published).await, b"data");
    assert!(bytes(&storage, empty).await.is_empty());
    assert!(!root.path().join(removed.to_string()).exists());
    let vectors: (bool, bool) =
        sqlx::query_as("SELECT payload, vectors FROM purge_queue WHERE file_id = $1")
            .bind(removed)
            .fetch_one(pool)
            .await
            .unwrap();
    assert_eq!(vectors, (false, true));
    let pending: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT FROM fileloft_uploads WHERE handoff_pending OR id = $1)",
    )
    .bind(removed.to_string())
    .fetch_one(pool)
    .await
    .unwrap();
    assert!(!pending);
    assert!(root.path().read_dir().unwrap().all(|entry| {
        entry
            .unwrap()
            .path()
            .extension()
            .is_none_or(|ext| ext != "info")
    }));

    sqlx::query("UPDATE nodes SET index_status = 'processing' WHERE id = $1")
        .bind(renamed)
        .execute(pool)
        .await
        .unwrap();
    assert_eq!(
        Maintenance::default()
            .reconcile(&storage, pool)
            .await
            .unwrap()
            .failures,
        0
    );
    assert_eq!(
        projection(pool, renamed).await,
        Some((true, "processing".into()))
    );

    let range = ByteRange::From {
        start: 2,
        end: Some(3),
    };
    let mut content = storage.range(resumed, range).await.unwrap().reader;
    storage.delete(resumed).await.unwrap();
    let mut downloaded = Vec::new();
    content.read_to_end(&mut downloaded).await.unwrap();
    assert_eq!(downloaded, b"cd");
    assert!(matches!(
        storage.range(resumed, range).await,
        Err(TusError::NotFound(_))
    ));
    drop(storage);
    db.close().await;
}

#[tokio::test]
#[ignore = "requires CLOUD_STORAGE_TEST_DATABASE_URL pointing to disposable PostgreSQL"]
async fn json_volume_stays_readable_and_is_not_silently_adopted() {
    let db = Database::new().await;
    let pool = &db.pool;
    let root = tempfile::tempdir().unwrap();
    let owner = new_owner(pool).await;
    let legacy = new_file(pool, owner, 6, "disabled").await;
    let mut info = UploadInfo::new(UploadId(legacy.to_string()), Some(6));
    info.offset = 6;
    fs::write(
        root.path().join(format!("{legacy}.info")),
        serde_json::to_vec(&info).unwrap(),
    )
    .await
    .unwrap();
    fs::write(root.path().join(legacy.to_string()), b"legacy")
        .await
        .unwrap();
    assert!(
        Storage::new(root.path().into(), 6, pool, MetadataMode::Postgres)
            .await
            .is_err()
    );
    let empty_root = tempfile::tempdir().unwrap();
    assert!(
        Storage::new(empty_root.path().into(), 6, pool, MetadataMode::Postgres)
            .await
            .is_err()
    );
    let storage = open(root.path(), pool, MetadataMode::Json).await;
    assert_eq!(
        Maintenance::default()
            .reconcile(&storage, pool)
            .await
            .unwrap()
            .failures,
        0
    );
    assert_eq!(
        projection(pool, legacy).await,
        Some((true, "disabled".into()))
    );
    assert_eq!(bytes(&storage, legacy).await, b"legacy");
    drop(storage);
    db.close().await;
}
