mod clone;

use std::time::Duration;

use sqlx::{FromRow, PgConnection, PgPool};
use tokio::time;
use uuid::Uuid;

use super::{Job, check_parent};
use crate::{
    error::{Result, ServiceError as Error},
    extract,
    state::Shared,
};

#[derive(FromRow)]
struct Lease {
    id: Uuid,
    requester_id: Uuid,
    parent_id: Option<Uuid>,
    copy_index: bool,
}

#[derive(FromRow)]
struct Item {
    source_id: Uuid,
    dest_id: Uuid,
    dest_parent: Option<Uuid>,
    size: Option<i64>,
    name: String,
}

// The caller holds the job row lock. No payload IDs come from request data.
pub(super) async fn abandon(db: &mut PgConnection, id: Uuid, code: Option<&str>) -> Result<Job> {
    clone::discard(db, id, true).await?;
    Ok(sqlx::query_as(
        "UPDATE copy_jobs SET finished_at=now(), lease_until=NULL, parent_id=NULL,
        status=CASE WHEN $2::text IS NULL THEN 'canceled' ELSE 'failed' END,error_code=$2
        WHERE id=$1 RETURNING *",
    )
    .bind(id)
    .bind(code)
    .fetch_one(db)
    .await?)
}

async fn claim(pool: &PgPool) -> Result<Option<Lease>> {
    let mut tx = pool.begin().await?;
    // Serialize only scheduling. An expired job never reuses a payload or lease.
    sqlx::query("SELECT pg_advisory_xact_lock(193711,1)")
        .execute(&mut *tx)
        .await?;
    sqlx::query(
        "DELETE FROM copy_jobs WHERE id IN (SELECT id FROM copy_jobs
        WHERE finished_at < now()-interval '24 hours' ORDER BY finished_at LIMIT 100)",
    )
    .execute(&mut *tx)
    .await?;
    if let Some((id,canceled)) = sqlx::query_as::<_,(Uuid,bool)>("SELECT id,cancel_requested FROM copy_jobs WHERE status='running' AND lease_until<=now() FOR UPDATE")
        .fetch_optional(&mut *tx).await? {
        abandon(&mut tx,id,(!canceled).then_some("interrupted")).await?;
    }
    let lease = sqlx::query_as("UPDATE copy_jobs SET status='running',lease_until=now()+interval '60 seconds'
        WHERE id=(SELECT id FROM copy_jobs WHERE status='queued' ORDER BY created_at,id LIMIT 1 FOR UPDATE SKIP LOCKED)
        AND NOT EXISTS(SELECT FROM copy_jobs WHERE status='running') RETURNING *")
        .fetch_optional(&mut *tx).await?;
    tx.commit().await?;
    Ok(lease)
}

async fn stage(state: &Shared, lease: &Lease) -> Result<Vec<Item>> {
    let items: Vec<Item> =
        sqlx::query_as("SELECT * FROM copy_items WHERE job_id=$1 ORDER BY dest_id")
            .bind(lease.id)
            .fetch_all(&state.pool)
            .await?;
    state
        .storage
        .check_copy_capacity(items.iter().filter_map(|i| i.size).sum::<i64>() as u64)
        .await?;
    let mut budget = clone::Budget::default();
    for (index, item) in items.iter().enumerate() {
        let Some(size) = item.size else { continue };
        // Complete node IDs are immutable payload identities. Walk the staged
        // path too: a separate direct grant cannot legitimize a moved child.
        let version: Option<Uuid> = sqlx::query_scalar(
            "WITH RECURSIVE path AS (
            SELECT * FROM copy_items WHERE job_id=$1 AND source_id=$2
            UNION ALL SELECT p.* FROM copy_items p JOIN path i ON p.dest_id=i.dest_parent
        ) SELECT CASE WHEN s.index_status='ready' THEN s.index_version END
            FROM copy_jobs j JOIN nodes s ON s.id=$2
            WHERE j.id=$1 AND j.status='running' AND j.lease_until>now() AND NOT j.cancel_requested
            AND NOT EXISTS(SELECT FROM path i LEFT JOIN visible_nodes($3) n ON n.id=i.source_id
                WHERE n.id IS NULL OR NOT n.complete OR n.parent_id IS DISTINCT FROM i.source_parent
                OR n.name<>i.name OR n.size IS DISTINCT FROM i.size)",
        )
        .bind(lease.id)
        .bind(item.source_id)
        .bind(lease.requester_id)
        .fetch_optional(&state.pool)
        .await?
        .ok_or(Error::NotFound)?;
        state
            .storage
            .copy_file(item.source_id, item.dest_id, size as u64)
            .await?;
        if lease.copy_index
            && let Some(version) = version
            && (1..=crate::files::MAX_INDEX_BYTES).contains(&size)
            && extract::method(&item.name).is_some()
        {
            budget.stage(state, lease, item, version).await?;
        }
        sqlx::query("UPDATE copy_jobs SET completed_items=$2 WHERE id=$1 AND status='running' AND NOT cancel_requested RETURNING id")
            .bind(lease.id).bind((index+1) as i32).fetch_optional(&state.pool).await?.ok_or(Error::NotFound)?;
    }
    Ok(items)
}

fn collision(name: &str, file: bool, number: usize) -> String {
    let suffix = format!(" ({number})");
    let (stem, ext) = name
        .rfind('.')
        .filter(|&p| file && p > 0 && name.len() - p + suffix.len() < 255)
        .map_or((name, ""), |p| name.split_at(p));
    let end = stem.floor_char_boundary((255 - ext.len() - suffix.len()).min(stem.len()));
    format!("{}{suffix}{ext}", &stem[..end])
}

async fn publish(pool: &PgPool, lease: &Lease, items: &[Item]) -> Result<()> {
    let mut tx = pool.begin().await?;
    let id = lease.id;
    let user = lease.requester_id;
    sqlx::query(
        "SELECT FROM copy_jobs WHERE id=$1 AND status='running' AND NOT cancel_requested
        AND total_items=$2 AND lease_until>clock_timestamp() FOR UPDATE",
    )
    .bind(id)
    .bind(items.len() as i32)
    .fetch_optional(&mut *tx)
    .await?
    .ok_or(Error::NotFound)?;
    // This bounded, database-only critical section excludes tree and grant
    // writes (including ancestor moves), not downloads or searches.
    sqlx::query("LOCK TABLE nodes, shares IN SHARE ROW EXCLUSIVE MODE")
        .execute(&mut *tx)
        .await?;
    check_parent(&mut tx, user, lease.parent_id).await?;
    let valid: bool = sqlx::query_scalar("SELECT count(*)=$3 FROM copy_items i JOIN visible_nodes($2) n ON n.id=i.source_id
        WHERE i.job_id=$1 AND n.complete AND n.owner_id<>$2 AND n.name=i.name
        AND n.parent_id IS NOT DISTINCT FROM i.source_parent AND n.size IS NOT DISTINCT FROM i.size")
        .bind(id).bind(user).bind(items.len() as i64).fetch_one(&mut *tx).await?;
    if !valid {
        return Err(Error::NotFound);
    }
    let mut roots = Vec::new();
    let mut children = Vec::new();
    let mut methods = Vec::new();
    for item in items {
        if item.dest_parent.is_some() {
            children.push(item.dest_id);
            methods.push(item.size.and_then(|_| extract::method(&item.name)));
            continue;
        }
        let mut number = 0;
        let mut name = item.name.clone();
        loop {
            let inserted = sqlx::query("INSERT INTO nodes(id,owner_id,parent_id,name,kind,size,complete,index_method)
                VALUES($1,$2,$3,$4,CASE WHEN $5::bigint IS NULL THEN 'folder' ELSE 'file' END,$5,true,$6)
                ON CONFLICT(owner_id,parent_id,name) DO NOTHING")
                .bind(item.dest_id).bind(user).bind(lease.parent_id).bind(&name).bind(item.size)
                .bind(item.size.and_then(|_| extract::method(&name))).execute(&mut *tx).await?;
            if inserted.rows_affected() == 1 {
                break;
            }
            number += 1;
            if number > super::MAX_ITEMS {
                return Err(Error::Conflict("too many name collisions"));
            }
            name = collision(&item.name, item.size.is_some(), number);
        }
        roots.push(item.dest_id);
    }
    sqlx::query("INSERT INTO nodes(id,owner_id,parent_id,name,kind,size,complete,index_method)
        SELECT dest_id,$2,dest_parent,name,CASE WHEN size IS NULL THEN 'folder' ELSE 'file' END,size,true,m.method
        FROM copy_items JOIN unnest($3::uuid[],$4::text[]) m(dest_id,method) USING(dest_id) WHERE job_id=$1")
        .bind(id).bind(user).bind(children).bind(methods).execute(&mut *tx).await?;
    if lease.copy_index {
        sqlx::query(include_str!("publish_indexes.sql"))
            .bind(id)
            .execute(&mut *tx)
            .await?;
    }
    clone::discard(&mut tx, id, false).await?;
    sqlx::query("UPDATE copy_jobs SET status='completed',root_ids=$2,completed_items=total_items,
        finished_at=clock_timestamp(),lease_until=NULL,parent_id=NULL WHERE id=$1 AND lease_until>clock_timestamp() RETURNING id")
        .bind(id).bind(roots).fetch_one(&mut *tx).await?;
    tx.commit().await?;
    Ok(())
}

fn failure(error: Error) -> &'static str {
    match error {
        Error::NotFound => "unavailable",
        Error::TooLarge => "capacity",
        Error::Conflict(_) => "conflict",
        _ => "storage",
    }
}

async fn run(state: &Shared, lease: &Lease) -> Result<()> {
    let work = stage(state, lease);
    tokio::pin!(work);
    loop {
        tokio::select! {
            items = &mut work => return publish(&state.pool,lease,&items?).await,
            () = time::sleep(Duration::from_secs(15)) => {
                sqlx::query("UPDATE copy_jobs SET lease_until=now()+interval '60 seconds'
                    WHERE id=$1 AND status='running' AND NOT cancel_requested AND lease_until>now() RETURNING id")
                    .bind(lease.id).fetch_optional(&state.pool).await?.ok_or(Error::NotFound)?;
            }
        }
    }
}

async fn tick(state: &Shared) -> Result<bool> {
    let Some(lease) = claim(&state.pool).await? else {
        return Ok(false);
    };
    if let Err(error) = run(state, &lease).await {
        let mut tx = state.pool.begin().await?;
        // Also handles an ambiguous commit: a completed job is never purged.
        if let Some(canceled) = sqlx::query_scalar::<_, bool>(
            "SELECT cancel_requested FROM copy_jobs WHERE id=$1 AND status='running' FOR UPDATE",
        )
        .bind(lease.id)
        .fetch_optional(&mut *tx)
        .await?
        {
            abandon(&mut tx, lease.id, (!canceled).then(|| failure(error))).await?;
        }
        tx.commit().await?;
    }
    Ok(true)
}

pub(crate) async fn worker(state: &Shared) {
    loop {
        match tick(state).await {
            Ok(true) => continue,
            Ok(false) => (),
            Err(_) => eprintln!("copy worker unavailable"),
        }
        time::sleep(Duration::from_secs(1)).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn failure_codes_never_include_storage_details() {
        assert_eq!(
            failure(Error::Io(std::io::Error::other("private"))),
            "storage"
        );
        assert_eq!(failure(Error::TooLarge), "capacity");
    }

    #[tokio::test]
    #[ignore = "requires CLOUD_STORAGE_TEST_DATABASE_URL pointing to disposable PostgreSQL"]
    async fn legacy_jobs_keep_their_choice_across_migration_and_lease_expiry() {
        let db = crate::storage::Database::new().await;
        let pool = &db.pool;
        // Restore the pre-choice table in this isolated test schema.
        sqlx::raw_sql(
            "ALTER TABLE copy_jobs DROP COLUMN copy_index;
             INSERT INTO users VALUES (gen_random_uuid(),'recipient','');
             INSERT INTO copy_jobs(id,requester_id,request_id,fingerprint)
             SELECT gen_random_uuid(),id,gen_random_uuid(),'legacy' FROM users;",
        )
        .execute(pool)
        .await
        .unwrap();
        sqlx::raw_sql(include_str!(
            "../../../migrations/202612270003_copy_index.sql"
        ))
        .execute(pool)
        .await
        .unwrap();
        let legacy = claim(pool).await.unwrap().unwrap();
        assert!(legacy.copy_index);
        sqlx::query(
            "INSERT INTO copy_jobs(id,requester_id,request_id,fingerprint,copy_index)
             SELECT gen_random_uuid(),id,gen_random_uuid(),'new',false FROM users",
        )
        .execute(pool)
        .await
        .unwrap();
        sqlx::query("UPDATE copy_jobs SET lease_until=now() WHERE status='running'")
            .execute(pool)
            .await
            .unwrap();
        let bytes_only = claim(pool).await.unwrap().unwrap();
        assert!(!bytes_only.copy_index);
        sqlx::query("UPDATE copy_jobs SET lease_until=now(),cancel_requested=true WHERE id=$1")
            .bind(bytes_only.id)
            .execute(pool)
            .await
            .unwrap();
        assert!(claim(pool).await.unwrap().is_none());
        assert!(publish(pool, &bytes_only, &[]).await.is_err());
        let job: Job = sqlx::query_as("SELECT * FROM copy_jobs WHERE id=$1")
            .bind(bytes_only.id)
            .fetch_one(pool)
            .await
            .unwrap();
        assert_eq!(job.status, "canceled");
        assert!(job.root_ids.is_empty());
        db.close().await;
    }

    #[tokio::test]
    #[ignore = "requires CLOUD_STORAGE_TEST_DATABASE_URL pointing to disposable PostgreSQL"]
    async fn expired_worker_cannot_publish_after_restart() {
        use crate::storage::{Database, MetadataMode, Storage};
        use fileloft_core::chunk::ChunkOptions;
        use tokio::io::AsyncReadExt;
        for json in [false, true] {
            let db = Database::new().await;
            let pool = &db.pool;
            let dir = tempfile::tempdir().unwrap();
            let open = || {
                Storage::new(
                    dir.path().into(),
                    64,
                    pool,
                    if json {
                        MetadataMode::Json
                    } else {
                        MetadataMode::Postgres
                    },
                )
            };
            let storage = open().await.unwrap();
            let user = Uuid::new_v4();
            let source = Uuid::new_v4();
            let dest = Uuid::new_v4();
            let job = Uuid::new_v4();
            sqlx::query(
                "INSERT INTO users VALUES ($1,'recipient',''),(gen_random_uuid(),'owner','')",
            )
            .bind(user)
            .execute(pool)
            .await
            .unwrap();
            sqlx::query(
                "INSERT INTO nodes(id,owner_id,name,size,kind,complete)
                SELECT $1,id,'test',3,'file',false FROM users WHERE username='owner'",
            )
            .bind(source)
            .execute(pool)
            .await
            .unwrap();
            sqlx::query("INSERT INTO shares VALUES ($1,$2)")
                .bind(user)
                .bind(source)
                .execute(pool)
                .await
                .unwrap();
            storage
                .write(
                    pool,
                    source,
                    3,
                    0,
                    &mut &b"abc"[..],
                    ChunkOptions::default(),
                )
                .await
                .unwrap();
            sqlx::query(
                "INSERT INTO copy_jobs(id,requester_id,request_id,fingerprint,total_items)
                VALUES($1,$2,gen_random_uuid(),'x',1)",
            )
            .bind(job)
            .bind(user)
            .execute(pool)
            .await
            .unwrap();
            sqlx::query("INSERT INTO copy_items(job_id,source_id,dest_id,size,name) VALUES($1,$2,$3,3,'test')")
                .bind(job).bind(source).bind(dest).execute(pool).await.unwrap();
            let lease = claim(pool).await.unwrap().unwrap();
            assert!(claim(pool).await.unwrap().is_none());
            let items = sqlx::query_as("SELECT * FROM copy_items")
                .fetch_all(pool)
                .await
                .unwrap();
            storage.copy_file(source, dest, 3).await.unwrap();
            let generation = Uuid::new_v4();
            let pending = Uuid::new_v4();
            sqlx::query("UPDATE copy_items SET source_version=gen_random_uuid(),dest_version=$1,writing=ARRAY[$2::uuid]")
                .bind(generation)
                .bind(pending)
                .execute(pool)
                .await
                .unwrap();
            sqlx::query("INSERT INTO copy_chunks VALUES ($1,gen_random_uuid(),$2,'hash')")
                .bind(dest)
                .bind(pending)
                .execute(pool)
                .await
                .unwrap();
            drop(storage);
            let storage = open().await.unwrap();
            db.reconcile(&storage).await;
            assert!(storage.status(dest).await.unwrap().is_some());
            sqlx::query("UPDATE copy_jobs SET lease_until=now()")
                .execute(pool)
                .await
                .unwrap();
            assert!(claim(pool).await.unwrap().is_none());
            assert!(publish(pool, &lease, &items).await.is_err());
            let failed: Job = sqlx::query_as("SELECT * FROM copy_jobs")
                .fetch_one(pool)
                .await
                .unwrap();
            assert_eq!(failed.status, "failed");
            assert_eq!(failed.error_code.as_deref(), Some("interrupted"));
            assert!(failed.root_ids.is_empty());
            let cleanup: (Uuid, Uuid, Vec<Uuid>) = sqlx::query_as(
                "SELECT file_id,version,writing FROM copy_vector_cleanup
                 WHERE NOT EXISTS (SELECT FROM copy_chunks) AND NOT EXISTS (SELECT FROM copy_items)",
            )
            .fetch_one(pool)
            .await
            .unwrap();
            assert_eq!(cleanup, (dest, generation, vec![pending]));
            db.reconcile(&storage).await;
            assert!(storage.status(dest).await.unwrap().is_none());
            let mut bytes = Vec::new();
            storage
                .read(source)
                .await
                .unwrap()
                .read_to_end(&mut bytes)
                .await
                .unwrap();
            assert_eq!(bytes, b"abc");
            assert_eq!(
                sqlx::query_scalar::<_, Uuid>("SELECT id FROM nodes")
                    .fetch_all(pool)
                    .await
                    .unwrap(),
                [source]
            );
            drop(storage);
            db.close().await;
        }
    }

    #[test]
    fn suffix_respects_extension_and_utf8_limit() {
        assert_eq!(collision("notes.txt", true, 2), "notes (2).txt");
        assert_eq!(collision(".env", true, 1), ".env (1)");
        assert_eq!(collision("a.b", false, 1), "a.b (1)");
        let long = collision(&format!("{}.md", "界".repeat(84)), true, 100);
        assert!(long.len() <= 255 && long.ends_with(" (100).md"));
    }
}
