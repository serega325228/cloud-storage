use sqlx::{PgConnection, PgPool};
use uuid::Uuid;

use super::{Item, Lease};
use crate::{
    error::{Result, ServiceError as Error},
    state::Shared,
};

const MAX_CHUNKS: usize = 4096;
const MAX_INDEX_BYTES: usize = 32 * 1024 * 1024;
const BATCH: usize = 32;

#[derive(Default)]
pub(super) struct Budget {
    chunks: usize,
    bytes: usize,
}

impl Budget {
    async fn reserve(
        &mut self,
        pool: &PgPool,
        item: &Item,
        version: Uuid,
    ) -> Result<Vec<(Uuid, Uuid, i32)>> {
        if self.chunks == MAX_CHUNKS || self.bytes == MAX_INDEX_BYTES {
            return Ok(Vec::new());
        }
        // Bound both the read and the insert. No source FK: deleting a source
        // must never wait for the copy, even while Qdrant is unavailable.
        let mapping: Vec<(Uuid, Uuid, i32)> = sqlx::query_as(
            "WITH parts AS MATERIALIZED (
                SELECT id, content FROM file_chunks WHERE file_id=$1 AND version=$2 LIMIT $4::bigint + 1
            ), staged AS (
                INSERT INTO copy_chunks(dest_id,source_chunk,dest_chunk,content_hash)
                SELECT $3,id,gen_random_uuid(),sha256(convert_to(content,'UTF8')) FROM parts
                WHERE (SELECT count(*) <= $4 AND sum(octet_length(content)) <= $5 FROM parts)
                RETURNING source_chunk,dest_chunk
            ) SELECT source_chunk,dest_chunk,octet_length(content)
              FROM staged JOIN parts ON id=source_chunk",
        )
        .bind(item.source_id)
        .bind(version)
        .bind(item.dest_id)
        .bind((MAX_CHUNKS - self.chunks) as i64)
        .bind((MAX_INDEX_BYTES - self.bytes) as i64)
        .fetch_all(pool)
        .await?;
        self.chunks += mapping.len();
        self.bytes += mapping.iter().map(|m| m.2 as usize).sum::<usize>();
        Ok(mapping)
    }

    pub(super) async fn stage(
        &mut self,
        state: &Shared,
        lease: &Lease,
        item: &Item,
        version: Uuid,
    ) -> Result<()> {
        // Remember even an unavailable ready generation. Publication will
        // distinguish that case from an intentionally unindexed source.
        sqlx::query("UPDATE copy_items SET source_version=$2 WHERE dest_id=$1 RETURNING dest_id")
            .bind(item.dest_id)
            .bind(version)
            .fetch_one(&state.pool)
            .await?;
        let Some(rag) = &state.rag else { return Ok(()) };
        let mapping = self.reserve(&state.pool, item, version).await?;
        if mapping.is_empty() {
            return Ok(());
        }
        let dest_version = Uuid::new_v4();
        let mut source = Vec::with_capacity(BATCH);
        let mut dest = Vec::with_capacity(BATCH);
        for (index, batch) in mapping.chunks(BATCH).enumerate() {
            source.clear();
            dest.clear();
            source.extend(batch.iter().map(|m| m.0));
            dest.extend(batch.iter().map(|m| m.1));
            let Ok(vectors) = rag
                .vectors
                .clone_batch(item.source_id, version, &source)
                .await
            else {
                return Ok(());
            };
            let bytes = vectors.len() * vectors[0].len() * size_of::<f32>();
            if self.bytes + bytes > MAX_INDEX_BYTES {
                return Ok(());
            }
            self.bytes += bytes;
            // Commit the fence before dispatching the PUT. If the worker
            // disappears, the outbox knows exactly which IDs can arrive late.
            sqlx::query(
                "UPDATE copy_items i SET dest_version=$2, writing=$3 FROM copy_jobs j
                WHERE i.dest_id=$1 AND i.job_id=j.id AND j.id=$4 AND j.status='running'
                  AND NOT j.cancel_requested AND j.lease_until>clock_timestamp() RETURNING i.dest_id",
            )
            .bind(item.dest_id)
            .bind(dest_version)
            .bind(&dest)
            .bind(lease.id)
            .fetch_optional(&state.pool)
            .await?
            .ok_or(Error::NotFound)?;
            if rag
                .vectors
                .store(item.dest_id, dest_version, &dest, vectors)
                .await
                .is_err()
            {
                return Ok(());
            }
            let last = (index + 1) * BATCH >= mapping.len();
            sqlx::query("UPDATE copy_items SET writing='{}',clone_count=$2 WHERE dest_id=$1 RETURNING dest_id")
                .bind(item.dest_id)
                .bind(if last { mapping.len() as i32 } else { 0 })
                .fetch_one(&state.pool)
                .await?;
        }
        Ok(())
    }
}

// Only the job lock holder can remove items. DELETE RETURNING sees any PUT
// fence committed while it waited for an item lock. Failed clones need only
// generation cleanup, whereas abandoned jobs also need payload cleanup.
pub(super) async fn discard(db: &mut PgConnection, job: Uuid, abandoned: bool) -> Result<()> {
    sqlx::query(
        "WITH removed AS (
            DELETE FROM copy_items WHERE job_id=$1 RETURNING dest_id,size,dest_version,writing
        ), cleanup AS (
            INSERT INTO copy_vector_cleanup(file_id,version,writing)
            SELECT dest_id,dest_version,writing FROM removed r WHERE dest_version IS NOT NULL
            AND NOT EXISTS (SELECT FROM nodes WHERE id=r.dest_id AND index_version=r.dest_version)
        ) INSERT INTO purge_queue(file_id,vectors)
          SELECT dest_id,false FROM removed WHERE $2 AND size IS NOT NULL ON CONFLICT DO NOTHING",
    )
    .bind(job)
    .bind(abandoned)
    .execute(db)
    .await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::Database;

    #[tokio::test]
    #[ignore = "requires CLOUD_STORAGE_TEST_DATABASE_URL pointing to disposable PostgreSQL"]
    async fn whole_generations_fit_both_budgets_or_remain_unmapped() {
        let db = Database::new().await;
        let pool = &db.pool;
        let (user, job, source, version, dest) = (
            Uuid::new_v4(),
            Uuid::new_v4(),
            Uuid::new_v4(),
            Uuid::new_v4(),
            Uuid::new_v4(),
        );
        sqlx::query("INSERT INTO users VALUES ($1,'owner','')")
            .bind(user)
            .execute(pool)
            .await
            .unwrap();
        sqlx::query("INSERT INTO nodes(id,owner_id,name,size,kind,complete,index_status,index_method,index_version)
            VALUES ($1,$2,'test.txt',6,'file',true,'ready','text',$3)")
            .bind(source).bind(user).bind(version).execute(pool).await.unwrap();
        sqlx::query(
            "INSERT INTO file_chunks VALUES (gen_random_uuid(),$1,$2,'abc'),
            (gen_random_uuid(),$1,$2,'def'),(gen_random_uuid(),$1,gen_random_uuid(),'old')",
        )
        .bind(source)
        .bind(version)
        .execute(pool)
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
        let item: Item = sqlx::query_as(
            "INSERT INTO copy_items(job_id,source_id,dest_id,size,name)
            VALUES($1,$2,$3,6,'test.txt') RETURNING *",
        )
        .bind(job)
        .bind(source)
        .bind(dest)
        .fetch_one(pool)
        .await
        .unwrap();

        let mut budget = Budget {
            chunks: MAX_CHUNKS - 1,
            bytes: 0,
        };
        assert!(
            budget
                .reserve(pool, &item, version)
                .await
                .unwrap()
                .is_empty()
        );
        budget.chunks = MAX_CHUNKS - 2;
        budget.bytes = MAX_INDEX_BYTES - 5;
        assert!(
            budget
                .reserve(pool, &item, version)
                .await
                .unwrap()
                .is_empty()
        );
        budget.bytes -= 1;
        let reserved = budget.reserve(pool, &item, version).await.unwrap();
        assert_eq!(reserved.len(), 2);
        assert_eq!(budget.bytes, MAX_INDEX_BYTES);
        assert_eq!(budget.chunks, MAX_CHUNKS);
        db.close().await;
    }
}
