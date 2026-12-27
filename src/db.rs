use anyhow::{Context, Result};
use sqlx::{PgPool, postgres::PgPoolOptions};

pub async fn get_pool(db_url: &str) -> Result<PgPool> {
    let pool = PgPoolOptions::new()
        .max_connections(16)
        .connect(db_url)
        .await?;
    sqlx::query("SELECT 'refresh_sessions'::regclass, 'refresh_tokens'::regclass, 'nodes'::regclass,
        'copy_jobs'::regclass, 'copy_items'::regclass, 'share_links'::regclass, payload FROM purge_queue LIMIT 0")
        .execute(&pool)
        .await
        .context("missing or incompatible development schema; schema.sql is for empty databases only")?;
    Ok(pool)
}

pub async fn expire_sessions(pool: &PgPool) {
    let mut interval = tokio::time::interval(std::time::Duration::from_secs(3600));
    loop {
        interval.tick().await;
        if let Err(e) = sqlx::query("DELETE FROM refresh_sessions WHERE expires_at <= now()")
            .execute(pool)
            .await
        {
            eprintln!("session cleanup: {e}");
        }
    }
}
