use anyhow::{Context, Result};
use sqlx::{PgPool, migrate::Migrator, postgres::PgPoolOptions};

pub(crate) static MIGRATOR: Migrator = sqlx::migrate!();

pub async fn get_pool(db_url: &str) -> Result<PgPool> {
    let pool = PgPoolOptions::new()
        .max_connections(16)
        .connect(db_url)
        .await?;
    MIGRATOR
        .run(&pool)
        .await
        .context("applying PostgreSQL migrations")?;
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
