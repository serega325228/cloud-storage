use std::sync::Arc;

use axum::{
    Router,
    extract::{DefaultBodyLimit, State},
    http::StatusCode,
    routing::get,
};
use tokio::{
    net::TcpListener,
    sync::{Notify, Semaphore},
};

use crate::{
    auth,
    config::Config,
    db,
    error::Result,
    files,
    rag::{self, Rag},
    state::{AppState, Shared},
    storage::Storage,
};

async fn health(State(state): State<Shared>) -> Result<StatusCode> {
    sqlx::query("SELECT 1").execute(&state.pool).await?;
    Ok(StatusCode::OK)
}

pub async fn run() -> anyhow::Result<()> {
    let config = Config::load()?;
    let pool = db::get_pool(&config.database).await?;
    db::migrate(&pool).await?;
    let storage = Storage::new(config.root, config.max_upload).await?;
    let state = Arc::new(AppState {
        pool,
        storage,
        rag: Rag::new(
            config.embeddings,
            config.chat,
            config.qdrant,
            config.collection,
            config.qdrant_key,
        )?,
        work: Notify::new(),
        password_slots: Arc::new(Semaphore::new(4)),
    });
    let app = Router::new()
        .route("/health", get(health))
        .merge(auth::routes())
        .merge(files::routes())
        .merge(rag::routes())
        .layer(DefaultBodyLimit::max(64 * 1024))
        .with_state(state.clone());
    let listener = TcpListener::bind(config.bind).await?;
    eprintln!("listening on {}", listener.local_addr()?);
    let worker = tokio::spawn(rag::worker(state));
    tokio::select! {
        result = axum::serve(listener, app).into_future() => result?,
        result = worker => result?,
    }
    Ok(())
}
