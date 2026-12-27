use std::{net::SocketAddr, sync::Arc};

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
    storage::{Maintenance, Storage},
};

async fn health(State(state): State<Shared>) -> Result<StatusCode> {
    sqlx::query("SELECT 1").execute(&state.pool).await?;
    Ok(StatusCode::OK)
}

pub async fn run() -> anyhow::Result<()> {
    let config = Config::load()?;
    let tokens = auth::Tokens::new(&config.jwt_secret)?;
    let pool = db::get_pool(&config.database).await?;
    let storage = Storage::new(
        config.root,
        config.max_upload,
        &pool,
        config.storage_metadata,
    )
    .await?;
    let state = Arc::new(AppState {
        pool,
        storage,
        tokens,
        links: files::links::Links::new(config.public_link_base),
        rag: config
            .ai
            .map(|ai| {
                Rag::new(
                    ai.embeddings,
                    ai.chat,
                    ai.qdrant,
                    ai.collection,
                    ai.qdrant_key,
                    ai.chat_context_tokens,
                )
            })
            .transpose()?,
        work: Notify::new(),
        password_slots: Arc::new(Semaphore::new(4)),
    });
    let mut maintenance = Maintenance::default();
    maintenance.tick(&state).await?;
    let app = Router::new()
        .route("/health", get(health))
        .merge(auth::routes())
        .merge(files::routes())
        .merge(rag::routes())
        .layer(DefaultBodyLimit::max(64 * 1024))
        .with_state(state.clone())
        .into_make_service_with_connect_info::<SocketAddr>();
    let listener = TcpListener::bind(config.bind).await?;
    eprintln!("listening on {}", listener.local_addr()?);
    let worker = tokio::spawn(rag::worker(state.clone()));
    tokio::select! {
        result = axum::serve(listener, app).into_future() => result?,
        result = worker => result?,
        () = files::copy_worker(&state) => (),
        result = files::links::serve(config.public_link_bind, state.clone()) => result?,
        () = files::links::cleanup(&state.pool) => (),
        () = rag::expire_cursors(&state.pool) => (),
        () = maintenance.run(&state) => (),
        () = db::expire_sessions(&state.pool) => (),
    }
    Ok(())
}
