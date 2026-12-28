use std::{net::SocketAddr, sync::Arc};

use axum::{
    Json, Router,
    extract::{DefaultBodyLimit, MatchedPath, Request, State},
    http::{HeaderValue, Method, StatusCode, header::CACHE_CONTROL},
    middleware::{self, Next},
    response::Response,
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
    error::{ErrorCode, Result, coded_error},
    files,
    rag::{self, Rag},
    state::{AppState, Shared},
    storage::{Maintenance, Storage},
};

async fn health(State(state): State<Shared>) -> Result<StatusCode> {
    sqlx::query("SELECT 1").execute(&state.pool).await?;
    Ok(StatusCode::OK)
}

async fn capabilities(State(state): State<Shared>, _: auth::User) -> Json<serde_json::Value> {
    Json(serde_json::json!({
        "search_v2": true,
        "chat_v2": true,
        "node_metadata": true,
        "ai_enabled": state.rag.is_some(),
    }))
}

async fn private_response(request: Request, next: Next) -> Response {
    let route = request.extensions().get::<MatchedPath>().cloned();
    // Extension methods, like raw paths, may contain arbitrary user input.
    let method = match *request.method() {
        Method::GET => "GET",
        Method::HEAD => "HEAD",
        Method::POST => "POST",
        Method::PATCH => "PATCH",
        Method::DELETE => "DELETE",
        Method::PUT => "PUT",
        Method::OPTIONS => "OPTIONS",
        _ => "OTHER",
    };
    let mut response = next.run(request).await;
    response
        .headers_mut()
        .entry(CACHE_CONTROL)
        .or_insert(HeaderValue::from_static("private, no-store"));
    let status = response.status();
    if status.is_client_error() || status.is_server_error() {
        let code = response
            .extensions()
            .get::<ErrorCode>()
            .map_or("-", |c| c.0);
        let route = route.as_ref().map_or("unmatched", MatchedPath::as_str);
        eprintln!(
            "method={method} route={route} status={} code={code}",
            status.as_u16()
        );
    }
    response
}

pub async fn run() -> anyhow::Result<()> {
    eprintln!(
        "cloud-storage release={} transfer-session-v1",
        env!("CARGO_PKG_VERSION")
    );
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
        .route("/capabilities", get(capabilities))
        .merge(auth::routes())
        .merge(files::routes())
        .merge(rag::routes())
        .fallback(|| async {
            coded_error(StatusCode::NOT_FOUND, "route_not_found", "route not found")
        })
        .layer(middleware::from_fn(private_response))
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
