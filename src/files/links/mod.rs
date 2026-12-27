mod archive;

use std::{
    net::SocketAddr,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use argon2::{Argon2, PasswordHash, PasswordVerifier};
use axum::{
    Json, Router,
    body::Body,
    extract::{Path, State, rejection::JsonRejection},
    http::{HeaderMap, HeaderValue, StatusCode, Uri, header},
    middleware,
    response::{IntoResponse, Response},
    routing::{delete, get},
};
use base64::{
    Engine,
    engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD},
};
use chrono::{DateTime, Utc};
use futures_util::StreamExt;
use rand_core::{OsRng, RngCore};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use sqlx::{FromRow, PgPool};
use tokio::{net::TcpListener, sync::Semaphore};
use tower_governor::{
    GovernorLayer, governor::GovernorConfigBuilder, key_extractor::GlobalKeyExtractor,
};
use uuid::Uuid;

use super::transfer;
use crate::{
    auth::{User, password_hash, password_job},
    error::{Result, ServiceError as Error},
    state::Shared,
};

pub(crate) struct Links {
    base: Option<String>,
    slots: Arc<Semaphore>,
    rejection_log: Mutex<Option<Instant>>,
}

impl Links {
    pub(crate) fn new(base: Option<String>) -> Self {
        if base.is_some() {
            eprintln!("Public link creation enabled");
        } else {
            eprintln!("Public link creation disabled: PUBLIC_LINK_BASE_URL is not set");
        }
        Self {
            base,
            slots: Arc::new(Semaphore::new(8)),
            rejection_log: Mutex::new(None),
        }
    }

    fn should_log_rejection(&self, now: Instant) -> bool {
        let mut last = self.rejection_log.lock().unwrap();
        if last.is_some_and(|then| now.duration_since(then) < Duration::from_secs(60)) {
            return false;
        }
        *last = Some(now);
        true
    }
}

pub(crate) fn owner_routes() -> Router<Shared> {
    Router::new()
        .route("/nodes/{id}/links", get(list).post(create))
        .route("/nodes/{id}/links/{link_id}", delete(revoke))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Create {
    #[serde(default = "week")]
    expires_in_days: i32,
    #[serde(default, deserialize_with = "password_field")]
    password: Option<String>,
}

fn week() -> i32 {
    7
}

// Explicit null must not turn a protected link into a passwordless one.
fn password_field<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Option<String>, D::Error> {
    String::deserialize(d).map(Some)
}

#[derive(FromRow, Serialize)]
struct Metadata {
    id: Uuid,
    created_at: DateTime<Utc>,
    expires_at: DateTime<Utc>,
    password_required: bool,
}

#[derive(Serialize)]
struct Created {
    #[serde(flatten)]
    metadata: Metadata,
    url: String,
}

fn valid_password(value: &str) -> bool {
    value.len() <= 1024 && !value.trim().is_empty() && !value.chars().any(char::is_control)
}

fn verifies(hash: &str, password: &str) -> anyhow::Result<bool> {
    let encoded = PasswordHash::new(hash)?;
    Ok(Argon2::default()
        .verify_password(password.as_bytes(), &encoded)
        .is_ok())
}

async fn create(
    State(state): State<Shared>,
    user: User,
    Path(node): Path<Uuid>,
    input: Result<Json<Create>, JsonRejection>,
) -> Response {
    let response = match state.links.base.as_deref() {
        Some(base) => issue(&state, base, user, node, input).await.into_response(),
        None => (
            StatusCode::FORBIDDEN,
            Json(serde_json::json!({
                "code": "public_links_disabled",
                "error": "Public link creation is disabled on this server",
            })),
        )
            .into_response(),
    };
    let status = response.status();
    if !status.is_success() && state.links.should_log_rejection(Instant::now()) {
        let reason = match status {
            StatusCode::FORBIDDEN => "public_links_disabled",
            StatusCode::NOT_FOUND => "missing_or_not_owned",
            StatusCode::CONFLICT => "conflict",
            StatusCode::BAD_REQUEST => "invalid_request",
            StatusCode::PAYLOAD_TOO_LARGE => "payload_too_large",
            StatusCode::TOO_MANY_REQUESTS => "busy",
            _ => "server_error",
        };
        eprintln!(
            "operation=create_public_link status={} reason={reason}",
            status.as_u16()
        );
    }
    response
}

async fn issue(
    state: &Shared,
    base: &str,
    user: User,
    node: Uuid,
    input: Result<Json<Create>, JsonRejection>,
) -> Result<Response> {
    let Json(input) = input.map_err(|e| match e {
        JsonRejection::BytesRejection(_) => Error::TooLarge,
        _ => Error::Invalid("invalid link request"),
    })?;
    if !matches!(input.expires_in_days, 1 | 7 | 30) {
        return Err(Error::Invalid("expected 1, 7 or 30 days"));
    }
    let hash = if let Some(password) = input.password {
        if !valid_password(&password) {
            return Err(Error::Invalid("invalid link password"));
        }
        let owner_hash: String = sqlx::query_scalar(
            "SELECT u.password_hash FROM users u JOIN nodes n ON n.owner_id = u.id
             WHERE u.id = $1 AND n.id = $2",
        )
        .bind(user.id)
        .bind(node)
        .fetch_optional(&state.pool)
        .await?
        .ok_or(Error::NotFound)?;
        Some(
            password_job(state, move || {
                if verifies(&owner_hash, &password)? {
                    return Ok(None);
                }
                password_hash(&password).map(Some)
            })
            .await?
            .ok_or(Error::Invalid("use a separate link password"))?,
        )
    } else {
        None
    };
    let mut random = [0; 32];
    OsRng.fill_bytes(&mut random);
    let token = URL_SAFE_NO_PAD.encode(random);
    let mut tx = state.pool.begin().await?;
    let complete: bool = sqlx::query_scalar(
        "SELECT complete FROM nodes WHERE id = $1 AND owner_id = $2 FOR KEY SHARE",
    )
    .bind(node)
    .bind(user.id)
    .fetch_optional(&mut *tx)
    .await?
    .ok_or(Error::NotFound)?;
    if !complete {
        return Err(Error::Conflict("upload incomplete"));
    }
    let metadata = sqlx::query_as(
        "INSERT INTO share_links(id, node_id, token_digest, expires_at, password_hash)
         VALUES ($1, $2, $3, now() + $4::integer * interval '24 hours', $5)
         RETURNING id, created_at, expires_at, password_hash IS NOT NULL AS password_required",
    )
    .bind(Uuid::new_v4())
    .bind(node)
    .bind(&Sha256::digest(token.as_bytes())[..])
    .bind(input.expires_in_days)
    .bind(hash)
    .fetch_one(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok((
        StatusCode::CREATED,
        [(header::CACHE_CONTROL, "private, no-store")],
        Json(Created {
            metadata,
            url: format!("{base}/s/{token}/download"),
        }),
    )
        .into_response())
}

async fn list(
    State(state): State<Shared>,
    user: User,
    Path(node): Path<Uuid>,
) -> Result<impl IntoResponse> {
    sqlx::query("SELECT 1 FROM nodes WHERE id = $1 AND owner_id = $2")
        .bind(node)
        .bind(user.id)
        .fetch_optional(&state.pool)
        .await?
        .ok_or(Error::NotFound)?;
    let rows: Vec<Metadata> = sqlx::query_as(
        "SELECT id, created_at, expires_at, password_hash IS NOT NULL AS password_required
         FROM share_links WHERE node_id = $1 AND expires_at > statement_timestamp() ORDER BY created_at DESC, id",
    ).bind(node).fetch_all(&state.pool).await?;
    let creation = if state.links.base.is_some() {
        "enabled"
    } else {
        "disabled"
    };
    Ok(([("Public-Link-Creation", creation)], Json(rows)))
}

async fn revoke(
    State(state): State<Shared>,
    user: User,
    Path((node, id)): Path<(Uuid, Uuid)>,
) -> Result<StatusCode> {
    let removed = sqlx::query(
        "DELETE FROM share_links l USING nodes n WHERE n.id = $1 AND n.owner_id = $2
         AND l.node_id = n.id AND l.id = $3",
    )
    .bind(node)
    .bind(user.id)
    .bind(id)
    .execute(&state.pool)
    .await?;
    if removed.rows_affected() == 0 {
        return Err(Error::NotFound);
    }
    Ok(StatusCode::NO_CONTENT)
}

pub(crate) async fn cleanup(pool: &PgPool) {
    loop {
        if sqlx::query(
            "DELETE FROM share_links WHERE id IN (SELECT id FROM share_links
             WHERE expires_at <= statement_timestamp() ORDER BY expires_at LIMIT 256 FOR UPDATE SKIP LOCKED)",
        ).execute(pool).await.is_err() {
            eprintln!("expired link cleanup failed");
        }
        tokio::time::sleep(Duration::from_secs(60)).await;
    }
}

// This socket is an internal upstream of the dedicated HTTPS origin. It has no
// private routes, session middleware, redirects or request-target logging.
pub(crate) async fn serve(bind: SocketAddr, state: Shared) -> std::io::Result<()> {
    if state.links.base.is_none() {
        return std::future::pending().await;
    }
    let config = GovernorConfigBuilder::default()
        .key_extractor(GlobalKeyExtractor)
        .per_millisecond(100)
        .burst_size(40)
        .finish()
        .expect("nonzero link rate and burst");
    let app = Router::new()
        .route("/s/{token}/download", get(download))
        .layer(GovernorLayer::new(config))
        .layer(middleware::map_response(secure_headers))
        .with_state(state);
    axum::serve(TcpListener::bind(bind).await?, app).await
}

async fn secure_headers(mut response: Response) -> Response {
    let headers = response.headers_mut();
    headers.insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static("private, no-store"),
    );
    headers.insert(
        header::REFERRER_POLICY,
        HeaderValue::from_static("no-referrer"),
    );
    headers.insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    response
}

fn guest_password(headers: &HeaderMap) -> Option<String> {
    let mut values = headers.get_all(header::AUTHORIZATION).iter();
    let (scheme, encoded) = values.next()?.to_str().ok()?.split_once(' ')?;
    if values.next().is_some() || !scheme.eq_ignore_ascii_case("basic") || encoded.len() > 1376 {
        return None;
    }
    let bytes = STANDARD.decode(encoded).ok()?;
    let password = std::str::from_utf8(&bytes).ok()?.strip_prefix("guest:")?;
    valid_password(password).then(|| password.to_owned())
}

fn token(uri: &Uri) -> Option<&str> {
    let value = uri.path().strip_prefix("/s/")?.strip_suffix("/download")?;
    if uri.query().is_some() || value.len() != 43 {
        return None;
    }
    URL_SAFE_NO_PAD.decode_slice(value, &mut [0; 32]).ok()?;
    Some(value)
}

async fn download(State(state): State<Shared>, uri: Uri, headers: HeaderMap) -> Response {
    let Some(token) = token(&uri) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let Ok(slot) = state.links.slots.clone().try_acquire_owned() else {
        return StatusCode::TOO_MANY_REQUESTS.into_response();
    };
    match authorized(state, token, &headers).await {
        // A slow recipient occupies a slot until EOF or disconnect, not just
        // until we have sent the headers. Never pass storage errors to Hyper.
        Ok(response) => response.map(|body| {
            Body::from_stream(body.into_data_stream().map(move |part| {
                let _slot = &slot;
                part.map_err(|_| std::io::Error::other("download interrupted"))
            }))
        }),
        Err(Error::NotFound) => StatusCode::NOT_FOUND.into_response(),
        Err(Error::Busy) => StatusCode::TOO_MANY_REQUESTS.into_response(),
        Err(Error::TooLarge) => StatusCode::PAYLOAD_TOO_LARGE.into_response(),
        Err(Error::Conflict(_)) => StatusCode::CONFLICT.into_response(),
        Err(_) => StatusCode::INTERNAL_SERVER_ERROR.into_response(),
    }
}

async fn authorized(state: Shared, token: &str, headers: &HeaderMap) -> Result<Response> {
    let (link, hash): (Uuid, Option<String>) = sqlx::query_as(
        "SELECT id, password_hash FROM share_links WHERE token_digest = $1 AND expires_at > statement_timestamp()",
    ).bind(&Sha256::digest(token.as_bytes())[..]).fetch_optional(&state.pool).await?.ok_or(Error::NotFound)?;
    if let Some(hash) = hash {
        let valid = match guest_password(headers) {
            Some(password) => password_job(&state, move || verifies(&hash, &password)).await?,
            None => false,
        };
        if !valid {
            return Ok((
                StatusCode::UNAUTHORIZED,
                [(
                    header::WWW_AUTHENTICATE,
                    format!("Basic realm=\"link-{link}\", charset=\"UTF-8\""),
                )],
            )
                .into_response());
        }
    }
    // Password verification may have taken long enough for revocation/expiry.
    let (id, name, size): (Uuid, String, Option<i64>) = sqlx::query_as(
        "SELECT n.id, n.name, n.size FROM nodes n JOIN share_links l ON l.node_id = n.id
         WHERE l.id = $1 AND l.expires_at > statement_timestamp() AND n.complete",
    )
    .bind(link)
    .fetch_optional(&state.pool)
    .await?
    .ok_or(Error::NotFound)?;
    if let Some(size) = size {
        let safe_name = if archive::safe_component(&name) {
            &name
        } else {
            "download"
        };
        transfer::attachment(&state, id, safe_name, size as u64, headers).await
    } else {
        archive::download(state, link).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejection_logging_resumes_after_a_minute_even_under_load() {
        let links = Links::new(None);
        let start = Instant::now();
        assert!(links.should_log_rejection(start));
        assert!(!links.should_log_rejection(start));
        assert!(!links.should_log_rejection(start + Duration::from_secs(59)));
        assert!(links.should_log_rejection(start + Duration::from_secs(60)));
    }

    #[test]
    fn requires_single_guest_basic_credential() {
        let mut headers = HeaderMap::new();
        for value in ["owner:pass", "guest:", "guest: \t", "GUEST:pass"] {
            headers.insert(
                header::AUTHORIZATION,
                format!("Basic {}", STANDARD.encode(value)).parse().unwrap(),
            );
            assert!(guest_password(&headers).is_none());
        }
        headers.insert(
            header::AUTHORIZATION,
            format!("Basic {}", STANDARD.encode("guest:ab:é"))
                .parse()
                .unwrap(),
        );
        assert_eq!(guest_password(&headers).as_deref(), Some("ab:é"));
        headers.append(
            header::AUTHORIZATION,
            HeaderValue::from_static("Bearer other"),
        );
        assert!(guest_password(&headers).is_none());
    }

    #[test]
    fn accepts_only_canonical_link_targets() {
        let key = URL_SAFE_NO_PAD.encode([255; 32]);
        let path = format!("/s/{key}/download");
        assert_eq!(token(&path.parse().unwrap()), Some(key.as_str()));
        for invalid in [
            format!("{path}?id=child"),
            path.replacen('_', "%5F", 1),
            format!("/s/{key}=/download"),
            "/s/no/download".into(),
        ] {
            assert!(token(&invalid.parse().unwrap()).is_none());
        }
    }

    #[test]
    fn never_downgrades_explicit_invalid_password() {
        for invalid in [
            r#"{"password":null}"#,
            r#"{"password":false}"#,
            r#"{"pass":"secret"}"#,
            r#"{"expires_in_days":1,"expires_in_days":30}"#,
        ] {
            assert!(serde_json::from_str::<Create>(invalid).is_err());
        }
        assert!(!valid_password(&"a".repeat(1025)));
        assert!(!valid_password("abc\nxyz"));
    }
}
