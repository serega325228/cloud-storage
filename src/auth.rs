use argon2::{Argon2, PasswordHash, PasswordHasher, PasswordVerifier, password_hash::SaltString};
use axum::{
    Json, Router,
    extract::{FromRequestParts, State},
    http::{StatusCode, header::AUTHORIZATION, request::Parts},
    routing::post,
};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use rand_core::{OsRng, RngCore};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use sqlx::PgConnection;
use uuid::Uuid;

use crate::{
    error::{Result, ServiceError as Error},
    state::Shared,
};

pub fn routes() -> Router<Shared> {
    Router::new()
        .route("/auth/register", post(register))
        .route("/auth/login", post(login))
        .route("/auth/logout", post(logout))
}

pub struct User {
    pub id: Uuid,
    token_hash: [u8; 32],
}

impl FromRequestParts<Shared> for User {
    type Rejection = Error;

    async fn from_request_parts(parts: &mut Parts, state: &Shared) -> Result<Self> {
        let token = parts
            .headers
            .get(AUTHORIZATION)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.strip_prefix("Bearer "))
            .ok_or(Error::Unauthorized)?;
        let token_hash: [u8; 32] = Sha256::digest(token.as_bytes()).into();
        let id = sqlx::query_scalar(
            "SELECT user_id FROM sessions WHERE token_hash = $1 AND expires_at > now()",
        )
        .bind(&token_hash[..])
        .fetch_optional(&state.pool)
        .await?
        .ok_or(Error::Unauthorized)?;
        Ok(Self { id, token_hash })
    }
}

#[derive(Deserialize)]
struct Credentials {
    username: String,
    password: String,
}

#[derive(Serialize)]
struct Session {
    user_id: Uuid,
    username: String,
    token: String,
}

async fn session(db: &mut PgConnection, user_id: Uuid, username: String) -> Result<Json<Session>> {
    let mut random = [0; 32];
    OsRng.fill_bytes(&mut random);
    let token = URL_SAFE_NO_PAD.encode(random);
    sqlx::query("INSERT INTO sessions(token_hash, user_id) VALUES ($1, $2)")
        .bind(&Sha256::digest(token.as_bytes())[..])
        .bind(user_id)
        .execute(db)
        .await?;
    Ok(Json(Session {
        user_id,
        username,
        token,
    }))
}

// A disconnected client must not free a slot while its Argon2 job is still running.
async fn password_job<T: Send + 'static>(
    state: &Shared,
    job: impl FnOnce() -> anyhow::Result<T> + Send + 'static,
) -> Result<T> {
    let slot = state
        .password_slots
        .clone()
        .try_acquire_owned()
        .map_err(|_| Error::Busy)?;
    let result = tokio::task::spawn_blocking(move || {
        let _slot = slot;
        job()
    })
    .await
    .map_err(anyhow::Error::from)??;
    Ok(result)
}

fn password_hash(password: &str) -> anyhow::Result<String> {
    let salt = SaltString::generate(&mut OsRng);
    Ok(Argon2::default()
        .hash_password(password.as_bytes(), &salt)?
        .to_string())
}

async fn register(
    State(state): State<Shared>,
    Json(credentials): Json<Credentials>,
) -> Result<(StatusCode, Json<Session>)> {
    let username = credentials.username.to_ascii_lowercase();
    if !(3..=64).contains(&username.len())
        || !username
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b'-'))
    {
        return Err(Error::Invalid(
            "username must be 3-64 letters, digits, dot, dash or underscore",
        ));
    }
    if !(12..=1024).contains(&credentials.password.len()) {
        return Err(Error::Invalid("password must be 12-1024 bytes"));
    }
    let hash = password_job(&state, move || password_hash(&credentials.password)).await?;
    let id = Uuid::new_v4();
    let mut tx = state.pool.begin().await?;
    sqlx::query("INSERT INTO users(id, username, password_hash) VALUES ($1, $2, $3)")
        .bind(id)
        .bind(&username)
        .bind(hash)
        .execute(&mut *tx)
        .await?;
    let session = session(&mut tx, id, username).await?;
    tx.commit().await?;
    Ok((StatusCode::CREATED, session))
}

async fn login(
    State(state): State<Shared>,
    Json(credentials): Json<Credentials>,
) -> Result<Json<Session>> {
    let username = credentials.username.to_ascii_lowercase();
    let account: Option<(Uuid, String)> =
        sqlx::query_as("SELECT id, password_hash FROM users WHERE username = $1")
            .bind(&username)
            .fetch_optional(&state.pool)
            .await?;
    let id = password_job(&state, move || {
        let Some((id, hash)) = account else {
            // Do the same expensive work for unknown usernames.
            password_hash(&credentials.password)?;
            return Ok(None);
        };
        let hash = PasswordHash::new(&hash)?;
        let valid = Argon2::default()
            .verify_password(credentials.password.as_bytes(), &hash)
            .is_ok();
        Ok(valid.then_some(id))
    })
    .await?
    .ok_or(Error::Unauthorized)?;
    let mut db = state.pool.acquire().await?;
    session(&mut db, id, username).await
}

async fn logout(State(state): State<Shared>, user: User) -> Result<StatusCode> {
    sqlx::query("DELETE FROM sessions WHERE token_hash = $1")
        .bind(&user.token_hash[..])
        .execute(&state.pool)
        .await?;
    Ok(StatusCode::NO_CONTENT)
}
