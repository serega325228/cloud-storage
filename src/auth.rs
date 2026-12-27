mod tokens;
mod transport;

use std::{sync::Arc, time::Duration};

use argon2::{Argon2, PasswordHash, PasswordHasher, PasswordVerifier, password_hash::SaltString};
use axum::{
    Json, Router,
    extract::{FromRequestParts, Path, State},
    http::{StatusCode, header, request::Parts},
    response::{IntoResponse, Response},
    routing::{delete, get, post},
};
use axum_extra::extract::CookieJar;
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use chrono::{DateTime, Utc};
use rand_core::{OsRng, RngCore};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use sqlx::{FromRow, PgPool, Postgres, Transaction};
pub use tokens::Tokens;
use tower_governor::{
    GovernorLayer, governor::GovernorConfigBuilder, key_extractor::PeerIpKeyExtractor,
};
use transport::RefreshMode;
use unicode_segmentation::UnicodeSegmentation;
use uuid::Uuid;

use crate::{
    error::{Result, ServiceError as Error},
    state::Shared,
};

const REFRESH_BYTES: usize = 32;

pub fn routes() -> Router<Shared> {
    let config = GovernorConfigBuilder::default()
        .key_extractor(PeerIpKeyExtractor)
        .per_second(4)
        .burst_size(20)
        .finish()
        .expect("nonzero login rate and burst");
    // Discard replenished buckets so old peer addresses don't accumulate forever.
    let limiter = Arc::downgrade(config.limiter());
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(Duration::from_secs(60)).await;
            let Some(limiter) = limiter.upgrade() else {
                break;
            };
            limiter.retain_recent();
        }
    });

    Router::new()
        .route("/auth/register", post(register))
        .route("/auth/login", post(login))
        .route_layer(GovernorLayer::new(config))
        .route("/auth/refresh", post(refresh))
        .route("/auth/logout", post(logout))
        .route("/auth/sessions", get(sessions))
        .route("/auth/sessions/{id}", delete(remove_session))
}

pub struct User {
    pub id: Uuid,
    session_id: Uuid,
}

impl FromRequestParts<Shared> for User {
    type Rejection = Error;

    async fn from_request_parts(parts: &mut Parts, state: &Shared) -> Result<Self> {
        let mut headers = parts.headers.get_all(header::AUTHORIZATION).iter();
        let token = headers
            .next()
            .filter(|_| headers.next().is_none())
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.strip_prefix("Bearer "))
            .ok_or(Error::Unauthorized)?;
        let user = state.tokens.verify(token)?;
        sqlx::query(
            "SELECT 1 FROM refresh_sessions WHERE id = $1 AND user_id = $2 AND expires_at > now()",
        )
        .bind(user.session_id)
        .bind(user.id)
        .fetch_optional(&state.pool)
        .await?
        .ok_or(Error::Unauthorized)?;
        Ok(user)
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Credentials {
    username: String,
    password: String,
}

impl Credentials {
    fn validate(mut self, registering: bool) -> Result<Self> {
        if !(3..=64).contains(&self.username.len())
            || !self
                .username
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b'-'))
        {
            return Err(Error::Invalid(
                "username must be 3-64 letters, digits, dot, dash or underscore",
            ));
        }
        let password = self.password.graphemes(true);
        if registering {
            if !(12..=20).contains(&password.take(21).count()) {
                return Err(Error::Invalid("password must be 12-20 characters"));
            }
        } else if !(1..=1024).contains(&password.take(1025).count()) {
            return Err(Error::Unauthorized);
        }
        self.username.make_ascii_lowercase();
        Ok(self)
    }
}

async fn start_session(
    mut tx: Transaction<'_, Postgres>,
    tokens: &Tokens,
    mode: RefreshMode,
    id: Uuid,
    username: String,
) -> Result<Response> {
    let user = User {
        id,
        session_id: Uuid::new_v4(),
    };
    sqlx::query("INSERT INTO refresh_sessions(id, user_id) VALUES ($1, $2)")
        .bind(user.session_id)
        .bind(user.id)
        .execute(&mut *tx)
        .await?;
    issue(tx, tokens, mode, user, username).await
}

async fn issue(
    mut tx: Transaction<'_, Postgres>,
    tokens: &Tokens,
    mode: RefreshMode,
    user: User,
    username: String,
) -> Result<Response> {
    let mut random = [0; REFRESH_BYTES];
    OsRng.fill_bytes(&mut random);
    let refresh_token = URL_SAFE_NO_PAD.encode(random);
    // Recheck the absolute expiry after any wait on the session lock.
    let inserted = sqlx::query(
        "INSERT INTO refresh_tokens(token_hash, session_id)
        SELECT $1, id FROM refresh_sessions WHERE id = $2 AND expires_at > statement_timestamp()",
    )
    .bind(&Sha256::digest(refresh_token.as_bytes())[..])
    .bind(user.session_id)
    .execute(&mut *tx)
    .await?;
    if inserted.rows_affected() == 0 {
        return Err(Error::Unauthorized);
    }
    let access_token = tokens.issue(&user)?;
    tx.commit().await?;
    Ok(mode.response(&user, username, access_token, refresh_token))
}

// A disconnected client must not free a slot while its Argon2 job is still running.
pub(crate) async fn password_job<T: Send + 'static>(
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

pub(crate) fn password_hash(password: &str) -> anyhow::Result<String> {
    let salt = SaltString::generate(&mut OsRng);
    Ok(Argon2::default()
        .hash_password(password.as_bytes(), &salt)?
        .to_string())
}

async fn register(
    State(state): State<Shared>,
    mode: RefreshMode,
    Json(credentials): Json<Credentials>,
) -> Result<(StatusCode, Response)> {
    let Credentials { username, password } = credentials.validate(true)?;
    let hash = password_job(&state, move || password_hash(&password)).await?;
    let id = Uuid::new_v4();
    let mut tx = state.pool.begin().await?;
    sqlx::query("INSERT INTO users(id, username, password_hash) VALUES ($1, $2, $3)")
        .bind(id)
        .bind(&username)
        .bind(hash)
        .execute(&mut *tx)
        .await?;
    let response = start_session(tx, &state.tokens, mode, id, username).await?;
    Ok((StatusCode::CREATED, response))
}

async fn login(
    State(state): State<Shared>,
    mode: RefreshMode,
    Json(credentials): Json<Credentials>,
) -> Result<Response> {
    let Credentials { username, password } = credentials
        .validate(false)
        .map_err(|_| Error::Unauthorized)?;
    let account: Option<(Uuid, String)> =
        sqlx::query_as("SELECT id, password_hash FROM users WHERE username = $1")
            .bind(&username)
            .fetch_optional(&state.pool)
            .await?;
    let id = password_job(&state, move || {
        let Some((id, hash)) = account else {
            // Do the same expensive work for unknown usernames.
            password_hash(&password)?;
            return Ok(None);
        };
        let hash = PasswordHash::new(&hash)?;
        let valid = Argon2::default()
            .verify_password(password.as_bytes(), &hash)
            .is_ok();
        Ok(valid.then_some(id))
    })
    .await?
    .ok_or(Error::Unauthorized)?;
    let tx = state.pool.begin().await?;
    start_session(tx, &state.tokens, mode, id, username).await
}

async fn refresh(
    State(state): State<Shared>,
    mode: RefreshMode,
    jar: CookieJar,
    Json(body): Json<Value>,
) -> Result<Response> {
    let token = mode.credential(&jar, &body)?;
    if Some(token.len()) != base64::encoded_len(REFRESH_BYTES, false) {
        return Err(Error::Unauthorized);
    }
    let hash = Sha256::digest(token.as_bytes());
    let mut tx = state.pool.begin().await?;
    let (session_id, id, username): (Uuid, Uuid, String) = sqlx::query_as(
        "SELECT s.id, s.user_id, u.username FROM refresh_tokens t
        JOIN refresh_sessions s ON s.id = t.session_id
        JOIN users u ON u.id = s.user_id
        WHERE t.token_hash = $1 AND s.expires_at > now() FOR UPDATE OF s",
    )
    .bind(&hash[..])
    .fetch_optional(&mut *tx)
    .await?
    .ok_or(Error::Unauthorized)?;

    // Use a fresh statement after acquiring the session lock: a concurrent
    // refresh may have spent this token while the SELECT was waiting.
    let spent = sqlx::query(
        "UPDATE refresh_tokens SET used_at = statement_timestamp()
        WHERE token_hash = $1 AND used_at IS NULL",
    )
    .bind(&hash[..])
    .execute(&mut *tx)
    .await?;
    if spent.rows_affected() == 0 {
        // Only a known token can reach here. Commit the family revocation
        // before reporting the replay, including for a concurrent loser.
        sqlx::query("DELETE FROM refresh_sessions WHERE id = $1")
            .bind(session_id)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        return Err(Error::Unauthorized);
    }
    issue(tx, &state.tokens, mode, User { id, session_id }, username).await
}

#[derive(FromRow, Serialize)]
struct Device {
    session_id: Uuid,
    current: bool,
    created_at: DateTime<Utc>,
    expires_at: DateTime<Utc>,
}

async fn sessions(State(state): State<Shared>, user: User) -> Result<impl IntoResponse> {
    let devices = sqlx::query_as::<_, Device>(
        "SELECT id AS session_id, id = $2 AS current, created_at, expires_at
        FROM refresh_sessions WHERE user_id = $1 AND expires_at > now()
        ORDER BY created_at DESC, id",
    )
    .bind(user.id)
    .bind(user.session_id)
    .fetch_all(&state.pool)
    .await?;
    Ok(([(header::CACHE_CONTROL, "no-store")], Json(devices)))
}

async fn revoke(pool: &PgPool, user: User, id: Uuid) -> Result<(StatusCode, CookieJar)> {
    let removed = sqlx::query(
        "DELETE FROM refresh_sessions WHERE id = $1 AND user_id = $2 AND expires_at > now()",
    )
    .bind(id)
    .bind(user.id)
    .execute(pool)
    .await?;
    if removed.rows_affected() == 0 {
        return Err(Error::NotFound);
    }
    let jar = if id == user.session_id {
        transport::clear_cookie()
    } else {
        CookieJar::new()
    };
    Ok((StatusCode::NO_CONTENT, jar))
}

async fn logout(State(state): State<Shared>, user: User) -> Result<(StatusCode, CookieJar)> {
    let id = user.session_id;
    revoke(&state.pool, user, id).await
}

async fn remove_session(
    State(state): State<Shared>,
    user: User,
    Path(id): Path<Uuid>,
) -> Result<(StatusCode, CookieJar)> {
    revoke(&state.pool, user, id).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn registration_normalizes_usernames_and_counts_visible_characters() {
        let validate = |username: &str, password: String| {
            Credentials {
                username: username.into(),
                password,
            }
            .validate(true)
        };
        let valid = validate("ABC_1.-", "é".repeat(12)).unwrap();
        assert_eq!(valid.username, "abc_1.-");
        assert!(validate(&"a".repeat(64), "a".repeat(20)).is_ok());
        assert!(validate(&"a".repeat(65), "a".repeat(12)).is_err());
        for name in ["ab", "abc ", "a\0b", "café", "a/b"] {
            assert!(validate(name, "a".repeat(12)).is_err());
        }
        for grapheme in ["a", "e\u{301}", "👩‍💻"] {
            for length in [11, 21] {
                assert!(validate("abc", grapheme.repeat(length)).is_err());
            }
            for length in [12, 20] {
                let password = grapheme.repeat(length);
                assert_eq!(
                    validate("abc", password.clone()).unwrap().password,
                    password
                );
            }
        }
    }

    #[test]
    fn sign_in_preserves_legacy_multibyte_passwords() {
        let login = |length| {
            Credentials {
                username: "abc".into(),
                password: "界".repeat(length),
            }
            .validate(false)
        };
        for length in [1, 6, 21, 1024] {
            assert_eq!(login(length).unwrap().password, "界".repeat(length));
        }
        assert!(login(0).is_err());
        assert!(login(1025).is_err());
    }
}
