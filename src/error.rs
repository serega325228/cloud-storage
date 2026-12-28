use axum::{
    Json,
    http::StatusCode,
    response::{IntoResponse, Response},
};
use fileloft_core::error::TusError;
use serde_json::json;
use thiserror::Error;

pub type Result<T, E = ServiceError> = std::result::Result<T, E>;

#[derive(Debug, Error)]
pub enum ServiceError {
    #[error("not found")]
    NotFound,
    #[error("invalid credentials or expired session")]
    Unauthorized,
    #[error("{0}")]
    Invalid(&'static str),
    #[error("{0}")]
    Conflict(&'static str),
    #[error("file exceeds size limit")]
    TooLarge,
    #[error("chunk checksum mismatch")]
    Checksum,
    #[error("too many concurrent login attempts")]
    Busy,
    #[error("AI is disabled on this server")]
    AiDisabled,
    #[error("provider failure: {0}")]
    Provider(anyhow::Error),
    #[error(transparent)]
    Storage(TusError),
    #[error(transparent)]
    Database(#[from] sqlx::Error),
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    Internal(#[from] anyhow::Error),
}

impl From<TusError> for ServiceError {
    fn from(error: TusError) -> Self {
        match error {
            TusError::ChecksumMismatch => Self::Checksum,
            TusError::BodyLengthMismatch { .. } => Self::Invalid("chunk length mismatch"),
            TusError::ExceedsUploadLength { .. } | TusError::EntityTooLarge { .. } => {
                Self::TooLarge
            }
            error => Self::Storage(error),
        }
    }
}

#[derive(Clone, Copy)]
pub(crate) struct ErrorCode(pub &'static str);

pub(crate) fn coded_error(status: StatusCode, code: &'static str, message: &str) -> Response {
    (
        status,
        axum::Extension(ErrorCode(code)),
        Json(json!({"error": message, "code": code})),
    )
        .into_response()
}

// Only v2 retrieval handlers give a missing resource or conflict these meanings.
pub(crate) struct RetrievalError(ServiceError);

impl From<ServiceError> for RetrievalError {
    fn from(error: ServiceError) -> Self {
        Self(error)
    }
}

impl IntoResponse for RetrievalError {
    fn into_response(self) -> Response {
        use ServiceError::*;
        let (status, code) = match &self.0 {
            NotFound => (StatusCode::NOT_FOUND, "scope_unavailable"),
            Conflict(_) => (StatusCode::CONFLICT, "search_restart"),
            AiDisabled => (StatusCode::SERVICE_UNAVAILABLE, "ai_disabled"),
            Provider(_) => {
                return coded_error(
                    StatusCode::BAD_GATEWAY,
                    "provider_unavailable",
                    "Bad Gateway",
                );
            }
            _ => return self.0.into_response(),
        };
        coded_error(status, code, &self.0.to_string())
    }
}

impl IntoResponse for ServiceError {
    fn into_response(self) -> Response {
        use ServiceError::*;
        let status = match &self {
            NotFound => StatusCode::NOT_FOUND,
            Unauthorized => StatusCode::UNAUTHORIZED,
            Invalid(_) => StatusCode::BAD_REQUEST,
            Conflict(_) => StatusCode::CONFLICT,
            TooLarge => StatusCode::PAYLOAD_TOO_LARGE,
            Checksum => StatusCode::UNPROCESSABLE_ENTITY,
            Busy => StatusCode::TOO_MANY_REQUESTS,
            AiDisabled => StatusCode::SERVICE_UNAVAILABLE,
            Provider(_) => StatusCode::BAD_GATEWAY,
            Storage(TusError::LockConflict(_) | TusError::LockTimeout(_)) => StatusCode::CONFLICT,
            Storage(e) => e.status_code(),
            Database(sqlx::Error::Database(e)) if e.is_unique_violation() => {
                return (
                    StatusCode::CONFLICT,
                    Json(json!({"error": "name already in use"})),
                )
                    .into_response();
            }
            Database(_) | Io(_) | Internal(_) => StatusCode::INTERNAL_SERVER_ERROR,
        };
        let message = if status.is_server_error() && !matches!(self, AiDisabled) {
            eprintln!("request failed: {status}");
            status
                .canonical_reason()
                .unwrap_or("server error")
                .to_owned()
        } else {
            self.to_string()
        };
        (status, Json(json!({"error": message}))).into_response()
    }
}
