use std::io;

use axum::{
    body::Body,
    extract::{Path, State},
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Response},
};
use base64::{Engine, engine::general_purpose::STANDARD};
use fileloft_core::{
    TusError,
    checksum::ChecksumAlgorithm,
    chunk::{ChunkChecksum, ChunkOptions},
    range::ByteRange,
};
use futures_util::TryStreamExt;
use percent_encoding::{NON_ALPHANUMERIC, utf8_percent_encode};
use tokio::io::AsyncRead;
use tokio_util::io::{ReaderStream, StreamReader};
use uuid::Uuid;

use super::models::visible;
use crate::{
    auth::User,
    error::{Result, ServiceError as Error},
    state::Shared,
};

pub async fn head(
    State(state): State<Shared>,
    user: User,
    Path(id): Path<Uuid>,
) -> Result<Response> {
    let node = visible(&state.pool, user.id, id).await?;
    let size = node.file_size()?;
    let offset = match state.storage.status(id).await? {
        Some(info) if info.size == Some(size) => info.offset,
        Some(_) => return Err(Error::Conflict("stored size mismatch")),
        None if node.complete => return Err(Error::NotFound),
        None => 0,
    };
    Ok([
        ("upload-offset", offset.to_string()),
        ("upload-length", size.to_string()),
        ("content-length", offset.to_string()),
        ("accept-ranges", "bytes".into()),
        ("cache-control", "private, no-store".into()),
    ]
    .into_response())
}

fn integer(headers: &HeaderMap, name: &'static str) -> Result<u64> {
    headers
        .get(name)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse().ok())
        .ok_or(Error::Invalid(
            "expected numeric Upload-Offset and Content-Length",
        ))
}

fn checksum(headers: &HeaderMap) -> Result<Option<ChunkChecksum>> {
    let Some(value) = headers.get("upload-checksum") else {
        return Ok(None);
    };
    value
        .to_str()
        .ok()
        .and_then(|v| v.strip_prefix("sha256 "))
        .and_then(|v| STANDARD.decode(v).ok())
        .filter(|v| v.len() == 32)
        .map(|v| Some((ChecksumAlgorithm::Sha256, v)))
        .ok_or(Error::Invalid("expected Upload-Checksum: sha256 <base64>"))
}

pub async fn patch(
    State(state): State<Shared>,
    user: User,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
    body: Body,
) -> Result<Response> {
    let node = visible(&state.pool, user.id, id).await?;
    node.owner(user.id)?;
    let size = node.file_size()?;
    if node.complete {
        return Err(Error::Conflict("already complete"));
    }
    let offset = integer(&headers, "upload-offset")?;
    let length = integer(&headers, "content-length")?;
    if length == 0 {
        return Err(Error::Invalid("empty chunk"));
    }
    let options = ChunkOptions {
        exact_length: Some(length),
        checksum: checksum(&headers)?,
        ..ChunkOptions::default()
    };
    let mut reader = StreamReader::new(body.into_data_stream().map_err(io::Error::other));
    let end = state
        .storage
        .write(&state.pool, id, size, offset, &mut reader, options)
        .await?;
    if end == size {
        state.work.notify_one();
    }
    Ok((StatusCode::NO_CONTENT, [("upload-offset", end.to_string())]).into_response())
}

fn byte_range(value: &str) -> Option<ByteRange> {
    let (start, end) = value.strip_prefix("bytes=")?.split_once('-')?;
    if start.is_empty() {
        return Some(ByteRange::Suffix(end.parse().ok()?));
    }
    Some(ByteRange::From {
        start: start.parse().ok()?,
        end: if end.is_empty() {
            None
        } else {
            Some(end.parse().ok()?)
        },
    })
}

fn stream(reader: impl AsyncRead + Send + 'static) -> Body {
    Body::from_stream(ReaderStream::with_capacity(reader, 128 * 1024))
}

pub async fn download(
    State(state): State<Shared>,
    user: User,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
) -> Result<Response> {
    let node = visible(&state.pool, user.id, id).await?;
    let size = node.file_size()?;
    if !node.complete {
        return Err(Error::Conflict("upload incomplete"));
    }
    attachment(&state, id, &node.name, size, &headers).await
}

pub(super) fn disposition(name: &str) -> String {
    format!(
        "attachment; filename*=UTF-8''{}",
        utf8_percent_encode(name, NON_ALPHANUMERIC)
    )
}

pub(super) async fn attachment(
    state: &Shared,
    id: Uuid,
    name: &str,
    size: u64,
    headers: &HeaderMap,
) -> Result<Response> {
    let mut response = Response::builder()
        .header(header::ACCEPT_RANGES, "bytes")
        .header(header::CONTENT_TYPE, "application/octet-stream")
        .header(header::CONTENT_DISPOSITION, disposition(name))
        .header(header::CACHE_CONTROL, "private, no-store")
        .header("x-content-type-options", "nosniff");
    let body = if let Some(range) = headers.get(header::RANGE) {
        let unsatisfiable = |response: axum::http::response::Builder| {
            response
                .status(StatusCode::RANGE_NOT_SATISFIABLE)
                .header(header::CONTENT_RANGE, format!("bytes */{size}"))
                .body(Body::empty())
                .map_err(|error| Error::Internal(error.into()))
        };
        let Some(requested) = range
            .to_str()
            .ok()
            .and_then(byte_range)
            .filter(|_| headers.get_all(header::RANGE).iter().count() == 1)
        else {
            return unsatisfiable(response);
        };
        let content = match state.storage.range(id, requested).await {
            Err(TusError::RangeNotSatisfiable { size: actual }) if actual == size => {
                return unsatisfiable(response);
            }
            Err(TusError::RangeNotSatisfiable { .. } | TusError::UploadNotReadyForDownload) => {
                return Err(Error::Conflict("stored size mismatch"));
            }
            other => other?,
        };
        let range = content.range;
        if range.size != size {
            return Err(Error::Conflict("stored size mismatch"));
        }
        let start = range.start;
        let end = start + range.len - 1;
        response = response
            .status(StatusCode::PARTIAL_CONTENT)
            .header(header::CONTENT_RANGE, format!("bytes {start}-{end}/{size}"))
            .header(header::CONTENT_LENGTH, range.len);
        stream(content.reader)
    } else {
        response = response.header(header::CONTENT_LENGTH, size);
        stream(state.storage.read(id).await?)
    };
    Ok(response.body(body).map_err(anyhow::Error::from)?)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bounds_ranges_and_suffixes() {
        let resolve = |value, size| {
            let range = byte_range(value)?.resolve(size).ok()?;
            Some((range.start, range.len))
        };
        assert_eq!(resolve("bytes=0-0", 9), Some((0, 1)));
        assert_eq!(resolve("bytes=-4", 9), Some((5, 4)));
        assert_eq!(resolve("bytes=-40", 9), Some((0, 9)));
        assert_eq!(resolve("bytes=8-", 9), Some((8, 1)));
        assert_eq!(resolve("bytes=1-9", 9), Some((1, 8)));
        assert_eq!(resolve("bytes=0-", 0), None);
        assert_eq!(resolve("bytes=0-262143", 0), None);
        assert_eq!(resolve("bytes=0-262143", 7), Some((0, 7)));
        assert_eq!(resolve("bytes=0-262143", 262_144), Some((0, 262_144)));
        assert_eq!(resolve("bytes=0-262143", 262_145), Some((0, 262_144)));
        for value in ["bytes=-0", "bytes=4-1", "bytes=9-", "bytes=0-1,4-5"] {
            assert_eq!(resolve(value, 9), None);
        }
    }
}
