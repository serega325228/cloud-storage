use std::io;

use axum::{
    body::Body,
    extract::{Path, State},
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Response},
};
use base64::{Engine, engine::general_purpose::STANDARD};
use fileloft_core::store::SendUpload;
use fileloft_store_fs::store::FileUpload;
use futures_util::TryStreamExt;
use percent_encoding::{NON_ALPHANUMERIC, utf8_percent_encode};
use sha2::{Digest, Sha256};
use tokio::io::{AsyncRead, AsyncReadExt};
use tokio_util::io::{ReaderStream, StreamReader};
use uuid::Uuid;

use super::models::visible;
use crate::{
    auth::User,
    error::{Result, ServiceError as Error},
    state::Shared,
};

pub(super) async fn finish(state: &Shared, id: Uuid, upload: &mut FileUpload) -> Result<()> {
    upload.finalize().await?;
    sqlx::query(
        "UPDATE nodes SET complete = true, index_status = CASE WHEN index_status = 'pending'
        THEN 'queued' ELSE index_status END WHERE id = $1 AND NOT complete",
    )
    .bind(id)
    .execute(&state.pool)
    .await?;
    state.work.notify_one();
    Ok(())
}

pub async fn head(
    State(state): State<Shared>,
    user: User,
    Path(id): Path<Uuid>,
) -> Result<Response> {
    let node = visible(&state.pool, user.id, id).await?;
    let size = node.file_size()?;
    let offset = if node.complete {
        size
    } else {
        let mut upload = state.storage.upload(&state.pool, id, size).await?;
        let info = upload.get_info().await?;
        // Recover a disconnect between a durable last chunk and DB publication.
        if info.is_complete() {
            finish(&state, id, &mut upload).await?;
        }
        info.offset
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

fn checksum(headers: &HeaderMap) -> Result<Option<[u8; 32]>> {
    let Some(value) = headers.get("upload-checksum") else {
        return Ok(None);
    };
    value
        .to_str()
        .ok()
        .and_then(|v| v.strip_prefix("sha256 "))
        .and_then(|v| STANDARD.decode(v).ok())
        .and_then(|v| v.try_into().ok())
        .map(Some)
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
    let end = offset
        .checked_add(length)
        .filter(|end| *end <= size)
        .ok_or(Error::TooLarge)?;
    let expected = checksum(&headers)?;
    let mut upload = state.storage.upload(&state.pool, id, size).await?;
    write_chunk(&mut upload, offset, length, expected, body).await?;
    if end == size {
        finish(&state, id, &mut upload).await?;
    }
    Ok((StatusCode::NO_CONTENT, [("upload-offset", end.to_string())]).into_response())
}

async fn write_chunk(
    upload: &mut FileUpload,
    offset: u64,
    length: u64,
    expected: Option<[u8; 32]>,
    body: Body,
) -> Result<()> {
    let operation = Uuid::new_v4();
    let mut digest = expected.map(|_| Sha256::new());
    let written = {
        let stream = body
            .into_data_stream()
            .map_err(io::Error::other)
            .inspect_ok(|bytes| {
                if let Some(hash) = &mut digest {
                    hash.update(bytes);
                }
            });
        let mut reader = StreamReader::new(stream).take(length + 1);
        upload.stage_chunk(operation, offset, &mut reader).await?
    };
    if written != length {
        upload.abort_chunk(operation).await?;
        return Err(Error::Invalid("chunk length mismatch"));
    }
    if let (Some(hash), Some(expected)) = (digest, expected)
        && hash.finalize()[..] != expected
    {
        upload.abort_chunk(operation).await?;
        return Err(Error::Checksum);
    }
    upload.commit_chunk(operation, written).await?;
    Ok(())
}

// Inclusive, single HTTP byte range. An out-of-bounds last byte is clipped.
fn byte_range(value: &str, size: u64) -> Option<(u64, u64)> {
    let (a, b) = value.strip_prefix("bytes=")?.split_once('-')?;
    let last = size.checked_sub(1)?;
    if a.is_empty() {
        let suffix: u64 = b.parse().ok()?;
        return (suffix > 0).then_some((size.saturating_sub(suffix), last));
    }
    let start = a.parse().ok()?;
    let end = if b.is_empty() {
        last
    } else {
        last.min(b.parse().ok()?)
    };
    (start <= end).then_some((start, end))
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
    let mut response = Response::builder()
        .header(header::ACCEPT_RANGES, "bytes")
        .header(header::CONTENT_TYPE, "application/octet-stream")
        .header(
            header::CONTENT_DISPOSITION,
            format!(
                "attachment; filename*=UTF-8''{}",
                utf8_percent_encode(&node.name, NON_ALPHANUMERIC)
            ),
        )
        .header(header::CACHE_CONTROL, "private, no-store")
        .header("x-content-type-options", "nosniff");
    let body = if let Some(range) = headers.get(header::RANGE) {
        let Some((start, end)) = range.to_str().ok().and_then(|r| byte_range(r, size)) else {
            return Ok((
                StatusCode::RANGE_NOT_SATISFIABLE,
                [(header::CONTENT_RANGE, format!("bytes */{size}"))],
            )
                .into_response());
        };
        let length = end - start + 1;
        response = response
            .status(StatusCode::PARTIAL_CONTENT)
            .header(header::CONTENT_RANGE, format!("bytes {start}-{end}/{size}"))
            .header(header::CONTENT_LENGTH, length);
        let file = state.storage.range(id, size, start).await?;
        stream(file.take(length))
    } else {
        response = response.header(header::CONTENT_LENGTH, size);
        stream(state.storage.open(id).await?.read_content().await?)
    };
    Ok(response.body(body).map_err(anyhow::Error::from)?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::Storage;
    use fileloft_core::{
        info::{UploadId, UploadInfo},
        store::SendDataStore,
    };
    use fileloft_store_fs::FileStore;

    #[test]
    fn bounds_ranges_and_suffixes() {
        assert_eq!(byte_range("bytes=-4", 9), Some((5, 8)));
        assert_eq!(byte_range("bytes=-40", 9), Some((0, 8)));
        assert_eq!(byte_range("bytes=8-", 9), Some((8, 8)));
        assert_eq!(byte_range("bytes=1-9", 9), Some((1, 8)));
        assert_eq!(byte_range("bytes=0-", 0), None);
        for value in ["bytes=-0", "bytes=4-1", "bytes=9-", "bytes=0-1,4-5"] {
            assert_eq!(byte_range(value, 9), None);
        }
    }

    #[tokio::test]
    async fn reopens_durable_prefix_after_short_body_and_checksum_failure() {
        let dir = tempfile::tempdir().unwrap();
        let id = Uuid::new_v4();
        let info = UploadInfo::new(UploadId(id.to_string()), Some(6));
        let mut upload = FileStore::new(dir.path())
            .create_upload(info)
            .await
            .unwrap();
        write_chunk(&mut upload, 0, 3, None, Body::from("abc"))
            .await
            .unwrap();
        assert!(matches!(
            write_chunk(&mut upload, 3, 3, None, Body::from("d")).await,
            Err(Error::Invalid(_))
        ));
        assert!(matches!(
            write_chunk(&mut upload, 3, 3, Some([0; 32]), Body::from("def")).await,
            Err(Error::Checksum)
        ));
        drop(upload);
        let storage = Storage::new(dir.path().into(), 6).await.unwrap();
        let mut upload = storage.open(id).await.unwrap();
        assert_eq!(upload.get_info().await.unwrap().offset, 3);
        write_chunk(&mut upload, 3, 3, None, Body::from("def"))
            .await
            .unwrap();
        upload.finalize().await.unwrap();
        let mut bytes = vec![];
        storage
            .range(id, 6, 2)
            .await
            .unwrap()
            .read_to_end(&mut bytes)
            .await
            .unwrap();
        assert_eq!(bytes, b"cdef");
        storage.delete(id).await.unwrap();
        assert!(!dir.path().join(id.to_string()).exists());
    }
}
