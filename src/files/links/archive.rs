use std::collections::HashSet;

use async_stream::try_stream;
use axum::{
    body::{Body, Bytes},
    http::header,
    response::Response,
};
use crc::{CRC_32_ISO_HDLC, Crc};
use futures_util::{Stream, TryStreamExt};
use sqlx::{FromRow, PgPool};
use tokio_util::io::ReaderStream;
use unicode_normalization::UnicodeNormalization;
use uuid::Uuid;

use crate::{
    error::{Result, ServiceError as Error},
    files::{models::validate_name, transfer::disposition},
    state::Shared,
};

const MAX_ENTRIES: i64 = 4096;
const MAX_DEPTH: i32 = 64;
const MAX_PATH: usize = 1024;
const MAX_OUTPUT: u64 = 2 * 1024 * 1024 * 1024;
const CRC: Crc<u32> = Crc::<u32>::new(&CRC_32_ISO_HDLC);

// Only regular files and directories. Reject names that extract as devices,
// streams, absolute paths or different components on common desktop clients.
pub(super) fn safe_component(name: &str) -> bool {
    if validate_name(name).is_err()
        || name.ends_with([' ', '.'])
        || name.contains(['<', '>', ':', '"', '|', '?', '*'])
        || name.contains([
            '\u{202a}', '\u{202b}', '\u{202c}', '\u{202d}', '\u{202e}', '\u{2066}', '\u{2067}',
            '\u{2068}', '\u{2069}',
        ])
    {
        return false;
    }
    let stem = name
        .split('.')
        .next()
        .unwrap_or_default()
        .trim_end()
        .to_ascii_uppercase();
    !matches!(
        stem.as_str(),
        "CON" | "PRN" | "AUX" | "NUL" | "CONIN$" | "CONOUT$"
    ) && !["COM", "LPT"].iter().any(|prefix| {
        stem.strip_prefix(prefix).is_some_and(|n| {
            matches!(
                n,
                "0" | "1" | "2" | "3" | "4" | "5" | "6" | "7" | "8" | "9" | "¹" | "²" | "³"
            )
        })
    })
}

#[derive(FromRow)]
struct Entry {
    id: Uuid,
    size: Option<i64>,
    path: String,
    depth: i32,
}

async fn snapshot(pool: &PgPool, link: Uuid) -> Result<Vec<Entry>> {
    // Leave the LIMIT directly above the recursive scan: no ORDER BY or join
    // consuming the entire subtree. Fetch one extra level/entry to detect overflow.
    let rows: Vec<Entry> = sqlx::query_as(
        "WITH RECURSIVE tree(id, size, path, depth) AS (
            SELECT n.id, n.size, n.name, 1 FROM share_links l JOIN nodes n ON n.id = l.node_id
            WHERE l.id = $1 AND l.expires_at > statement_timestamp() AND n.complete
            UNION ALL
            SELECT n.id, n.size, t.path || '/' || n.name, t.depth + 1
            FROM tree t JOIN nodes n ON n.parent_id = t.id
            WHERE n.complete AND t.depth <= $2 AND octet_length(t.path) <= $3
        ) SELECT * FROM tree LIMIT $4",
    )
    .bind(link)
    .bind(MAX_DEPTH)
    .bind(MAX_PATH as i32)
    .bind(MAX_ENTRIES + 1)
    .fetch_all(pool)
    .await?;
    if rows.is_empty() {
        return Err(Error::NotFound);
    }
    Ok(rows)
}

fn prepare(entries: &mut [Entry]) -> Result<String> {
    if entries.len() > MAX_ENTRIES as usize {
        return Err(Error::TooLarge);
    }
    let mut names = HashSet::with_capacity(entries.len());
    let mut filename = None;
    let mut total = 22u64; // end of central directory
    for entry in entries {
        if entry.depth > MAX_DEPTH
            || entry.path.len() + usize::from(entry.size.is_none()) > MAX_PATH
        {
            return Err(Error::TooLarge);
        }
        let normalized: String = entry.path.nfkc().flat_map(char::to_uppercase).collect();
        if normalized.split('/').count() != entry.depth as usize
            || !normalized.split('/').all(safe_component)
            || !entry.path.split('/').all(safe_component)
            || !names.insert(normalized)
        {
            return Err(Error::Conflict("unsafe archive path"));
        }
        if entry.depth == 1 {
            filename = Some(format!("{}.zip", entry.path));
        }
        if entry.size.is_none() {
            entry.path.push('/');
        }
        // ZIP32: local header, central header, two UTF-8 paths, payload and signed descriptor.
        total += 30 + 46 + 2 * entry.path.len() as u64;
        if let Some(size) = entry.size {
            total += size as u64 + 16;
        }
        if total > MAX_OUTPUT {
            return Err(Error::TooLarge);
        }
    }
    filename.ok_or(Error::NotFound)
}

pub(super) async fn download(state: Shared, link: Uuid) -> Result<Response> {
    let mut entries = snapshot(&state.pool, link).await?;
    let name = prepare(&mut entries)?;
    Ok(Response::builder()
        .header(header::CONTENT_TYPE, "application/zip")
        .header(header::CONTENT_DISPOSITION, disposition(&name))
        .header(header::ACCEPT_RANGES, "none")
        .body(Body::from_stream(stream(state, link, entries)))
        .map_err(anyhow::Error::from)?)
}

async fn check(pool: &PgPool, link: Uuid, entry: &Entry) -> Result<()> {
    // Walk upward from this exact payload, not downward through all siblings.
    // Check the whole relative path too: a move or rename invalidates the plan.
    let active: bool = sqlx::query_scalar(
        "WITH RECURSIVE ancestors(id, parent_id, path, depth) AS (
            SELECT id, parent_id, name, 1 FROM nodes WHERE id = $1 AND complete
            UNION ALL
            SELECT n.id, n.parent_id, n.name || '/' || a.path, a.depth + 1
            FROM ancestors a JOIN nodes n ON n.id = a.parent_id WHERE n.complete AND a.depth < $2
        ) SELECT EXISTS (SELECT 1 FROM ancestors a JOIN share_links l ON l.node_id = a.id
            WHERE a.depth = $2 AND a.path = $3 AND l.id = $4 AND l.expires_at > statement_timestamp())",
    ).bind(entry.id).bind(entry.depth).bind(entry.path.trim_end_matches('/')).bind(link).fetch_one(pool).await?;
    if !active {
        return Err(Error::NotFound);
    }
    Ok(())
}

// A streaming ZIP32 writer for uncompressed entries. The size cap guarantees
// all offsets fit u32. Only the central directory survives between entries.
fn stream(
    state: Shared,
    link: Uuid,
    entries: Vec<Entry>,
) -> impl Stream<Item = Result<Bytes>> + Send {
    try_stream! {
        let mut central = Vec::new();
        let mut offset = 0u32;
        let count = entries.len() as u16;
        for entry in entries {
            check(&state.pool, link, &entry).await?;
            let start = offset;
            let mut local = Vec::with_capacity(30 + entry.path.len());
            header_fields(&mut local, &entry, None);
            offset += local.len() as u32;
            yield Bytes::from(local);
            let mut checksum = 0;
            if let Some(size) = entry.size {
                let size = size as u32;
                let mut digest = CRC.digest();
                let reader = state.storage.read(entry.id).await.map_err(Error::from)?;
                let mut chunks = ReaderStream::with_capacity(reader, 128 * 1024);
                let mut remaining = size as usize;
                while let Some(bytes) = chunks.try_next().await? {
                    remaining = remaining.checked_sub(bytes.len()).ok_or(Error::Conflict("stored size mismatch"))?;
                    digest.update(&bytes);
                    yield bytes;
                }
                if remaining != 0 { Err(Error::Conflict("stored size mismatch"))?; }
                checksum = digest.finalize();
                let mut descriptor = Vec::with_capacity(16);
                for field in [0x08074b50, checksum, size, size] { descriptor.extend(field.to_le_bytes()); }
                yield Bytes::from(descriptor);
                offset += size + 16;
            }
            header_fields(&mut central, &entry, Some((start, checksum)));
        }
        let length = central.len() as u32;
        central.extend(0x06054b50u32.to_le_bytes());
        central.extend([0; 4]); // single disk
        central.extend(count.to_le_bytes());
        central.extend(count.to_le_bytes());
        central.extend(length.to_le_bytes());
        central.extend(offset.to_le_bytes());
        central.extend([0; 2]); // no archive comment
        yield Bytes::from(central);
    }
}

fn header_fields(out: &mut Vec<u8>, entry: &Entry, central: Option<(u32, u32)>) {
    let size = entry.size.unwrap_or_default() as u32;
    let flags: u16 = if entry.size.is_some() { 0x0808 } else { 0x0800 }; // UTF-8 + file descriptor
    if central.is_some() {
        out.extend(0x02014b50u32.to_le_bytes());
        out.extend([20, 0]); // DOS creator, version 2.0
    } else {
        out.extend(0x04034b50u32.to_le_bytes());
    }
    out.extend([20, 0]);
    out.extend(flags.to_le_bytes());
    out.extend([0, 0, 0, 0, 33, 0]); // stored, midnight, 1980-01-01
    out.extend(central.map_or(0, |(_, crc)| crc).to_le_bytes());
    let stored = if central.is_some() { size } else { 0 };
    out.extend(stored.to_le_bytes());
    out.extend(stored.to_le_bytes());
    out.extend((entry.path.len() as u16).to_le_bytes());
    out.extend([0; 2]); // no extra fields
    if let Some((offset, _)) = central {
        out.extend([0; 6]); // no comment, disk number, internal attributes
        out.extend(if entry.size.is_none() {
            [16, 0, 0, 0]
        } else {
            [0; 4]
        });
        out.extend(offset.to_le_bytes());
    }
    out.extend(entry.path.as_bytes());
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(path: &str, size: Option<i64>) -> Entry {
        Entry {
            id: Uuid::nil(),
            size,
            path: path.into(),
            depth: path.split('/').count() as i32,
        }
    }

    #[test]
    fn bounds_tree_and_preserves_empty_folders() {
        let mut entries = [
            entry("作品", None),
            entry("作品/empty", None),
            entry("作品/test", Some(0)),
        ];
        assert_eq!(prepare(&mut entries).unwrap(), "作品.zip");
        assert_eq!(entries[1].path, "作品/empty/");
        assert_eq!(entries[2].path, "作品/test");
        let mut deep = entry(&"x/".repeat(MAX_DEPTH as usize), None);
        deep.path.push('x');
        assert!(matches!(prepare(&mut [deep]), Err(Error::TooLarge)));
        assert!(matches!(
            prepare(&mut [entry("x", None), entry("x/file", Some(MAX_OUTPUT as i64))]),
            Err(Error::TooLarge)
        ));
    }

    #[test]
    fn rejects_ambiguous_and_unsafe_names() {
        for name in [
            ".",
            "..",
            "C:evil",
            "a\\b",
            "Lpt1.txt",
            "nul",
            "COM¹",
            "note.",
            "aux .exe",
            "name ",
            "x\u{202e}txt",
        ] {
            assert!(!safe_component(name));
        }
        for unsafe_path in ["x/．．", "x/a／b", "x/ＣＯＮ"] {
            assert!(matches!(
                prepare(&mut [entry("x", None), entry(unsafe_path, Some(1))]),
                Err(Error::Conflict(_))
            ));
        }
        for duplicate in ["x/É", "x/e\u{301}"] {
            assert!(matches!(
                prepare(&mut [
                    entry("x", None),
                    entry("x/é", None),
                    entry(duplicate, Some(1))
                ]),
                Err(Error::Conflict(_))
            ));
        }
    }
}
