# Cloud Storage backend — file and sharing features

Companion to the [native GUI plan](../cloud-storage-gui/FEATURE_PLAN.md). This document proposes new work; it does not replace [IMPLEMENTATION_PLAN.md](IMPLEMENTATION_PLAN.md). Sections 1–2 exercise existing contracts. Sections 3–5 introduce separate, additive APIs. Deliver each API and its integration cases before enabling the matching GUI feature.

## Constraints and rollout

- Keep Axum, PostgreSQL, Fileloft, Qdrant and optional inference. Use Fileloft through `src/storage.rs`, not filesystem paths or changes in the sibling library. Retain both supported metadata modes, range downloads and resumable uploads.
- Continue authenticating private routes with `User`. Determine visibility and ownership from the current database, not client flags. Use `visible_nodes` for inherited grants. Return indistinguishable not-found responses for absent and unauthorized resources. Reject malformed or ambiguous requests; retain existing body and transfer limits.
- Add new tables and indexes to `schema.sql` for empty development databases. Document additive provisioning and backup/restore steps for existing installations before cutover. No automatic migration, destructive reset or change to existing ownership or grants. Deploy schema before handlers. Keep existing clients working; drain active copy jobs before rolling back their worker.
- Use separate test accounts and disposable storage. Keep secret values, document contents and access URLs out of logs, traces and error responses. Storage, copies and links must work with `AI_ENABLED=false`.

## 1. Chat text selection, copying and text previews

No clipboard endpoint, chat response change, converter or preview cache is required. Native clients select and copy existing text locally.

- Preserve `GET /files/{id}/content` in `src/files/transfer.rs`. The GUI requests `Range: bytes=0-262143` for a 256 KiB preview of a nonempty file. Support 206 with correct `Content-Range`, length and clamped end, including when a file is smaller than the requested range. Retain 200 for full reads and 416 with `bytes */size` for unsatisfiable ranges.
- Keep `application/octet-stream`, attachment disposition, `nosniff` and `private, no-store`. The native GUI decodes bytes as text; do not serve uploaded HTML as a page. Authorize every request including retries. No indexing requirement or implicit extraction.

**Acceptance:** verify exact bytes and headers for small and large files, empty full and ranged reads, partial uploads, an inherited share and a request after revocation. Test with AI disabled. Copying a chat message makes no API call.

## 2. Multiple selection and drag and drop

Selection and drag gestures are local. Use the existing `PATCH /nodes/{id}` operation once per selected item. Do not add a batch endpoint or promise atomicity across requests.

- A UUID `parent_id` moves into an owned folder; explicit `null` moves to root; an omitted parent leaves location unchanged. Preserve rename behavior, tree serialization, cycle checks and the sibling name constraint in `src/files/mod.rs` and `src/files/models.rs`.
- Keep ownership checks on both ends. Reject shared read-only sources, foreign destinations and nonfolders. Reject cycles and collisions without overwriting. Successful moves change inherited access immediately; direct grants remain attached to their node. A failure must leave that source at its prior location.

**Acceptance:** move a file and folder to a common target, including root. Test one success followed by a collision, a move into a descendant, simultaneous opposing moves, and moving into/out of a shared tree. Assert listing, download and search permissions on both sides.

## 3. Search within selected files and folders

### Contract

- Add authenticated `POST /search/scoped` in `src/rag/mod.rs` with `{query, node_ids, limit}`. Accept 1–100 distinct node UUIDs, a nonblank query of at most 4096 bytes and a global passage limit of 1–20 (default 5). Reject empty, duplicate or oversized lists and unknown fields. Return the existing ranked array of `{file_id, name, text, score}`. A valid scope with no ready content returns `[]` without calling inference.
- Keep `POST /search` and `POST /chat` unchanged for all-files and `file_id` requests. A separate route prevents older servers from ignoring an unfamiliar scope field and silently searching everything. Never fall back to global search on failure.

### Retrieval

1. Resolve every explicit root from `visible_nodes(viewer)` in one consistent database snapshot. If any root is missing or unreadable, reject the entire selection with 404, without indicating which root failed. Include individual files and recursively expand folders through currently visible children. Deduplicate overlapping descendants by ID.
2. Select only complete, ready file generations. Apply those versions to the Qdrant filter **before** ranking and limiting. Keep one global ranking, not one query per folder. Bound expansion and filter size; return an explicit scope-too-large error rather than silently truncating or widening the search.
3. Reuse a single scope-resolution rule when materializing `file_chunks` after vector lookup. Check all explicit roots again, current descendant membership, visibility, ready status and version in the same snapshot. A moved-out file is no longer in scope even if still readable through another grant. Drop stale points and preserve hit order. Do not expose paths or alter chat's post-generation access checks.

**Acceptance:** test overlapping roots, same-named files, nested direct and inherited shares, empty/unindexed folders, invalid IDs, limits 1 and 20 and a higher-scoring excluded file. Exercise revocation, reindexing and moves between retrieval and materialization. Check legacy callers and AI-disabled behavior.

## 4. Independent copies of shared items

### Job contract

- `POST /copies` accepts `{request_id, node_ids, parent_id}`: a caller-generated UUID, 1–100 distinct shared root UUIDs and an owned destination folder UUID or explicit `null` for My files. Return 202 and the job. A unique `(requester_id, request_id)` makes identical retries return the same job; different input for that key returns 409. Do not use the request ID as authorization.
- `GET /copies/{id}` returns the caller's job. `GET /copies` returns active and recent jobs, newest first, with bounded pagination. Return `{id, request_id, status, completed_items, total_items, root_ids, error_code}`. Status is `queued`, `running`, `completed`, `failed` or `canceled`. Report new root IDs only on success and sanitized failures only to the requester.
- `DELETE /copies/{id}` requests cancellation, not deletion of already published files. Serialize cancellation with publication; return the current job and let clients observe its terminal state. Retain terminal records and retry keys for at least 24 hours; do not retain unnecessary source metadata.

### Copy and publication

1. Add durable job and per-item staging records. Validate the destination and all shared roots, collapse selected descendants of selected folders, and snapshot the complete visible tree including empty folders. Skip unfinished child uploads; reject unfinished explicit roots. Bound items, bytes, depth, concurrency and available storage. Use fresh IDs and requester ownership. Preserve relative names; resolve root collisions as `name (1).ext`, `name (2).ext`, etc., respecting UTF-8 name limits. Never overwrite.
2. Run a bounded, leased worker independently of the AI worker. Stream each file into a **new** Fileloft payload in bounded chunks, including correct completion for zero bytes. Verify sizes and integrity. Do not expose staging through `nodes`, `visible_nodes`, downloads, shares or search. Coordinate Fileloft publication handoffs and `src/storage/recovery.rs` with staging so crash recovery neither publishes partial trees nor purges live work. Do not hold a database transaction during payload I/O.
3. Before reading each source and again at publication, enforce access. In a short transaction serialize against relevant moves, deletions, grant changes and cancellation; revalidate the destination, source membership, names and payload identity. Fail the job if a snapshotted item disappeared, moved out or lost access. Later additions are outside the snapshot. Resolve destination name races under the unique constraint and publish the entire tree and completed job together.
4. Copy neither direct grants, public links, extracted passages nor vectors. Set indexing disabled and recompute supported methods for new names. The destination's inherited grants apply normally. An explicit later index request creates new generations. Original nodes, grants, files and indexes must remain untouched. After publication there is no dependency on the originals, including for deletion or recovery.
5. On cancellation, access loss, capacity failure or crash, resume only verified staging work or fail safely. Queue abandoned **destination** payloads for idempotent cleanup through the existing maintenance path. Reclaim stale leases and ensure a late worker cannot publish after cancellation. Never purge the original or a published copy.

**Acceptance:** compare full and ranged content, ownership, permissions and tree shape. Exercise deep folders, overlaps, empty files, collisions, concurrent retries, restart mid-copy, disk failure, revoked access, cancellation racing publication and cleanup in both metadata modes. Delete or revoke the original after completion and read the copy; edit and delete the copy and confirm the source is unchanged.

## 5. Link sharing

### Owner controls

- Keep `src/files/sharing.rs` username grants independent. Add `POST /nodes/{id}/links` for owned complete files or folders with `{expires_in_days, password?}`. Accept 1, 7 (default) or 30 days. Return 201 with `{id, created_at, expires_at, password_required, url}`. Construct the URL from a configured public HTTPS base, never an untrusted Host header. Disable creation and public access when not configured. Do not silently downgrade to HTTP.
- `GET /nodes/{id}/links` lists owner-visible active link metadata without the URL, token or password hash. `DELETE /nodes/{id}/links/{link_id}` revokes that node's link only and returns 204. Check both ownership and node/link binding. Account logout is not link revocation.
- Add `share_links` with a separate management ID, node foreign key with cascading deletion, unique token digest, creation and expiration timestamps and optional salted Argon2id password hash. Generate 32 random token bytes with an OS-backed generator; encode URL-safe and store only a SHA-256 digest. Return the raw URL only at creation, with `no-store`. Enforce expiry on every request independently of cleanup. Remove expired rows in bounded batches, including with AI off.

### Recipient download

- Provide an account-free browser download at `GET /s/{token}/download`. The token grants read-only access to that root, not an authenticated user session. Never accept it on normal node, search, chat, copy or editing routes. No arbitrary child IDs or filesystem paths. Treat missing, invalid, expired, deleted and revoked links alike (404).
- For a protected link, use an HTTPS browser Basic challenge with username `guest` and a distinct link password, never the owner's account credentials. Give each link its own realm and path prefix so browsers do not reuse a password across links. Isolate public downloads on a dedicated origin without application cookies. Apply request throttling, bounded password verification and download concurrency limits. Never put passwords in URLs. Redact token paths and authorization headers in the proxy, application, monitoring and traces before enabling links. Do not redirect or load third-party content. Warn owners that URLs may remain in browser history.
- For a file, reuse the existing authorized byte-stream/range response builder after a separate public-link check. For a folder, stream a ZIP attachment of the current complete subtree, including empty folders. Use safe relative archive names, reject ambiguous or unsafe paths, bound traversal and output, and do not buffer full archives. No range support for generated ZIPs. Include newly completed descendants; exclude moved-out, deleted and incomplete children. Recheck link validity and membership before each entry and stop on revocation. Bytes already delivered cannot be recalled.
- Use safe attachment filenames, `Cache-Control: private, no-store`, `Referrer-Policy: no-referrer` and `X-Content-Type-Options: nosniff`. A public request must not issue account cookies or expose owner IDs, internal paths, grants, vectors or extracted text.

**Acceptance:** open links without a login from a browser. Verify correct and incorrect passwords, expiry without the cleanup worker, concurrent revoke/download, ranges, nested ZIP paths, descendant moves and root deletion. Check owner isolation, token redaction, storage-only mode and that changing a username grant cannot change link access. Verify independent copies inherit no links.

## Deployment runbook

1. Stop new writes and drain background work before taking a consistent backup. Stop API replicas. Save a custom-format `pg_dump -Fc`, a matching snapshot of the **entire** Fileloft volume (including hidden and JSON metadata, permissions and namespace), Qdrant collection snapshots, configuration and secrets separately in protected storage. Treat backups as sensitive: they include file contents, password hashes and grants.
2. Rehearse on an isolated network with a fresh database and volumes. Restore PostgreSQL with `pg_restore --exit-on-error` into the empty database, restore the matching volume and Qdrant snapshots, and retain the original `STORAGE_METADATA` mode. Never start the restored API against live storage or live inference. Verify account isolation, hashes, ranges and pending uploads. Test interruption with `CLOUD_STORAGE_TEST_DATABASE_URL` set to a disposable database and `cargo test expired_worker_cannot_publish_after_restart -- --ignored`. Reconcile before cutover: expired workers fail closed, never retry a partial payload; check `copy_jobs`, `copy_items` and `purge_queue` and compare source hashes.
3. For an existing installation on the previous schema, apply **only** the additive block before starting new handlers. Run once with a role that owns the existing tables. On failure roll back the transaction and investigate schema drift; do not reinitialize or change grants.

   ```sh
   sed -n '/^-- BEGIN additive file and sharing features$/,/^-- END additive file and sharing features$/p' schema.sql > features.sql
   psql -X -v ON_ERROR_STOP=1 --single-transaction -f features.sql
   ```

   Use standard PostgreSQL connection settings pointing to the intended database. Empty installations use all of `schema.sql` instead. To roll back, block new copy submissions, drain queued/running jobs and maintenance, disable the public proxy and roll back handlers, leaving additive tables intact. Restore a matching backup set only for disaster recovery; never mix database and payload snapshots. Keep the public listener disabled after a restore until restored grants and links have been reviewed for revocations made since the backup.

4. Leave `PUBLIC_LINK_BASE_URL` empty unless a dedicated HTTPS download origin is available. Terminate TLS there, route only to the separate `PUBLIC_LINK_BIND_ADDR` (Compose publishes loopback `PUBLIC_LINK_PORT`, default 3001), never to the account API. Do not share cookie domains. Strip cookies both ways, forward Basic Authorization and Range, disable caching, buffering and redirects. Suppress request targets, headers, bodies and credentials in **all** access/error logs, traces and monitoring, including the private link-creation response. Use status-only metrics. `tests/downloads.conf` is a disposable TLS example, not a production certificate setup. Verify redaction with disposable links. The URL is shown only once and can persist in browser history. Send any password separately; downloads already received cannot be recalled.

### Client and operational limits

- Preview and Move use existing range and individual PATCH requests. Test the native viewer, local clipboard and partial move failures against separate accounts before rollout.
- Search selected rejects scopes above 4,096 unique nodes. Never retry as global search. Verify the native location picker and unchanged chat context.
- Copies allow 4,096 items, 64 levels and 10 GiB per job, subject to the upload limit per file and available disk space. One job runs at a time; terminal records last at least 24 hours. List with `limit` (1–100, default 25) and `offset` (0–10000). Retry identical input with the same key; after a terminal failure start a new request. Verify reconnect, cancellation and inherited permissions in the destination picker.
- Folder ZIPs allow 4,096 entries, 64 levels, 1,024-byte paths and 2 GiB including headers. Ambiguous archive names are rejected. Test native sharing and separate desktop and phone browsers, including the `guest` prompt, expiry and interrupted archives, before enabling the public origin.

## Release checks

- Add focused Rust tests for validation, tree expansion, copy state transitions and public download authorization. Extend `tests/integration.py` with the cross-account scenarios above. Use isolated databases and volumes only, and disposable link credentials. Verify the configured proxy redacts request targets during public-link testing.
- Run `cargo fmt --check`, `cargo clippy --all-targets -- -D warnings` and relevant `cargo test` filters. For integration delivery, run `docker compose -f compose.integration.yml up --build --abort-on-container-exit --exit-code-from integration integration` with local models and cover storage-only operation. No production data or paid inference.
- Pair each section with its GUI acceptance scenarios. Before exposing links publicly, test HTTPS, password prompts and archive downloads in desktop and mobile browsers. Before enabling copies on existing storage, test restoration from a backup and reconciliation after interrupted publication.
