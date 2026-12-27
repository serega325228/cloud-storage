-- Adopt installations provisioned by the old unversioned schema.sql.
CREATE TABLE IF NOT EXISTS users (
    id uuid PRIMARY KEY,
    username text UNIQUE NOT NULL,
    password_hash text NOT NULL
);

CREATE TABLE IF NOT EXISTS refresh_sessions (
    id uuid PRIMARY KEY,
    user_id uuid NOT NULL REFERENCES users ON DELETE CASCADE,
    created_at timestamptz NOT NULL DEFAULT now(),
    expires_at timestamptz NOT NULL DEFAULT now() + interval '30 days'
);
CREATE INDEX IF NOT EXISTS refresh_sessions_expiry ON refresh_sessions(expires_at);
CREATE INDEX IF NOT EXISTS refresh_sessions_user ON refresh_sessions(user_id);

-- Keep spent hashes until the session expires to detect replay of any ancestor.
CREATE TABLE IF NOT EXISTS refresh_tokens (
    token_hash bytea PRIMARY KEY,
    session_id uuid NOT NULL REFERENCES refresh_sessions ON DELETE CASCADE,
    used_at timestamptz
);
CREATE INDEX IF NOT EXISTS refresh_tokens_session ON refresh_tokens(session_id);
CREATE UNIQUE INDEX IF NOT EXISTS refresh_tokens_active ON refresh_tokens(session_id) WHERE used_at IS NULL;

CREATE TABLE IF NOT EXISTS nodes (
    id uuid PRIMARY KEY,
    owner_id uuid NOT NULL REFERENCES users,
    parent_id uuid,
    name text NOT NULL CHECK (octet_length(name) BETWEEN 1 AND 255),
    kind text NOT NULL CHECK (kind IN ('file', 'folder')),
    size bigint CHECK (size >= 0),
    complete boolean NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    index_method text CHECK (index_method IN ('text', 'ocr')),
    index_status text NOT NULL DEFAULT 'disabled'
        CHECK (index_status IN ('disabled', 'pending', 'queued', 'processing', 'ready', 'failed')),
    index_version uuid,
    index_started_at timestamptz,
    index_error text,
    CHECK ((kind = 'file') = (size IS NOT NULL)),
    CHECK (kind = 'file' OR (complete AND index_method IS NULL)),
    CHECK (index_status = 'disabled' OR index_method IS NOT NULL),
    UNIQUE (owner_id, id),
    FOREIGN KEY (owner_id, parent_id) REFERENCES nodes(owner_id, id),
    UNIQUE NULLS NOT DISTINCT (owner_id, parent_id, name)
);
CREATE INDEX IF NOT EXISTS nodes_parent ON nodes(parent_id);
CREATE INDEX IF NOT EXISTS nodes_work ON nodes(created_at) WHERE index_status IN ('queued', 'processing');
CREATE INDEX IF NOT EXISTS nodes_empty_uploads ON nodes(id) WHERE kind = 'file' AND NOT complete AND size = 0;

CREATE TABLE IF NOT EXISTS shares (
    user_id uuid NOT NULL REFERENCES users ON DELETE CASCADE,
    node_id uuid NOT NULL REFERENCES nodes ON DELETE CASCADE,
    PRIMARY KEY (user_id, node_id)
);
CREATE INDEX IF NOT EXISTS shares_node ON shares(node_id);

-- Qdrant knows vectors and opaque IDs, not text or permissions. Resolve scored
-- IDs through this table and visible_nodes in the same PostgreSQL snapshot.
CREATE TABLE IF NOT EXISTS file_chunks (
    id uuid PRIMARY KEY,
    file_id uuid NOT NULL REFERENCES nodes ON DELETE CASCADE,
    version uuid NOT NULL,
    content text NOT NULL
);
CREATE INDEX IF NOT EXISTS file_chunks_file ON file_chunks(file_id);

-- Derive inherited grants from the current tree. Moves and revocations require
-- neither fan-out writes nor edits to long-lived vector payloads.
CREATE OR REPLACE FUNCTION visible_nodes(viewer uuid) RETURNS SETOF nodes
LANGUAGE sql STABLE AS $$
    WITH RECURSIVE shared(id) AS (
        SELECT node_id FROM shares WHERE user_id = viewer
        UNION
        SELECT n.id FROM nodes n JOIN shared s ON n.parent_id = s.id WHERE n.complete
    )
    SELECT n.* FROM nodes n
    WHERE n.owner_id = viewer OR (n.complete AND n.id IN (SELECT id FROM shared))
$$;

-- Removing a node revokes access immediately, even when disk/Qdrant is offline.
CREATE TABLE IF NOT EXISTS purge_queue (
    file_id uuid PRIMARY KEY,
    payload boolean NOT NULL DEFAULT true,
    vectors boolean NOT NULL,
    retry_at timestamptz NOT NULL DEFAULT now()
);

ALTER TABLE purge_queue ADD COLUMN IF NOT EXISTS payload boolean NOT NULL DEFAULT true;

-- Fileloft's PostgreSQL metadata schema. Upload bytes stay on the bound volume.
CREATE TABLE IF NOT EXISTS fileloft_authority (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    id uuid NOT NULL DEFAULT gen_random_uuid()
);

INSERT INTO fileloft_authority DEFAULT VALUES ON CONFLICT (singleton) DO NOTHING;

CREATE TABLE IF NOT EXISTS fileloft_uploads (
    id text COLLATE "C" PRIMARY KEY,
    record jsonb NOT NULL,
    namespace uuid GENERATED ALWAYS AS ((record->>'payload_namespace')::uuid) STORED,
    generation uuid GENERATED ALWAYS AS ((record->>'generation')::uuid) STORED,
    committed_offset numeric GENERATED ALWAYS AS ((record->>'offset')::numeric) STORED NOT NULL,
    declared_size numeric GENERATED ALWAYS AS ((record->>'size')::numeric) STORED,
    deleting boolean GENERATED ALWAYS AS ((record->>'deleting')::boolean) STORED NOT NULL,
    publication text GENERATED ALWAYS AS (record->>'publication') STORED NOT NULL,
    handoff_pending boolean GENERATED ALWAYS AS ((record->>'handoff_pending')::boolean) STORED NOT NULL,
    CHECK (record ? 'id' AND record->>'id' = id),
    CHECK (committed_offset BETWEEN 0 AND 18446744073709551615 AND scale(committed_offset) = 0),
    CHECK (declared_size IS NULL OR (declared_size BETWEEN committed_offset AND 18446744073709551615 AND scale(declared_size) = 0)),
    CHECK (record->>'layout' IN ('parts', 'single_file_v1')),
    CHECK (record->>'layout' <> 'single_file_v1' OR (namespace IS NOT NULL AND generation IS NOT NULL)),
    CHECK (publication IN ('unpublished', 'approved', 'published')),
    CHECK (publication = 'unpublished' OR (declared_size IS NOT NULL AND declared_size = committed_offset)),
    CHECK (NOT handoff_pending OR (publication = 'published' AND NOT deleting))
);

CREATE INDEX IF NOT EXISTS fileloft_uploads_namespace ON fileloft_uploads (namespace, id);
CREATE INDEX IF NOT EXISTS fileloft_uploads_pending_handoff ON fileloft_uploads (namespace, id) WHERE handoff_pending;

-- The application's node IDs belong to one payload volume, not any root using
-- the same PostgreSQL authority. Bind at first use of an empty installation.
CREATE TABLE IF NOT EXISTS storage_volume (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    namespace uuid NOT NULL
);

