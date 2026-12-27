CREATE TABLE IF NOT EXISTS copy_jobs (
    id uuid PRIMARY KEY,
    requester_id uuid NOT NULL REFERENCES users,
    request_id uuid NOT NULL,
    fingerprint bytea NOT NULL,
    parent_id uuid,
    created_at timestamptz NOT NULL DEFAULT now(),
    finished_at timestamptz,
    status text NOT NULL DEFAULT 'queued'
        CHECK (status IN ('queued','running','completed','failed','canceled')),
    lease_until timestamptz,
    cancel_requested boolean NOT NULL DEFAULT false,
    completed_items integer NOT NULL DEFAULT 0,
    total_items integer NOT NULL DEFAULT 0,
    root_ids uuid[] NOT NULL DEFAULT '{}',
    error_code text,
    UNIQUE (requester_id, request_id),
    CHECK ((status = 'running') = (lease_until IS NOT NULL)),
    CHECK ((status IN ('queued','running')) = (finished_at IS NULL)),
    CHECK (completed_items BETWEEN 0 AND total_items),
    CHECK ((status = 'completed') = (cardinality(root_ids) > 0))
);
CREATE INDEX IF NOT EXISTS copy_recent ON copy_jobs(requester_id, created_at DESC, id DESC);
CREATE INDEX IF NOT EXISTS copy_pending ON copy_jobs(created_at) WHERE finished_at IS NULL;
CREATE INDEX IF NOT EXISTS copy_expiry ON copy_jobs(finished_at) WHERE finished_at IS NOT NULL;
CREATE UNIQUE INDEX IF NOT EXISTS copy_single_worker ON copy_jobs(status) WHERE status = 'running';

-- No source FKs: deletion must revoke access immediately, not block on a copy.
CREATE TABLE IF NOT EXISTS copy_items (
    job_id uuid NOT NULL REFERENCES copy_jobs ON DELETE CASCADE,
    source_id uuid NOT NULL,
    source_parent uuid,
    dest_id uuid NOT NULL UNIQUE,
    dest_parent uuid,
    name text NOT NULL,
    size bigint,
    PRIMARY KEY (job_id, source_id)
);

CREATE TABLE IF NOT EXISTS share_links (
    id uuid PRIMARY KEY,
    node_id uuid NOT NULL REFERENCES nodes ON DELETE CASCADE,
    token_digest bytea UNIQUE NOT NULL CHECK (octet_length(token_digest) = 32),
    created_at timestamptz NOT NULL DEFAULT now(),
    expires_at timestamptz NOT NULL,
    password_hash text
);
CREATE INDEX IF NOT EXISTS share_links_node ON share_links(node_id, created_at DESC);
CREATE INDEX IF NOT EXISTS share_links_expiry ON share_links(expires_at);
