-- Only opaque IDs leave the API. No query, filename or passage text is stored.
CREATE TABLE IF NOT EXISTS search_cursors (
    id uuid PRIMARY KEY,
    user_id uuid NOT NULL REFERENCES users ON DELETE CASCADE,
    expires_at timestamptz NOT NULL DEFAULT clock_timestamp() + interval '10 minutes',
    binding bytea NOT NULL,
    embedding real[] NOT NULL CHECK (cardinality(embedding) BETWEEN 1 AND 16384),
    selected uuid[] CHECK (cardinality(selected) <= 20),
    offsets integer[] NOT NULL CHECK (cardinality(offsets) <= 1024),
    consumed bigint NOT NULL,
    last_score real NOT NULL,
    last_point uuid NOT NULL
);
CREATE INDEX IF NOT EXISTS search_cursors_expiry ON search_cursors(expires_at);
CREATE INDEX IF NOT EXISTS search_cursors_user ON search_cursors(user_id, expires_at DESC);
-- Deep/tied pages walk immutable chunk keys in bounded windows instead of
-- asking the vector service to allocate top (offset + limit) indefinitely.
CREATE INDEX IF NOT EXISTS file_chunks_generation_point ON file_chunks(version, id);
