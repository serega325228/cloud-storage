-- Only a ready source gets a source_version. A dest_version means a write
-- may have reached Qdrant; clone_count is set only after every batch succeeds.
ALTER TABLE copy_items
    ADD COLUMN IF NOT EXISTS source_version uuid,
    ADD COLUMN IF NOT EXISTS dest_version uuid,
    ADD COLUMN IF NOT EXISTS clone_count integer NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS writing uuid[] NOT NULL DEFAULT '{}';

CREATE TABLE IF NOT EXISTS copy_chunks (
    dest_id uuid NOT NULL REFERENCES copy_items(dest_id) ON DELETE CASCADE,
    source_chunk uuid NOT NULL,
    dest_chunk uuid NOT NULL UNIQUE,
    content_hash bytea NOT NULL,
    PRIMARY KEY (dest_id, source_chunk)
);

-- This outbox never deletes payloads or other generations. A canceled or
-- disconnected PUT may still land after the first deletion. Keep only the
-- unaccounted-for point IDs from that single bounded request for late probes.
CREATE TABLE IF NOT EXISTS copy_vector_cleanup (
    file_id uuid NOT NULL,
    version uuid PRIMARY KEY,
    writing uuid[] NOT NULL,
    retry_at timestamptz NOT NULL DEFAULT now(),
    first_pass boolean NOT NULL DEFAULT true,
    delay_seconds integer NOT NULL DEFAULT 5
);
CREATE INDEX IF NOT EXISTS copy_vector_retry ON copy_vector_cleanup(retry_at);
