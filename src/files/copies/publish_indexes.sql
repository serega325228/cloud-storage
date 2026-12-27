-- The job, nodes and grants are locked. Never trust a count of the join
-- alone: an extra source point must invalidate the entire file as well.
WITH candidates AS MATERIALIZED (
    SELECT i.dest_id, i.dest_version, i.source_id, i.source_version, i.clone_count,
           i.dest_version IS NOT NULL AND i.clone_count > 0
           AND s.index_status = 'ready' AND s.index_version = i.source_version
           AND s.index_method = d.index_method
           AND lower(substring(s.name from '[^.]+$')) = lower(substring(d.name from '[^.]+$'))
           AS comparable
    FROM copy_items i JOIN nodes s ON s.id = i.source_id JOIN nodes d ON d.id = i.dest_id
    WHERE i.job_id = $1 AND i.source_version IS NOT NULL AND d.index_method IS NOT NULL
), verified AS MATERIALIZED (
    SELECT i.dest_id, m.dest_chunk, c.content, i.dest_version
    FROM candidates i
    JOIN copy_chunks m ON m.dest_id = i.dest_id
    JOIN file_chunks c ON c.id = m.source_chunk AND c.file_id = i.source_id
                      AND c.version = i.source_version
    WHERE i.comparable AND sha256(convert_to(c.content, 'UTF8')) = m.content_hash
), complete AS (
    SELECT i.dest_id, i.dest_version
    FROM candidates i JOIN (SELECT dest_id, count(*) AS n FROM verified GROUP BY dest_id) v
      ON v.dest_id = i.dest_id AND v.n = i.clone_count
    WHERE i.clone_count = (SELECT count(*) FROM (
        SELECT FROM file_chunks c WHERE c.file_id = i.source_id AND c.version = i.source_version
        LIMIT i.clone_count + 1
    ) current_chunks)
), published AS (
    UPDATE nodes d SET index_version = p.dest_version,
        index_status = CASE WHEN p.dest_version IS NULL THEN 'failed' ELSE 'ready' END,
        index_error = CASE WHEN p.dest_version IS NULL THEN 'Index copy unavailable. Retry indexing this file.' END
    FROM candidates i LEFT JOIN complete p ON p.dest_id = i.dest_id
    WHERE d.id = i.dest_id
    RETURNING d.id, d.index_version
)
INSERT INTO file_chunks(id, file_id, version, content)
SELECT v.dest_chunk, v.dest_id, v.dest_version, v.content FROM verified v
JOIN published p ON p.id = v.dest_id AND p.index_version = v.dest_version
