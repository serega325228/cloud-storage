WITH RECURSIVE roots AS MATERIALIZED (
    SELECT n.* FROM visible_nodes($1) n
    WHERE CASE
        WHEN $2::uuid IS NOT NULL THEN n.id = $2
        WHEN $3::uuid IS NOT NULL THEN n.parent_id = $3
        ELSE (n.owner_id = $1 AND n.parent_id IS NULL)
            OR n.id IN (SELECT node_id FROM shares WHERE user_id = $1)
    END
), tree(root_id, id, size) AS (
    SELECT id, id, size FROM roots WHERE kind = 'folder'
    UNION ALL
    -- Every complete child of a visible folder inherits visibility. The
    -- single-parent tree gives it exactly one path from each result root.
    SELECT t.root_id, n.id, n.size
    FROM tree t JOIN nodes n ON n.parent_id = t.id
    WHERE t.size IS NULL AND n.complete
), totals AS (
    -- Each folder has a seed row even if empty. PostgreSQL checks the
    -- numeric -> bigint conversion and fails rather than wrapping a total.
    SELECT root_id, COALESCE(sum(size), 0)::bigint AS folder_size_bytes
    FROM tree GROUP BY root_id
)
SELECT r.*, u.username AS owner_username, t.folder_size_bytes
FROM roots r JOIN users u ON u.id = r.owner_id
LEFT JOIN totals t ON t.root_id = r.id
ORDER BY r.name, r.id
