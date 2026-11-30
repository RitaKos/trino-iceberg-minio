-- name: batch_count
SELECT count(*) AS row_count FROM {{table}} WHERE {{batch_filter}};

-- name: source_progress
SELECT {{source}} AS source, count(*) AS rows_loaded
FROM {{table}}
WHERE {{batch_filter}};
