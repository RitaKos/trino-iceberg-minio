-- name: table_fingerprint
WITH hashed AS (
    SELECT to_hex(sha256(to_utf8(json_format(CAST(ARRAY[{{fields}}] AS json))))) AS row_hash
    FROM {{table}}
    WHERE {{batch_filter}} AND record_source = {{record_source}}
), shards AS (
    SELECT substr(row_hash, 1, 2) AS shard_id, count(*) AS row_count,
           to_hex(sha256(to_utf8(array_join(array_agg(row_hash ORDER BY row_hash), '')))) AS shard_hash
    FROM hashed
    GROUP BY 1
)
SELECT {{table_name}} AS table_name, coalesce(sum(row_count), 0) AS row_count,
       to_hex(sha256(to_utf8(coalesce(array_join(array_agg(shard_hash ORDER BY shard_id), ''), ''))))
           AS content_sha256
FROM shards;

-- name: read_fingerprints
SELECT table_name, row_count, content_sha256
FROM {{registry}}
WHERE batch_id = {{batch_id}} AND algorithm_cd = {{algorithm}};

-- name: store_fingerprints
MERGE INTO {{registry}} AS dst
USING (
    SELECT {{batch_id}} AS batch_id, {{algorithm}} AS algorithm_cd, fingerprints.*
    FROM (VALUES {{values}}) AS fingerprints(table_name, row_count, content_sha256)
) AS src
ON dst.batch_id = src.batch_id AND dst.table_name = src.table_name AND dst.algorithm_cd = src.algorithm_cd
WHEN NOT MATCHED THEN INSERT (batch_id, table_name, algorithm_cd, row_count, content_sha256)
VALUES (src.batch_id, src.table_name, src.algorithm_cd, src.row_count, src.content_sha256);
