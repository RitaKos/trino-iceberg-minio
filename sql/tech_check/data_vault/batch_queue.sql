-- name: pending_batches
SELECT b.batch_id, b.batch_seq
FROM iceberg.staging.load_batches AS b
LEFT JOIN iceberg.data_vault.load_batches AS v
    ON v.source_system_cd = {{source_system_cd}} AND v.batch_id = b.batch_id
WHERE regexp_like(b.batch_id, {{batch_pattern}})
  AND coalesce(v.status_cd, 'NOT_STARTED') NOT IN ('LOADED', 'NO_CHANGES')
ORDER BY b.batch_seq, b.batch_id;

-- name: earlier_batches
SELECT earlier.batch_id, earlier.status_cd
FROM iceberg.staging.load_batches selected
JOIN iceberg.staging.load_batches earlier ON earlier.batch_seq < selected.batch_seq
LEFT JOIN iceberg.data_vault.load_batches v
    ON v.source_system_cd = {{source_system_cd}} AND v.batch_id = earlier.batch_id
WHERE selected.batch_id = {{batch_id}}
  AND regexp_like(earlier.batch_id, {{batch_pattern}})
  AND coalesce(v.status_cd, 'NOT_STARTED') NOT IN ('LOADED', 'NO_CHANGES')
ORDER BY earlier.batch_seq;

-- name: previous_batch
SELECT earlier.batch_id, CAST(earlier.load_date AS varchar) AS load_date
FROM iceberg.staging.load_batches selected
JOIN iceberg.staging.load_batches earlier ON earlier.batch_seq < selected.batch_seq
JOIN iceberg.data_vault.load_batches v
    ON v.source_system_cd = {{source_system_cd}} AND v.batch_id = earlier.batch_id
WHERE selected.batch_id = {{batch_id}}
  AND regexp_like(earlier.batch_id, {{batch_pattern}})
  AND v.status_cd IN ('LOADED', 'NO_CHANGES')
ORDER BY earlier.batch_seq DESC
LIMIT 1;
