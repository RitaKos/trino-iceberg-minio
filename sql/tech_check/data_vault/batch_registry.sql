-- name: get_batch
SELECT b.batch_id, CAST(b.load_date AS varchar) AS load_date,
       b.status_cd AS staging_status, v.status_cd AS vault_status,
       CAST(v.load_dttm AT TIME ZONE 'Europe/Moscow' AS varchar) AS load_dttm
FROM iceberg.staging.load_batches b
LEFT JOIN iceberg.data_vault.load_batches v
    ON v.source_system_cd = {{source_system_cd}} AND v.batch_id = b.batch_id
WHERE b.batch_id = {{batch_id}};

-- name: start_batch
MERGE INTO iceberg.data_vault.load_batches AS dst
USING (
    SELECT {{source_system_cd}} AS source_system_cd, {{batch_id}} AS batch_id,
           current_timestamp(6) AT TIME ZONE 'Europe/Moscow' AS load_dttm
) AS src
ON dst.source_system_cd = src.source_system_cd AND dst.batch_id = src.batch_id
WHEN NOT MATCHED THEN
    INSERT (source_system_cd, batch_id, load_dttm, status_cd)
    VALUES (src.source_system_cd, src.batch_id, src.load_dttm, 'LOADING');

-- name: finish_batch
UPDATE iceberg.data_vault.load_batches
SET status_cd = {{result_status}}, completed_dttm = current_timestamp(6) AT TIME ZONE 'Europe/Moscow'
WHERE source_system_cd = {{source_system_cd}} AND batch_id = {{batch_id}}
  AND status_cd = 'LOADING';
