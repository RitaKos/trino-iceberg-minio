-- name: register_batch
MERGE INTO {{registry}} AS dst
USING (
    SELECT {{batch_id}} AS batch_id, BIGINT '{{batch_seq}}' AS batch_seq,
           started_at AS loaded_at, CAST(started_at AS date) AS load_date,
           {{run_id}} AS origin_run_id, 'LOADING' AS status_cd
    FROM (SELECT current_timestamp(6) AT TIME ZONE 'Europe/Moscow' AS started_at)
) AS src ON dst.origin_run_id = src.origin_run_id OR dst.batch_id = src.batch_id
WHEN NOT MATCHED THEN INSERT (batch_id, batch_seq, loaded_at, load_date, origin_run_id, status_cd)
VALUES (src.batch_id, src.batch_seq, src.loaded_at, src.load_date, src.origin_run_id, src.status_cd);

-- name: find_batch
SELECT * FROM {{registry}}
WHERE {{column}} = {{value}};

-- name: batch_status
SELECT status_cd FROM {{registry}} WHERE batch_id = {{batch_id}};

-- name: mark_ready
UPDATE {{registry}} SET status_cd = 'READY'
WHERE batch_id = {{batch_id}} AND status_cd IS DISTINCT FROM 'READY';

-- name: max_sequence
SELECT max(batch_seq) AS last_seq FROM {{registry}};
