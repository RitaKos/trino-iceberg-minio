WITH published AS (
    SELECT max(load_dttm) AS through_dttm
    FROM iceberg.data_vault.load_batches
    WHERE source_system_cd = {{source_system_cd}} AND status_cd = 'LOADED'
), watermark AS (
    SELECT max(processed_through_dttm) AS after_dttm
    FROM iceberg.data_mart.load_state
    WHERE mart_name = lower({{source_system_cd}})
)
SELECT CAST(coalesce(after_dttm, TIMESTAMP '0001-01-01 00:00:00.000000 UTC') AS varchar) AS after_dttm,
       CAST(through_dttm AS varchar) AS through_dttm,
       through_dttm > coalesce(after_dttm, TIMESTAMP '0001-01-01 00:00:00.000000 UTC') AS has_changes
FROM published CROSS JOIN watermark
