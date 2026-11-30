SELECT batch_id, load_dttm
FROM iceberg.data_vault.load_batches
WHERE source_system_cd = {{source_system_cd}}
  AND status_cd = 'LOADED'
  AND load_dttm <= CAST({{through_dttm}} AS timestamp(6) with time zone)
