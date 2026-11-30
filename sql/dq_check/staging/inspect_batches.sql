-- Новые снимки, созданные Airflow.
SELECT batch_id, batch_seq, loaded_at AT TIME ZONE 'Europe/Moscow' AS loaded_at_msk,
       load_date, origin_run_id,
       coalesce(status_cd, 'NOT_READY') AS status_cd
FROM iceberg.staging.load_batches
ORDER BY batch_seq DESC;

-- DQ и число реально вставленных строк по каждому запуску.
SELECT batch_id, airflow_run_id, attempt, table_name, phase, rule_name,
       status, expected, actual, checked_at AT TIME ZONE 'Europe/Moscow' AS checked_at_msk
FROM iceberg.staging.dq_results
WHERE rule_name = 'rows_inserted' OR status = 'FAIL'
ORDER BY checked_at DESC, table_name;

-- Пример чтения staging для следующего слоя. Публикация идёт по единому batch_id.
SELECT s.*
FROM iceberg.staging.tpch_customer AS s
JOIN iceberg.staging.load_batches AS b
  ON s.batch_id = b.batch_id AND s.load_date = b.load_date
WHERE b.status_cd = 'READY';
