SELECT max(CAST(actual AS bigint)) AS expected_rows
FROM {{journal}}
WHERE table_name = {{source}} AND batch_id = {{batch_id}}
  AND airflow_run_id = {{origin_run_id}}
  AND phase = 'pre' AND rule_name = 'input_rows' AND status = 'PASS'
