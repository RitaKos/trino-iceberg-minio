MERGE INTO {{journal}} AS dst
USING (
    SELECT {{batch_id}} AS batch_id, {{run_id}} AS airflow_run_id,
           {{attempt}} AS attempt, {{source}} AS table_name, {{phase}} AS phase,
           rule_name, status, expected, actual, current_timestamp(6) AT TIME ZONE 'Europe/Moscow' AS checked_at
    FROM (VALUES {{rows}}) AS checks(rule_name, status, expected, actual)
) AS src ON dst.table_name = {{source}} AND dst.airflow_run_id = src.airflow_run_id
    AND dst.attempt = src.attempt AND dst.phase = src.phase AND dst.rule_name = src.rule_name
WHEN NOT MATCHED THEN INSERT (batch_id, airflow_run_id, attempt, table_name, phase, rule_name, status, expected, actual, checked_at)
VALUES (src.batch_id, src.airflow_run_id, src.attempt, src.table_name, src.phase, src.rule_name, src.status, src.expected, src.actual, src.checked_at)
