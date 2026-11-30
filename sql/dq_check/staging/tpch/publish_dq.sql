WITH latest AS (
    SELECT table_name, rule_name, status,
           max(attempt) OVER (PARTITION BY table_name) AS last_attempt, attempt
    FROM {{journal}}
    WHERE batch_id = {{batch_id}} AND airflow_run_id = {{run_id}} AND phase = 'post'
)
SELECT table_name FROM latest
WHERE attempt = last_attempt AND rule_name IN ({{rules}})
GROUP BY table_name
HAVING count(*) = {{rule_count}} AND count(DISTINCT rule_name) = {{rule_count}}
   AND count_if(status = 'PASS') = {{rule_count}}
