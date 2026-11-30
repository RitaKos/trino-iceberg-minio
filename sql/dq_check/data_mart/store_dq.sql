MERGE INTO iceberg.data_mart.dq_results AS dst
USING (
    SELECT {{dq_run_id}} AS dq_run_id, object_name, rule_cd,
           IF(issue_cnt = 0, 'PASS', 'FAIL') AS status_cd, issue_cnt,
           current_timestamp(6) AT TIME ZONE 'Europe/Moscow' AS checked_dttm
    FROM (VALUES {{dq_values}}) AS checks(object_name, rule_cd, issue_cnt)
) AS src
ON dst.dq_run_id = src.dq_run_id AND dst.object_name = src.object_name AND dst.rule_cd = src.rule_cd
WHEN NOT MATCHED THEN INSERT (dq_run_id, object_name, rule_cd, status_cd, issue_cnt, checked_dttm)
VALUES (src.dq_run_id, src.object_name, src.rule_cd, src.status_cd, src.issue_cnt, src.checked_dttm)
