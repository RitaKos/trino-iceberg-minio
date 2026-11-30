WITH incoming AS (
    SELECT sha256(to_utf8(json_format(CAST(ARRAY['CUSTOMER', 'TPCH', CAST(custkey AS varchar)] AS json)))) AS customer_hk
    FROM iceberg.staging.tpch_customer
    WHERE {{batch_filter}} AND record_source = 'tpch.tiny.customer'
), coverage AS (
    SELECT count_if(p.customer_hk IS NULL) AS profile_missing,
           count_if(c.customer_hk IS NULL) AS pd_missing,
           count_if(b.customer_hk IS NULL) AS balance_missing
    FROM incoming AS i
    LEFT JOIN (SELECT DISTINCT customer_hk FROM iceberg.data_vault.sat_customer_profile_tpch) AS p
      ON i.customer_hk = p.customer_hk
    LEFT JOIN (SELECT DISTINCT customer_hk FROM iceberg.data_vault.sat_customer_pd_tpch) AS c
      ON i.customer_hk = c.customer_hk
    LEFT JOIN (SELECT DISTINCT customer_hk FROM iceberg.data_vault.sat_customer_balance_tpch) AS b
      ON i.customer_hk = b.customer_hk
)
SELECT 'sat_customer_profile_tpch' AS object_name, 'missing_customer_version' AS rule_cd, profile_missing AS issue_cnt
FROM coverage
UNION ALL
SELECT 'sat_customer_pd_tpch', 'missing_customer_version', pd_missing FROM coverage
UNION ALL
SELECT 'sat_customer_balance_tpch', 'missing_customer_version', balance_missing FROM coverage
