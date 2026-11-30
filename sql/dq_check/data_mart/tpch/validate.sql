WITH published AS ({{published_batches}}),
expected_orders AS (
    SELECT DISTINCT to_hex(order_hk) AS order_hk FROM iceberg.data_vault.sat_order_tpch
    WHERE batch_id IN (SELECT batch_id FROM published)
), expected_customers AS (
    SELECT to_hex(customer_hk) AS customer_hk FROM iceberg.data_vault.hub_customer
    WHERE source_system_cd = {{source_system_cd}} AND batch_id IN (SELECT batch_id FROM published)
), expected_balance AS (
    SELECT to_hex(customer_hk) AS customer_hk, load_dttm AS account_balance_dttm, account_balance_amt
    FROM iceberg.data_vault.sat_customer_balance_tpch
    WHERE batch_id IN (SELECT batch_id FROM published)
), versions AS (
    SELECT *,
           lead(valid_from_dttm, 1, TIMESTAMP '9999-12-31 00:00:00.000000 UTC') OVER periods AS next_from,
           row_number() OVER periods AS version_num
    FROM iceberg.data_mart.dim_customer
    WINDOW periods AS (PARTITION BY customer_hk ORDER BY valid_from_dttm)
), customer_at_order AS (
    SELECT o.order_hk, count(d.customer_hk) AS profiles
    FROM iceberg.data_mart.fct_order AS o
    LEFT JOIN iceberg.data_mart.dim_customer AS d ON d.customer_hk = o.customer_hk
        AND with_timezone(CAST(o.order_dt AS timestamp), 'Europe/Moscow') >= d.valid_from_dttm
        AND with_timezone(CAST(o.order_dt AS timestamp), 'Europe/Moscow') < d.valid_to_dttm
    GROUP BY o.order_hk
), ambiguous_lines AS (
    SELECT order_hk, order_line_num FROM iceberg.data_vault.link_order_line
    WHERE batch_id IN (SELECT batch_id FROM published)
    GROUP BY order_hk, order_line_num HAVING count(*) > 1
)
SELECT 'fct_order' AS object_name, 'order_key_unique' AS rule_cd, count(*) - count(DISTINCT order_hk) AS issue_cnt
FROM iceberg.data_mart.fct_order
UNION ALL
SELECT 'fct_order', 'published_order_coverage', count(*) FROM (
    SELECT order_hk FROM expected_orders
    EXCEPT SELECT order_hk FROM iceberg.data_mart.fct_order
)
UNION ALL
SELECT 'fct_order', 'order_line_assignment_unambiguous', count(*) FROM ambiguous_lines
UNION ALL
SELECT 'fct_order', 'order_total_reconciles', count_if(order_total_amt <> order_gross_amt - order_discount_amt + order_tax_amt)
FROM iceberg.data_mart.fct_order
UNION ALL
SELECT 'fct_order', 'one_customer_profile_at_order', count_if(profiles <> 1) FROM customer_at_order
UNION ALL
SELECT 'dim_customer', 'customer_profile_intervals', count_if(
    valid_from_dttm >= valid_to_dttm OR valid_to_dttm <> next_from
    OR (version_num = 1 AND valid_from_dttm <> TIMESTAMP '0001-01-01 00:00:00.000000 UTC'))
FROM versions
UNION ALL
SELECT 'dim_customer', 'published_customer_coverage', count(*) FROM (
    SELECT customer_hk FROM expected_customers
    EXCEPT SELECT customer_hk FROM iceberg.data_mart.dim_customer
)
UNION ALL
SELECT 'fct_customer_balance', 'published_balance_customer_coverage', count(*) FROM (
    SELECT customer_hk FROM expected_customers
    EXCEPT SELECT customer_hk FROM expected_balance
)
UNION ALL
SELECT 'fct_customer_balance', 'balance_observation_unique', count(*) - count(DISTINCT ROW(customer_hk, account_balance_dttm))
FROM iceberg.data_mart.fct_customer_balance
UNION ALL
SELECT 'fct_customer_balance', 'balance_matches_published_history', count(*) FROM (
    SELECT * FROM expected_balance
    EXCEPT SELECT customer_hk, account_balance_dttm, account_balance_amt FROM iceberg.data_mart.fct_customer_balance
)
