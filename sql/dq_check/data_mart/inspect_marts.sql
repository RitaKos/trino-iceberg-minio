-- name: row_counts
SELECT 'dim_customer' AS object_name, count(*) AS row_count FROM iceberg.data_mart.dim_customer
UNION ALL
SELECT 'fct_order', count(*) FROM iceberg.data_mart.fct_order
UNION ALL
SELECT 'fct_customer_balance', count(*) FROM iceberg.data_mart.fct_customer_balance;

-- name: orders_quality
SELECT count(*) - count(DISTINCT order_hk) AS duplicate_orders,
       count_if(NOT regexp_like(order_hk, '^[0-9A-F]{64}$')) AS invalid_hashes,
       count_if(customer_hk IS NULL OR order_dt IS NULL OR order_bk IS NULL) AS missing_order_fields,
       count_if(order_status IS NULL OR order_status NOT IN ('pending','in_progress','shipped','complete')) AS invalid_statuses,
       count_if(order_gross_amt IS NULL OR order_discount_amt IS NULL
             OR order_tax_amt IS NULL OR order_total_amt IS NULL) AS missing_amounts,
       count_if(order_gross_amt < 0 OR order_discount_amt < 0 OR order_discount_amt > order_gross_amt
             OR order_tax_amt < 0 OR order_total_amt < 0) AS invalid_amounts,
       count_if(order_total_amt <> order_gross_amt - order_discount_amt + order_tax_amt) AS mismatched_totals,
       min(order_dt) AS first_order_dt,
       max(order_dt) AS last_order_dt,
       sum(order_total_amt) AS total_amt,
       sum(order_tax_amt) AS tax_amt,
       sum(order_discount_amt) AS discount_amt
FROM iceberg.data_mart.fct_order;

-- name: order_status_distribution
SELECT order_status, count(*) AS order_count
FROM iceberg.data_mart.fct_order
GROUP BY order_status
ORDER BY order_status;

-- name: customer_versions
WITH versions AS (
    SELECT *,
        lead(valid_from_dttm) OVER (PARTITION BY customer_hk ORDER BY valid_from_dttm) AS next_from
    FROM iceberg.data_mart.dim_customer
)
SELECT count(DISTINCT customer_hk) AS customers,
       count(*) - count(DISTINCT ROW(customer_hk, valid_from_dttm)) AS duplicate_versions,
       count_if(valid_from_dttm >= valid_to_dttm) AS invalid_intervals,
       count_if(valid_to_dttm > next_from) AS overlapping_intervals,
       count_if(valid_to_dttm < next_from) AS gaps,
       count_if(next_from IS NULL AND valid_to_dttm <> TIMESTAMP '9999-12-31 00:00:00 UTC') AS invalid_current_ends,
       count_if(country_name IS NULL OR region_name IS NULL OR market_segment_cd IS NULL) AS missing_analytics_attributes,
       count_if(customer_full_name IS NULL OR customer_address_txt IS NULL OR customer_phone_num IS NULL) AS missing_contact_attributes
FROM versions;

-- name: customer_balance_quality
SELECT count(*) - count(DISTINCT ROW(customer_hk, account_balance_dttm)) AS duplicates,
       count_if(customer_hk IS NULL OR account_balance_dttm IS NULL OR account_balance_amt IS NULL) AS missing_fields,
       min(account_balance_amt) AS min_balance,
       max(account_balance_amt) AS max_balance
FROM iceberg.data_mart.fct_customer_balance;

-- name: customer_at_order
WITH matches AS (
    SELECT o.order_hk, count(c.customer_hk) AS versions
    FROM iceberg.data_mart.fct_order AS o
    LEFT JOIN iceberg.data_mart.dim_customer AS c ON c.customer_hk = o.customer_hk
        AND with_timezone(CAST(o.order_dt AS timestamp), 'Europe/Moscow') >= c.valid_from_dttm
        AND with_timezone(CAST(o.order_dt AS timestamp), 'Europe/Moscow') < c.valid_to_dttm
    GROUP BY o.order_hk
)
SELECT count_if(versions = 1) AS matched_orders,
       count_if(versions = 0) AS unmatched_orders,
       count_if(versions > 1) AS ambiguous_orders
FROM matches;

-- name: daily_totals_by_customer
WITH daily AS (
    SELECT o.order_dt, c.region_name, c.country_name, c.market_segment_cd,
           count(*) AS orders, sum(o.order_total_amt) AS total_amt,
           sum(o.order_tax_amt) AS tax_amt, sum(o.order_discount_amt) AS discount_amt
    FROM iceberg.data_mart.fct_order AS o
    LEFT JOIN iceberg.data_mart.dim_customer AS c ON c.customer_hk = o.customer_hk
        AND with_timezone(CAST(o.order_dt AS timestamp), 'Europe/Moscow') >= c.valid_from_dttm
        AND with_timezone(CAST(o.order_dt AS timestamp), 'Europe/Moscow') < c.valid_to_dttm
    GROUP BY o.order_dt, c.region_name, c.country_name, c.market_segment_cd
)
SELECT count(*) AS groups, sum(orders) AS orders, sum(total_amt) AS total_amt,
       sum(tax_amt) AS tax_amt, sum(discount_amt) AS discount_amt
FROM daily;

-- name: saved_dq_results
SELECT dq_run_id, status_cd, count(*) AS rule_count, sum(issue_cnt) AS issue_count
FROM iceberg.data_mart.dq_results
GROUP BY dq_run_id, status_cd
ORDER BY dq_run_id, status_cd;

-- name: order_hash_preview
SELECT order_bk, order_hk AS order_hk_hex
FROM iceberg.data_mart.fct_order
ORDER BY order_bk
LIMIT 5;
