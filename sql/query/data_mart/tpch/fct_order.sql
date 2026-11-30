MERGE INTO iceberg.data_mart.fct_order AS dst
USING (
    WITH published AS ({{published_batches}}),
    recent AS (
        SELECT batch_id FROM published
        WHERE load_dttm > CAST({{after_dttm}} AS timestamp(6) with time zone)
    ), changed_orders AS (
        SELECT order_hk FROM iceberg.data_vault.sat_order_tpch WHERE batch_id IN (SELECT batch_id FROM recent)
        UNION
        SELECT order_hk FROM iceberg.data_vault.link_order_customer WHERE batch_id IN (SELECT batch_id FROM recent)
        UNION
        SELECT l.order_hk FROM iceberg.data_vault.link_order_line AS l
        JOIN iceberg.data_vault.sat_order_line_tpch AS s ON s.order_line_hk = l.order_line_hk
        WHERE s.batch_id IN (SELECT batch_id FROM recent)
    ), orders AS (
        SELECT s.*, row_number() OVER (PARTITION BY s.order_hk ORDER BY s.load_dttm DESC) AS version_num
        FROM iceberg.data_vault.sat_order_tpch AS s
        JOIN changed_orders AS c ON s.order_hk = c.order_hk
        JOIN published AS b ON s.batch_id = b.batch_id
    ), customers AS (
        SELECT c.order_hk, arbitrary(l.customer_hk) AS customer_hk
        FROM changed_orders AS c
        JOIN iceberg.data_vault.link_order_customer AS l ON c.order_hk = l.order_hk
        JOIN published AS b ON l.batch_id = b.batch_id
        GROUP BY c.order_hk
        HAVING count(*) = 1
    ), line_links AS (
        SELECT l.order_hk, l.order_line_hk
        FROM changed_orders AS c
        JOIN iceberg.data_vault.link_order_line AS l ON l.order_hk = c.order_hk
        JOIN published AS b ON l.batch_id = b.batch_id
    ), lines AS (
        SELECT l.order_hk, s.return_status_cd,
               CAST(s.line_gross_amt * 100 AS bigint) AS gross_cents,
               CAST(s.discount_rate * 100 AS bigint) AS discount_pct,
               CAST(s.tax_rate * 100 AS bigint) AS tax_pct,
               row_number() OVER (PARTITION BY s.order_line_hk ORDER BY s.load_dttm DESC) AS version_num
        FROM line_links AS l
        JOIN iceberg.data_vault.sat_order_line_tpch AS s ON s.order_line_hk = l.order_line_hk
        JOIN published AS b ON s.batch_id = b.batch_id
    ), amounts AS (
        -- TPC-H arithmetic truncates sub-cent fractions after the discount and again after tax.
        SELECT *, gross_cents * (100 - discount_pct) / 100 AS net_cents
        FROM lines WHERE version_num = 1
    ), totals AS (
        SELECT order_hk, count_if(return_status_cd IN ('A', 'R')) = count(*) AS all_received,
               sum(gross_cents) AS gross_cents, sum(gross_cents - net_cents) AS discount_cents,
               sum(net_cents * (100 + tax_pct) / 100 - net_cents) AS tax_cents
        FROM amounts GROUP BY order_hk
    )
    SELECT to_hex(o.order_hk) AS order_hk, h.order_bk, to_hex(c.customer_hk) AS customer_hk, o.order_dt, o.order_priority_cd,
           CASE
               WHEN o.order_status_cd = 'F' AND t.all_received THEN 'complete'
               WHEN o.order_status_cd = 'F' THEN 'shipped'
               WHEN o.order_status_cd = 'P' THEN 'in_progress'
               WHEN o.order_status_cd = 'O' THEN 'pending'
           END AS order_status,
           CAST(t.gross_cents * DECIMAL '0.01' AS decimal(18, 2)) AS order_gross_amt,
           CAST(t.discount_cents * DECIMAL '0.01' AS decimal(18, 2)) AS order_discount_amt,
           CAST(t.tax_cents * DECIMAL '0.01' AS decimal(18, 2)) AS order_tax_amt,
           o.order_total_amt
    FROM orders AS o
    JOIN iceberg.data_vault.hub_order AS h ON h.order_hk = o.order_hk
    JOIN customers AS c ON c.order_hk = o.order_hk
    JOIN totals AS t ON t.order_hk = o.order_hk
    WHERE o.version_num = 1
) AS src
ON dst.order_hk = src.order_hk
WHEN MATCHED AND ROW(dst.order_bk, dst.customer_hk, dst.order_dt, dst.order_status,
                     dst.order_priority_cd, dst.order_gross_amt, dst.order_discount_amt,
                     dst.order_tax_amt, dst.order_total_amt)
       IS DISTINCT FROM ROW(src.order_bk, src.customer_hk, src.order_dt, src.order_status,
                            src.order_priority_cd, src.order_gross_amt, src.order_discount_amt,
                            src.order_tax_amt, src.order_total_amt) THEN
    UPDATE SET order_bk = src.order_bk, customer_hk = src.customer_hk, order_dt = src.order_dt,
               order_status = src.order_status, order_priority_cd = src.order_priority_cd,
               order_gross_amt = src.order_gross_amt, order_discount_amt = src.order_discount_amt,
               order_tax_amt = src.order_tax_amt, order_total_amt = src.order_total_amt
WHEN NOT MATCHED THEN
    INSERT (order_hk, order_bk, customer_hk, order_dt, order_status, order_priority_cd,
            order_gross_amt, order_discount_amt, order_tax_amt, order_total_amt)
    VALUES (src.order_hk, src.order_bk, src.customer_hk, src.order_dt, src.order_status,
            src.order_priority_cd, src.order_gross_amt, src.order_discount_amt,
            src.order_tax_amt, src.order_total_amt)
