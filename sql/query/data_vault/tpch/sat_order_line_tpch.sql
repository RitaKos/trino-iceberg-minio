MERGE INTO iceberg.data_vault.sat_order_line_tpch AS dst
USING (
WITH incoming AS (
    SELECT sha256(to_utf8(json_format(CAST(ARRAY[CAST('ORDER_LINE' AS varchar), CAST('TPCH' AS varchar), CAST(orderkey AS varchar), CAST(partkey AS varchar), CAST(suppkey AS varchar), CAST(linenumber AS varchar)] AS json)))) AS order_line_hk,
           CAST({{load_dttm}} AS timestamp(6) with time zone) AS load_dttm,
           {{batch_id}} AS batch_id,
           record_source AS record_source_cd,
           quantity AS order_line_qty,
           CAST(extendedprice AS decimal(18, 2)) AS line_gross_amt,
           CAST(discount AS decimal(5, 4)) AS discount_rate,
           CAST(tax AS decimal(5, 4)) AS tax_rate,
           returnflag AS return_status_cd,
           linestatus AS line_status_cd,
           shipdate AS ship_dt,
           commitdate AS commit_dt,
           receiptdate AS receipt_dt,
           shipinstruct AS shipping_instruction_desc,
           shipmode AS ship_mode_cd,
           comment AS line_comment_desc
    FROM iceberg.staging.tpch_lineitem
    WHERE {{batch_filter}}
      AND record_source = 'tpch.tiny.lineitem'
), latest AS (
    SELECT history.order_line_hk, max_by(history.hash_diff, history.load_dttm) AS hash_diff
    FROM iceberg.data_vault.sat_order_line_tpch AS history
    JOIN (SELECT DISTINCT order_line_hk FROM incoming) AS keys
      ON history.order_line_hk = keys.order_line_hk
    WHERE history.load_dttm < CAST({{load_dttm}} AS timestamp(6) with time zone)
    GROUP BY history.order_line_hk
), candidate AS (
    SELECT incoming.order_line_hk, incoming.load_dttm, incoming.batch_id, incoming.record_source_cd, incoming.order_line_qty, incoming.line_gross_amt, incoming.discount_rate, incoming.tax_rate, incoming.return_status_cd, incoming.line_status_cd, incoming.ship_dt, incoming.commit_dt, incoming.receipt_dt, incoming.shipping_instruction_desc, incoming.ship_mode_cd, incoming.line_comment_desc,
           sha256(to_utf8(json_format(CAST(ARRAY[
               to_hex(incoming.order_line_hk),
               CAST(incoming.order_line_qty AS varchar),
               CAST(incoming.line_gross_amt AS varchar),
               CAST(incoming.discount_rate AS varchar),
               CAST(incoming.tax_rate AS varchar),
               CAST(incoming.return_status_cd AS varchar),
               CAST(incoming.line_status_cd AS varchar),
               CAST(incoming.ship_dt AS varchar),
               CAST(incoming.commit_dt AS varchar),
               CAST(incoming.receipt_dt AS varchar),
               CAST(incoming.shipping_instruction_desc AS varchar),
               CAST(incoming.ship_mode_cd AS varchar),
               CAST(incoming.line_comment_desc AS varchar)
           ] AS json)))) AS hash_diff
    FROM incoming
)
SELECT incoming.*
FROM candidate AS incoming
LEFT JOIN latest ON incoming.order_line_hk = latest.order_line_hk
WHERE incoming.hash_diff IS DISTINCT FROM latest.hash_diff
) AS src
ON dst.order_line_hk = src.order_line_hk AND dst.batch_id = src.batch_id
WHEN NOT MATCHED THEN INSERT
    (order_line_hk, load_dttm, batch_id, record_source_cd, order_line_qty, line_gross_amt, discount_rate, tax_rate, return_status_cd, line_status_cd, ship_dt, commit_dt, receipt_dt, shipping_instruction_desc, ship_mode_cd, line_comment_desc, hash_diff)
VALUES
    (src.order_line_hk, src.load_dttm, src.batch_id, src.record_source_cd, src.order_line_qty, src.line_gross_amt, src.discount_rate, src.tax_rate, src.return_status_cd, src.line_status_cd, src.ship_dt, src.commit_dt, src.receipt_dt, src.shipping_instruction_desc, src.ship_mode_cd, src.line_comment_desc, src.hash_diff);
