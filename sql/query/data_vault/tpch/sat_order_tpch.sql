MERGE INTO iceberg.data_vault.sat_order_tpch AS dst
USING (
WITH incoming AS (
    SELECT sha256(to_utf8(json_format(CAST(ARRAY[CAST('ORDER' AS varchar), CAST('TPCH' AS varchar), CAST(orderkey AS varchar)] AS json)))) AS order_hk,
           CAST({{load_dttm}} AS timestamp(6) with time zone) AS load_dttm,
           {{batch_id}} AS batch_id,
           record_source AS record_source_cd,
           orderdate AS order_dt,
           orderstatus AS order_status_cd,
           CAST(totalprice AS decimal(18, 2)) AS order_total_amt,
           orderpriority AS order_priority_cd,
           clerk AS clerk_id,
           shippriority AS ship_priority_num,
           comment AS order_comment_desc
    FROM iceberg.staging.tpch_orders
    WHERE {{batch_filter}}
      AND record_source = 'tpch.tiny.orders'
), latest AS (
    SELECT history.order_hk, max_by(history.hash_diff, history.load_dttm) AS hash_diff
    FROM iceberg.data_vault.sat_order_tpch AS history
    JOIN (SELECT DISTINCT order_hk FROM incoming) AS keys
      ON history.order_hk = keys.order_hk
    WHERE history.load_dttm < CAST({{load_dttm}} AS timestamp(6) with time zone)
    GROUP BY history.order_hk
), candidate AS (
    SELECT incoming.order_hk, incoming.load_dttm, incoming.batch_id, incoming.record_source_cd, incoming.order_dt, incoming.order_status_cd, incoming.order_total_amt, incoming.order_priority_cd, incoming.clerk_id, incoming.ship_priority_num, incoming.order_comment_desc,
           sha256(to_utf8(json_format(CAST(ARRAY[
               to_hex(incoming.order_hk),
               CAST(incoming.order_dt AS varchar),
               CAST(incoming.order_status_cd AS varchar),
               CAST(incoming.order_total_amt AS varchar),
               CAST(incoming.order_priority_cd AS varchar),
               CAST(incoming.clerk_id AS varchar),
               CAST(incoming.ship_priority_num AS varchar),
               CAST(incoming.order_comment_desc AS varchar)
           ] AS json)))) AS hash_diff
    FROM incoming
)
SELECT incoming.*
FROM candidate AS incoming
LEFT JOIN latest ON incoming.order_hk = latest.order_hk
WHERE incoming.hash_diff IS DISTINCT FROM latest.hash_diff
) AS src
ON dst.order_hk = src.order_hk AND dst.batch_id = src.batch_id
WHEN NOT MATCHED THEN INSERT
    (order_hk, load_dttm, batch_id, record_source_cd, order_dt, order_status_cd, order_total_amt, order_priority_cd, clerk_id, ship_priority_num, order_comment_desc, hash_diff)
VALUES
    (src.order_hk, src.load_dttm, src.batch_id, src.record_source_cd, src.order_dt, src.order_status_cd, src.order_total_amt, src.order_priority_cd, src.clerk_id, src.ship_priority_num, src.order_comment_desc, src.hash_diff);
