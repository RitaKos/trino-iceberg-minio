MERGE INTO iceberg.data_vault.hub_order AS dst
USING (
SELECT sha256(to_utf8(json_format(CAST(ARRAY[CAST('ORDER' AS varchar), CAST('TPCH' AS varchar), CAST(orderkey AS varchar)] AS json)))) AS order_hk,
           CAST(orderkey AS varchar) AS order_bk,
           'TPCH' AS source_system_cd,
           CAST({{load_dttm}} AS timestamp(6) with time zone) AS load_dttm,
           {{batch_id}} AS batch_id,
           record_source AS record_source_cd
    FROM iceberg.staging.tpch_orders
    WHERE {{batch_filter}}
      AND record_source = 'tpch.tiny.orders'
) AS src
ON dst.order_hk = src.order_hk
WHEN NOT MATCHED THEN INSERT
    (order_hk, order_bk, source_system_cd, load_dttm, batch_id, record_source_cd)
VALUES
    (src.order_hk, src.order_bk, src.source_system_cd, src.load_dttm, src.batch_id, src.record_source_cd);
