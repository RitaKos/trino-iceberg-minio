MERGE INTO iceberg.data_vault.link_order_customer AS dst
USING (
SELECT sha256(to_utf8(json_format(CAST(ARRAY[CAST('ORDER_CUSTOMER' AS varchar), CAST('TPCH' AS varchar), CAST(orderkey AS varchar), CAST(custkey AS varchar)] AS json)))) AS order_customer_hk,
           sha256(to_utf8(json_format(CAST(ARRAY[CAST('ORDER' AS varchar), CAST('TPCH' AS varchar), CAST(orderkey AS varchar)] AS json)))) AS order_hk,
           sha256(to_utf8(json_format(CAST(ARRAY[CAST('CUSTOMER' AS varchar), CAST('TPCH' AS varchar), CAST(custkey AS varchar)] AS json)))) AS customer_hk,
           CAST({{load_dttm}} AS timestamp(6) with time zone) AS load_dttm,
           {{batch_id}} AS batch_id,
           record_source AS record_source_cd
    FROM iceberg.staging.tpch_orders
    WHERE {{batch_filter}}
      AND record_source = 'tpch.tiny.orders'
) AS src
ON dst.order_customer_hk = src.order_customer_hk
WHEN NOT MATCHED THEN INSERT
    (order_customer_hk, order_hk, customer_hk, load_dttm, batch_id, record_source_cd)
VALUES
    (src.order_customer_hk, src.order_hk, src.customer_hk, src.load_dttm, src.batch_id, src.record_source_cd);
