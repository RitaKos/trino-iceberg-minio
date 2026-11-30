MERGE INTO iceberg.data_vault.link_order_line AS dst
USING (
SELECT sha256(to_utf8(json_format(CAST(ARRAY[CAST('ORDER_LINE' AS varchar), CAST('TPCH' AS varchar), CAST(orderkey AS varchar), CAST(partkey AS varchar), CAST(suppkey AS varchar), CAST(linenumber AS varchar)] AS json)))) AS order_line_hk,
           sha256(to_utf8(json_format(CAST(ARRAY[CAST('ORDER' AS varchar), CAST('TPCH' AS varchar), CAST(orderkey AS varchar)] AS json)))) AS order_hk,
           sha256(to_utf8(json_format(CAST(ARRAY[CAST('PART' AS varchar), CAST('TPCH' AS varchar), CAST(partkey AS varchar)] AS json)))) AS part_hk,
           sha256(to_utf8(json_format(CAST(ARRAY[CAST('SUPPLIER' AS varchar), CAST('TPCH' AS varchar), CAST(suppkey AS varchar)] AS json)))) AS supplier_hk,
           linenumber AS order_line_num,
           CAST({{load_dttm}} AS timestamp(6) with time zone) AS load_dttm,
           {{batch_id}} AS batch_id,
           record_source AS record_source_cd
    FROM iceberg.staging.tpch_lineitem
    WHERE {{batch_filter}}
      AND record_source = 'tpch.tiny.lineitem'
) AS src
ON dst.order_line_hk = src.order_line_hk
WHEN NOT MATCHED THEN INSERT
    (order_line_hk, order_hk, part_hk, supplier_hk, order_line_num, load_dttm, batch_id, record_source_cd)
VALUES
    (src.order_line_hk, src.order_hk, src.part_hk, src.supplier_hk, src.order_line_num, src.load_dttm, src.batch_id, src.record_source_cd);
