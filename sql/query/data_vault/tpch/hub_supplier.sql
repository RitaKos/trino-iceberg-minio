MERGE INTO iceberg.data_vault.hub_supplier AS dst
USING (
SELECT sha256(to_utf8(json_format(CAST(ARRAY[CAST('SUPPLIER' AS varchar), CAST('TPCH' AS varchar), CAST(suppkey AS varchar)] AS json)))) AS supplier_hk,
           CAST(suppkey AS varchar) AS supplier_bk,
           'TPCH' AS source_system_cd,
           CAST({{load_dttm}} AS timestamp(6) with time zone) AS load_dttm,
           {{batch_id}} AS batch_id,
           record_source AS record_source_cd
    FROM iceberg.staging.tpch_supplier
    WHERE {{batch_filter}}
      AND record_source = 'tpch.tiny.supplier'
) AS src
ON dst.supplier_hk = src.supplier_hk
WHEN NOT MATCHED THEN INSERT
    (supplier_hk, supplier_bk, source_system_cd, load_dttm, batch_id, record_source_cd)
VALUES
    (src.supplier_hk, src.supplier_bk, src.source_system_cd, src.load_dttm, src.batch_id, src.record_source_cd);
