MERGE INTO iceberg.data_vault.link_part_supplier AS dst
USING (
SELECT sha256(to_utf8(json_format(CAST(ARRAY[CAST('PART_SUPPLIER' AS varchar), CAST('TPCH' AS varchar), CAST(partkey AS varchar), CAST(suppkey AS varchar)] AS json)))) AS part_supplier_hk,
           sha256(to_utf8(json_format(CAST(ARRAY[CAST('PART' AS varchar), CAST('TPCH' AS varchar), CAST(partkey AS varchar)] AS json)))) AS part_hk,
           sha256(to_utf8(json_format(CAST(ARRAY[CAST('SUPPLIER' AS varchar), CAST('TPCH' AS varchar), CAST(suppkey AS varchar)] AS json)))) AS supplier_hk,
           CAST({{load_dttm}} AS timestamp(6) with time zone) AS load_dttm,
           {{batch_id}} AS batch_id,
           record_source AS record_source_cd
    FROM iceberg.staging.tpch_partsupp
    WHERE {{batch_filter}}
      AND record_source = 'tpch.tiny.partsupp'
) AS src
ON dst.part_supplier_hk = src.part_supplier_hk
WHEN NOT MATCHED THEN INSERT
    (part_supplier_hk, part_hk, supplier_hk, load_dttm, batch_id, record_source_cd)
VALUES
    (src.part_supplier_hk, src.part_hk, src.supplier_hk, src.load_dttm, src.batch_id, src.record_source_cd);
