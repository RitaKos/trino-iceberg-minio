MERGE INTO iceberg.data_vault.hub_part AS dst
USING (
SELECT sha256(to_utf8(json_format(CAST(ARRAY[CAST('PART' AS varchar), CAST('TPCH' AS varchar), CAST(partkey AS varchar)] AS json)))) AS part_hk,
           CAST(partkey AS varchar) AS part_bk,
           'TPCH' AS source_system_cd,
           CAST({{load_dttm}} AS timestamp(6) with time zone) AS load_dttm,
           {{batch_id}} AS batch_id,
           record_source AS record_source_cd
    FROM iceberg.staging.tpch_part
    WHERE {{batch_filter}}
      AND record_source = 'tpch.tiny.part'
) AS src
ON dst.part_hk = src.part_hk
WHEN NOT MATCHED THEN INSERT
    (part_hk, part_bk, source_system_cd, load_dttm, batch_id, record_source_cd)
VALUES
    (src.part_hk, src.part_bk, src.source_system_cd, src.load_dttm, src.batch_id, src.record_source_cd);
