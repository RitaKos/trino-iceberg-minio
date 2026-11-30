MERGE INTO iceberg.data_vault.ref_region AS dst
USING (
SELECT 'TPCH' AS source_system_cd,
           CAST(regionkey AS varchar) AS region_bk,
           CAST({{load_dttm}} AS timestamp(6) with time zone) AS load_dttm,
           {{batch_id}} AS batch_id,
           record_source AS record_source_cd
    FROM iceberg.staging.tpch_region
    WHERE {{batch_filter}}
      AND record_source = 'tpch.tiny.region'
) AS src
ON dst.source_system_cd = src.source_system_cd AND dst.region_bk = src.region_bk
WHEN NOT MATCHED THEN INSERT
    (source_system_cd, region_bk, load_dttm, batch_id, record_source_cd)
VALUES
    (src.source_system_cd, src.region_bk, src.load_dttm, src.batch_id, src.record_source_cd);
