MERGE INTO iceberg.data_vault.ref_nation AS dst
USING (
SELECT 'TPCH' AS source_system_cd,
           CAST(nationkey AS varchar) AS country_bk,
           CAST({{load_dttm}} AS timestamp(6) with time zone) AS load_dttm,
           {{batch_id}} AS batch_id,
           record_source AS record_source_cd
    FROM iceberg.staging.tpch_nation
    WHERE {{batch_filter}}
      AND record_source = 'tpch.tiny.nation'
) AS src
ON dst.source_system_cd = src.source_system_cd AND dst.country_bk = src.country_bk
WHEN NOT MATCHED THEN INSERT
    (source_system_cd, country_bk, load_dttm, batch_id, record_source_cd)
VALUES
    (src.source_system_cd, src.country_bk, src.load_dttm, src.batch_id, src.record_source_cd);
