MERGE INTO iceberg.data_vault.sat_ref_nation_tpch AS dst
USING (
WITH incoming AS (
    SELECT 'TPCH' AS source_system_cd,
           CAST(nationkey AS varchar) AS country_bk,
           CAST({{load_dttm}} AS timestamp(6) with time zone) AS load_dttm,
           {{batch_id}} AS batch_id,
           record_source AS record_source_cd,
           name AS country_name,
           CAST(regionkey AS varchar) AS region_bk,
           comment AS country_comment_desc
    FROM iceberg.staging.tpch_nation
    WHERE {{batch_filter}}
      AND record_source = 'tpch.tiny.nation'
), latest AS (
    SELECT history.source_system_cd, history.country_bk, max_by(history.hash_diff, history.load_dttm) AS hash_diff
    FROM iceberg.data_vault.sat_ref_nation_tpch AS history
    JOIN (SELECT DISTINCT source_system_cd, country_bk FROM incoming) AS keys
      ON history.source_system_cd = keys.source_system_cd AND history.country_bk = keys.country_bk
    WHERE history.load_dttm < CAST({{load_dttm}} AS timestamp(6) with time zone)
    GROUP BY history.source_system_cd, history.country_bk
), candidate AS (
    SELECT incoming.source_system_cd, incoming.country_bk, incoming.load_dttm, incoming.batch_id, incoming.record_source_cd, incoming.country_name, incoming.region_bk, incoming.country_comment_desc,
           sha256(to_utf8(json_format(CAST(ARRAY[
               CAST(incoming.source_system_cd AS varchar),
               CAST(incoming.country_bk AS varchar),
               CAST(incoming.country_name AS varchar),
               CAST(incoming.region_bk AS varchar),
               CAST(incoming.country_comment_desc AS varchar)
           ] AS json)))) AS hash_diff
    FROM incoming
)
SELECT incoming.*
FROM candidate AS incoming
LEFT JOIN latest ON incoming.source_system_cd = latest.source_system_cd AND incoming.country_bk = latest.country_bk
WHERE incoming.hash_diff IS DISTINCT FROM latest.hash_diff
) AS src
ON dst.source_system_cd = src.source_system_cd AND dst.country_bk = src.country_bk AND dst.batch_id = src.batch_id
WHEN NOT MATCHED THEN INSERT
    (source_system_cd, country_bk, load_dttm, batch_id, record_source_cd, country_name, region_bk, country_comment_desc, hash_diff)
VALUES
    (src.source_system_cd, src.country_bk, src.load_dttm, src.batch_id, src.record_source_cd, src.country_name, src.region_bk, src.country_comment_desc, src.hash_diff);
