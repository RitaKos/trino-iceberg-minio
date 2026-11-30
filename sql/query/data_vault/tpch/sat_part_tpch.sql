MERGE INTO iceberg.data_vault.sat_part_tpch AS dst
USING (
WITH incoming AS (
    SELECT sha256(to_utf8(json_format(CAST(ARRAY[CAST('PART' AS varchar), CAST('TPCH' AS varchar), CAST(partkey AS varchar)] AS json)))) AS part_hk,
           CAST({{load_dttm}} AS timestamp(6) with time zone) AS load_dttm,
           {{batch_id}} AS batch_id,
           record_source AS record_source_cd,
           name AS part_name,
           mfgr AS manufacturer_name,
           brand AS brand_name,
           type AS part_type_name,
           size AS part_size_value,
           container AS container_cd,
           CAST(retailprice AS decimal(18, 2)) AS retail_price_amt,
           comment AS part_comment_desc
    FROM iceberg.staging.tpch_part
    WHERE {{batch_filter}}
      AND record_source = 'tpch.tiny.part'
), latest AS (
    SELECT history.part_hk, max_by(history.hash_diff, history.load_dttm) AS hash_diff
    FROM iceberg.data_vault.sat_part_tpch AS history
    JOIN (SELECT DISTINCT part_hk FROM incoming) AS keys
      ON history.part_hk = keys.part_hk
    WHERE history.load_dttm < CAST({{load_dttm}} AS timestamp(6) with time zone)
    GROUP BY history.part_hk
), candidate AS (
    SELECT incoming.part_hk, incoming.load_dttm, incoming.batch_id, incoming.record_source_cd, incoming.part_name, incoming.manufacturer_name, incoming.brand_name, incoming.part_type_name, incoming.part_size_value, incoming.container_cd, incoming.retail_price_amt, incoming.part_comment_desc,
           sha256(to_utf8(json_format(CAST(ARRAY[
               to_hex(incoming.part_hk),
               CAST(incoming.part_name AS varchar),
               CAST(incoming.manufacturer_name AS varchar),
               CAST(incoming.brand_name AS varchar),
               CAST(incoming.part_type_name AS varchar),
               CAST(incoming.part_size_value AS varchar),
               CAST(incoming.container_cd AS varchar),
               CAST(incoming.retail_price_amt AS varchar),
               CAST(incoming.part_comment_desc AS varchar)
           ] AS json)))) AS hash_diff
    FROM incoming
)
SELECT incoming.*
FROM candidate AS incoming
LEFT JOIN latest ON incoming.part_hk = latest.part_hk
WHERE incoming.hash_diff IS DISTINCT FROM latest.hash_diff
) AS src
ON dst.part_hk = src.part_hk AND dst.batch_id = src.batch_id
WHEN NOT MATCHED THEN INSERT
    (part_hk, load_dttm, batch_id, record_source_cd, part_name, manufacturer_name, brand_name, part_type_name, part_size_value, container_cd, retail_price_amt, part_comment_desc, hash_diff)
VALUES
    (src.part_hk, src.load_dttm, src.batch_id, src.record_source_cd, src.part_name, src.manufacturer_name, src.brand_name, src.part_type_name, src.part_size_value, src.container_cd, src.retail_price_amt, src.part_comment_desc, src.hash_diff);
