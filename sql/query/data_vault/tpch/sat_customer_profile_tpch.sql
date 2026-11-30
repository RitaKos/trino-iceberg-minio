MERGE INTO iceberg.data_vault.sat_customer_profile_tpch AS dst
USING (
WITH incoming AS (
    SELECT sha256(to_utf8(json_format(CAST(ARRAY[CAST('CUSTOMER' AS varchar), CAST('TPCH' AS varchar), CAST(custkey AS varchar)] AS json)))) AS customer_hk,
           CAST({{load_dttm}} AS timestamp(6) with time zone) AS load_dttm,
           {{batch_id}} AS batch_id,
           record_source AS record_source_cd,
           CAST(nationkey AS varchar) AS country_bk,
           mktsegment AS market_segment_cd,
           comment AS customer_comment_desc
    FROM iceberg.staging.tpch_customer
    WHERE {{batch_filter}}
      AND record_source = 'tpch.tiny.customer'
), latest AS (
    SELECT history.customer_hk, max_by(history.hash_diff, history.load_dttm) AS hash_diff
    FROM iceberg.data_vault.sat_customer_profile_tpch AS history
    JOIN (SELECT DISTINCT customer_hk FROM incoming) AS keys
      ON history.customer_hk = keys.customer_hk
    WHERE history.load_dttm < CAST({{load_dttm}} AS timestamp(6) with time zone)
    GROUP BY history.customer_hk
), candidate AS (
    SELECT incoming.customer_hk, incoming.load_dttm, incoming.batch_id, incoming.record_source_cd, incoming.country_bk, incoming.market_segment_cd, incoming.customer_comment_desc,
           sha256(to_utf8(json_format(CAST(ARRAY[
               to_hex(incoming.customer_hk),
               CAST(incoming.country_bk AS varchar),
               CAST(incoming.market_segment_cd AS varchar),
               CAST(incoming.customer_comment_desc AS varchar)
           ] AS json)))) AS hash_diff
    FROM incoming
)
SELECT incoming.*
FROM candidate AS incoming
LEFT JOIN latest ON incoming.customer_hk = latest.customer_hk
WHERE incoming.hash_diff IS DISTINCT FROM latest.hash_diff
) AS src
ON dst.customer_hk = src.customer_hk AND dst.batch_id = src.batch_id
WHEN NOT MATCHED THEN INSERT (customer_hk, load_dttm, batch_id, record_source_cd, country_bk, market_segment_cd, customer_comment_desc, hash_diff)
VALUES (src.customer_hk, src.load_dttm, src.batch_id, src.record_source_cd, src.country_bk, src.market_segment_cd, src.customer_comment_desc, src.hash_diff);
