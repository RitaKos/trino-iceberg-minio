MERGE INTO iceberg.data_vault.sat_customer_pd_tpch AS dst
USING (
WITH incoming AS (
    SELECT sha256(to_utf8(json_format(CAST(ARRAY[CAST('CUSTOMER' AS varchar), CAST('TPCH' AS varchar), CAST(custkey AS varchar)] AS json)))) AS customer_hk,
           CAST({{load_dttm}} AS timestamp(6) with time zone) AS load_dttm,
           {{batch_id}} AS batch_id,
           record_source AS record_source_cd,
           name AS customer_full_name,
           address AS customer_address_txt,
           phone AS customer_phone_num
    FROM iceberg.staging.tpch_customer
    WHERE {{batch_filter}}
      AND record_source = 'tpch.tiny.customer'
), latest AS (
    SELECT history.customer_hk, max_by(history.hash_diff, history.load_dttm) AS hash_diff
    FROM iceberg.data_vault.sat_customer_pd_tpch AS history
    JOIN (SELECT DISTINCT customer_hk FROM incoming) AS keys
      ON history.customer_hk = keys.customer_hk
    WHERE history.load_dttm < CAST({{load_dttm}} AS timestamp(6) with time zone)
    GROUP BY history.customer_hk
), candidate AS (
    SELECT incoming.customer_hk, incoming.load_dttm, incoming.batch_id, incoming.record_source_cd, incoming.customer_full_name, incoming.customer_address_txt, incoming.customer_phone_num,
           sha256(to_utf8(json_format(CAST(ARRAY[
               to_hex(incoming.customer_hk),
               CAST(incoming.customer_full_name AS varchar),
               CAST(incoming.customer_address_txt AS varchar),
               CAST(incoming.customer_phone_num AS varchar)
           ] AS json)))) AS hash_diff
    FROM incoming
)
SELECT incoming.*
FROM candidate AS incoming
LEFT JOIN latest ON incoming.customer_hk = latest.customer_hk
WHERE incoming.hash_diff IS DISTINCT FROM latest.hash_diff
) AS src
ON dst.customer_hk = src.customer_hk AND dst.batch_id = src.batch_id
WHEN NOT MATCHED THEN INSERT (customer_hk, load_dttm, batch_id, record_source_cd, customer_full_name, customer_address_txt, customer_phone_num, hash_diff)
VALUES (src.customer_hk, src.load_dttm, src.batch_id, src.record_source_cd, src.customer_full_name, src.customer_address_txt, src.customer_phone_num, src.hash_diff);
