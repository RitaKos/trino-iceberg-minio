MERGE INTO iceberg.data_vault.sat_supplier_tpch AS dst
USING (
WITH incoming AS (
    SELECT sha256(to_utf8(json_format(CAST(ARRAY[CAST('SUPPLIER' AS varchar), CAST('TPCH' AS varchar), CAST(suppkey AS varchar)] AS json)))) AS supplier_hk,
           CAST({{load_dttm}} AS timestamp(6) with time zone) AS load_dttm,
           {{batch_id}} AS batch_id,
           record_source AS record_source_cd,
           name AS supplier_name,
           address AS supplier_address_txt,
           phone AS supplier_phone_num,
           CAST(nationkey AS varchar) AS country_bk,
           CAST(acctbal AS decimal(18, 2)) AS account_balance_amt,
           comment AS supplier_comment_desc
    FROM iceberg.staging.tpch_supplier
    WHERE {{batch_filter}}
      AND record_source = 'tpch.tiny.supplier'
), latest AS (
    SELECT history.supplier_hk, max_by(history.hash_diff, history.load_dttm) AS hash_diff
    FROM iceberg.data_vault.sat_supplier_tpch AS history
    JOIN (SELECT DISTINCT supplier_hk FROM incoming) AS keys
      ON history.supplier_hk = keys.supplier_hk
    WHERE history.load_dttm < CAST({{load_dttm}} AS timestamp(6) with time zone)
    GROUP BY history.supplier_hk
), candidate AS (
    SELECT incoming.supplier_hk, incoming.load_dttm, incoming.batch_id, incoming.record_source_cd, incoming.supplier_name, incoming.supplier_address_txt, incoming.supplier_phone_num, incoming.country_bk, incoming.account_balance_amt, incoming.supplier_comment_desc,
           sha256(to_utf8(json_format(CAST(ARRAY[
               to_hex(incoming.supplier_hk),
               CAST(incoming.supplier_name AS varchar),
               CAST(incoming.supplier_address_txt AS varchar),
               CAST(incoming.supplier_phone_num AS varchar),
               CAST(incoming.country_bk AS varchar),
               CAST(incoming.account_balance_amt AS varchar),
               CAST(incoming.supplier_comment_desc AS varchar)
           ] AS json)))) AS hash_diff
    FROM incoming
)
SELECT incoming.*
FROM candidate AS incoming
LEFT JOIN latest ON incoming.supplier_hk = latest.supplier_hk
WHERE incoming.hash_diff IS DISTINCT FROM latest.hash_diff
) AS src
ON dst.supplier_hk = src.supplier_hk AND dst.batch_id = src.batch_id
WHEN NOT MATCHED THEN INSERT
    (supplier_hk, load_dttm, batch_id, record_source_cd, supplier_name, supplier_address_txt, supplier_phone_num, country_bk, account_balance_amt, supplier_comment_desc, hash_diff)
VALUES
    (src.supplier_hk, src.load_dttm, src.batch_id, src.record_source_cd, src.supplier_name, src.supplier_address_txt, src.supplier_phone_num, src.country_bk, src.account_balance_amt, src.supplier_comment_desc, src.hash_diff);
