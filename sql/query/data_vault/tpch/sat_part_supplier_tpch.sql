MERGE INTO iceberg.data_vault.sat_part_supplier_tpch AS dst
USING (
WITH incoming AS (
    SELECT sha256(to_utf8(json_format(CAST(ARRAY[CAST('PART_SUPPLIER' AS varchar), CAST('TPCH' AS varchar), CAST(partkey AS varchar), CAST(suppkey AS varchar)] AS json)))) AS part_supplier_hk,
           CAST({{load_dttm}} AS timestamp(6) with time zone) AS load_dttm,
           {{batch_id}} AS batch_id,
           record_source AS record_source_cd,
           availqty AS available_qty,
           CAST(supplycost AS decimal(18, 2)) AS unit_supply_cost_amt,
           comment AS part_supplier_comment_desc
    FROM iceberg.staging.tpch_partsupp
    WHERE {{batch_filter}}
      AND record_source = 'tpch.tiny.partsupp'
), latest AS (
    SELECT history.part_supplier_hk, max_by(history.hash_diff, history.load_dttm) AS hash_diff
    FROM iceberg.data_vault.sat_part_supplier_tpch AS history
    JOIN (SELECT DISTINCT part_supplier_hk FROM incoming) AS keys
      ON history.part_supplier_hk = keys.part_supplier_hk
    WHERE history.load_dttm < CAST({{load_dttm}} AS timestamp(6) with time zone)
    GROUP BY history.part_supplier_hk
), candidate AS (
    SELECT incoming.part_supplier_hk, incoming.load_dttm, incoming.batch_id, incoming.record_source_cd, incoming.available_qty, incoming.unit_supply_cost_amt, incoming.part_supplier_comment_desc,
           sha256(to_utf8(json_format(CAST(ARRAY[
               to_hex(incoming.part_supplier_hk),
               CAST(incoming.available_qty AS varchar),
               CAST(incoming.unit_supply_cost_amt AS varchar),
               CAST(incoming.part_supplier_comment_desc AS varchar)
           ] AS json)))) AS hash_diff
    FROM incoming
)
SELECT incoming.*
FROM candidate AS incoming
LEFT JOIN latest ON incoming.part_supplier_hk = latest.part_supplier_hk
WHERE incoming.hash_diff IS DISTINCT FROM latest.hash_diff
) AS src
ON dst.part_supplier_hk = src.part_supplier_hk AND dst.batch_id = src.batch_id
WHEN NOT MATCHED THEN INSERT
    (part_supplier_hk, load_dttm, batch_id, record_source_cd, available_qty, unit_supply_cost_amt, part_supplier_comment_desc, hash_diff)
VALUES
    (src.part_supplier_hk, src.load_dttm, src.batch_id, src.record_source_cd, src.available_qty, src.unit_supply_cost_amt, src.part_supplier_comment_desc, src.hash_diff);
