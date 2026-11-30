SELECT 'hub_customer' AS object_name, 'missing_staging_key' AS rule_cd,
       (SELECT count(*) FROM (
    SELECT sha256(to_utf8(json_format(CAST(ARRAY[CAST('CUSTOMER' AS varchar), CAST('TPCH' AS varchar), CAST(custkey AS varchar)] AS json)))) AS customer_hk FROM iceberg.staging.tpch_customer
    WHERE {{batch_filter}}
      AND record_source = 'tpch.tiny.customer'
) AS src
LEFT JOIN iceberg.data_vault.hub_customer AS dst ON dst.customer_hk = src.customer_hk
WHERE dst.customer_hk IS NULL) AS issue_cnt
UNION ALL
SELECT 'hub_order' AS object_name, 'missing_staging_key' AS rule_cd,
       (SELECT count(*) FROM (
    SELECT sha256(to_utf8(json_format(CAST(ARRAY[CAST('ORDER' AS varchar), CAST('TPCH' AS varchar), CAST(orderkey AS varchar)] AS json)))) AS order_hk FROM iceberg.staging.tpch_orders
    WHERE {{batch_filter}}
      AND record_source = 'tpch.tiny.orders'
) AS src
LEFT JOIN iceberg.data_vault.hub_order AS dst ON dst.order_hk = src.order_hk
WHERE dst.order_hk IS NULL) AS issue_cnt
UNION ALL
SELECT 'hub_part' AS object_name, 'missing_staging_key' AS rule_cd,
       (SELECT count(*) FROM (
    SELECT sha256(to_utf8(json_format(CAST(ARRAY[CAST('PART' AS varchar), CAST('TPCH' AS varchar), CAST(partkey AS varchar)] AS json)))) AS part_hk FROM iceberg.staging.tpch_part
    WHERE {{batch_filter}}
      AND record_source = 'tpch.tiny.part'
) AS src
LEFT JOIN iceberg.data_vault.hub_part AS dst ON dst.part_hk = src.part_hk
WHERE dst.part_hk IS NULL) AS issue_cnt
UNION ALL
SELECT 'hub_supplier' AS object_name, 'missing_staging_key' AS rule_cd,
       (SELECT count(*) FROM (
    SELECT sha256(to_utf8(json_format(CAST(ARRAY[CAST('SUPPLIER' AS varchar), CAST('TPCH' AS varchar), CAST(suppkey AS varchar)] AS json)))) AS supplier_hk FROM iceberg.staging.tpch_supplier
    WHERE {{batch_filter}}
      AND record_source = 'tpch.tiny.supplier'
) AS src
LEFT JOIN iceberg.data_vault.hub_supplier AS dst ON dst.supplier_hk = src.supplier_hk
WHERE dst.supplier_hk IS NULL) AS issue_cnt
UNION ALL
SELECT 'ref_nation' AS object_name, 'missing_staging_key' AS rule_cd,
       (SELECT count(*) FROM (
    SELECT 'TPCH' AS source_system_cd, CAST(nationkey AS varchar) AS country_bk FROM iceberg.staging.tpch_nation
    WHERE {{batch_filter}}
      AND record_source = 'tpch.tiny.nation'
) AS src
LEFT JOIN iceberg.data_vault.ref_nation AS dst ON dst.source_system_cd = src.source_system_cd AND dst.country_bk = src.country_bk
WHERE dst.source_system_cd IS NULL) AS issue_cnt
UNION ALL
SELECT 'ref_region' AS object_name, 'missing_staging_key' AS rule_cd,
       (SELECT count(*) FROM (
    SELECT 'TPCH' AS source_system_cd, CAST(regionkey AS varchar) AS region_bk FROM iceberg.staging.tpch_region
    WHERE {{batch_filter}}
      AND record_source = 'tpch.tiny.region'
) AS src
LEFT JOIN iceberg.data_vault.ref_region AS dst ON dst.source_system_cd = src.source_system_cd AND dst.region_bk = src.region_bk
WHERE dst.source_system_cd IS NULL) AS issue_cnt
UNION ALL
SELECT 'link_order_customer' AS object_name, 'missing_staging_key' AS rule_cd,
       (SELECT count(*) FROM (
    SELECT sha256(to_utf8(json_format(CAST(ARRAY[CAST('ORDER_CUSTOMER' AS varchar), CAST('TPCH' AS varchar), CAST(orderkey AS varchar), CAST(custkey AS varchar)] AS json)))) AS order_customer_hk FROM iceberg.staging.tpch_orders
    WHERE {{batch_filter}}
      AND record_source = 'tpch.tiny.orders'
) AS src
LEFT JOIN iceberg.data_vault.link_order_customer AS dst ON dst.order_customer_hk = src.order_customer_hk
WHERE dst.order_customer_hk IS NULL) AS issue_cnt
UNION ALL
SELECT 'link_part_supplier' AS object_name, 'missing_staging_key' AS rule_cd,
       (SELECT count(*) FROM (
    SELECT sha256(to_utf8(json_format(CAST(ARRAY[CAST('PART_SUPPLIER' AS varchar), CAST('TPCH' AS varchar), CAST(partkey AS varchar), CAST(suppkey AS varchar)] AS json)))) AS part_supplier_hk FROM iceberg.staging.tpch_partsupp
    WHERE {{batch_filter}}
      AND record_source = 'tpch.tiny.partsupp'
) AS src
LEFT JOIN iceberg.data_vault.link_part_supplier AS dst ON dst.part_supplier_hk = src.part_supplier_hk
WHERE dst.part_supplier_hk IS NULL) AS issue_cnt
UNION ALL
SELECT 'link_order_line' AS object_name, 'missing_staging_key' AS rule_cd,
       (SELECT count(*) FROM (
    SELECT sha256(to_utf8(json_format(CAST(ARRAY[CAST('ORDER_LINE' AS varchar), CAST('TPCH' AS varchar), CAST(orderkey AS varchar), CAST(partkey AS varchar), CAST(suppkey AS varchar), CAST(linenumber AS varchar)] AS json)))) AS order_line_hk FROM iceberg.staging.tpch_lineitem
    WHERE {{batch_filter}}
      AND record_source = 'tpch.tiny.lineitem'
) AS src
LEFT JOIN iceberg.data_vault.link_order_line AS dst ON dst.order_line_hk = src.order_line_hk
WHERE dst.order_line_hk IS NULL) AS issue_cnt
