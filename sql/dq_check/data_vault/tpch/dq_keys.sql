SELECT 'hub_customer' AS object_name, 'duplicate_key' AS rule_cd,
       (SELECT count(*) FROM (SELECT 1 FROM iceberg.data_vault.hub_customer GROUP BY customer_hk HAVING count(*) > 1)) AS issue_cnt
UNION ALL
SELECT 'hub_order' AS object_name, 'duplicate_key' AS rule_cd,
       (SELECT count(*) FROM (SELECT 1 FROM iceberg.data_vault.hub_order GROUP BY order_hk HAVING count(*) > 1)) AS issue_cnt
UNION ALL
SELECT 'hub_part' AS object_name, 'duplicate_key' AS rule_cd,
       (SELECT count(*) FROM (SELECT 1 FROM iceberg.data_vault.hub_part GROUP BY part_hk HAVING count(*) > 1)) AS issue_cnt
UNION ALL
SELECT 'hub_supplier' AS object_name, 'duplicate_key' AS rule_cd,
       (SELECT count(*) FROM (SELECT 1 FROM iceberg.data_vault.hub_supplier GROUP BY supplier_hk HAVING count(*) > 1)) AS issue_cnt
UNION ALL
SELECT 'ref_nation' AS object_name, 'duplicate_key' AS rule_cd,
       (SELECT count(*) FROM (SELECT 1 FROM iceberg.data_vault.ref_nation GROUP BY source_system_cd, country_bk HAVING count(*) > 1)) AS issue_cnt
UNION ALL
SELECT 'ref_region' AS object_name, 'duplicate_key' AS rule_cd,
       (SELECT count(*) FROM (SELECT 1 FROM iceberg.data_vault.ref_region GROUP BY source_system_cd, region_bk HAVING count(*) > 1)) AS issue_cnt
UNION ALL
SELECT 'link_order_customer' AS object_name, 'duplicate_key' AS rule_cd,
       (SELECT count(*) FROM (SELECT 1 FROM iceberg.data_vault.link_order_customer GROUP BY order_customer_hk HAVING count(*) > 1)) AS issue_cnt
UNION ALL
SELECT 'link_part_supplier' AS object_name, 'duplicate_key' AS rule_cd,
       (SELECT count(*) FROM (SELECT 1 FROM iceberg.data_vault.link_part_supplier GROUP BY part_supplier_hk HAVING count(*) > 1)) AS issue_cnt
UNION ALL
SELECT 'link_order_line' AS object_name, 'duplicate_key' AS rule_cd,
       (SELECT count(*) FROM (SELECT 1 FROM iceberg.data_vault.link_order_line GROUP BY order_line_hk HAVING count(*) > 1)) AS issue_cnt
UNION ALL
SELECT 'sat_customer_profile_tpch' AS object_name, 'duplicate_key' AS rule_cd,
       (SELECT count(*) FROM (SELECT 1 FROM iceberg.data_vault.sat_customer_profile_tpch GROUP BY customer_hk, load_dttm HAVING count(*) > 1)) AS issue_cnt
UNION ALL
SELECT 'sat_customer_pd_tpch' AS object_name, 'duplicate_key' AS rule_cd,
       (SELECT count(*) FROM (SELECT 1 FROM iceberg.data_vault.sat_customer_pd_tpch GROUP BY customer_hk, load_dttm HAVING count(*) > 1)) AS issue_cnt
UNION ALL
SELECT 'sat_customer_balance_tpch' AS object_name, 'duplicate_key' AS rule_cd,
       (SELECT count(*) FROM (SELECT 1 FROM iceberg.data_vault.sat_customer_balance_tpch GROUP BY customer_hk, load_dttm HAVING count(*) > 1)) AS issue_cnt
UNION ALL
SELECT 'sat_customer_profile_tpch' AS object_name, 'duplicate_version_in_batch' AS rule_cd,
       (SELECT count(*) FROM (SELECT 1 FROM iceberg.data_vault.sat_customer_profile_tpch GROUP BY customer_hk, batch_id HAVING count(*) > 1)) AS issue_cnt
UNION ALL
SELECT 'sat_customer_pd_tpch' AS object_name, 'duplicate_version_in_batch' AS rule_cd,
       (SELECT count(*) FROM (SELECT 1 FROM iceberg.data_vault.sat_customer_pd_tpch GROUP BY customer_hk, batch_id HAVING count(*) > 1)) AS issue_cnt
UNION ALL
SELECT 'sat_customer_balance_tpch' AS object_name, 'duplicate_version_in_batch' AS rule_cd,
       (SELECT count(*) FROM (SELECT 1 FROM iceberg.data_vault.sat_customer_balance_tpch GROUP BY customer_hk, batch_id HAVING count(*) > 1)) AS issue_cnt
UNION ALL
SELECT 'sat_order_tpch' AS object_name, 'duplicate_key' AS rule_cd,
       (SELECT count(*) FROM (SELECT 1 FROM iceberg.data_vault.sat_order_tpch GROUP BY order_hk, load_dttm HAVING count(*) > 1)) AS issue_cnt
UNION ALL
SELECT 'sat_order_tpch' AS object_name, 'duplicate_version_in_batch' AS rule_cd,
       (SELECT count(*) FROM (SELECT 1 FROM iceberg.data_vault.sat_order_tpch GROUP BY order_hk, batch_id HAVING count(*) > 1)) AS issue_cnt
UNION ALL
SELECT 'sat_order_line_tpch' AS object_name, 'duplicate_key' AS rule_cd,
       (SELECT count(*) FROM (SELECT 1 FROM iceberg.data_vault.sat_order_line_tpch GROUP BY order_line_hk, load_dttm HAVING count(*) > 1)) AS issue_cnt
UNION ALL
SELECT 'sat_order_line_tpch' AS object_name, 'duplicate_version_in_batch' AS rule_cd,
       (SELECT count(*) FROM (SELECT 1 FROM iceberg.data_vault.sat_order_line_tpch GROUP BY order_line_hk, batch_id HAVING count(*) > 1)) AS issue_cnt
UNION ALL
SELECT 'sat_part_tpch' AS object_name, 'duplicate_key' AS rule_cd,
       (SELECT count(*) FROM (SELECT 1 FROM iceberg.data_vault.sat_part_tpch GROUP BY part_hk, load_dttm HAVING count(*) > 1)) AS issue_cnt
UNION ALL
SELECT 'sat_part_tpch' AS object_name, 'duplicate_version_in_batch' AS rule_cd,
       (SELECT count(*) FROM (SELECT 1 FROM iceberg.data_vault.sat_part_tpch GROUP BY part_hk, batch_id HAVING count(*) > 1)) AS issue_cnt
UNION ALL
SELECT 'sat_supplier_tpch' AS object_name, 'duplicate_key' AS rule_cd,
       (SELECT count(*) FROM (SELECT 1 FROM iceberg.data_vault.sat_supplier_tpch GROUP BY supplier_hk, load_dttm HAVING count(*) > 1)) AS issue_cnt
UNION ALL
SELECT 'sat_supplier_tpch' AS object_name, 'duplicate_version_in_batch' AS rule_cd,
       (SELECT count(*) FROM (SELECT 1 FROM iceberg.data_vault.sat_supplier_tpch GROUP BY supplier_hk, batch_id HAVING count(*) > 1)) AS issue_cnt
UNION ALL
SELECT 'sat_part_supplier_tpch' AS object_name, 'duplicate_key' AS rule_cd,
       (SELECT count(*) FROM (SELECT 1 FROM iceberg.data_vault.sat_part_supplier_tpch GROUP BY part_supplier_hk, load_dttm HAVING count(*) > 1)) AS issue_cnt
UNION ALL
SELECT 'sat_part_supplier_tpch' AS object_name, 'duplicate_version_in_batch' AS rule_cd,
       (SELECT count(*) FROM (SELECT 1 FROM iceberg.data_vault.sat_part_supplier_tpch GROUP BY part_supplier_hk, batch_id HAVING count(*) > 1)) AS issue_cnt
UNION ALL
SELECT 'sat_ref_nation_tpch' AS object_name, 'duplicate_key' AS rule_cd,
       (SELECT count(*) FROM (SELECT 1 FROM iceberg.data_vault.sat_ref_nation_tpch GROUP BY source_system_cd, country_bk, load_dttm HAVING count(*) > 1)) AS issue_cnt
UNION ALL
SELECT 'sat_ref_nation_tpch' AS object_name, 'duplicate_version_in_batch' AS rule_cd,
       (SELECT count(*) FROM (SELECT 1 FROM iceberg.data_vault.sat_ref_nation_tpch GROUP BY source_system_cd, country_bk, batch_id HAVING count(*) > 1)) AS issue_cnt
UNION ALL
SELECT 'sat_ref_region_tpch' AS object_name, 'duplicate_key' AS rule_cd,
       (SELECT count(*) FROM (SELECT 1 FROM iceberg.data_vault.sat_ref_region_tpch GROUP BY source_system_cd, region_bk, load_dttm HAVING count(*) > 1)) AS issue_cnt
UNION ALL
SELECT 'sat_ref_region_tpch' AS object_name, 'duplicate_version_in_batch' AS rule_cd,
       (SELECT count(*) FROM (SELECT 1 FROM iceberg.data_vault.sat_ref_region_tpch GROUP BY source_system_cd, region_bk, batch_id HAVING count(*) > 1)) AS issue_cnt
