SELECT 'link_order_customer' AS object_name, 'orphan_hub_order' AS rule_cd,
       (SELECT count(*) FROM iceberg.data_vault.link_order_customer a
        WHERE a.batch_id = {{batch_id}}
          AND NOT EXISTS (SELECT 1 FROM iceberg.data_vault.hub_order b WHERE a.order_hk = b.order_hk)) AS issue_cnt
UNION ALL
SELECT 'link_order_customer' AS object_name, 'orphan_hub_customer' AS rule_cd,
       (SELECT count(*) FROM iceberg.data_vault.link_order_customer a
        WHERE a.batch_id = {{batch_id}}
          AND NOT EXISTS (SELECT 1 FROM iceberg.data_vault.hub_customer b WHERE a.customer_hk = b.customer_hk)) AS issue_cnt
UNION ALL
SELECT 'link_order_line' AS object_name, 'orphan_hub_order' AS rule_cd,
       (SELECT count(*) FROM iceberg.data_vault.link_order_line a
        WHERE a.batch_id = {{batch_id}}
          AND NOT EXISTS (SELECT 1 FROM iceberg.data_vault.hub_order b WHERE a.order_hk = b.order_hk)) AS issue_cnt
UNION ALL
SELECT 'link_order_line' AS object_name, 'orphan_hub_part' AS rule_cd,
       (SELECT count(*) FROM iceberg.data_vault.link_order_line a
        WHERE a.batch_id = {{batch_id}}
          AND NOT EXISTS (SELECT 1 FROM iceberg.data_vault.hub_part b WHERE a.part_hk = b.part_hk)) AS issue_cnt
UNION ALL
SELECT 'link_order_line' AS object_name, 'orphan_hub_supplier' AS rule_cd,
       (SELECT count(*) FROM iceberg.data_vault.link_order_line a
        WHERE a.batch_id = {{batch_id}}
          AND NOT EXISTS (SELECT 1 FROM iceberg.data_vault.hub_supplier b WHERE a.supplier_hk = b.supplier_hk)) AS issue_cnt
UNION ALL
SELECT 'link_order_line' AS object_name, 'orphan_link_part_supplier' AS rule_cd,
       (SELECT count(*) FROM iceberg.data_vault.link_order_line a
        WHERE a.batch_id = {{batch_id}}
          AND NOT EXISTS (SELECT 1 FROM iceberg.data_vault.link_part_supplier b WHERE a.part_hk = b.part_hk AND a.supplier_hk = b.supplier_hk)) AS issue_cnt
UNION ALL
SELECT 'link_part_supplier' AS object_name, 'orphan_hub_part' AS rule_cd,
       (SELECT count(*) FROM iceberg.data_vault.link_part_supplier a
        WHERE a.batch_id = {{batch_id}}
          AND NOT EXISTS (SELECT 1 FROM iceberg.data_vault.hub_part b WHERE a.part_hk = b.part_hk)) AS issue_cnt
UNION ALL
SELECT 'link_part_supplier' AS object_name, 'orphan_hub_supplier' AS rule_cd,
       (SELECT count(*) FROM iceberg.data_vault.link_part_supplier a
        WHERE a.batch_id = {{batch_id}}
          AND NOT EXISTS (SELECT 1 FROM iceberg.data_vault.hub_supplier b WHERE a.supplier_hk = b.supplier_hk)) AS issue_cnt
UNION ALL
SELECT 'sat_customer_profile_tpch' AS object_name, 'orphan_hub_customer' AS rule_cd,
       (SELECT count(*) FROM iceberg.data_vault.sat_customer_profile_tpch a
        WHERE a.batch_id = {{batch_id}}
          AND NOT EXISTS (SELECT 1 FROM iceberg.data_vault.hub_customer b WHERE a.customer_hk = b.customer_hk)) AS issue_cnt
UNION ALL
SELECT 'sat_customer_pd_tpch' AS object_name, 'orphan_hub_customer' AS rule_cd,
       (SELECT count(*) FROM iceberg.data_vault.sat_customer_pd_tpch a
        WHERE a.batch_id = {{batch_id}}
          AND NOT EXISTS (SELECT 1 FROM iceberg.data_vault.hub_customer b WHERE a.customer_hk = b.customer_hk)) AS issue_cnt
UNION ALL
SELECT 'sat_customer_balance_tpch' AS object_name, 'orphan_hub_customer' AS rule_cd,
       (SELECT count(*) FROM iceberg.data_vault.sat_customer_balance_tpch a
        WHERE a.batch_id = {{batch_id}}
          AND NOT EXISTS (SELECT 1 FROM iceberg.data_vault.hub_customer b WHERE a.customer_hk = b.customer_hk)) AS issue_cnt
UNION ALL
SELECT 'sat_order_tpch' AS object_name, 'orphan_hub_order' AS rule_cd,
       (SELECT count(*) FROM iceberg.data_vault.sat_order_tpch a
        WHERE a.batch_id = {{batch_id}}
          AND NOT EXISTS (SELECT 1 FROM iceberg.data_vault.hub_order b WHERE a.order_hk = b.order_hk)) AS issue_cnt
UNION ALL
SELECT 'sat_order_line_tpch' AS object_name, 'orphan_link_order_line' AS rule_cd,
       (SELECT count(*) FROM iceberg.data_vault.sat_order_line_tpch a
        WHERE a.batch_id = {{batch_id}}
          AND NOT EXISTS (SELECT 1 FROM iceberg.data_vault.link_order_line b WHERE a.order_line_hk = b.order_line_hk)) AS issue_cnt
UNION ALL
SELECT 'sat_part_tpch' AS object_name, 'orphan_hub_part' AS rule_cd,
       (SELECT count(*) FROM iceberg.data_vault.sat_part_tpch a
        WHERE a.batch_id = {{batch_id}}
          AND NOT EXISTS (SELECT 1 FROM iceberg.data_vault.hub_part b WHERE a.part_hk = b.part_hk)) AS issue_cnt
UNION ALL
SELECT 'sat_supplier_tpch' AS object_name, 'orphan_hub_supplier' AS rule_cd,
       (SELECT count(*) FROM iceberg.data_vault.sat_supplier_tpch a
        WHERE a.batch_id = {{batch_id}}
          AND NOT EXISTS (SELECT 1 FROM iceberg.data_vault.hub_supplier b WHERE a.supplier_hk = b.supplier_hk)) AS issue_cnt
UNION ALL
SELECT 'sat_part_supplier_tpch' AS object_name, 'orphan_link_part_supplier' AS rule_cd,
       (SELECT count(*) FROM iceberg.data_vault.sat_part_supplier_tpch a
        WHERE a.batch_id = {{batch_id}}
          AND NOT EXISTS (SELECT 1 FROM iceberg.data_vault.link_part_supplier b WHERE a.part_supplier_hk = b.part_supplier_hk)) AS issue_cnt
UNION ALL
SELECT 'sat_customer_profile_tpch' AS object_name, 'orphan_ref_nation' AS rule_cd,
       (SELECT count(*) FROM iceberg.data_vault.sat_customer_profile_tpch a
        WHERE a.batch_id = {{batch_id}}
          AND NOT EXISTS (SELECT 1 FROM iceberg.data_vault.ref_nation b WHERE b.source_system_cd = 'TPCH' AND a.country_bk = b.country_bk)) AS issue_cnt
UNION ALL
SELECT 'sat_supplier_tpch' AS object_name, 'orphan_ref_nation' AS rule_cd,
       (SELECT count(*) FROM iceberg.data_vault.sat_supplier_tpch a
        WHERE a.batch_id = {{batch_id}}
          AND NOT EXISTS (SELECT 1 FROM iceberg.data_vault.ref_nation b WHERE b.source_system_cd = 'TPCH' AND a.country_bk = b.country_bk)) AS issue_cnt
UNION ALL
SELECT 'sat_ref_nation_tpch' AS object_name, 'orphan_ref_nation' AS rule_cd,
       (SELECT count(*) FROM iceberg.data_vault.sat_ref_nation_tpch a
        WHERE a.batch_id = {{batch_id}}
          AND NOT EXISTS (SELECT 1 FROM iceberg.data_vault.ref_nation b WHERE a.source_system_cd = b.source_system_cd AND a.country_bk = b.country_bk)) AS issue_cnt
UNION ALL
SELECT 'sat_ref_nation_tpch' AS object_name, 'orphan_ref_region' AS rule_cd,
       (SELECT count(*) FROM iceberg.data_vault.sat_ref_nation_tpch a
        WHERE a.batch_id = {{batch_id}}
          AND NOT EXISTS (SELECT 1 FROM iceberg.data_vault.ref_region b WHERE a.source_system_cd = b.source_system_cd AND a.region_bk = b.region_bk)) AS issue_cnt
UNION ALL
SELECT 'sat_ref_region_tpch' AS object_name, 'orphan_ref_region' AS rule_cd,
       (SELECT count(*) FROM iceberg.data_vault.sat_ref_region_tpch a
        WHERE a.batch_id = {{batch_id}}
          AND NOT EXISTS (SELECT 1 FROM iceberg.data_vault.ref_region b WHERE a.source_system_cd = b.source_system_cd AND a.region_bk = b.region_bk)) AS issue_cnt
