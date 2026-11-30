MERGE INTO iceberg.data_vault.hub_customer AS dst
USING (
SELECT sha256(to_utf8(json_format(CAST(ARRAY[CAST('CUSTOMER' AS varchar), CAST('TPCH' AS varchar), CAST(custkey AS varchar)] AS json)))) AS customer_hk,
           CAST(custkey AS varchar) AS customer_bk,
           'TPCH' AS source_system_cd,
           CAST({{load_dttm}} AS timestamp(6) with time zone) AS load_dttm,
           {{batch_id}} AS batch_id,
           record_source AS record_source_cd
    FROM iceberg.staging.tpch_customer
    WHERE {{batch_filter}}
      AND record_source = 'tpch.tiny.customer'
) AS src
ON dst.customer_hk = src.customer_hk
WHEN NOT MATCHED THEN INSERT
    (customer_hk, customer_bk, source_system_cd, load_dttm, batch_id, record_source_cd)
VALUES
    (src.customer_hk, src.customer_bk, src.source_system_cd, src.load_dttm, src.batch_id, src.record_source_cd);
