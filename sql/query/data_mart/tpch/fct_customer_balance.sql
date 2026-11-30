MERGE INTO iceberg.data_mart.fct_customer_balance AS dst
USING (
    WITH published AS ({{published_batches}})
    SELECT to_hex(s.customer_hk) AS customer_hk, s.load_dttm AS account_balance_dttm, s.account_balance_amt
    FROM iceberg.data_vault.sat_customer_balance_tpch AS s
    JOIN published AS b ON s.batch_id = b.batch_id
    WHERE b.load_dttm > CAST({{after_dttm}} AS timestamp(6) with time zone)
) AS src
ON dst.customer_hk = src.customer_hk AND dst.account_balance_dttm = src.account_balance_dttm
WHEN NOT MATCHED THEN
    INSERT (customer_hk, account_balance_dttm, account_balance_amt)
    VALUES (src.customer_hk, src.account_balance_dttm, src.account_balance_amt)
