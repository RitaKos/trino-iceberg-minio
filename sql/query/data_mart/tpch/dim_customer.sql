MERGE INTO iceberg.data_mart.dim_customer AS dst
USING (
    WITH published AS ({{published_batches}}),
    profile AS (
        SELECT s.*,
               lead(s.load_dttm, 1, TIMESTAMP '9999-12-31 00:00:00.000000 UTC')
                   OVER (PARTITION BY s.customer_hk ORDER BY s.load_dttm) AS until_dttm
        FROM iceberg.data_vault.sat_customer_profile_tpch AS s
        JOIN published AS b ON s.batch_id = b.batch_id
    ), contacts AS (
        SELECT s.*,
               lead(s.load_dttm, 1, TIMESTAMP '9999-12-31 00:00:00.000000 UTC')
                   OVER (PARTITION BY s.customer_hk ORDER BY s.load_dttm) AS until_dttm
        FROM iceberg.data_vault.sat_customer_pd_tpch AS s
        JOIN published AS b ON s.batch_id = b.batch_id
    ), nations AS (
        SELECT s.*,
               lead(s.load_dttm, 1, TIMESTAMP '9999-12-31 00:00:00.000000 UTC')
                   OVER (PARTITION BY s.country_bk ORDER BY s.load_dttm) AS until_dttm
        FROM iceberg.data_vault.sat_ref_nation_tpch AS s
        JOIN published AS b ON s.batch_id = b.batch_id
        WHERE s.source_system_cd = {{source_system_cd}}
    ), regions AS (
        SELECT s.*,
               lead(s.load_dttm, 1, TIMESTAMP '9999-12-31 00:00:00.000000 UTC')
                   OVER (PARTITION BY s.region_bk ORDER BY s.load_dttm) AS until_dttm
        FROM iceberg.data_vault.sat_ref_region_tpch AS s
        JOIN published AS b ON s.batch_id = b.batch_id
        WHERE s.source_system_cd = {{source_system_cd}}
    ), first_profile AS (
        SELECT customer_hk, min(load_dttm) AS first_dttm
        FROM profile
        GROUP BY customer_hk
    ), events AS (
        SELECT customer_hk, load_dttm FROM profile
        UNION
        SELECT c.customer_hk, c.load_dttm FROM contacts AS c
        JOIN first_profile AS f ON c.customer_hk = f.customer_hk AND c.load_dttm >= f.first_dttm
        UNION
        SELECT p.customer_hk, n.load_dttm FROM nations AS n
        JOIN profile AS p ON p.country_bk = n.country_bk
                         AND n.load_dttm >= p.load_dttm AND n.load_dttm < p.until_dttm
        UNION
        SELECT p.customer_hk, r.load_dttm FROM regions AS r
        JOIN nations AS n ON n.region_bk = r.region_bk
                        AND r.load_dttm >= n.load_dttm AND r.load_dttm < n.until_dttm
        JOIN profile AS p ON p.country_bk = n.country_bk
                         AND r.load_dttm >= p.load_dttm AND r.load_dttm < p.until_dttm
    ), snapshots AS (
        SELECT e.customer_hk, h.customer_bk, e.load_dttm,
               c.customer_full_name, c.customer_address_txt, c.customer_phone_num,
               p.country_bk, n.country_name, n.region_bk, r.region_name,
               p.market_segment_cd, p.customer_comment_desc
        FROM events AS e
        JOIN iceberg.data_vault.hub_customer AS h ON e.customer_hk = h.customer_hk AND h.source_system_cd = {{source_system_cd}}
        JOIN profile AS p ON p.customer_hk = e.customer_hk
                         AND e.load_dttm >= p.load_dttm AND e.load_dttm < p.until_dttm
        LEFT JOIN contacts AS c ON c.customer_hk = e.customer_hk
                               AND e.load_dttm >= c.load_dttm AND e.load_dttm < c.until_dttm
        LEFT JOIN nations AS n ON n.country_bk = p.country_bk
                              AND e.load_dttm >= n.load_dttm AND e.load_dttm < n.until_dttm
        LEFT JOIN regions AS r ON r.region_bk = n.region_bk
                              AND e.load_dttm >= r.load_dttm AND e.load_dttm < r.until_dttm
    ), payloads AS (
        SELECT *, ROW(customer_full_name, customer_address_txt, customer_phone_num,
                      country_bk, country_name, region_bk, region_name,
                      market_segment_cd, customer_comment_desc) AS payload
        FROM snapshots
    ), changed AS (
        SELECT *, lag(payload) OVER (PARTITION BY customer_hk ORDER BY load_dttm) AS previous_payload
        FROM payloads
    )
    SELECT to_hex(customer_hk) AS customer_hk, customer_bk, customer_full_name, customer_address_txt, customer_phone_num,
           country_bk, country_name, region_bk, region_name, market_segment_cd, customer_comment_desc,
           IF(row_number() OVER version_order = 1, TIMESTAMP '0001-01-01 00:00:00.000000 UTC',
              load_dttm) AS valid_from_dttm,
           lead(load_dttm, 1, TIMESTAMP '9999-12-31 00:00:00.000000 UTC') OVER version_order AS valid_to_dttm
    FROM changed
    WHERE payload IS DISTINCT FROM previous_payload
    WINDOW version_order AS (PARTITION BY customer_hk ORDER BY load_dttm)
) AS src
ON dst.customer_hk = src.customer_hk AND dst.valid_from_dttm = src.valid_from_dttm
WHEN MATCHED AND dst.valid_to_dttm IS DISTINCT FROM src.valid_to_dttm THEN
    UPDATE SET valid_to_dttm = src.valid_to_dttm
WHEN NOT MATCHED THEN
    INSERT (customer_hk, customer_bk, customer_full_name, customer_address_txt, customer_phone_num,
            country_bk, country_name, region_bk, region_name, market_segment_cd,
            customer_comment_desc, valid_from_dttm, valid_to_dttm)
    VALUES (src.customer_hk, src.customer_bk, src.customer_full_name, src.customer_address_txt,
            src.customer_phone_num, src.country_bk, src.country_name, src.region_bk, src.region_name,
            src.market_segment_cd, src.customer_comment_desc, src.valid_from_dttm, src.valid_to_dttm)
