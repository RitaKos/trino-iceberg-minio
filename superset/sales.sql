SELECT
    o.order_dt,
    c.market_segment_cd,
    c.region_name,
    c.country_name,
    SUM(o.order_total_amt) AS order_total_amt
FROM iceberg.data_mart.fct_order AS o
JOIN iceberg.data_mart.dim_customer AS c
    ON c.customer_hk = o.customer_hk
    AND with_timezone(CAST(o.order_dt AS timestamp), 'Europe/Moscow') >= c.valid_from_dttm
    AND with_timezone(CAST(o.order_dt AS timestamp), 'Europe/Moscow') < c.valid_to_dttm
GROUP BY o.order_dt, c.market_segment_cd, c.region_name, c.country_name
