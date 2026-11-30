CREATE SCHEMA IF NOT EXISTS iceberg.data_mart
WITH (location = 's3://warehouse/data_mart/');

-- PK (customer_hk, valid_from_dttm). Validity: [valid_from_dttm, valid_to_dttm).
CREATE TABLE IF NOT EXISTS iceberg.data_mart.dim_customer (
    customer_hk varchar NOT NULL,
    customer_bk varchar NOT NULL,
    customer_full_name varchar,
    customer_address_txt varchar,
    customer_phone_num varchar,
    country_bk varchar,
    country_name varchar,
    region_bk varchar,
    region_name varchar,
    market_segment_cd varchar,
    customer_comment_desc varchar,
    valid_from_dttm timestamp(6) with time zone NOT NULL,
    valid_to_dttm timestamp(6) with time zone NOT NULL
)
WITH (format = 'PARQUET', format_version = 2,
      location = 's3://warehouse/data_mart/dim_customer/');

-- PK (customer_hk, account_balance_dttm). The timestamp is an observation time.
CREATE TABLE IF NOT EXISTS iceberg.data_mart.fct_customer_balance (
    customer_hk varchar NOT NULL,
    account_balance_dttm timestamp(6) with time zone NOT NULL,
    account_balance_amt decimal(18, 2) NOT NULL
)
WITH (format = 'PARQUET', format_version = 2,
      location = 's3://warehouse/data_mart/fct_customer_balance/');

-- PK order_hk. Customer dimension: customer_hk and the start of order_dt in Moscow.
CREATE TABLE IF NOT EXISTS iceberg.data_mart.fct_order (
    order_hk varchar NOT NULL,
    order_bk varchar NOT NULL,
    customer_hk varchar NOT NULL,
    order_dt date NOT NULL,
    order_status varchar NOT NULL,
    order_priority_cd varchar,
    order_gross_amt decimal(18, 2) NOT NULL,
    order_discount_amt decimal(18, 2) NOT NULL,
    order_tax_amt decimal(18, 2) NOT NULL,
    order_total_amt decimal(18, 2) NOT NULL
)
WITH (format = 'PARQUET', format_version = 2,
      location = 's3://warehouse/data_mart/fct_order/');

-- PK (dq_run_id, object_name, rule_cd).
CREATE TABLE IF NOT EXISTS iceberg.data_mart.dq_results (
    dq_run_id varchar NOT NULL,
    object_name varchar NOT NULL,
    rule_cd varchar NOT NULL,
    status_cd varchar NOT NULL,
    issue_cnt bigint NOT NULL,
    checked_dttm timestamp(6) with time zone NOT NULL
)
WITH (format = 'PARQUET', format_version = 2,
      location = 's3://warehouse/data_mart/control/dq_results/');

-- PK mart_name. Advanced only after all tables and DQ have completed.
CREATE TABLE IF NOT EXISTS iceberg.data_mart.load_state (
    mart_name varchar NOT NULL,
    processed_through_dttm timestamp(6) with time zone NOT NULL
)
WITH (format = 'PARQUET', format_version = 2,
      location = 's3://warehouse/data_mart/control/load_state/');
