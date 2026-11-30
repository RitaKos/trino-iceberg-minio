-- Центральный слой Data Vault 2.0. Путь рассчитан на бакет warehouse.
-- PK и FK ниже логические. Iceberg проверяет NOT NULL. Уникальность и связи
-- проверяет загрузка. В сателлите допустима одна версия родителя на batch_id.

CREATE SCHEMA IF NOT EXISTS iceberg.data_vault
WITH (location = 's3://warehouse/data_vault/');

-- PK customer_hk. Исходная идентичность (source_system_cd, customer_bk).
CREATE TABLE IF NOT EXISTS iceberg.data_vault.hub_customer (
    customer_hk varbinary NOT NULL,
    customer_bk varchar NOT NULL,
    source_system_cd varchar NOT NULL,
    load_dttm timestamp(6) with time zone NOT NULL,
    batch_id varchar NOT NULL,
    record_source_cd varchar NOT NULL
)
WITH (format = 'PARQUET', format_version = 2,
      location = 's3://warehouse/data_vault/hub_customer/');

-- PK order_hk. Исходная идентичность (source_system_cd, order_bk).
CREATE TABLE IF NOT EXISTS iceberg.data_vault.hub_order (
    order_hk varbinary NOT NULL,
    order_bk varchar NOT NULL,
    source_system_cd varchar NOT NULL,
    load_dttm timestamp(6) with time zone NOT NULL,
    batch_id varchar NOT NULL,
    record_source_cd varchar NOT NULL
)
WITH (format = 'PARQUET', format_version = 2,
      location = 's3://warehouse/data_vault/hub_order/');

-- PK part_hk. Исходная идентичность (source_system_cd, part_bk).
CREATE TABLE IF NOT EXISTS iceberg.data_vault.hub_part (
    part_hk varbinary NOT NULL,
    part_bk varchar NOT NULL,
    source_system_cd varchar NOT NULL,
    load_dttm timestamp(6) with time zone NOT NULL,
    batch_id varchar NOT NULL,
    record_source_cd varchar NOT NULL
)
WITH (format = 'PARQUET', format_version = 2,
      location = 's3://warehouse/data_vault/hub_part/');

-- PK supplier_hk. Исходная идентичность (source_system_cd, supplier_bk).
CREATE TABLE IF NOT EXISTS iceberg.data_vault.hub_supplier (
    supplier_hk varbinary NOT NULL,
    supplier_bk varchar NOT NULL,
    source_system_cd varchar NOT NULL,
    load_dttm timestamp(6) with time zone NOT NULL,
    batch_id varchar NOT NULL,
    record_source_cd varchar NOT NULL
)
WITH (format = 'PARQUET', format_version = 2,
      location = 's3://warehouse/data_vault/hub_supplier/');

-- PK order_customer_hk. FK order_hk -> hub_order, customer_hk -> hub_customer.
CREATE TABLE IF NOT EXISTS iceberg.data_vault.link_order_customer (
    order_customer_hk varbinary NOT NULL,
    order_hk varbinary NOT NULL,
    customer_hk varbinary NOT NULL,
    load_dttm timestamp(6) with time zone NOT NULL,
    batch_id varchar NOT NULL,
    record_source_cd varchar NOT NULL
)
WITH (format = 'PARQUET', format_version = 2,
      location = 's3://warehouse/data_vault/link_order_customer/');

-- PK order_line_hk. Хеш включает тип связи, систему, BK заказа, товара и поставщика, номер позиции.
-- FK order_hk -> hub_order, part_hk -> hub_part, supplier_hk -> hub_supplier.
-- Сочетание part_hk и supplier_hk проверяется по link_part_supplier.
CREATE TABLE IF NOT EXISTS iceberg.data_vault.link_order_line (
    order_line_hk varbinary NOT NULL,
    order_hk varbinary NOT NULL,
    part_hk varbinary NOT NULL,
    supplier_hk varbinary NOT NULL,
    order_line_num integer NOT NULL,
    load_dttm timestamp(6) with time zone NOT NULL,
    batch_id varchar NOT NULL,
    record_source_cd varchar NOT NULL
)
WITH (format = 'PARQUET', format_version = 2,
      location = 's3://warehouse/data_vault/link_order_line/');

-- PK part_supplier_hk. FK part_hk -> hub_part, supplier_hk -> hub_supplier.
CREATE TABLE IF NOT EXISTS iceberg.data_vault.link_part_supplier (
    part_supplier_hk varbinary NOT NULL,
    part_hk varbinary NOT NULL,
    supplier_hk varbinary NOT NULL,
    load_dttm timestamp(6) with time zone NOT NULL,
    batch_id varchar NOT NULL,
    record_source_cd varchar NOT NULL
)
WITH (format = 'PARQUET', format_version = 2,
      location = 's3://warehouse/data_vault/link_part_supplier/');

-- PK (customer_hk, load_dttm). FK customer_hk -> hub_customer.
CREATE TABLE IF NOT EXISTS iceberg.data_vault.sat_customer_profile_tpch (
    customer_hk varbinary NOT NULL,
    load_dttm timestamp(6) with time zone NOT NULL,
    batch_id varchar NOT NULL,
    record_source_cd varchar NOT NULL,
    hash_diff varbinary NOT NULL,
    country_bk varchar,
    market_segment_cd varchar,
    customer_comment_desc varchar
)
WITH (format = 'PARQUET', format_version = 2,
      location = 's3://warehouse/data_vault/sat_customer_profile_tpch/');

-- PK (customer_hk, load_dttm). FK customer_hk -> hub_customer.
CREATE TABLE IF NOT EXISTS iceberg.data_vault.sat_customer_pd_tpch (
    customer_hk varbinary NOT NULL,
    load_dttm timestamp(6) with time zone NOT NULL,
    batch_id varchar NOT NULL,
    record_source_cd varchar NOT NULL,
    hash_diff varbinary NOT NULL,
    customer_full_name varchar,
    customer_address_txt varchar,
    customer_phone_num varchar
)
WITH (format = 'PARQUET', format_version = 2,
      location = 's3://warehouse/data_vault/sat_customer_pd_tpch/');

-- PK (customer_hk, load_dttm). FK customer_hk -> hub_customer.
CREATE TABLE IF NOT EXISTS iceberg.data_vault.sat_customer_balance_tpch (
    customer_hk varbinary NOT NULL,
    load_dttm timestamp(6) with time zone NOT NULL,
    batch_id varchar NOT NULL,
    record_source_cd varchar NOT NULL,
    hash_diff varbinary NOT NULL,
    account_balance_amt decimal(18, 2)
)
WITH (format = 'PARQUET', format_version = 2,
      location = 's3://warehouse/data_vault/sat_customer_balance_tpch/');

-- PK (order_hk, load_dttm). FK order_hk -> hub_order.
CREATE TABLE IF NOT EXISTS iceberg.data_vault.sat_order_tpch (
    order_hk varbinary NOT NULL,
    load_dttm timestamp(6) with time zone NOT NULL,
    batch_id varchar NOT NULL,
    record_source_cd varchar NOT NULL,
    hash_diff varbinary NOT NULL,
    order_dt date,
    order_status_cd varchar,
    order_total_amt decimal(18, 2),
    order_priority_cd varchar,
    clerk_id varchar,
    ship_priority_num integer,
    order_comment_desc varchar
)
WITH (format = 'PARQUET', format_version = 2,
      location = 's3://warehouse/data_vault/sat_order_tpch/');

-- PK (order_line_hk, load_dttm). FK order_line_hk -> link_order_line.
-- Скидка и налог хранятся как доли. Например, 0.0500 = 5 процентов.
CREATE TABLE IF NOT EXISTS iceberg.data_vault.sat_order_line_tpch (
    order_line_hk varbinary NOT NULL,
    load_dttm timestamp(6) with time zone NOT NULL,
    batch_id varchar NOT NULL,
    record_source_cd varchar NOT NULL,
    hash_diff varbinary NOT NULL,
    order_line_qty double,
    line_gross_amt decimal(18, 2),
    discount_rate decimal(5, 4),
    tax_rate decimal(5, 4),
    return_status_cd varchar,
    line_status_cd varchar,
    ship_dt date,
    commit_dt date,
    receipt_dt date,
    shipping_instruction_desc varchar,
    ship_mode_cd varchar,
    line_comment_desc varchar
)
WITH (format = 'PARQUET', format_version = 2,
      location = 's3://warehouse/data_vault/sat_order_line_tpch/');

-- PK (part_hk, load_dttm). FK part_hk -> hub_part.
CREATE TABLE IF NOT EXISTS iceberg.data_vault.sat_part_tpch (
    part_hk varbinary NOT NULL,
    load_dttm timestamp(6) with time zone NOT NULL,
    batch_id varchar NOT NULL,
    record_source_cd varchar NOT NULL,
    hash_diff varbinary NOT NULL,
    part_name varchar,
    manufacturer_name varchar,
    brand_name varchar,
    part_type_name varchar,
    part_size_value integer,
    container_cd varchar,
    retail_price_amt decimal(18, 2),
    part_comment_desc varchar
)
WITH (format = 'PARQUET', format_version = 2,
      location = 's3://warehouse/data_vault/sat_part_tpch/');

-- PK (supplier_hk, load_dttm). FK supplier_hk -> hub_supplier.
-- Логическая ссылка ('TPCH', country_bk) -> ref_nation (source_system_cd, country_bk).
CREATE TABLE IF NOT EXISTS iceberg.data_vault.sat_supplier_tpch (
    supplier_hk varbinary NOT NULL,
    load_dttm timestamp(6) with time zone NOT NULL,
    batch_id varchar NOT NULL,
    record_source_cd varchar NOT NULL,
    hash_diff varbinary NOT NULL,
    supplier_name varchar,
    supplier_address_txt varchar,
    supplier_phone_num varchar,
    country_bk varchar,
    account_balance_amt decimal(18, 2),
    supplier_comment_desc varchar
)
WITH (format = 'PARQUET', format_version = 2,
      location = 's3://warehouse/data_vault/sat_supplier_tpch/');

-- PK (part_supplier_hk, load_dttm). FK part_supplier_hk -> link_part_supplier.
CREATE TABLE IF NOT EXISTS iceberg.data_vault.sat_part_supplier_tpch (
    part_supplier_hk varbinary NOT NULL,
    load_dttm timestamp(6) with time zone NOT NULL,
    batch_id varchar NOT NULL,
    record_source_cd varchar NOT NULL,
    hash_diff varbinary NOT NULL,
    available_qty integer,
    unit_supply_cost_amt decimal(18, 2),
    part_supplier_comment_desc varchar
)
WITH (format = 'PARQUET', format_version = 2,
      location = 's3://warehouse/data_vault/sat_part_supplier_tpch/');

-- PK (source_system_cd, country_bk). Название и классификация в сателлите.
CREATE TABLE IF NOT EXISTS iceberg.data_vault.ref_nation (
    source_system_cd varchar NOT NULL,
    country_bk varchar NOT NULL,
    load_dttm timestamp(6) with time zone NOT NULL,
    batch_id varchar NOT NULL,
    record_source_cd varchar NOT NULL
)
WITH (format = 'PARQUET', format_version = 2,
      location = 's3://warehouse/data_vault/ref_nation/');

-- PK (source_system_cd, region_bk). Название в сателлите.
CREATE TABLE IF NOT EXISTS iceberg.data_vault.ref_region (
    source_system_cd varchar NOT NULL,
    region_bk varchar NOT NULL,
    load_dttm timestamp(6) with time zone NOT NULL,
    batch_id varchar NOT NULL,
    record_source_cd varchar NOT NULL
)
WITH (format = 'PARQUET', format_version = 2,
      location = 's3://warehouse/data_vault/ref_region/');

-- PK (source_system_cd, country_bk, load_dttm).
-- FK (source_system_cd, country_bk) -> ref_nation.
-- FK (source_system_cd, region_bk) -> ref_region.
CREATE TABLE IF NOT EXISTS iceberg.data_vault.sat_ref_nation_tpch (
    source_system_cd varchar NOT NULL,
    country_bk varchar NOT NULL,
    load_dttm timestamp(6) with time zone NOT NULL,
    batch_id varchar NOT NULL,
    record_source_cd varchar NOT NULL,
    hash_diff varbinary NOT NULL,
    country_name varchar,
    region_bk varchar,
    country_comment_desc varchar
)
WITH (format = 'PARQUET', format_version = 2,
      location = 's3://warehouse/data_vault/sat_ref_nation_tpch/');

-- PK (source_system_cd, region_bk, load_dttm).
-- FK (source_system_cd, region_bk) -> ref_region.
CREATE TABLE IF NOT EXISTS iceberg.data_vault.sat_ref_region_tpch (
    source_system_cd varchar NOT NULL,
    region_bk varchar NOT NULL,
    load_dttm timestamp(6) with time zone NOT NULL,
    batch_id varchar NOT NULL,
    record_source_cd varchar NOT NULL,
    hash_diff varbinary NOT NULL,
    region_name varchar,
    region_comment_desc varchar
)
WITH (format = 'PARQUET', format_version = 2,
      location = 's3://warehouse/data_vault/sat_ref_region_tpch/');

-- PK (dq_run_id, object_name, rule_cd). Статусы проверок PASS, PENDING и FAIL.
CREATE TABLE IF NOT EXISTS iceberg.data_vault.dq_results (
    dq_run_id varchar NOT NULL,
    batch_id varchar NOT NULL,
    object_name varchar NOT NULL,
    rule_cd varchar NOT NULL,
    status_cd varchar NOT NULL,
    issue_cnt bigint NOT NULL,
    expected_value varchar,
    actual_value varchar,
    checked_dttm timestamp(6) with time zone NOT NULL,
    details_desc varchar
)
WITH (format = 'PARQUET', format_version = 2,
      location = 's3://warehouse/data_vault/dq_results/');

-- PK (source_system_cd, batch_id). Статусы LOADING, LOADED и NO_CHANGES.
CREATE TABLE IF NOT EXISTS iceberg.data_vault.load_batches (
    source_system_cd varchar NOT NULL,
    batch_id varchar NOT NULL,
    load_dttm timestamp(6) with time zone NOT NULL,
    status_cd varchar NOT NULL,
    completed_dttm timestamp(6) with time zone
)
WITH (format = 'PARQUET', format_version = 2,
      location = 's3://warehouse/data_vault/load_batches/');
