-- Ключ записи в пределах батча — (custkey).
CREATE TABLE IF NOT EXISTS iceberg.staging.tpch_customer (
    custkey bigint NOT NULL,
    name varchar(25),
    address varchar(40),
    nationkey bigint,
    phone varchar(15),
    acctbal double,
    mktsegment varchar(10),
    comment varchar(117),
    loaded_at timestamp(6) with time zone NOT NULL,
    load_date date NOT NULL,
    batch_id varchar NOT NULL,
    batch_seq bigint NOT NULL,
    record_source varchar NOT NULL
)
WITH (format = 'PARQUET', format_version = 2,
      location = 's3://{{warehouse}}/staging/tpch/customer', partitioning = ARRAY['load_date']);

-- Ключ записи в пределах батча — (orderkey).
CREATE TABLE IF NOT EXISTS iceberg.staging.tpch_orders (
    orderkey bigint NOT NULL,
    custkey bigint,
    orderstatus varchar(1),
    totalprice double,
    orderdate date,
    orderpriority varchar(15),
    clerk varchar(15),
    shippriority integer,
    comment varchar(79),
    loaded_at timestamp(6) with time zone NOT NULL,
    load_date date NOT NULL,
    batch_id varchar NOT NULL,
    batch_seq bigint NOT NULL,
    record_source varchar NOT NULL
)
WITH (format = 'PARQUET', format_version = 2,
      location = 's3://{{warehouse}}/staging/tpch/orders', partitioning = ARRAY['load_date']);

-- Ключ записи в пределах батча — (orderkey, linenumber).
CREATE TABLE IF NOT EXISTS iceberg.staging.tpch_lineitem (
    orderkey bigint NOT NULL,
    partkey bigint,
    suppkey bigint,
    linenumber integer NOT NULL,
    quantity double,
    extendedprice double,
    discount double,
    tax double,
    returnflag varchar(1),
    linestatus varchar(1),
    shipdate date,
    commitdate date,
    receiptdate date,
    shipinstruct varchar(25),
    shipmode varchar(10),
    comment varchar(44),
    loaded_at timestamp(6) with time zone NOT NULL,
    load_date date NOT NULL,
    batch_id varchar NOT NULL,
    batch_seq bigint NOT NULL,
    record_source varchar NOT NULL
)
WITH (format = 'PARQUET', format_version = 2,
      location = 's3://{{warehouse}}/staging/tpch/lineitem', partitioning = ARRAY['load_date']);

-- Ключ записи в пределах батча — (partkey).
CREATE TABLE IF NOT EXISTS iceberg.staging.tpch_part (
    partkey bigint NOT NULL,
    name varchar(55),
    mfgr varchar(25),
    brand varchar(10),
    type varchar(25),
    size integer,
    container varchar(10),
    retailprice double,
    comment varchar(23),
    loaded_at timestamp(6) with time zone NOT NULL,
    load_date date NOT NULL,
    batch_id varchar NOT NULL,
    batch_seq bigint NOT NULL,
    record_source varchar NOT NULL
)
WITH (format = 'PARQUET', format_version = 2,
      location = 's3://{{warehouse}}/staging/tpch/part', partitioning = ARRAY['load_date']);

-- Ключ записи в пределах батча — (partkey, suppkey).
CREATE TABLE IF NOT EXISTS iceberg.staging.tpch_partsupp (
    partkey bigint NOT NULL,
    suppkey bigint NOT NULL,
    availqty integer,
    supplycost double,
    comment varchar(199),
    loaded_at timestamp(6) with time zone NOT NULL,
    load_date date NOT NULL,
    batch_id varchar NOT NULL,
    batch_seq bigint NOT NULL,
    record_source varchar NOT NULL
)
WITH (format = 'PARQUET', format_version = 2,
      location = 's3://{{warehouse}}/staging/tpch/partsupp', partitioning = ARRAY['load_date']);

-- Ключ записи в пределах батча — (suppkey).
CREATE TABLE IF NOT EXISTS iceberg.staging.tpch_supplier (
    suppkey bigint NOT NULL,
    name varchar(25),
    address varchar(40),
    nationkey bigint,
    phone varchar(15),
    acctbal double,
    comment varchar(101),
    loaded_at timestamp(6) with time zone NOT NULL,
    load_date date NOT NULL,
    batch_id varchar NOT NULL,
    batch_seq bigint NOT NULL,
    record_source varchar NOT NULL
)
WITH (format = 'PARQUET', format_version = 2,
      location = 's3://{{warehouse}}/staging/tpch/supplier', partitioning = ARRAY['load_date']);

-- Ключ записи в пределах батча — (nationkey).
CREATE TABLE IF NOT EXISTS iceberg.staging.tpch_nation (
    nationkey bigint NOT NULL,
    name varchar(25),
    regionkey bigint,
    comment varchar(152),
    loaded_at timestamp(6) with time zone NOT NULL,
    load_date date NOT NULL,
    batch_id varchar NOT NULL,
    batch_seq bigint NOT NULL,
    record_source varchar NOT NULL
)
WITH (format = 'PARQUET', format_version = 2,
      location = 's3://{{warehouse}}/staging/tpch/nation', partitioning = ARRAY['load_date']);

-- Ключ записи в пределах батча — (regionkey).
CREATE TABLE IF NOT EXISTS iceberg.staging.tpch_region (
    regionkey bigint NOT NULL,
    name varchar(25),
    comment varchar(152),
    loaded_at timestamp(6) with time zone NOT NULL,
    load_date date NOT NULL,
    batch_id varchar NOT NULL,
    batch_seq bigint NOT NULL,
    record_source varchar NOT NULL
)
WITH (format = 'PARQUET', format_version = 2,
      location = 's3://{{warehouse}}/staging/tpch/region', partitioning = ARRAY['load_date']);
