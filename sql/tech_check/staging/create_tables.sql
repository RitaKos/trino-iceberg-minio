-- name: initialize_batch_control
CREATE SCHEMA IF NOT EXISTS iceberg.staging
WITH (location = 's3://{{warehouse}}/staging/');

CREATE TABLE IF NOT EXISTS iceberg.staging.load_batches (
    batch_id varchar NOT NULL,
    batch_seq bigint NOT NULL,
    loaded_at timestamp(6) with time zone NOT NULL,
    load_date date NOT NULL,
    origin_run_id varchar NOT NULL,
    status_cd varchar
)
WITH (format = 'PARQUET', format_version = 2,
      location = 's3://{{warehouse}}/staging/control/load_batches/');

CREATE TABLE IF NOT EXISTS iceberg.staging.dq_results (
    batch_id varchar NOT NULL,
    airflow_run_id varchar NOT NULL,
    attempt integer NOT NULL,
    table_name varchar NOT NULL,
    phase varchar NOT NULL,
    rule_name varchar NOT NULL,
    status varchar NOT NULL,
    expected varchar NOT NULL,
    actual varchar NOT NULL,
    checked_at timestamp(6) with time zone NOT NULL
)
WITH (format = 'PARQUET', format_version = 2,
      location = 's3://{{warehouse}}/staging/control/dq_results/',
      partitioning = ARRAY['table_name']);

-- name: create_batch_fingerprints
-- PK (batch_id, table_name, algorithm_cd).
CREATE TABLE IF NOT EXISTS iceberg.staging.batch_fingerprints (
    batch_id varchar NOT NULL,
    table_name varchar NOT NULL,
    algorithm_cd varchar NOT NULL,
    row_count bigint NOT NULL,
    content_sha256 varchar NOT NULL
)
WITH (format = 'PARQUET', format_version = 2,
      location = 's3://{{warehouse}}/staging/control/batch_fingerprints/');
