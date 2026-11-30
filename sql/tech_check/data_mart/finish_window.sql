MERGE INTO iceberg.data_mart.load_state AS dst
USING (SELECT lower({{source_system_cd}}) AS mart_name,
              CAST({{through_dttm}} AS timestamp(6) with time zone) AS processed_through_dttm) AS src
ON dst.mart_name = src.mart_name
WHEN MATCHED AND dst.processed_through_dttm < src.processed_through_dttm THEN
    UPDATE SET processed_through_dttm = src.processed_through_dttm
WHEN NOT MATCHED THEN
    INSERT (mart_name, processed_through_dttm) VALUES (src.mart_name, src.processed_through_dttm)
