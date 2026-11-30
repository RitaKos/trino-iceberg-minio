SELECT {{columns}}, TIMESTAMP {{loaded_at}} AS loaded_at,
       DATE {{load_date}} AS load_date, {{batch_id}} AS batch_id,
       BIGINT '{{batch_seq}}' AS batch_seq, {{record_source}} AS record_source
FROM {{source_table}}
