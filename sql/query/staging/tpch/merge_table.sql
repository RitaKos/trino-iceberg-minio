MERGE INTO {{table}} AS dst
USING ({{incoming}}) AS src
ON dst.load_date = DATE {{load_date}} AND dst.batch_id = src.batch_id AND {{keys}}
WHEN NOT MATCHED THEN INSERT ({{columns}}) VALUES ({{values}})
