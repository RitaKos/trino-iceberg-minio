SELECT column_name, data_type FROM {{catalog}}.information_schema.columns
WHERE table_schema = {{schema}} AND table_name = {{source}}
ORDER BY ordinal_position
