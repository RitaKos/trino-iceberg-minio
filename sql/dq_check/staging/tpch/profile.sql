SELECT count(*) AS row_count, count_if({{null_condition}}) AS null_keys,
       count(DISTINCT ROW({{keys}})) AS distinct_keys {{metadata_check}}
FROM {{table}}
WHERE {{predicate}}
