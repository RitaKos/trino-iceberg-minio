, count_if(loaded_at <> TIMESTAMP {{loaded_at}}
           OR batch_seq <> {{batch_seq}}
           OR record_source <> {{record_source}}) AS invalid_metadata
