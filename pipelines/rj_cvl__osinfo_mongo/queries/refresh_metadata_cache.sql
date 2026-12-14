-- Atualiza o cache de metadados de external table do GCS no BigQuery.
-- Parametro de template esperado:
--   $table_ref: identificador completo "<project>.<dataset_id>.<table_id>"

CALL BQ.REFRESH_EXTERNAL_METADATA_CACHE('$table_ref')
