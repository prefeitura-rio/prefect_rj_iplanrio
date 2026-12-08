-- Materializa a tabela consolidada de PDFs para download e acompanhamento da CGM.
-- Parametros esperados (BigQuery QueryJobConfig):
--   @data_inicio (DATE): data inicial de data_envio em rj-cvl.adm_contrato_gestao.despesas
--   @data_fim (DATE): data final de data_envio em rj-cvl.adm_contrato_gestao.despesas
--   @updated_at (TIMESTAMP): timestamp unico da execucao para todas as linhas

WITH
  despesas_norm AS (
    SELECT
      * EXCEPT (num_documento),
      REGEXP_REPLACE(descricao, r'(?i)\.pdf$', '') AS nome_arquivo,
      LPAD(REGEXP_REPLACE(COALESCE(cpf, cnpj), r'[^0-9]', ''), 14, '0')
        AS cnpj_cpf_normalizado,
      num_documento AS numero_documento,
      SAFE_CAST(
        REGEXP_REPLACE(CAST(num_documento AS STRING), r'[^0-9]', '') AS INT64)
        AS numero_documento_norm
    FROM `rj-cvl.adm_contrato_gestao.despesas`
    WHERE
      id_tipo_documento = "1"
      AND data_envio BETWEEN @data_inicio AND @data_fim
  ),
  arquivos AS (
    SELECT
      nome_arquivo AS filename,
      DATE_TRUNC(MAX(data_envio), MONTH) AS mes_envio,
      DATE_TRUNC(MIN(data_envio), MONTH) AS min_mes_envio,
      COUNT(*) AS n_declaracoes,
      COUNT(DISTINCT cod_organizacao) AS n_os
    FROM despesas_norm
    GROUP BY 1
  ),
  files_pdfs AS (
    SELECT
      REGEXP_REPLACE(REGEXP_EXTRACT(uri, r'[^/]+$'), r'(?i)\.pdf$', '')
        AS filename,
      COUNT(*) AS n_arquivos_gcs,
      COUNT(DISTINCT md5_hash) AS n_versoes_gcs,
      ARRAY_AGG(
        STRUCT(uri, size, content_type, updated, md5_hash)
        ORDER BY REGEXP_CONTAINS(uri, r'/mes_envio=') DESC, updated DESC
        LIMIT 1
      )[OFFSET(0)] AS pdf
    FROM `rj-agent-cgm-triagem-nf.brutos_osinfo_mongo.files_pdfs_metadata`
    GROUP BY 1
  )
SELECT
  a.*,
  IFNULL(f.n_arquivos_gcs, 0) AS n_arquivos_gcs,
  IFNULL(f.n_versoes_gcs, 0) AS n_versoes_gcs,
  f.* EXCEPT (filename, n_arquivos_gcs, n_versoes_gcs),
  @updated_at AS updated_at
FROM arquivos a
LEFT JOIN files_pdfs f
  USING (filename)
