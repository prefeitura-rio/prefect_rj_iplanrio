-- Query para buscar arquivos pendentes (ainda sem PDF no GCS) no intervalo [mes_inicio, mes_fim].
-- mes_envio e o ultimo mes em que o arquivo foi enviado (uma linha por filename)
-- Retorna: mes_envio (DATE), filename (STRING)

SELECT
  DATE(d.mes_envio) AS mes_envio,
  d.filename
FROM `rj-agent-cgm-triagem-nf.brutos_osinfo_mongo.vw_files_pdfs_download` d
WHERE d.n_arquivos_gcs = 0
  AND DATE(d.mes_envio) BETWEEN DATE('$mes_inicio') AND DATE('$mes_fim')
ORDER BY d.mes_envio, d.filename
$bq_files_limit_clause