-- Preenche data_autuacao em lote em processos_administrativos caso ainda esteja vazia.
UPDATE $tabela_processos AS p
SET data_autuacao = COALESCE(p.data_autuacao, v.data_autuacao::date)
FROM (VALUES %s) AS v(processo_id, data_autuacao)
WHERE p.processo_id = v.processo_id::uuid
  AND p.data_autuacao IS NULL
  AND v.data_autuacao IS NOT NULL;
