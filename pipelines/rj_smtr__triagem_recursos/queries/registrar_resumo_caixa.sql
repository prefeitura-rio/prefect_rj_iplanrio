{# Instantâneo diário da caixa inteira da unidade (passivo), lido pelo MCP em /api/gestor/caixa/historico.
   Só INSERT: cada leitura é um ponto da série. sem_responsavel, por_responsavel, por_marcador e lidos só
   ficam preenchidos quando a leitura percorreu a caixa toda; só com o total, ficam NULL e '{}'. #}
INSERT INTO $tabela_caixa_resumo (observado_em, total_caixa, sem_responsavel, por_responsavel, por_marcador, lidos)
VALUES (%s, %s, %s, '{}'::jsonb, '{}'::jsonb, %s)
RETURNING resumo_id::text;
