{# Migração 014: abre a linha da rodada (estado EM_ANDAMENTO). #}
INSERT INTO $tabela_execucoes (flow_run_id, limite)
VALUES (%s, %s)
RETURNING execucao_id::text;
