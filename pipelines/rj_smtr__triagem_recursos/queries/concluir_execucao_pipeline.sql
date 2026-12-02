{# Migração 014: fecha a rodada com contagens e o tempo somado por etapa (segundos). #}
UPDATE $tabela_execucoes
SET estado           = %s,
    processados      = %s,
    erros            = %s,
    tempos_por_etapa = %s::jsonb,
    erro             = %s,
    concluido_em     = CURRENT_TIMESTAMP
WHERE execucao_id = %s::uuid;
