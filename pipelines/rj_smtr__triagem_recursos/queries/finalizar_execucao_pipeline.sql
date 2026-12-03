UPDATE $tabela_execucoes_pipeline
SET estado           = %s,
    processados      = %s,
    erros            = %s,
    tempos_por_etapa = %s::jsonb,
    erro             = %s,
    concluido_em     = CURRENT_TIMESTAMP
WHERE execucao_id = %s::uuid
RETURNING execucao_id::text;
