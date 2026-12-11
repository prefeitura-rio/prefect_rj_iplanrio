INSERT INTO $tabela_execucoes_pipeline (
    flow_run_id,
    estado,
    limite
)
VALUES (%s, 'EM_ANDAMENTO', %s)
RETURNING execucao_id::text;
