INSERT INTO $tabela_execucoes_pipeline_erros (
    execucao_id,
    processo_id,
    jarista_login,
    status,
    etapa_falha,
    motivo,
    codigo_http,
    tentativas,
    erro_resumo,
    ocorrido_em
)
VALUES %s;
