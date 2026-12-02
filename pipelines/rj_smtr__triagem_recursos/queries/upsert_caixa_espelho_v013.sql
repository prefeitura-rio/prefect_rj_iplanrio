INSERT INTO $tabela_caixa_espelho AS e (
    processo_id,
    id_procedimento_sei,
    na_caixa,
    saiu_da_caixa_em,
    responsavel_id,
    responsavel_login,
    responsavel_nome,
    marcador_id,
    marcador_nome,
    parecer_assinado,
    observado_em,
    origem,
    atualizado_em
)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, CURRENT_TIMESTAMP)
ON CONFLICT (processo_id) DO UPDATE SET
    id_procedimento_sei = EXCLUDED.id_procedimento_sei,
    na_caixa            = EXCLUDED.na_caixa,
    saiu_da_caixa_em    = EXCLUDED.saiu_da_caixa_em,
    responsavel_id      = EXCLUDED.responsavel_id,
    responsavel_login   = EXCLUDED.responsavel_login,
    responsavel_nome    = EXCLUDED.responsavel_nome,
    marcador_id         = EXCLUDED.marcador_id,
    marcador_nome       = EXCLUDED.marcador_nome,
    parecer_assinado    = COALESCE(EXCLUDED.parecer_assinado, e.parecer_assinado),
    observado_em        = EXCLUDED.observado_em,
    origem              = EXCLUDED.origem,
    atualizado_em       = CURRENT_TIMESTAMP
WHERE e.observado_em <= EXCLUDED.observado_em
RETURNING processo_id::text;
