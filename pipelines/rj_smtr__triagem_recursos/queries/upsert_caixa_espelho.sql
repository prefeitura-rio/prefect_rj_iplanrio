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
    id_documento_parecer,
    protocolo_parecer,
    parecer_criado_em,
    id_bloco_assinatura,
    parecer_assinado_em,
    observado_em,
    origem,
    atualizado_em
)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, CURRENT_TIMESTAMP)
ON CONFLICT (processo_id) DO UPDATE SET
    id_procedimento_sei  = EXCLUDED.id_procedimento_sei,
    na_caixa             = EXCLUDED.na_caixa,
    saiu_da_caixa_em     = EXCLUDED.saiu_da_caixa_em,
    responsavel_id       = EXCLUDED.responsavel_id,
    responsavel_login    = EXCLUDED.responsavel_login,
    responsavel_nome     = EXCLUDED.responsavel_nome,
    marcador_id          = EXCLUDED.marcador_id,
    marcador_nome        = EXCLUDED.marcador_nome,
    parecer_assinado     = COALESCE(EXCLUDED.parecer_assinado, e.parecer_assinado),
    id_documento_parecer = COALESCE(EXCLUDED.id_documento_parecer, e.id_documento_parecer),
    protocolo_parecer    = COALESCE(EXCLUDED.protocolo_parecer, e.protocolo_parecer),
    parecer_criado_em    = COALESCE(EXCLUDED.parecer_criado_em, e.parecer_criado_em),
    id_bloco_assinatura  = COALESCE(EXCLUDED.id_bloco_assinatura, e.id_bloco_assinatura),
    parecer_assinado_em  = COALESCE(EXCLUDED.parecer_assinado_em, e.parecer_assinado_em),
    observado_em         = EXCLUDED.observado_em,
    origem               = EXCLUDED.origem,
    atualizado_em        = CURRENT_TIMESTAMP
WHERE e.observado_em <= EXCLUDED.observado_em
RETURNING processo_id::text;
