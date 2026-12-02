SELECT
    e.responsavel_login,
    COALESCE(pa.faixa_operacional, 'SEM_FAIXA') AS faixa_operacional,
    pa.n1_classe_predita AS classe_predita,
    e.marcador_nome,
    (e.id_documento_parecer IS NOT NULL) AS tem_parecer_espelho,
    (
        NOT EXISTS (
            SELECT 1
            FROM $tabela_revisoes rv
            WHERE rv.processo_id = e.processo_id
        )
        AND NOT EXISTS (
            SELECT 1
            FROM $tabela_eventos ev
            WHERE ev.processo_id = e.processo_id
              AND ev.tipo = 'HOMOLOGADO'
              AND ev.detalhes->>'estado' = 'completo'
        )
    ) AS pendente_revisao,
    COUNT(*)::INTEGER AS quantidade
FROM $tabela_caixa_espelho e
LEFT JOIN $view_predicao_atual pa
    ON pa.processo_id = e.processo_id
WHERE e.na_caixa = TRUE
  AND e.responsavel_login IS NOT NULL
  AND (%s::text[] IS NULL OR e.responsavel_login = ANY(%s::text[]))
GROUP BY 1, 2, 3, 4, 5, 6
ORDER BY 1, 2, 3, 4, 5, 6;
