-- Busca processos já triados e elegíveis (PRONTO_PARA_DISTRIBUIR) ordenados pelos mais antigos.
SELECT
    p.processo_id::text AS processo_id,
    p.numero_processo_sei,
    p.id_procedimento_sei,
    p.id_documento_sei,
    p.protocolo_documento_sei,
    p.data_autuacao,
    p.criado_em,
    pa.faixa_operacional,
    pa.n1_classe_predita,
    pa.n1_encaminhamento
FROM $tabela_processos p
JOIN $view_predicao_atual pa ON pa.processo_id = p.processo_id
JOIN $view_caixa_status cs ON cs.processo_id = p.processo_id
WHERE cs.status = 'PRONTO_PARA_DISTRIBUIR'
  AND p.id_procedimento_sei IS NOT NULL
  AND btrim(p.id_procedimento_sei) <> ''
  AND (%s::uuid[] IS NULL OR p.processo_id = ANY(%s::uuid[]))
  AND (%s::uuid[] IS NULL OR NOT (p.processo_id = ANY(%s::uuid[])))
ORDER BY
    (p.data_autuacao IS NULL),
    p.data_autuacao ASC,
    p.criado_em ASC,
    p.numero_processo_sei ASC
LIMIT %s;
