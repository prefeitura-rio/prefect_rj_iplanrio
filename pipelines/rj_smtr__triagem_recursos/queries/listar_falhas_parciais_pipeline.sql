-- Lista processos com escrita iniciada pela pipeline (FALHA_PARCIAL) ainda sem conclusão,
-- preservando o jarista originalmente atribuído no SEI/evento para retomada idempotente.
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
    pa.n1_encaminhamento,
    lower(COALESCE(NULLIF(btrim(ce.responsavel_login), ''), ev_ini.detalhes->>'para')) AS jarista_login,
    COALESCE(NULLIF(btrim(ce.responsavel_id), ''), ev_ini.detalhes->>'para_id', '') AS jarista_id,
    COALESCE(NULLIF(btrim(ce.responsavel_nome), ''), ev_ini.detalhes->>'para_nome', '') AS jarista_nome
FROM $tabela_caixa_espelho ce
JOIN $tabela_processos p ON p.processo_id = ce.processo_id
JOIN $view_predicao_atual pa ON pa.processo_id = p.processo_id
JOIN LATERAL (
    SELECT ev.detalhes, ev.criado_em
    FROM $tabela_eventos ev
    WHERE ev.processo_id = ce.processo_id
      AND ev.detalhes->>'origem' = 'pipeline'
      AND (
          ev.tipo = 'DISTRIBUIDO'
          OR (ev.tipo = 'HOMOLOGADO' AND ev.detalhes->>'estado' = 'parcial')
      )
    ORDER BY ev.criado_em DESC, ev.evento_id DESC
    LIMIT 1
) ev_ini ON TRUE
WHERE ce.origem = 'ESCRITA_PIPELINE'
  AND ce.na_caixa IS TRUE
  AND p.id_procedimento_sei IS NOT NULL
  AND btrim(p.id_procedimento_sei) <> ''
  AND NOT EXISTS (
      SELECT 1
      FROM $tabela_eventos ev_ok
      WHERE ev_ok.processo_id = ce.processo_id
        AND ev_ok.tipo IN ('DISTRIBUIDO', 'HOMOLOGADO')
        AND ev_ok.detalhes->>'estado' = 'completo'
  )
  AND NOT EXISTS (
      SELECT 1
      FROM $tabela_eventos ev_q
      WHERE ev_q.processo_id = ce.processo_id
        AND ev_q.tipo = 'NEGADO'
        AND COALESCE(ev_q.detalhes->>'quarentena', 'false') = 'true'
  )
  AND EXISTS (
      SELECT 1
      FROM $tabela_papeis pp
      WHERE lower(btrim(pp.usuario_sei)) = lower(
          COALESCE(NULLIF(btrim(ce.responsavel_login), ''), ev_ini.detalhes->>'para')
      )
        AND pp.papel = 'JARISTA'
        AND pp.ativo = TRUE
  )
  AND (%s::uuid[] IS NULL OR p.processo_id = ANY(%s::uuid[]))
ORDER BY ev_ini.criado_em ASC, p.numero_processo_sei ASC
LIMIT %s;
