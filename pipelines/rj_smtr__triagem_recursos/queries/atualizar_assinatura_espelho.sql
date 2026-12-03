{# Atualização cirúrgica e monotônica do status de assinatura do parecer em caixa.caixa_espelho.
   Nunca altera responsavel_*, marcador_*, colunas do parecer/bloco ou origem, e jamais rebaixa TRUE para FALSE. #}
UPDATE $tabela_caixa_espelho
SET parecer_assinado    = %s,
    parecer_assinado_em = CASE
                              WHEN %s IS TRUE THEN COALESCE(parecer_assinado_em, %s)
                              ELSE parecer_assinado_em
                          END,
    observado_em        = GREATEST(observado_em, %s),
    atualizado_em       = CURRENT_TIMESTAMP
WHERE processo_id = %s::uuid
  AND na_caixa IS TRUE
  AND id_documento_parecer IS NOT NULL
  AND parecer_assinado IS NOT TRUE
RETURNING processo_id::text;
