{# Marca saída confirmada da caixa da unidade em caixa.caixa_espelho (na_caixa = FALSE).
   Atualização cirúrgica: nunca altera responsavel_*, marcador_*, parecer_*, bloco ou origem. #}
UPDATE $tabela_caixa_espelho
SET na_caixa         = FALSE,
    saiu_da_caixa_em = COALESCE(saiu_da_caixa_em, %s),
    observado_em     = GREATEST(observado_em, %s),
    atualizado_em    = CURRENT_TIMESTAMP
WHERE processo_id = %s::uuid
  AND na_caixa IS TRUE
RETURNING processo_id::text;
