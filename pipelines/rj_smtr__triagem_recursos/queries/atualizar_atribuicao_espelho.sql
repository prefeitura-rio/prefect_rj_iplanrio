{# Atualiza quem está com o processo (atribuição atual) em caixa.caixa_espelho, lida na mesma consulta SOAP que confere a saída.
   Só vale para processo AINDA na caixa e só quando o SEI devolve um atribuído: processo que saiu da caixa, ou resposta sem
   atribuído, mantém o último responsável conhecido (registro de quem fez o quê). Não mexe em marcador, parecer, bloco nem origem.
   Só grava se mudou, para não reescrever linha igual. #}
UPDATE $tabela_caixa_espelho
SET responsavel_id    = %s,
    responsavel_login = %s,
    responsavel_nome  = %s,
    observado_em      = GREATEST(observado_em, %s),
    atualizado_em     = CURRENT_TIMESTAMP
WHERE processo_id = %s::uuid
  AND na_caixa IS TRUE
  AND (responsavel_id IS DISTINCT FROM %s OR responsavel_login IS DISTINCT FROM %s)
RETURNING processo_id::text;
