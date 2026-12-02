{# Migração 014: grava no espelho o bloco de assinatura em que a pipeline incluiu o parecer.
   Só atualiza a linha do mesmo parecer (a CHECK caixa_espelho_parecer_coerente exige id_documento_parecer). #}
UPDATE $tabela_caixa_espelho
SET id_bloco_assinatura = %s
WHERE processo_id = %s
  AND id_documento_parecer = %s;
