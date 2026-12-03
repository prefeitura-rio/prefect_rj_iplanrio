{# Lista processos ainda na caixa com parecer criado e assinatura ainda não confirmada.
   Usa diretamente o índice parcial caixa_espelho_pend_assinatura_idx (Migração 014). #}
SELECT
    e.processo_id::text,
    p.numero_processo_sei,
    e.id_procedimento_sei,
    e.id_documento_parecer,
    e.protocolo_parecer,
    e.parecer_assinado
FROM $tabela_caixa_espelho e
JOIN $tabela_processos p ON p.processo_id = e.processo_id
WHERE e.na_caixa IS TRUE
  AND e.id_documento_parecer IS NOT NULL
  AND e.parecer_assinado IS NOT TRUE
ORDER BY e.parecer_criado_em ASC NULLS LAST, e.processo_id ASC
LIMIT %s;
