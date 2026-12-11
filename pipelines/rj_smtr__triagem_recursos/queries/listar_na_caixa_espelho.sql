{# Lista processos marcados como na_caixa = TRUE em caixa.caixa_espelho, priorizando
   os que já possuem parecer assinado ou criado (maior probabilidade de tramitação/saída). #}
SELECT
    e.processo_id::text,
    p.numero_processo_sei,
    e.id_procedimento_sei,
    e.id_documento_parecer,
    e.parecer_assinado,
    e.observado_em
FROM $tabela_caixa_espelho e
JOIN $tabela_processos p ON p.processo_id = e.processo_id
WHERE e.na_caixa IS TRUE
ORDER BY
    (e.parecer_assinado IS TRUE) DESC,
    (e.id_documento_parecer IS NOT NULL) DESC,
    e.observado_em ASC,
    e.processo_id ASC
LIMIT %s;
