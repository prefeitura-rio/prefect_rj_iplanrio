-- 013: suporte às ações da pipeline no SEI (distribuição, marcadores, pareceres e métricas Looker).
--
-- Compatível com as migrações 001–012 de `mcp-triagem-smtr/db/migrations/`.
-- Esta migração é estritamente aditiva e idempotente; NÃO trata de privilégios (GRANTs).
--
-- Privilégios necessários no Cloud SQL para o papel `pipeline` (aplicar pela infra):
--   GRANT USAGE ON SCHEMA caixa TO pipeline;
--   GRANT SELECT ON public.papeis, public.predicao_atual, public.revisoes TO pipeline;
--   GRANT SELECT, INSERT ON public.eventos TO pipeline;
--   GRANT SELECT, INSERT, UPDATE ON caixa.caixa_espelho, caixa.sincronizacoes TO pipeline;
--   GRANT SELECT, INSERT ON caixa.caixa_resumo TO pipeline;
--   GRANT SELECT ON caixa.caixa_status, caixa.vw_metricas_triagem_looker TO pipeline;

-- 1. Número formatado do documento do recurso (necessário para SOAP consultarDocumento).
ALTER TABLE public.processos_administrativos
    ADD COLUMN IF NOT EXISTS protocolo_documento_sei VARCHAR(32);

CREATE INDEX IF NOT EXISTS idx_proc_protocolo_doc_sei
    ON public.processos_administrativos (protocolo_documento_sei);

-- 2. Permite gravar atualizações no espelho da caixa com origem explícita da pipeline.
DO $$
DECLARE
    c record;
BEGIN
    FOR c IN
        SELECT conname
        FROM pg_constraint
        WHERE conrelid = 'caixa.caixa_espelho'::regclass
          AND contype = 'c'
          AND pg_get_constraintdef(oid) LIKE '%ESCRITA_MCP%'
    LOOP
        EXECUTE format('ALTER TABLE caixa.caixa_espelho DROP CONSTRAINT %I', c.conname);
    END LOOP;
END
$$;

ALTER TABLE caixa.caixa_espelho
    ADD CONSTRAINT caixa_espelho_origem_check
    CHECK (origem IN ('SYNC', 'CARONA', 'CONFERENCIA', 'ESCRITA_MCP', 'ESCRITA_PIPELINE'));

-- 3. View analítica consolidada para painéis (Looker Studio / acompanhamento do gestor).
--    Omite propositalmente textos livres (justificativas, citações e fundamentos) para evitar exposição de PII em BI.
CREATE OR REPLACE VIEW caixa.vw_metricas_triagem_looker AS
SELECT
    p.processo_id,
    p.numero_processo_sei,
    p.id_procedimento_sei,
    p.protocolo_documento_sei,
    p.data_autuacao,
    p.origem_lote,
    p.criado_em AS processo_criado_em,
    cs.status AS status_caixa,
    pa.faixa_operacional,
    pa.n1_classe_predita,
    pa.n1_encaminhamento,
    pa.probabilidade_final,
    pa.rota_execucao,
    pa.estagio2_executado,
    pa.custo_real_usd,
    pa.tempo_execucao_s,
    pa.executado_em AS triado_em,
    CASE
        WHEN pa.predicao_id IS NULL THEN NULL
        WHEN pa.faixa_operacional <> 'VERDE'
          OR pa.n1_classe_predita IN ('citran', 'erro_captura_imagem', 'nao_indicacao_condutor')
            THEN TRUE
        ELSE FALSE
    END AS eh_hitl,
    e.na_caixa,
    e.responsavel_login,
    e.responsavel_nome,
    e.marcador_id,
    e.marcador_nome,
    e.parecer_assinado,
    e.origem AS espelho_origem,
    e.observado_em AS espelho_observado_em,
    (rv.revisao_id IS NOT NULL) AS revisado,
    rv.concordou AS concordou_ia,
    rv.classe_final,
    rv.encaminhamento_final,
    rv.criado_em AS revisado_em,
    (hm.evento_id IS NOT NULL) AS homologado_completo,
    hm.detalhes->>'origem' AS homologacao_origem,
    hm.detalhes->>'id_documento' AS id_documento_parecer,
    hm.criado_em AS homologado_em
FROM public.processos_administrativos p
LEFT JOIN public.predicao_atual pa
    ON pa.processo_id = p.processo_id
LEFT JOIN caixa.caixa_status cs
    ON cs.processo_id = p.processo_id
LEFT JOIN caixa.caixa_espelho e
    ON e.processo_id = p.processo_id
LEFT JOIN LATERAL (
    SELECT
        r.revisao_id,
        r.concordou,
        r.classe_final,
        r.encaminhamento_final,
        r.criado_em
    FROM public.revisoes r
    WHERE r.processo_id = p.processo_id
    ORDER BY r.criado_em DESC, r.revisao_id DESC
    LIMIT 1
) rv ON TRUE
LEFT JOIN LATERAL (
    SELECT
        ev.evento_id,
        ev.detalhes,
        ev.criado_em
    FROM public.eventos ev
    WHERE ev.processo_id = p.processo_id
      AND ev.tipo = 'HOMOLOGADO'
      AND ev.detalhes->>'estado' = 'completo'
    ORDER BY ev.criado_em DESC, ev.evento_id DESC
    LIMIT 1
) hm ON TRUE;
