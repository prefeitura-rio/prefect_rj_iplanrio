-- 015: observabilidade individual de erros da pipeline e backfill idempotente de pareceres pré-014.
--
-- Motivação (auditoria da rodada de 800 processos em 01-02/12/2026):
-- 1. Backfill de `caixa.caixa_espelho`:
--    Antes da Migração 014, a pipeline gravava o ID/protocolo do parecer apenas no JSONB `detalhes`
--    do evento `HOMOLOGADO` em `public.eventos`. Por isso, 63 registros antigos (`ESCRITA_PIPELINE`)
--    ficaram com `id_documento_parecer IS NULL` no espelho, embora o parecer exista no SEI e no
--    evento `HOMOLOGADO`. Este backfill copia esses campos apenas onde ainda estão nulos (`IS NULL`),
--    preservando 100% dos registros novos e respeitando a constraint `caixa_espelho_parecer_coerente`.
--
-- 2. Tabela `caixa.execucoes_pipeline_erros`:
--    A tabela `caixa.execucoes_pipeline` (014) guarda apenas o contador agregado `erros` e um texto
--    curto `erro` por rodada. Quando um lote falha em processos individuais (ex.: HTTP 504 na Etapa 1
--    ou erro de pré-checagem), não havia trilha estruturada por processo/etapa no banco para auditoria
--    quando o log do terminal não ficava salvo.
--    Esta tabela registra 1 linha por erro individual da pipeline sem poluir `public.eventos` (que
--    pertence ao domínio operacional compartilhado com o MCP) e sem armazenar conteúdo textual/PII
--    de processos — apenas códigos, etapa, motivo, status HTTP e mensagem técnica sanitizada.
--
-- Estritamente aditiva e idempotente (pode ser executada novamente com segurança).
-- NÃO trata de privilégios. Para a infra aplicar (staging/prod; em dev o dono do schema já possui):
--   GRANT SELECT, INSERT ON caixa.execucoes_pipeline_erros TO pipeline;
--   GRANT SELECT ON caixa.execucoes_pipeline_erros TO mcp;

-- 1. Backfill idempotente de pareceres pré-Migração 014 no espelho da caixa. -----------------------------------------
UPDATE caixa.caixa_espelho AS e
SET id_documento_parecer = src.id_doc,
    protocolo_parecer    = COALESCE(e.protocolo_parecer, src.proto_doc),
    parecer_criado_em    = COALESCE(e.parecer_criado_em, src.criado_em),
    parecer_assinado     = COALESCE(e.parecer_assinado, FALSE),
    atualizado_em        = CURRENT_TIMESTAMP
FROM (
    SELECT DISTINCT ON (ev.processo_id)
        ev.processo_id,
        LEFT(
            COALESCE(
                NULLIF(btrim(ev.detalhes->>'id_documento_parecer'), ''),
                NULLIF(btrim(ev.detalhes->>'id_documento'), '')
            ),
            32
        ) AS id_doc,
        LEFT(
            COALESCE(
                NULLIF(btrim(ev.detalhes->>'protocolo_parecer'), ''),
                NULLIF(btrim(ev.detalhes->>'protocolo_documento'), '')
            ),
            32
        ) AS proto_doc,
        ev.criado_em
    FROM public.eventos ev
    WHERE ev.tipo = 'HOMOLOGADO'
      AND COALESCE(
          NULLIF(btrim(ev.detalhes->>'id_documento_parecer'), ''),
          NULLIF(btrim(ev.detalhes->>'id_documento'), '')
      ) IS NOT NULL
    ORDER BY
        ev.processo_id,
        (ev.detalhes->>'estado' = 'completo') DESC,
        ev.criado_em DESC,
        ev.evento_id DESC
) AS src
WHERE e.processo_id = src.processo_id
  AND e.id_documento_parecer IS NULL;

-- 2. Trilha estruturada de erros individuais por execução e etapa da pipeline. ---------------------------------------
CREATE TABLE IF NOT EXISTS caixa.execucoes_pipeline_erros (
    erro_id        UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    execucao_id    UUID REFERENCES caixa.execucoes_pipeline (execucao_id) ON DELETE CASCADE,
    processo_id    UUID REFERENCES public.processos_administrativos (processo_id),
    jarista_login  VARCHAR(64),                                       -- login destino quando já havia sido alocado
    status         VARCHAR(24) NOT NULL
                   CHECK (status IN ('ERRO_EXECUCAO', 'FALHA_PARCIAL', 'ERRO_CONFIGURACAO')),
    etapa_falha    VARCHAR(32) NOT NULL,                              -- pre_checagem | atribuicao | parecer | marcador | configuracao
    motivo         VARCHAR(64) NOT NULL,                              -- ex.: falha_atribuicao, falha_consulta_sei, falha_criacao_parecer
    codigo_http    INTEGER CHECK (codigo_http IS NULL OR (codigo_http >= 100 AND codigo_http <= 599)),
    tentativas     INTEGER NOT NULL DEFAULT 1 CHECK (tentativas >= 1),
    erro_resumo    TEXT,                                              -- mensagem técnica sanitizada (sem credenciais/PII, <= 400 chars)
    ocorrido_em    TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Permite auditar rapidamente o breakdown de erros de uma rodada por etapa e motivo.
CREATE INDEX IF NOT EXISTS execucoes_pipeline_erros_exec_idx
    ON caixa.execucoes_pipeline_erros (execucao_id, etapa_falha, motivo);

-- Permite consultar o histórico recente de falhas técnicas de um processo específico.
CREATE INDEX IF NOT EXISTS execucoes_pipeline_erros_proc_idx
    ON caixa.execucoes_pipeline_erros (processo_id, ocorrido_em DESC);
