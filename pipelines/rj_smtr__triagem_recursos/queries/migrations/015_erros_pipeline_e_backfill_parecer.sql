-- 015: observabilidade individual de erros da pipeline e backfill idempotente de pareceres pré-014.
--
-- Motivação (auditoria da rodada de 800 processos em 01-02/12/2026):
-- 1. Backfill de `caixa.caixa_espelho`:
--    Antes da Migração 014, a pipeline gravava o ID/protocolo do parecer apenas no JSONB `detalhes`
--    do evento `HOMOLOGADO` em `public.eventos`. Por isso, 63 registros antigos (`ESCRITA_PIPELINE`)
--    ficaram com `id_documento_parecer IS NULL` no espelho, embora o parecer exista no SEI e no
--    evento `HOMOLOGADO`. Este backfill copia esses campos apenas onde ainda estão nulos (`IS NULL`),
--    preservando 100% dos registros novos, sem alterar `parecer_assinado` (NULL = não conferido) nem
--    `atualizado_em` (data da última sincronização com o SEI), respeitando `caixa_espelho_parecer_coerente`.
--
-- 2. Tabela `caixa.execucoes_pipeline_erros`:
--    A tabela `caixa.execucoes_pipeline` (014) guarda apenas o contador agregado `erros` e um texto
--    curto `erro` por rodada. Esta tabela registra 1 linha por erro individual da pipeline sem poluir
--    `public.eventos` e sem armazenar conteúdo textual/PII de processos — apenas códigos, etapa,
--    motivo, status HTTP e mensagem técnica sanitizada (<= 400 chars).
--
-- Estritamente aditiva e idempotente (pode ser executada novamente com segurança).
-- Privilégios: a tabela nova recebe os mesmos papéis que já têm acesso a caixa.caixa_espelho
-- (SELECT e INSERT para quem grava no espelho; SELECT para quem só lê).

-- 1. Backfill idempotente de pareceres pré-Migração 014 no espelho da caixa. -----------------------------------------
UPDATE caixa.caixa_espelho AS e
SET id_documento_parecer = src.id_doc,
    protocolo_parecer    = COALESCE(e.protocolo_parecer, src.proto_doc),
    parecer_criado_em    = COALESCE(e.parecer_criado_em, src.criado_em)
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
    erro_resumo    TEXT CHECK (length(erro_resumo) <= 400),           -- mensagem técnica sanitizada (sem credenciais/PII)
    ocorrido_em    TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Garante a constraint mesmo se a tabela já tiver sido criada antes sem o limite de tamanho.
DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM pg_constraint
        WHERE conrelid = 'caixa.execucoes_pipeline_erros'::regclass
          AND conname = 'execucoes_pipeline_erros_erro_resumo_check'
    ) THEN
        ALTER TABLE caixa.execucoes_pipeline_erros
            ADD CONSTRAINT execucoes_pipeline_erros_erro_resumo_check
            CHECK (length(erro_resumo) <= 400);
    END IF;
END
$$;

-- Permite auditar rapidamente o breakdown de erros de uma rodada por etapa e motivo.
CREATE INDEX IF NOT EXISTS execucoes_pipeline_erros_exec_idx
    ON caixa.execucoes_pipeline_erros (execucao_id, etapa_falha, motivo);

-- Permite consultar o histórico recente de falhas técnicas de um processo específico.
CREATE INDEX IF NOT EXISTS execucoes_pipeline_erros_proc_idx
    ON caixa.execucoes_pipeline_erros (processo_id, ocorrido_em DESC);

-- Copia os GRANTs explícitos de caixa.caixa_espelho: SELECT e INSERT para quem grava; SELECT para quem só lê.
DO $$
DECLARE
    papel TEXT;
BEGIN
    FOR papel IN
        SELECT DISTINCT grantee FROM information_schema.role_table_grants
        WHERE table_schema = 'caixa' AND table_name = 'caixa_espelho' AND privilege_type = 'INSERT'
          AND grantee NOT IN ('PUBLIC', current_user)
    LOOP
        EXECUTE format('GRANT SELECT, INSERT ON caixa.execucoes_pipeline_erros TO %I', papel);
    END LOOP;
    FOR papel IN
        SELECT DISTINCT grantee FROM information_schema.role_table_grants
        WHERE table_schema = 'caixa' AND table_name = 'caixa_espelho' AND privilege_type = 'SELECT'
          AND grantee NOT IN ('PUBLIC', current_user)
    LOOP
        EXECUTE format('GRANT SELECT ON caixa.execucoes_pipeline_erros TO %I', papel);
    END LOOP;
END
$$;