-- 014: parecer, bloco e assinatura no espelho da caixa; rodadas da pipeline com tempo por etapa.
--
-- Reunião de 30/11 (MVP): o gestor precisa ver, por processo, quando o parecer foi criado, em que bloco está, há quantos
-- dias espera assinatura e se já foi assinado; e o tempo médio por documento e por lote. Hoje isso só existe solto nos
-- `detalhes` do evento HOMOLOGADO (e a pipeline nem cria bloco). Esta migração dá lugar fixo a esses dados.
--
--   caixa_espelho   + id_documento_parecer, protocolo_parecer, parecer_criado_em, id_bloco_assinatura, parecer_assinado_em
--                     (quem grava: a pipeline ao criar o parecer/bloco; a rotina diária que confere a assinatura pelo SOAP;
--                     o MCP ao homologar). O upsert do espelho não lista essas colunas, então uma sincronização não as apaga.
--   caixa_status    novos estados PARECER_CRIADO, AGUARDANDO_ASSINATURA (substitui ENVIADO_PARA_ASSINATURA) e ASSINADO;
--                     + colunas no fim, inclusive dias_pendente_assinatura.
--   vw_metricas_triagem_looker  + as mesmas colunas no fim.
--   caixa.execucoes_pipeline  uma linha por rodada da pipeline (limite, processados, erros, tempo por etapa).
--
-- Compatível com o que já está gravado: um HOMOLOGADO completo sem colunas novas no espelho ainda conta (com `id_bloco`
-- nos detalhes = aguardando assinatura; sem = parecer criado). Estritamente aditiva e idempotente (pode rodar de novo).
-- Privilégios: a tabela nova recebe os mesmos papéis que já têm acesso a caixa.caixa_espelho (ver o fim da seção 2);
-- as colunas novas do espelho e das views herdam os GRANTs que as tabelas e views já têm.

-- 1. Parecer, bloco e assinatura no espelho. -----------------------------------------------------------------------
ALTER TABLE caixa.caixa_espelho
    ADD COLUMN IF NOT EXISTS id_documento_parecer VARCHAR(32),     -- id do documento do parecer no SEI
    ADD COLUMN IF NOT EXISTS protocolo_parecer    VARCHAR(32),     -- número formatado do parecer (o que aparece na árvore)
    ADD COLUMN IF NOT EXISTS parecer_criado_em    TIMESTAMPTZ,     -- quando o parecer foi criado no SEI
    ADD COLUMN IF NOT EXISTS id_bloco_assinatura  VARCHAR(32),     -- bloco de assinatura em que o parecer foi incluído
    ADD COLUMN IF NOT EXISTS parecer_assinado_em  TIMESTAMPTZ;     -- quando a assinatura foi VISTA (não a hora exata dela)

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint
                   WHERE conrelid = 'caixa.caixa_espelho'::regclass AND conname = 'caixa_espelho_parecer_coerente') THEN
        -- bloco e data de criação só fazem sentido com o documento do parecer
        ALTER TABLE caixa.caixa_espelho ADD CONSTRAINT caixa_espelho_parecer_coerente
            CHECK (id_documento_parecer IS NOT NULL OR (id_bloco_assinatura IS NULL AND parecer_criado_em IS NULL));
    END IF;
END
$$;

-- A fila do gestor "esperando assinatura" sai daqui sem varrer o espelho todo.
CREATE INDEX IF NOT EXISTS caixa_espelho_pend_assinatura_idx
    ON caixa.caixa_espelho (parecer_criado_em)
    WHERE na_caixa AND id_documento_parecer IS NOT NULL AND parecer_assinado IS NOT TRUE;

-- 2. Rodadas da pipeline. ------------------------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS caixa.execucoes_pipeline (
    execucao_id       UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    flow_run_id       VARCHAR(64),                                 -- id da execução no Prefect, para cruzar com o log
    estado            VARCHAR(12) NOT NULL DEFAULT 'EM_ANDAMENTO'
                      CHECK (estado IN ('EM_ANDAMENTO', 'CONCLUIDA', 'ERRO', 'INTERROMPIDA')),
    limite            INTEGER CHECK (limite >= 0),                 -- quantos processos a rodada podia pegar
    processados       INTEGER NOT NULL DEFAULT 0 CHECK (processados >= 0),
    erros             INTEGER NOT NULL DEFAULT 0 CHECK (erros >= 0),
    -- Soma dos segundos por etapa na rodada, ex.: {"download": 812.4, "ia": 2310.0, "atribuicao": 95.2,
    -- "parecer": 640.8, "marcador": 210.5, "bloco": 33.1}. Média por documento = valor / processados.
    tempos_por_etapa  JSONB NOT NULL DEFAULT '{}'::jsonb CHECK (jsonb_typeof(tempos_por_etapa) = 'object'),
    erro              TEXT,                                        -- só código e contagem; nunca dado de processo
    iniciado_em       TIMESTAMPTZ NOT NULL DEFAULT now(),
    concluido_em      TIMESTAMPTZ,
    CONSTRAINT execucoes_pipeline_fim_coerente CHECK (estado = 'EM_ANDAMENTO' OR concluido_em IS NOT NULL)
);

CREATE INDEX IF NOT EXISTS execucoes_pipeline_recentes_idx ON caixa.execucoes_pipeline (iniciado_em DESC);

-- Quem já grava no espelho (a pipeline, seja qual for o nome do papel dela) também grava as rodadas; quem só lê o
-- espelho só lê as rodadas. Copia os GRANTs explícitos de caixa.caixa_espelho, então não depende do nome do papel.
DO $$
DECLARE
    papel TEXT;
BEGIN
    FOR papel IN
        SELECT DISTINCT grantee FROM information_schema.role_table_grants
        WHERE table_schema = 'caixa' AND table_name = 'caixa_espelho' AND privilege_type = 'INSERT'
          AND grantee NOT IN ('PUBLIC', current_user)
    LOOP
        EXECUTE format('GRANT SELECT, INSERT, UPDATE ON caixa.execucoes_pipeline TO %I', papel);
    END LOOP;
    FOR papel IN
        SELECT DISTINCT grantee FROM information_schema.role_table_grants
        WHERE table_schema = 'caixa' AND table_name = 'caixa_espelho' AND privilege_type = 'SELECT'
          AND grantee NOT IN ('PUBLIC', current_user)
    LOOP
        EXECUTE format('GRANT SELECT ON caixa.execucoes_pipeline TO %I', papel);
    END LOOP;
END
$$;

-- 3. Status. Mesmas colunas da 012 na mesma ordem, novas no fim (CREATE OR REPLACE mantém GRANTs e dependentes). ------
--    A ordem do CASE é a precedência. Assinado-e-tramitado cai em ENCAMINHADO (saiu da caixa: o resto não importa).
CREATE OR REPLACE VIEW caixa.caixa_status AS
SELECT
    p.processo_id,
    p.numero_processo_sei,
    p.data_autuacao,
    CASE
        WHEN pa.predicao_id IS NULL AND f.status = 'ERRO_PROCESSAMENTO' THEN 'ERRO_TRIAGEM'
        WHEN pa.predicao_id IS NULL                                     THEN 'NA_FILA_TRIAGEM'
        WHEN e.na_caixa IS FALSE                                        THEN 'ENCAMINHADO'
        WHEN e.parecer_assinado IS TRUE                                 THEN 'ASSINADO'
        WHEN e.id_bloco_assinatura IS NOT NULL
          OR h.detalhes->>'id_bloco' IS NOT NULL                        THEN 'AGUARDANDO_ASSINATURA'
        WHEN e.id_documento_parecer IS NOT NULL
          OR h.processo_id IS NOT NULL                                  THEN 'PARECER_CRIADO'
        WHEN r.processo_id IS NOT NULL                                  THEN 'REVISADO'
        WHEN e.responsavel_login IS NULL                                THEN 'PRONTO_PARA_DISTRIBUIR'
        ELSE 'AGUARDANDO_JARISTA'
    END AS status,
    pa.faixa_operacional,
    e.na_caixa,
    e.responsavel_login,
    e.responsavel_nome,
    e.marcador_nome,
    e.parecer_assinado,
    e.observado_em,
    e.origem,
    e.atualizado_em,
    -- novas (014): o espelho manda; o evento HOMOLOGADO cobre o que foi gravado antes desta migração
    COALESCE(e.id_documento_parecer::text, h.detalhes->>'id_documento_parecer', h.detalhes->>'id_documento')
        AS id_documento_parecer,
    COALESCE(e.protocolo_parecer::text, h.detalhes->>'protocolo_parecer') AS protocolo_parecer,
    COALESCE(e.id_bloco_assinatura::text, h.detalhes->>'id_bloco') AS id_bloco_assinatura,
    COALESCE(e.parecer_criado_em, h.criado_em) AS parecer_criado_em,
    e.parecer_assinado_em,
    -- dias corridos (fuso de Brasília) desde a criação do parecer, enquanto não assinado e ainda na caixa
    CASE
        WHEN e.na_caixa IS FALSE OR e.parecer_assinado IS TRUE THEN NULL
        WHEN COALESCE(e.parecer_criado_em, h.criado_em) IS NULL THEN NULL
        ELSE (now() AT TIME ZONE 'America/Sao_Paulo')::date
           - (COALESCE(e.parecer_criado_em, h.criado_em) AT TIME ZONE 'America/Sao_Paulo')::date
    END AS dias_pendente_assinatura
FROM processos_administrativos p
LEFT JOIN predicao_atual pa ON pa.processo_id = p.processo_id
LEFT JOIN LATERAL (                        -- a fila não impõe 1:1: vale a linha mais recente
    SELECT status FROM fila_trabalho ft
    WHERE ft.processo_id = p.processo_id
    ORDER BY ft.atualizado_em DESC, ft.fila_id DESC LIMIT 1
) f ON TRUE
LEFT JOIN caixa.caixa_espelho e ON e.processo_id = p.processo_id
LEFT JOIN LATERAL (
    SELECT processo_id FROM revisoes rv WHERE rv.processo_id = p.processo_id LIMIT 1
) r ON TRUE
LEFT JOIN LATERAL (                        -- a homologação completa mais recente (MCP ou pipeline)
    SELECT ev.processo_id, ev.detalhes, ev.criado_em FROM eventos ev
    WHERE ev.processo_id = p.processo_id AND ev.tipo = 'HOMOLOGADO' AND ev.detalhes->>'estado' = 'completo'
    ORDER BY ev.criado_em DESC, ev.evento_id DESC LIMIT 1
) h ON TRUE;

-- 4. View do Looker: mesmas colunas da 013, novas no fim. id_documento_parecer passa a preferir o espelho. ------------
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
    cs.id_documento_parecer,
    hm.criado_em AS homologado_em,
    -- novas (014)
    cs.protocolo_parecer,
    cs.id_bloco_assinatura,
    cs.parecer_criado_em,
    cs.parecer_assinado_em,
    cs.dias_pendente_assinatura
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
