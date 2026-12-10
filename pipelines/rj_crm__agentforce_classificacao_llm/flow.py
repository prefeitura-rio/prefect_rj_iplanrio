# -*- coding: utf-8 -*-
"""
Flow diário — Classificação inicial por LLM das sessões do Agentforce (WhatsApp).

Extrai sessões dos últimos LOOKBACK_DAYS dias ainda não classificadas (dois filtros: um
pré-filtro barato por llm.classificacao_datahora na fonte, mais o anti-join de sempre
contra a tabela destino como garantia final — ver queries/extract_sessoes.sql), classifica
via Bifrost/Gemini (ou por regra, quando é resposta atrasada a botão) — prompt principal
e, nas sessões relevantes, os prompts de macrotema e secretaria (taxonomias nas
tabelas taxonomia_macrotemas e taxonomia_secretarias) —, aplica o catálogo
de regras de tema e grava em rj-crm-registry.brutos_salesforce.ai_agent_session_classificacao
via tmp + MERGE (idempotente, upsert por id_sessao).

Portado de clustering/classificacao_inicial.ipynb — ver constants.py para os parâmetros
e docstrings dos módulos em tasks/ para o detalhe de cada etapa.

Consumo: outras pipelines/dashboards fazem LEFT JOIN nessa tabela filtrando o último mês
(margem de segurança bem acima da janela de 14 dias desta extração).

Tema e motivo: regras do catálogo propõem, o juiz (tasks/juiz.py) confirma cada candidato
— ver tasks/taxonomia.py::aplica_taxonomia.

Parâmetro recalcula_taxonomia=True: modo alternativo, não roda a classificação normal
acima — reavalia só tema/motivo contra o catálogo de regras atual (o juiz só julga os
candidatos sem julgamento reaproveitável; nenhuma outra coluna é tocada) via MERGE
parcial na tabela destino, e dispara o full
refresh do ramo Salesforce da chatbot no dbt pra chegar ao struct `llm` de todas as
sessões. Usar quando a taxonomia mudar e as sessões já classificadas precisarem refletir
isso — ver tasks/taxonomia.py.
"""

from __future__ import annotations

import os

import pandas as pd
from iplanrio.pipelines_utils.prefect import rename_current_flow_run_task
from prefect import flow

from pipelines.rj_crm__agentforce_classificacao_llm.constants import ClassificacaoConstants as C
from pipelines.rj_crm__agentforce_classificacao_llm.tasks.classify import (
    classifica_sessoes,
    monta_dataframe_final,
    monta_prompts,
)
from pipelines.rj_crm__agentforce_classificacao_llm.tasks.extract import extrai_sessoes_nao_classificadas
from pipelines.rj_crm__agentforce_classificacao_llm.tasks.juiz import ConfigJuiz
from pipelines.rj_crm__agentforce_classificacao_llm.tasks.load import (
    carrega_classificacoes,
    ensure_destino_table,
)
from pipelines.rj_crm__agentforce_classificacao_llm.tasks.notify import notify_falha_flow, notify_resumo
from pipelines.rj_crm__agentforce_classificacao_llm.tasks.roteamento import carrega_taxonomia_roteamento
from pipelines.rj_crm__agentforce_classificacao_llm.tasks.taxonomia import (
    COLUNA_SESSAO_POR_AGRUPAMENTO,
    aplica_taxonomia,
    atualiza_tema_motivo,
    carrega_catalogo_regras,
    dispara_full_refresh_chatbot,
    extrai_sessoes_para_recalculo_taxonomia,
)


@flow(log_prints=True, on_failure=[notify_falha_flow])
def rj_crm__agentforce_classificacao_llm(
    project_id: str = C.BQ_PROJECT_ID.value,
    dest_dataset_id: str = C.DEST_DATASET_ID.value,
    dest_table_id: str = C.DEST_TABLE_ID.value,
    dest_tmp_table_id: str = C.DEST_TMP_TABLE_ID.value,
    taxonomia_regras_table_id: str = C.TAXONOMIA_REGRAS_TABLE_ID.value,
    taxonomia_macrotemas_table_id: str = C.TAXONOMIA_MACROTEMAS_TABLE_ID.value,
    taxonomia_secretarias_table_id: str = C.TAXONOMIA_SECRETARIAS_TABLE_ID.value,
    taxonomia_agrupamento_tipo: str = C.TAXONOMIA_AGRUPAMENTO_TIPO.value,
    source_table: str = C.SOURCE_TABLE.value,
    lookback_days: int = C.LOOKBACK_DAYS.value,
    bifrost_base_url: str = C.BIFROST_BASE_URL.value,
    bifrost_model: str = C.BIFROST_MODEL.value,
    juiz_model: str = C.JUIZ_MODELO.value,
    max_workers: int = C.MAX_WORKERS.value,
    juiz_max_workers: int = C.JUIZ_MAX_WORKERS.value,
    max_tentativas_llm: int = C.MAX_TENTATIVAS_LLM.value,
    espera_inicial_segundos: int = C.ESPERA_INICIAL_SEGUNDOS.value,
    tamanho_lote_carga: int = C.TAMANHO_LOTE_CARGA.value,
    dbt_deployment_name: str = C.DBT_DEPLOYMENT_NAME.value,
    dbt_full_refresh_select: str = C.DBT_FULL_REFRESH_SELECT.value,
    recalcula_taxonomia: bool = False,
) -> None:
    destino_full_table_id = f"{project_id}.{dest_dataset_id}.{dest_table_id}"

    # BF_KEY nos dois modos: a classificação e o juiz de tema/motivo (que também roda no
    # recálculo) chamam o Bifrost.
    bf_key = os.environ.get("BF_KEY")
    if not bf_key:
        raise ValueError(
            "BF_KEY não encontrada nas variáveis de ambiente — adicionar ao secret do work pool "
            "(mesmo secretName usado por rj_crm__salesforce_datacloud)."
        )
    cfg_juiz = ConfigJuiz(
        bf_key=bf_key,
        base_url=bifrost_base_url,
        modelo=juiz_model,
        prompt_versao=C.JUIZ_PROMPT_VERSAO.value,
        tamanho_lote=C.JUIZ_TAMANHO_LOTE.value,
        thinking_budget=C.JUIZ_THINKING_BUDGET.value,
        max_output_tokens=C.JUIZ_MAX_OUTPUT_TOKENS.value,
        tentativas_json=C.JUIZ_TENTATIVAS_JSON.value,
        max_workers=juiz_max_workers,
        max_tentativas=max_tentativas_llm,
        espera_inicial=espera_inicial_segundos,
        modelos_reaproveitaveis=C.JUIZ_MODELOS_REAPROVEITAVEIS.value,
    )

    # Modo alternativo do flow: a taxonomia (catálogo de regras) mudou e as sessões já
    # classificadas precisam refletir isso em tema/motivo — sem rechamar a classificação
    # principal e sem sobrescrever nenhuma outra coluna (classificacao, resumo, motivo
    # etc. ficam intactos). Relê o que já está na tabela destino, reavalia as regras,
    # julga só os candidatos sem julgamento reaproveitável, grava via MERGE parcial e
    # dispara o full refresh do dbt (ver docstrings em tasks/taxonomia.py).
    if recalcula_taxonomia:
        rename_current_flow_run_task(new_name=f"recalcula_taxonomia_{dest_dataset_id}_{dest_table_id}")

        df_sessoes_relevantes = extrai_sessoes_para_recalculo_taxonomia(
            project_id=project_id, dataset_id=dest_dataset_id, table_id=dest_table_id
        )
        df_regras_tema = carrega_catalogo_regras(
            project_id=project_id,
            dataset_id=dest_dataset_id,
            table_id=taxonomia_regras_table_id,
            etapa=C.TAXONOMIA_ETAPA_TEMA.value,
            agrupamento_tipo=taxonomia_agrupamento_tipo,
        )
        df_regras_motivo = carrega_catalogo_regras(
            project_id=project_id,
            dataset_id=dest_dataset_id,
            table_id=taxonomia_regras_table_id,
            etapa=C.TAXONOMIA_ETAPA_MOTIVO.value,
            agrupamento_tipo=taxonomia_agrupamento_tipo,
        )
        # Um agrupamento (macrotema) por vez: julga e já grava (MERGE parcial) antes do
        # próximo. Uma falha no meio perde só o agrupamento em andamento — os gravados são
        # reaproveitados na próxima tentativa — e o andamento aparece no log e no BQ.
        # Regras e motivos são sempre do agrupamento da sessão, então separar não muda o
        # resultado. Sessão sem agrupamento (NULL) também é gravada: fica sem tema/motivo.
        coluna_agrupamento = COLUNA_SESSAO_POR_AGRUPAMENTO[taxonomia_agrupamento_tipo]
        grupos = list(df_sessoes_relevantes.groupby(coluna_agrupamento, dropna=False, sort=False))
        linhas_aux = 0
        for n_grupo, (agrupamento, df_grupo) in enumerate(grupos, start=1):
            print(f"[FLOW] Recálculo {n_grupo}/{len(grupos)}: '{agrupamento}' ({len(df_grupo)} sessão(ões)).")
            df_tema = aplica_taxonomia(
                df_final=df_grupo.reset_index(drop=True),
                df_regras_tema=df_regras_tema,
                df_regras_motivo=df_regras_motivo,
                cfg_juiz=cfg_juiz,
                reaproveita_julgamentos=True,
            )
            linhas_aux += atualiza_tema_motivo(
                df_tema=df_tema,
                project_id=project_id,
                dataset_id=dest_dataset_id,
                table_id=dest_table_id,
                tmp_table_id=dest_tmp_table_id,
            )
        dispara_full_refresh_chatbot(
            deployment_name=dbt_deployment_name,
            select=dbt_full_refresh_select,
            github_repo=C.DBT_GITHUB_REPO.value,
            bigquery_project=C.DBT_BIGQUERY_PROJECT.value,
        )
        print(
            f"[FLOW] Recálculo de taxonomia concluído: {linhas_aux} linha(s) na tabela de classificação, "
            f"full refresh do dbt ('{dbt_full_refresh_select}') completo."
        )
        return

    rename_current_flow_run_task(new_name=f"classificacao_llm_{dest_dataset_id}_{dest_table_id}")

    # Não precisa de try/except aqui: on_failure=[notify_falha_flow] no decorator acima já
    # notifica o Discord em qualquer exceção não tratada, e o flow run continua marcado
    # como falho no Prefect (mesmo padrão de rj_crm__disparo_template/flow.py).

    # 1. Garante que a tabela destino existe (idempotente) — precisa rodar antes da
    #    extração (etapa 2 faz anti-join contra ela) e da carga (etapa 7).
    ensure_destino_table(
        project_id=project_id,
        dataset_id=dest_dataset_id,
        table_id=dest_table_id,
        tmp_table_id=dest_tmp_table_id,
    )

    #    Taxonomias dos prompts de roteamento, lidas logo no começo: tabela vazia ou com
    #    versões misturadas falha o flow antes de qualquer chamada paga à LLM.
    taxonomia_roteamento = carrega_taxonomia_roteamento(
        project_id=project_id,
        dataset_id=dest_dataset_id,
        macrotemas_table_id=taxonomia_macrotemas_table_id,
        secretarias_table_id=taxonomia_secretarias_table_id,
    )

    # 2. Extrai sessões pendentes (janela fixa + pré-filtro por llm.classificacao_datahora
    #    + anti-join final contra o destino), já com o HSM ligado pelo dbt
    df_sessoes = extrai_sessoes_nao_classificadas(
        project_id=project_id,
        source_table=source_table,
        destino_full_table_id=destino_full_table_id,
        lookback_days=lookback_days,
    )
    n_extraidas = len(df_sessoes)

    if n_extraidas == 0:
        print("[FLOW] Nenhuma sessão pendente — nada a classificar hoje.")
        notify_resumo(n_extraidas=0, n_pre_classificadas=0, n_classificadas_llm=0, n_falhas=0, linhas_carregadas=0)
        return

    # 3. Monta os prompts (com_hsm / sem_hsm) e separa as pré-classificadas por regra
    df_prompts, df_pre_classificadas = monta_prompts(df_sessoes)

    # 4. Catálogo de regras de tema/motivo — carregado antes da classificação porque
    #    tanto o passo 5 (pré-classificadas) quanto o passo 6 (LLM, lote a lote)
    #    precisam dele. Catálogo ausente ou sem regra pra secretaria/tema da sessão:
    #    tema_nome/tema_motivo ficam vazios, não bloqueia nada — ver aplica_taxonomia
    #    (motivo só é aplicado dentro do tema ao qual pertence, via categoria_pai).
    df_regras_tema = carrega_catalogo_regras(
        project_id=project_id,
        dataset_id=dest_dataset_id,
        table_id=taxonomia_regras_table_id,
        etapa=C.TAXONOMIA_ETAPA_TEMA.value,
        agrupamento_tipo=taxonomia_agrupamento_tipo,
    )
    df_regras_motivo = carrega_catalogo_regras(
        project_id=project_id,
        dataset_id=dest_dataset_id,
        table_id=taxonomia_regras_table_id,
        etapa=C.TAXONOMIA_ETAPA_MOTIVO.value,
        agrupamento_tipo=taxonomia_agrupamento_tipo,
    )

    # 5. Sessões decididas por regra (resposta_atrasada_btn) já são conhecidas sem
    #    nenhuma chamada de LLM — carrega elas de uma vez, imediatamente, sem esperar a
    #    classificação (que pode levar dezenas de minutos) terminar.
    df_pre_final = monta_dataframe_final(
        df_classificadas=pd.DataFrame(),
        df_pre_classificadas=df_pre_classificadas,
        classificacao_resposta_atrasada=C.CLASSIFICACAO_RESPOSTA_ATRASADA_BTN.value,
        justificativa_resposta_atrasada=C.JUSTIFICATIVA_RESPOSTA_ATRASADA_BTN.value,
        prompt_versao=C.PROMPT_VERSAO.value,
    )
    df_pre_final = aplica_taxonomia(
        df_final=df_pre_final, df_regras_tema=df_regras_tema, df_regras_motivo=df_regras_motivo, cfg_juiz=cfg_juiz
    )
    linhas_pre = carrega_classificacoes(
        df_final=df_pre_final,
        project_id=project_id,
        dataset_id=dest_dataset_id,
        table_id=dest_table_id,
        tmp_table_id=dest_tmp_table_id,
    )

    # 6. Classifica via LLM e já carrega no BigQuery em lotes de tamanho_lote_carga
    #    sessões (tmp + MERGE por lote, dentro da própria task — ver docstring de
    #    classifica_sessoes) — não espera as ~6mil sessões todas terminarem pra
    #    escrever: um crash no meio perde só o lote parcial, não o run inteiro.
    n_classificadas_llm, n_falhas, linhas_llm = classifica_sessoes(
        df_prompts=df_prompts,
        bf_key=bf_key,
        base_url=bifrost_base_url,
        model=bifrost_model,
        max_workers=max_workers,
        max_tentativas=max_tentativas_llm,
        espera_inicial=espera_inicial_segundos,
        classificacao_sem_hsm=C.CLASSIFICACAO_SEM_HSM_ASSOCIADO.value,
        df_regras_tema=df_regras_tema,
        df_regras_motivo=df_regras_motivo,
        cfg_juiz=cfg_juiz,
        classificacao_resposta_atrasada=C.CLASSIFICACAO_RESPOSTA_ATRASADA_BTN.value,
        justificativa_resposta_atrasada=C.JUSTIFICATIVA_RESPOSTA_ATRASADA_BTN.value,
        prompt_versao=C.PROMPT_VERSAO.value,
        taxonomia=taxonomia_roteamento,
        project_id=project_id,
        dataset_id=dest_dataset_id,
        table_id=dest_table_id,
        tmp_table_id=dest_tmp_table_id,
        tamanho_lote=tamanho_lote_carga,
    )

    notify_resumo(
        n_extraidas=n_extraidas,
        n_pre_classificadas=len(df_pre_classificadas),
        n_classificadas_llm=n_classificadas_llm,
        n_falhas=n_falhas,
        linhas_carregadas=linhas_pre + linhas_llm,
    )

    print("[FLOW] Concluído.")
