"""Tarefas atômicas (Tasks) da pipeline de triagem SMTR no Prefect 3.0.

Camada fina de orquestração que delega regras de negócio, persistência transacional,
distribuição justa e execução idempotente de ações no SEI para os módulos em ``helpers/``.
"""

from __future__ import annotations

from typing import Any

from prefect import task
from prefect.cache_policies import NO_CACHE

from pipelines.rj_smtr__triagem_recursos.constants import (
    HIPOTESE_LEGAL_PARECER_PADRAO,
    LIMIAR_ALTA,
    LIMIAR_BAIXA,
    LIMIAR_DISPERSAO_COT_MAX,
    MAX_PAGINAS_PDF,
    NIVEL_ACESSO_PARECER_PADRAO,
    TODAS_HIPOTESES,
    VERSAO_PROMPT_PADRAO,
    VERTEX_LLM_MODEL,
    obter_env,
    resolver_banco_url,
)
from pipelines.rj_smtr__triagem_recursos.helpers.acoes_sei import (
    ConfigAcoesSEI,
    ResultadoExecucaoAcoesSEI,
    carregar_mapa_modelos,
    executar_acoes_plano_sei,
    resolver_classes_auto_parecer,
)
from pipelines.rj_smtr__triagem_recursos.helpers.artifacts import carregar_artefatos_pipeline
from pipelines.rj_smtr__triagem_recursos.helpers.db_repository import (
    buscar_processos_para_triagem_ou_fallback,
    consultar_carga_jaristas,
    listar_falhas_parciais_pipeline,
    listar_jaristas_ativos,
    listar_processos_prontos_para_distribuir,
    persistir_lote_resultados_ia,
)
from pipelines.rj_smtr__triagem_recursos.helpers.distribuicao import (
    CandidatoDistribuicao,
    EstadoCargaJarista,
    PlanoDistribuicao,
    anexar_retomadas_parciais_ao_plano,
    propor_distribuicao_equitativa,
)
from pipelines.rj_smtr__triagem_recursos.helpers.triage import (
    eh_erro_permanente_llm,
    gerar_sumario_lote,
    triar_processo,
)
from prefect_rj_iplanrio.logging import get_logger

logger = get_logger(__name__)


def deve_retentar_triagem_individual(_task: Any, _task_run: Any, state: Any) -> bool:
    """Evita retentativas inúteis em erros permanentes de billing/auth/payload (400/401/402/403) ou timeout."""
    exc = getattr(state, "data", None)
    msg = str(getattr(state, "message", "") or exc or "")
    if eh_erro_permanente_llm(exc) or eh_erro_permanente_llm(msg):
        return False
    cls_nome = type(exc).__name__ if isinstance(exc, BaseException) else ""
    if "Timeout" in cls_nome or "TaskRunTimeoutError" in msg:
        return False
    return not isinstance(exc, (ValueError, FileNotFoundError, RuntimeError))


@task(
    name="carregar_artefatos_referencia",
    cache_policy=NO_CACHE,
    cache_result_in_memory=False,
    persist_result=False,
    retries=2,
    retry_delay_seconds=5,
)
def task_carregar_artefatos_referencia(
    is_local: bool = False,
    arquivo_prompt: str = f"{VERSAO_PROMPT_PADRAO}.txt",
    infisical_secret_path: str | None = None,
) -> dict[str, Any]:
    """Carrega parâmetros de calibração do PostgreSQL (com fallback local apenas se ``is_local=True``)."""
    return carregar_artefatos_pipeline(
        is_local=is_local,
        arquivo_prompt=arquivo_prompt,
        infisical_secret_path=infisical_secret_path,
    )


@task(
    name="buscar_processos_pendentes",
    cache_policy=NO_CACHE,
    cache_result_in_memory=False,
    persist_result=False,
    retries=2,
    retry_delay_seconds=5,
)
def task_buscar_processos_pendentes(  # noqa: PLR0913, PLR0917
    is_local: bool = False,
    fonte_pdf: str = "sei",
    cliente_sei: Any | None = None,
    modo: str = "INCREMENTAL",
    limite: int = 300,
    data_inicio: str | None = None,
    data_fim: str | None = None,
    arquivos_especificos: list[Any] | None = None,
    apenas_nao_atribuidos: bool = True,
    ignorar_com_marcador: bool = True,
    ordem_mais_antigos: bool = True,
    pagina_inicial_sei: int | None = None,
) -> list[dict[str, Any]]:
    """Consulta ou filtra os processos elegíveis para triagem."""
    db_url = resolver_banco_url(is_local)
    return buscar_processos_para_triagem_ou_fallback(
        db_url=db_url,
        is_local=is_local,
        fonte_pdf=fonte_pdf,
        cliente_sei=cliente_sei,
        modo=modo,
        limite=limite,
        data_inicio=data_inicio,
        data_fim=data_fim,
        arquivos_especificos=arquivos_especificos,
        apenas_nao_atribuidos=apenas_nao_atribuidos,
        ignorar_com_marcador=ignorar_com_marcador,
        ordem_mais_antigos=ordem_mais_antigos,
        pagina_inicial_sei=pagina_inicial_sei,
    )


@task(
    name="triar_processo_individual",
    cache_policy=NO_CACHE,
    cache_result_in_memory=False,
    persist_result=False,
    retries=1,
    retry_delay_seconds=5,
    timeout_seconds=240,
    retry_condition_fn=deve_retentar_triagem_individual,
)
def task_triar_processo_individual(  # noqa: PLR0913, PLR0917
    processo: dict[str, Any],
    artefatos: dict[str, Any],
    is_local: bool = False,
    fonte_pdf: str = "sei",
    cliente_sei: Any | None = None,
    limiar_alta: float = LIMIAR_ALTA,
    limiar_baixa: float = LIMIAR_BAIXA,
    limiar_dispersao_max: float = LIMIAR_DISPERSAO_COT_MAX,
    max_paginas: int = MAX_PAGINAS_PDF,
    modelo_llm: str = VERTEX_LLM_MODEL,
    reasoning_effort: str = "medium",
    executar_n2: bool = True,
) -> dict[str, Any]:
    """Executa a triagem individual com inferência determinística e calibração tabular."""
    return triar_processo(
        processo=processo,
        artefatos=artefatos,
        is_local=is_local,
        fonte_pdf=fonte_pdf,
        cliente_sei=cliente_sei,
        limiar_alta=limiar_alta,
        limiar_baixa=limiar_baixa,
        limiar_dispersao_max=limiar_dispersao_max,
        max_paginas=max_paginas,
        modelo_llm=modelo_llm,
        reasoning_effort=reasoning_effort,
        executar_n2=executar_n2,
    )


@task(
    name="persistir_lote_resultados",
    cache_policy=NO_CACHE,
    cache_result_in_memory=False,
    persist_result=False,
    retries=2,
    retry_delay_seconds=5,
)
def task_persistir_lote_resultados(resultados: list[dict[str, Any]], is_local: bool = False) -> None:
    """Persiste as predições e atualiza a fila de trabalho no banco de dados."""
    db_url = resolver_banco_url(is_local)
    try:
        persistir_lote_resultados_ia(db_url, resultados)
    except Exception as exc:
        logger.error("Falha ao persistir lote (%d item(ns)) no banco: %s", len(resultados), exc)
        raise


@task(
    name="sincronizar_referencias_sei",
    cache_policy=NO_CACHE,
    cache_result_in_memory=False,
    persist_result=False,
    retries=2,
    retry_delay_seconds=5,
)
def task_sincronizar_referencias_sei(
    cliente_sei: Any,
    is_local: bool = False,
    jaristas_override: list[str] | None = None,
) -> dict[str, Any]:
    """Lê catálogos de referência da unidade SEI via SOAP (ou fallback REST somente leitura em dry-run)."""
    if getattr(cliente_sei, "soap_habilitado", True):
        usuarios = cliente_sei.listar_usuarios_unidade()
        via = "SOAP"
    else:
        logins_extras: list[str] = []
        if jaristas_override is not None:
            logins_extras = [s.strip() for s in jaristas_override if s and s.strip()]
        else:
            try:
                logins_extras = listar_jaristas_ativos(resolver_banco_url(is_local))
            except Exception as exc:
                logger.warning("Não foi possível consultar jaristas em public.papeis para fallback REST: %s", exc)
        usuarios = cliente_sei.listar_usuarios_unidade(logins_adicionais=logins_extras)
        via = "REST (fallback leitura)"
    marcadores = cliente_sei.listar_marcadores_unidade()
    series = cliente_sei.listar_series_documento()
    logger.info(
        "Referências SEI sincronizadas via %s | usuarios=%d | marcadores=%d | series=%d",
        via,
        len(usuarios),
        len(marcadores),
        len(series),
    )
    return {
        "usuarios": usuarios,
        "marcadores": marcadores,
        "series": series,
    }


@task(
    name="planejar_distribuicao_lote",
    cache_policy=NO_CACHE,
    cache_result_in_memory=False,
    persist_result=False,
    retries=2,
    retry_delay_seconds=5,
)
def task_planejar_distribuicao_lote(  # noqa: PLR0913, PLR0917
    is_local: bool = False,
    limite_lote: int = 300,
    processo_ids: list[str] | None = None,
    classes_auto_parecer: list[str] | None = None,
    incluir_parecer_verdes: bool = True,
    cota_por_jarista: int | None = None,
    cota_novos_por_jarista: int | None = None,
    referencias_sei: dict[str, Any] | None = None,
    jaristas_override: list[str] | None = None,
    incluir_falhas_parciais: bool = True,
    retomar_todos_parciais: bool = False,
) -> PlanoDistribuicao:
    """Calcula plano determinístico de distribuição justa com auto-retomada de ``FALHA_PARCIAL``."""
    db_url = resolver_banco_url(is_local)
    logins = (
        sorted({login.strip().lower() for login in jaristas_override if login and login.strip()})
        if jaristas_override is not None
        else listar_jaristas_ativos(db_url)
    )
    if not logins:
        raise RuntimeError("Nenhum jarista ativo encontrado em public.papeis para planejar distribuição.")

    classes_efetivas = (
        resolver_classes_auto_parecer(classes_auto_parecer) if incluir_parecer_verdes else frozenset()
    )
    classes_hitl_verde = frozenset(TODAS_HIPOTESES) - classes_efetivas
    cargas_db = consultar_carga_jaristas(
        db_url,
        logins=logins,
        classes_hitl_verde=classes_hitl_verde,
    )

    usuarios_sei = {
        u.sigla.lower(): u for u in ((referencias_sei or {}).get("usuarios") or [])
    }
    jaristas = [
        EstadoCargaJarista.de_carga_db(
            cargas_db[login],
            id_usuario=usuarios_sei[login].id_usuario if login in usuarios_sei else "",
            nome=usuarios_sei[login].nome if login in usuarios_sei else "",
        )
        for login in logins
    ]
    jaristas_por_login = {j.login: j for j in jaristas}

    # 1. Auto-cura de FALHA_PARCIAL preservando o jarista originalmente atribuído (sem redistribuir)
    retomadas: list[tuple[EstadoCargaJarista, CandidatoDistribuicao]] = []
    if incluir_falhas_parciais:
        parciais_rows = listar_falhas_parciais_pipeline(
            db_url,
            limite=limite_lote,
            processo_ids=None if retomar_todos_parciais else processo_ids,
        )
        for row in parciais_rows:
            login_orig = str(row.get("jarista_login") or "").strip().lower()
            if not login_orig:
                continue
            jar_orig = jaristas_por_login.get(login_orig)
            if jar_orig is None:
                u_sei = usuarios_sei.get(login_orig)
                jar_orig = EstadoCargaJarista(
                    login=login_orig,
                    id_usuario=u_sei.id_usuario if u_sei else str(row.get("jarista_id") or ""),
                    nome=u_sei.nome if u_sei else str(row.get("jarista_nome") or ""),
                )
            retomadas.append(
                (
                    jar_orig,
                    CandidatoDistribuicao(
                        processo_id=str(row["processo_id"]),
                        numero_processo_sei=str(row["numero_processo_sei"]),
                        id_procedimento_sei=str(row["id_procedimento_sei"]),
                        faixa_operacional=str(row.get("faixa_operacional") or ""),
                        classe_predita=str(row.get("n1_classe_predita") or ""),
                        encaminhamento=str(row.get("n1_encaminhamento") or ""),
                        data_autuacao=row.get("data_autuacao"),
                        criado_em=row.get("criado_em"),
                        id_documento_sei=row.get("id_documento_sei"),
                        protocolo_documento_sei=row.get("protocolo_documento_sei"),
                    ),
                )
            )

    ids_parciais = {cand.processo_id for _, cand in retomadas}
    limite_novos = max(0, int(limite_lote) - len(retomadas))
    brutos = (
        listar_processos_prontos_para_distribuir(
            db_url,
            limite=limite_novos,
            processo_ids=processo_ids,
        )
        if limite_novos > 0
        else []
    )
    candidatos = [
        CandidatoDistribuicao(
            processo_id=str(row["processo_id"]),
            numero_processo_sei=str(row["numero_processo_sei"]),
            id_procedimento_sei=str(row["id_procedimento_sei"]),
            faixa_operacional=str(row.get("faixa_operacional") or ""),
            classe_predita=str(row.get("n1_classe_predita") or ""),
            encaminhamento=str(row.get("n1_encaminhamento") or ""),
            data_autuacao=row.get("data_autuacao"),
            criado_em=row.get("criado_em"),
            id_documento_sei=row.get("id_documento_sei"),
            protocolo_documento_sei=row.get("protocolo_documento_sei"),
        )
        for row in brutos
        if str(row["processo_id"]) not in ids_parciais
    ]

    plano = propor_distribuicao_equitativa(
        candidatos,
        jaristas,
        cota_por_jarista=cota_por_jarista,
        cota_novos_por_jarista=cota_novos_por_jarista,
        limite_lote=limite_novos,
        classes_auto_parecer=classes_efetivas,
    )
    plano = anexar_retomadas_parciais_ao_plano(plano, retomadas)
    logger.info(
        "Plano de distribuição calculado | jaristas=%d | retomadas=%d | elegiveis=%d | alocados=%d | "
        "hitl_dif=%d->%d | total_dif=%d->%d",
        len(jaristas),
        len(retomadas),
        plano.total_elegiveis,
        plano.total_alocados,
        plano.equilibrio_antes.hitl.diferenca,
        plano.equilibrio_depois.hitl.diferenca,
        plano.equilibrio_antes.total.diferenca,
        plano.equilibrio_depois.total.diferenca,
    )
    return plano


@task(
    name="aplicar_acoes_sei_lote",
    cache_policy=NO_CACHE,
    cache_result_in_memory=False,
    persist_result=False,
    retries=0,
)
def task_aplicar_acoes_sei_lote(  # noqa: PLR0913, PLR0917
    plano: PlanoDistribuicao,
    cliente_sei: Any,
    is_local: bool = False,
    dry_run_acoes_sei: bool = True,
    incluir_parecer_verdes: bool = True,
    classes_auto_parecer: list[str] | None = None,
    mapa_modelos: dict[str, Any] | None = None,
    modo_parecer: str | None = None,
    referencias_sei: dict[str, Any] | None = None,
    processos_recem_triados: list[str] | None = None,
) -> ResultadoExecucaoAcoesSEI:
    """Executa ações no SEI (ou simula em dry-run) via máquina de estados idempotente sem retries cegos."""
    db_url = resolver_banco_url(is_local)
    classes_efetivas = (
        resolver_classes_auto_parecer(classes_auto_parecer) if incluir_parecer_verdes else frozenset()
    )
    nivel_acesso_efetivo = (
        obter_env("HOMOLOGAR_NIVEL_ACESSO") or obter_env("NIVEL_ACESSO_PARECER") or NIVEL_ACESSO_PARECER_PADRAO
    ).strip()
    hipotese_legal_efetiva = (
        obter_env("HOMOLOGAR_HIPOTESE_LEGAL") or obter_env("HIPOTESE_LEGAL_PARECER") or HIPOTESE_LEGAL_PARECER_PADRAO
    ).strip()
    config = ConfigAcoesSEI(
        dry_run=dry_run_acoes_sei,
        classes_auto_parecer=classes_efetivas,
        mapa_modelos=carregar_mapa_modelos(mapa_modelos),
        modo_parecer=modo_parecer,
        nivel_acesso_parecer=nivel_acesso_efetivo,
        id_hipotese_legal_parecer=hipotese_legal_efetiva,
        processos_recem_triados=frozenset(
            str(pid).strip() for pid in (processos_recem_triados or ()) if pid and str(pid).strip()
        ),
    )
    return executar_acoes_plano_sei(
        plano=plano,
        cliente_sei=cliente_sei,
        config=config,
        db_url=db_url,
        referencias_sei=referencias_sei,
    )


@task(
    name="gerar_sumario_lote",
    cache_policy=NO_CACHE,
    cache_result_in_memory=False,
    persist_result=False,
)
def task_gerar_sumario_lote(
    resultados: list[dict[str, Any]],
    plano_distribuicao: PlanoDistribuicao | None = None,
    resultado_acoes_sei: ResultadoExecucaoAcoesSEI | None = None,
) -> dict[str, Any]:
    """Consolida as métricas operacionais, financeiras e de distribuição/ações no SEI."""
    return gerar_sumario_lote(
        resultados,
        plano_distribuicao=plano_distribuicao,
        resultado_acoes_sei=resultado_acoes_sei,
    )
