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
    MAX_RPS_SOAP_PADRAO,
    MAX_WORKERS_ACOES_SEI,
    MAX_WORKERS_PRECHECAGEM_SOAP,
    NIVEL_ACESSO_PARECER_PADRAO,
    TODAS_HIPOTESES,
    VERSAO_PROMPT_PADRAO,
    VERTEX_LLM_MODEL,
    obter_env,
    resolver_banco_url,
)
from pipelines.rj_smtr__triagem_recursos.helpers.acoes_sei import (
    ConfigAcoesSEI,
    PoolSaneadoDistribuicao,
    RepositorioPostgresAcoesSEI,
    ResultadoAcaoProcesso,
    ResultadoExecucaoAcoesSEI,
    aplicar_delta_conferencia_em_memoria,
    carregar_mapa_modelos,
    executar_acoes_dinamicas_sei,
    executar_acoes_plano_sei,
    resolver_classes_auto_parecer,
    sanear_candidatos_soap,
    validar_elegibilidade_jaristas,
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
from pipelines.rj_smtr__triagem_recursos.helpers.sincronizacao_caixa import (
    ConfigSincronizacaoCaixa,
    ResultadoSincronizacaoCaixa,
    executar_sincronizacao_diaria_caixa,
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
    incluir_parecer_verdes: bool = False,
    cota_por_jarista: int | None = None,
    cota_novos_por_jarista: int | None = None,
    referencias_sei: dict[str, Any] | None = None,
    jaristas_override: list[str] | None = None,
    incluir_falhas_parciais: bool = True,
    retomar_todos_parciais: bool = False,
    mapa_modelos: dict[str, Any] | None = None,
    modo_parecer: str | None = None,
) -> PlanoDistribuicao:
    """Calcula plano determinístico de distribuição justa com filtro fail-fast e auto-retomada."""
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

    if referencias_sei is not None:
        elig = validar_elegibilidade_jaristas(
            logins,
            usuarios_sei=list(referencias_sei.get("usuarios") or []),
            marcadores_sei=list(referencias_sei.get("marcadores") or []),
            classes_auto_parecer=classes_efetivas,
            mapa_modelos=carregar_mapa_modelos(mapa_modelos),
            incluir_parecer_verdes=incluir_parecer_verdes,
            modo_parecer=modo_parecer,
        )
        if not elig.aptos:
            detalhes_exc = "; ".join(f"{e.login}: {', '.join(e.motivos)}" for e in elig.excluidos)
            raise RuntimeError(
                "Nenhum jarista apto no SEI/HOMOLOGAR_MODELOS para receber distribuição automática. "
                f"Excluídos: {detalhes_exc}"
            )
        logins = list(elig.aptos)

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
                if referencias_sei is not None:
                    logger.warning(
                        "Ignorando retomada parcial %s do jarista '%s' (fora dos jaristas aptos no SEI neste lote).",
                        row.get("numero_processo_sei"),
                        login_orig,
                    )
                    continue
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


def _montar_candidato_row(row: dict[str, Any], classes_efetivas: frozenset[str]) -> CandidatoDistribuicao:
    return CandidatoDistribuicao(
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
    ).com_bucket(classes_efetivas)


@task(
    name="sanear_candidatos_sei",
    cache_policy=NO_CACHE,
    cache_result_in_memory=False,
    persist_result=False,
    retries=0,
)
def task_sanear_candidatos_sei(  # noqa: PLR0912, PLR0913, PLR0915, PLR0917
    cliente_sei: Any,
    is_local: bool = False,
    limite_lote: int = 300,
    processo_ids: list[str] | None = None,
    classes_auto_parecer: list[str] | None = None,
    incluir_parecer_verdes: bool = False,
    cota_por_jarista: int | None = None,
    cota_novos_por_jarista: int | None = None,
    referencias_sei: dict[str, Any] | None = None,
    jaristas_override: list[str] | None = None,
    incluir_falhas_parciais: bool = True,
    retomar_todos_parciais: bool = True,
    mapa_modelos: dict[str, Any] | None = None,
    modo_parecer: str | None = None,
    dry_run_acoes_sei: bool = True,
    max_workers_prechecagem_soap: int = MAX_WORKERS_PRECHECAGEM_SOAP,
) -> PoolSaneadoDistribuicao:
    """Fase A: saneia candidatos via SOAP paralelo, grava ``CONFERENCIA`` e recarrega estoque real.

    Quando ``processo_ids is None`` (fila aberta ``PRONTO_PARA_DISTRIBUIR``), repõe automaticamente
    o pool até reunir ``limite_novos`` candidatos livres no SEI (com teto de segurança de ``2x``).
    """
    db_url = resolver_banco_url(is_local)
    logins = (
        sorted({login.strip().lower() for login in jaristas_override if login and login.strip()})
        if jaristas_override is not None
        else listar_jaristas_ativos(db_url)
    )
    if not logins:
        raise RuntimeError("Nenhum jarista ativo encontrado em public.papeis para saneamento/distribuição.")

    classes_efetivas = (
        resolver_classes_auto_parecer(classes_auto_parecer) if incluir_parecer_verdes else frozenset()
    )
    mapa_modelos_efetivo = carregar_mapa_modelos(mapa_modelos)
    if referencias_sei is not None:
        elig = validar_elegibilidade_jaristas(
            logins,
            usuarios_sei=list(referencias_sei.get("usuarios") or []),
            marcadores_sei=list(referencias_sei.get("marcadores") or []),
            classes_auto_parecer=classes_efetivas,
            mapa_modelos=mapa_modelos_efetivo,
            incluir_parecer_verdes=incluir_parecer_verdes,
            modo_parecer=modo_parecer,
        )
        if not elig.aptos:
            detalhes_exc = "; ".join(f"{e.login}: {', '.join(e.motivos)}" for e in elig.excluidos)
            raise RuntimeError(
                "Nenhum jarista apto no SEI/HOMOLOGAR_MODELOS para receber distribuição automática. "
                f"Excluídos: {detalhes_exc}"
            )
        logins = list(elig.aptos)

    usuarios_sei = {u.sigla.lower(): u for u in ((referencias_sei or {}).get("usuarios") or [])}
    logins_aptos_set = set(logins)

    # 1. Retomadas de FALHA_PARCIAL (somente jaristas ativos em public.papeis e aptos no SEI)
    retomadas_brutas: list[tuple[str, str, str, CandidatoDistribuicao]] = []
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
            if referencias_sei is not None and login_orig not in logins_aptos_set:
                logger.warning(
                    "Fase A: ignorando retomada parcial %s do jarista '%s' (inapto/ausente no SEI).",
                    row.get("numero_processo_sei"),
                    login_orig,
                )
                continue
            retomadas_brutas.append(
                (
                    login_orig,
                    str(row.get("jarista_id") or ""),
                    str(row.get("jarista_nome") or ""),
                    _montar_candidato_row(row, classes_efetivas),
                )
            )

    ids_parciais = {cand.processo_id for _, _, _, cand in retomadas_brutas}
    limite_novos = max(0, int(limite_lote) - len(retomadas_brutas))
    permitir_reposicao = processo_ids is None and limite_novos > 0
    teto_inspecao = max(limite_novos, limite_novos * 2) if permitir_reposicao else limite_novos

    cfg_fase_a = ConfigAcoesSEI(
        dry_run=dry_run_acoes_sei,
        classes_auto_parecer=classes_efetivas,
        mapa_modelos=mapa_modelos_efetivo,
        modo_parecer=modo_parecer,
        max_workers_prechecagem_soap=max(1, int(max_workers_prechecagem_soap)),
    )

    livres_acum: list[CandidatoDistribuicao] = []
    snapshots_acum: dict[str, Any] = {}
    eventos_acum: dict[str, dict[str, Any]] = {}
    observacoes_conf_acum: list[Any] = []
    resultados_a_acum: list[ResultadoAcaoProcesso] = []
    candidatos_inspecionados_por_id: dict[str, CandidatoDistribuicao] = {}
    ids_ja_inspecionados: list[str] = list(ids_parciais)
    tempo_saneamento_total = 0.0
    total_inspecionados = 0

    with RepositorioPostgresAcoesSEI(db_url) as repo_a:
        while limite_novos > 0 and len(livres_acum) < limite_novos and total_inspecionados < teto_inspecao:
            faltam_livres = limite_novos - len(livres_acum)
            restante_teto = teto_inspecao - total_inspecionados
            pedir = min(faltam_livres, restante_teto)
            if pedir <= 0:
                break
            brutos = listar_processos_prontos_para_distribuir(
                db_url,
                limite=pedir,
                processo_ids=processo_ids,
                excluir_ids=ids_ja_inspecionados or None,
            )
            if not brutos:
                break

            lote_cands = [
                _montar_candidato_row(row, classes_efetivas)
                for row in brutos
                if str(row["processo_id"]) not in candidatos_inspecionados_por_id
                and str(row["processo_id"]) not in ids_parciais
            ]
            if not lote_cands:
                break

            for c in lote_cands:
                candidatos_inspecionados_por_id[c.processo_id] = c
                ids_ja_inspecionados.append(c.processo_id)
            total_inspecionados += len(lote_cands)

            eventos_lote = repo_a.consultar_eventos([c.processo_id for c in lote_cands])
            eventos_acum.update(eventos_lote)
            livres_lote, snaps_lote, obs_lote, res_lote, t_s = sanear_candidatos_soap(
                lote_cands,
                cliente_sei,
                cfg_fase_a,
                repositorio=repo_a,
                eventos_por_proc=eventos_lote,
            )
            livres_acum.extend(livres_lote)
            snapshots_acum.update(snaps_lote)
            observacoes_conf_acum.extend(obs_lote)
            resultados_a_acum.extend(res_lote)
            tempo_saneamento_total += t_s

            if not permitir_reposicao:
                break

    # 2. Recarrega a carga REAL dos jaristas APÓS a gravação de CONFERENCIA da Fase A
    classes_hitl_verde = frozenset(TODAS_HIPOTESES) - classes_efetivas
    cargas_db = consultar_carga_jaristas(
        db_url,
        logins=logins,
        classes_hitl_verde=classes_hitl_verde,
    )
    if dry_run_acoes_sei and observacoes_conf_acum:
        cargas_db = aplicar_delta_conferencia_em_memoria(
            cargas_db,
            observacoes_conf_acum,
            candidatos_inspecionados_por_id,
            classes_efetivas,
        )

    jaristas = tuple(
        EstadoCargaJarista.de_carga_db(
            cargas_db[login],
            id_usuario=usuarios_sei[login].id_usuario if login in usuarios_sei else "",
            nome=usuarios_sei[login].nome if login in usuarios_sei else "",
        )
        for login in logins
    )
    jaristas_por_login = {j.login: j for j in jaristas}

    retomadas_finais: list[tuple[EstadoCargaJarista, CandidatoDistribuicao]] = []
    for login_orig, j_id, j_nome, cand_ret in retomadas_brutas:
        jar_orig = jaristas_por_login.get(login_orig)
        if jar_orig is None:
            u_sei = usuarios_sei.get(login_orig)
            jar_orig = EstadoCargaJarista(
                login=login_orig,
                id_usuario=u_sei.id_usuario if u_sei else j_id,
                nome=u_sei.nome if u_sei else j_nome,
            )
        retomadas_finais.append((jar_orig, cand_ret))

    return PoolSaneadoDistribuicao(
        jaristas=jaristas,
        retomadas=tuple(retomadas_finais),
        candidatos_livres=tuple(livres_acum[:limite_novos]),
        snapshots_soap=snapshots_acum,
        eventos_por_proc=eventos_acum,
        resultados_fase_a=tuple(resultados_a_acum),
        classes_auto_parecer=classes_efetivas,
        cota_por_jarista=cota_por_jarista,
        cota_novos_por_jarista=cota_novos_por_jarista,
        total_inspecionados=total_inspecionados,
        tempo_saneamento_s=round(tempo_saneamento_total, 3),
    )


@task(
    name="aplicar_acoes_sei_dinamicas",
    cache_policy=NO_CACHE,
    cache_result_in_memory=False,
    persist_result=False,
    retries=0,
)
def task_aplicar_acoes_sei_dinamicas(  # noqa: PLR0913, PLR0917
    pool_saneado: PoolSaneadoDistribuicao,
    cliente_sei: Any,
    is_local: bool = False,
    dry_run_acoes_sei: bool = True,
    incluir_parecer_verdes: bool = False,
    classes_auto_parecer: list[str] | None = None,
    mapa_modelos: dict[str, Any] | None = None,
    modo_parecer: str | None = None,
    referencias_sei: dict[str, Any] | None = None,
    processos_recem_triados: list[str] | None = None,
    execucao_id: str | None = None,
    max_workers_acoes_sei: int = MAX_WORKERS_ACOES_SEI,
    max_workers_prechecagem_soap: int = MAX_WORKERS_PRECHECAGEM_SOAP,
) -> tuple[PlanoDistribuicao, ResultadoExecucaoAcoesSEI]:
    """Fase B: executa ações no SEI com alocação dinâmica *Just-in-Time* sobre o pool saneado."""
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
        max_workers_acoes_sei=max(1, int(max_workers_acoes_sei)),
        max_workers_prechecagem_soap=max(1, int(max_workers_prechecagem_soap)),
    )
    return executar_acoes_dinamicas_sei(
        pool_saneado=pool_saneado,
        cliente_sei=cliente_sei,
        config=config,
        db_url=db_url,
        referencias_sei=referencias_sei,
        execucao_id=execucao_id,
    )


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
    incluir_parecer_verdes: bool = False,
    classes_auto_parecer: list[str] | None = None,
    mapa_modelos: dict[str, Any] | None = None,
    modo_parecer: str | None = None,
    referencias_sei: dict[str, Any] | None = None,
    processos_recem_triados: list[str] | None = None,
    execucao_id: str | None = None,
    max_workers_acoes_sei: int = MAX_WORKERS_ACOES_SEI,
) -> ResultadoExecucaoAcoesSEI:
    """Executa ações no SEI sobre um plano estático (mantida por retrocompatibilidade)."""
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
        max_workers_acoes_sei=max(1, int(max_workers_acoes_sei)),
    )
    return executar_acoes_plano_sei(
        plano=plano,
        cliente_sei=cliente_sei,
        config=config,
        db_url=db_url,
        referencias_sei=referencias_sei,
        execucao_id=execucao_id,
    )


@task(
    name="sincronizar_caixa_sei",
    cache_policy=NO_CACHE,
    cache_result_in_memory=False,
    persist_result=False,
    retries=0,
)
def task_sincronizar_caixa_sei(  # noqa: PLR0913, PLR0917
    cliente_sei: Any,
    is_local: bool = False,
    dry_run: bool = False,
    estrategia_saidas: str = "auto",
    max_rps_soap: float = MAX_RPS_SOAP_PADRAO,
    max_workers_soap: int = MAX_WORKERS_PRECHECAGEM_SOAP,
    conferir_assinaturas: bool = True,
    conferir_saidas: bool = True,
) -> ResultadoSincronizacaoCaixa:
    """Executa a sincronização diária somente leitura de assinaturas e saídas da caixa no SEI."""
    db_url = resolver_banco_url(is_local)
    config = ConfigSincronizacaoCaixa(
        dry_run=dry_run,
        estrategia_saidas=estrategia_saidas,
        max_rps_soap=max_rps_soap,
        max_workers_soap=max(1, int(max_workers_soap)),
        conferir_assinaturas=conferir_assinaturas,
        conferir_saidas=conferir_saidas,
    )
    return executar_sincronizacao_diaria_caixa(
        db_url=db_url,
        cliente_sei=cliente_sei,
        config=config,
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
