"""Flow principal de orquestração da pipeline de triagem e distribuição de recursos SMTR-RJ.

Orquestra o grafo de execução (DAG) do Prefect 3.0 cobrindo:
1. Descoberta e triagem por IA + calibração tabular + persistência incremental no PostgreSQL.
2. Modo opcional ``apenas_distribuicao=True`` (ou ``modo_execucao="DISTRIBUIR_TRIADOS"``) para
   distribuir processos já classificados (``PRONTO_PARA_DISTRIBUIR``) sem custo de LLM.
3. Sincronização de referências SEI (SOAP v5.0), distribuição justa entre jaristas ativos e
   execução idempotente de ações no SEI com ``dry_run_acoes_sei=True`` por padrão.
"""

from __future__ import annotations

from dataclasses import replace
from typing import Any

from prefect import flow
from prefect.futures import as_completed
from prefect.runtime import flow_run as prefect_flow_run
from prefect.task_runners import ThreadPoolTaskRunner

from pipelines.rj_smtr__triagem_recursos.constants import (
    LIMIAR_ALTA,
    LIMIAR_BAIXA,
    LIMIAR_DISPERSAO_COT_MAX,
    MAX_DOWNLOADS_SEI_SIMULTANEOS,
    MAX_PAGINAS_PDF,
    MAX_REST_WRITES_SEI,
    MAX_RPS_SOAP_PADRAO,
    MAX_WORKERS_ACOES_SEI,
    MAX_WORKERS_PIPELINE,
    MAX_WORKERS_PRECHECAGEM_SOAP,
    VERSAO_PROMPT_PADRAO,
    VERTEX_LLM_MODEL,
    StatusProcessamento,
    obter_env,
    resolver_banco_url,
)
from pipelines.rj_smtr__triagem_recursos.helpers import garantir_nivel_logs_pipeline
from pipelines.rj_smtr__triagem_recursos.helpers.acoes_sei import _converter_resultados_para_erros_db
from pipelines.rj_smtr__triagem_recursos.helpers.db_repository import (
    finalizar_execucao_pipeline,
    iniciar_execucao_pipeline,
    resumir_erros_execucao_texto,
)
from pipelines.rj_smtr__triagem_recursos.helpers.infisical import carregar_secrets_infisical_se_necessario
from pipelines.rj_smtr__triagem_recursos.helpers.sei_client import SeiConfig, SeiHybridClient
from pipelines.rj_smtr__triagem_recursos.helpers.sei_soap import SeiSoapConfig
from pipelines.rj_smtr__triagem_recursos.helpers.triage import (
    CircuitBreakerTriagemError,
    configurar_semaforo_sei,
    executar_lote_com_checkpoint,
    limpar_cache_cliente_llm,
)
from pipelines.rj_smtr__triagem_recursos.tasks import (
    task_aplicar_acoes_sei_dinamicas,
    task_buscar_processos_pendentes,
    task_carregar_artefatos_referencia,
    task_gerar_sumario_lote,
    task_persistir_lote_resultados,
    task_sanear_candidatos_sei,
    task_sincronizar_caixa_sei,
    task_sincronizar_referencias_sei,
    task_triar_processo_individual,
)
from prefect_rj_iplanrio.logging import get_logger

logger = get_logger(__name__)


def _obter_flow_run_id_prefect() -> str | None:
    """Retorna o ID da execução corrente no Prefect (ou ``None`` fora do runtime)."""
    try:
        run_id = prefect_flow_run.id
        return str(run_id).strip() if run_id else None
    except Exception:
        return None


def _consolidar_tempos_por_etapa(
    resultados: list[dict[str, Any]],
    resultado_acoes_sei: Any | None,
    resultado_sincronizacao: Any | None = None,
) -> dict[str, float]:
    """Consolida soma de segundos por etapa compatível com ``caixa.execucoes_pipeline.tempos_por_etapa``."""
    download_s = 0.0
    ia_s = 0.0
    for item in resultados:
        etapas = item.get("tempos_etapas")
        if isinstance(etapas, dict) and etapas:
            download_s += float(etapas.get("download_sei_s") or 0.0)
            ia_s += (
                float(etapas.get("janela_extracao_s") or 0.0)
                + float(etapas.get("gemini_n1_s") or 0.0)
                + float(etapas.get("ocr_s") or 0.0)
                + float(etapas.get("sinais_s") or 0.0)
                + float(etapas.get("calibracao_s") or 0.0)
                + float(etapas.get("gemini_n2_s") or 0.0)
            )
        else:
            ia_s += float(item.get("tempo_execucao_s") or 0.0)

    tempos: dict[str, float] = {}
    if resultados:
        tempos["download"] = round(max(0.0, download_s), 3)
        tempos["ia"] = round(max(0.0, ia_s), 3)

    tempos_sei = getattr(resultado_acoes_sei, "tempos_por_etapa", None)
    if isinstance(tempos_sei, dict):
        for chave in ("saneamento_soap", "atribuicao", "parecer", "marcador"):
            if chave in tempos_sei:
                val = float(tempos_sei.get(chave) or 0.0)
                tempos[chave] = round(max(0.0, val), 3)

    if resultado_sincronizacao is not None:
        duracao_sync = float(getattr(resultado_sincronizacao, "duracao_s", 0.0) or 0.0)
        tempos["sincronizacao"] = round(max(0.0, duracao_sync), 3)
    return tempos


def _contar_processados_e_erros(
    resultados: list[dict[str, Any]],
    resultado_acoes_sei: Any | None,
    *,
    somente_distribuir: bool,
    resultado_sincronizacao: Any | None = None,
    somente_sincronizar: bool = False,
) -> tuple[int, int]:
    """Calcula totais de ``processados`` e ``erros`` da rodada para ``caixa.execucoes_pipeline``."""
    erros_sync = int(getattr(resultado_sincronizacao, "total_erros", 0)) if resultado_sincronizacao is not None else 0
    if somente_sincronizar:
        if resultado_sincronizacao is None:
            return 0, 0
        return int(getattr(resultado_sincronizacao, "total_conferidos", 0)), erros_sync

    erros_triagem = sum(
        1 for r in resultados if r.get("status_fila") == StatusProcessamento.ERRO_PROCESSAMENTO.value
    )
    erros_sei = (
        int(getattr(resultado_acoes_sei, "erros", 0)) + int(getattr(resultado_acoes_sei, "falhas_parciais", 0))
        if resultado_acoes_sei is not None
        else 0
    )
    if somente_distribuir or not resultados:
        if resultado_acoes_sei is None:
            return 0, erros_triagem + erros_sync
        proc_sei = (
            int(getattr(resultado_acoes_sei, "planejados_dry_run", 0))
            if getattr(resultado_acoes_sei, "dry_run", False)
            else int(getattr(resultado_acoes_sei, "concluidos", 0))
        )
        return proc_sei, erros_sei + erros_sync
    return len(resultados), erros_triagem + erros_sei + erros_sync


def _criar_cliente_sei_padrao(  # noqa: PLR0913
    *,
    is_local: bool,
    max_downloads_sei: int,
    max_rest_writes_sei: int,
    max_rps_soap: float,
    habilitar_soap: bool,
    permitir_fallback_rest_leitura: bool = False,
) -> SeiHybridClient:
    """Instancia ``SeiHybridClient`` com limites conservadores REST/SOAP e ``db_url`` ativo."""
    rest_cfg = SeiConfig.from_env(is_local=is_local)
    soap_cfg: SeiSoapConfig | None = None
    fallback_leitura = False
    rest_eh_localhost = "localhost" in rest_cfg.base_url.lower() or "127.0.0.1" in rest_cfg.base_url
    tem_soap_env = bool(obter_env("SEI_SOAP_URL"))
    if habilitar_soap or tem_soap_env:
        base_soap = SeiSoapConfig.from_env(is_local=bool(is_local and rest_eh_localhost and habilitar_soap))
        soap_cfg = replace(base_soap, max_rps=max(0.1, float(max_rps_soap)))
        if habilitar_soap and not soap_cfg.configurada and permitir_fallback_rest_leitura:
            logger.warning(
                "SOAP v5.0 não configurado (defina SEI_SOAP_URL, SEI_SOAP_SISTEMA e SEI_SOAP_CHAVE no .env). "
                "Ativando fallback REST somente leitura para planejamento/dry-run (max_downloads_sei=%d).",
                max_downloads_sei,
            )
            fallback_leitura = True
    db_url = resolver_banco_url(is_local)
    return SeiHybridClient(
        config=rest_cfg,
        soap_config=soap_cfg,
        is_local=is_local,
        max_downloads_sei=max_downloads_sei,
        max_rest_writes_sei=max_rest_writes_sei,
        db_url=db_url,
        permitir_fallback_rest_leitura=fallback_leitura,
    )


@flow(
    task_runner=ThreadPoolTaskRunner(max_workers=MAX_WORKERS_PIPELINE),
    log_prints=True,
    description="Pipeline de triagem, distribuição justa e ações idempotentes no SEI da SMTR-RJ.",
)
def rj_smtr__triagem_recursos(  # noqa: PLR0912, PLR0913, PLR0915, PLR0917
    is_local: bool = False,
    fonte_pdf: str = "sei",
    cliente_sei: Any | None = None,
    modo_execucao: str = "INCREMENTAL",
    limite_lote: int = 300,
    limiar_alta: float = LIMIAR_ALTA,
    limiar_baixa: float = LIMIAR_BAIXA,
    limiar_dispersao: float = LIMIAR_DISPERSAO_COT_MAX,
    max_paginas: int = MAX_PAGINAS_PDF,
    modelo_llm: str = VERTEX_LLM_MODEL,
    arquivo_prompt: str = f"{VERSAO_PROMPT_PADRAO}.txt",
    data_inicio: str | None = None,
    data_fim: str | None = None,
    infisical_secret_path: str | None = "/rj_smtr__triagem_recursos",
    reasoning_effort: str = "medium",
    arquivos_especificos: list[Any] | None = None,
    executar_n2: bool = True,
    max_downloads_sei: int = MAX_DOWNLOADS_SEI_SIMULTANEOS,
    apenas_nao_atribuidos: bool = True,
    ignorar_com_marcador: bool = True,
    ordem_mais_antigos: bool = True,
    pagina_inicial_sei: int | None = None,
    apenas_distribuicao: bool = False,
    aplicar_acoes_sei: bool = False,
    dry_run_acoes_sei: bool = True,
    incluir_parecer_verdes: bool = False,
    classes_auto_parecer: list[str] | None = None,
    max_rps_soap: float = MAX_RPS_SOAP_PADRAO,
    max_rest_writes_sei: int = MAX_REST_WRITES_SEI,
    max_workers_acoes_sei: int = MAX_WORKERS_ACOES_SEI,
    max_workers_prechecagem_soap: int = MAX_WORKERS_PRECHECAGEM_SOAP,
    cota_por_jarista: int | None = None,
    jaristas_override: list[str] | None = None,
    mapa_modelos: dict[str, Any] | None = None,
    modo_parecer: str | None = None,
    registrar_execucao: bool = True,
    executar_sincronizacao_caixa: bool = True,
    dry_run_sincronizacao_caixa: bool | None = None,
    estrategia_saidas_sync: str = "auto",
) -> dict[str, Any]:
    """Orquestra triagem por IA, distribuição equilibrada entre jaristas, ações SEI e sincronização da caixa."""
    garantir_nivel_logs_pipeline()
    modo_norm = str(modo_execucao).strip().upper()
    somente_sincronizar = modo_norm == "SINCRONIZAR_CAIXA"
    somente_distribuir = (not somente_sincronizar) and bool(
        apenas_distribuicao or modo_norm == "DISTRIBUIR_TRIADOS"
    )
    executar_fase_sei = (not somente_sincronizar) and bool(aplicar_acoes_sei or somente_distribuir)
    rodar_sincronizacao = bool(somente_sincronizar or (executar_sincronizacao_caixa and executar_fase_sei))
    dry_run_sync = (
        bool(dry_run_sincronizacao_caixa)
        if dry_run_sincronizacao_caixa is not None
        else (False if somente_sincronizar else bool(dry_run_acoes_sei))
    )

    logger.info(
        "Iniciando pipeline | Local=%s | Fonte=%s | Modo=%s | ApenasDistribuicao=%s | ApenasSync=%s | "
        "AcoesSEI=%s (dry_run=%s) | SyncCaixa=%s (dry_run=%s, estrategia=%s) | "
        "Limite=%d | DownloadsSEI=%d | RestWritesSEI=%d | WorkersAcoes=%d | WorkersSOAP=%d | MaxRpsSOAP=%.1f",
        is_local,
        fonte_pdf,
        modo_execucao,
        somente_distribuir,
        somente_sincronizar,
        executar_fase_sei,
        dry_run_acoes_sei,
        rodar_sincronizacao,
        dry_run_sync,
        estrategia_saidas_sync,
        limite_lote,
        max_downloads_sei,
        max_rest_writes_sei,
        max_workers_acoes_sei,
        max_workers_prechecagem_soap,
        max_rps_soap,
    )

    if not is_local:
        carregar_secrets_infisical_se_necessario(secret_path_override=infisical_secret_path)

    # Reavalia defaults vindos do Infisical/.env após carregamento dinâmico de segredos (on-prem/cloud)
    if modelo_llm == VERTEX_LLM_MODEL:
        modelo_llm = obter_env("LLM_MODEL") or modelo_llm
    if max_paginas == MAX_PAGINAS_PDF:
        env_max_pag = obter_env("MAX_PAGINAS_PDF_SMART_WINDOW")
        if env_max_pag:
            max_paginas = int(env_max_pag)

    cliente_proprio = False
    precisa_cliente_sei = (
        (not somente_sincronizar and fonte_pdf == "sei" and not somente_distribuir)
        or executar_fase_sei
        or rodar_sincronizacao
    )
    if precisa_cliente_sei:
        if cliente_sei is None:
            cliente_sei = _criar_cliente_sei_padrao(
                is_local=is_local,
                max_downloads_sei=max_downloads_sei,
                max_rest_writes_sei=max_rest_writes_sei,
                max_rps_soap=max_rps_soap,
                habilitar_soap=bool(executar_fase_sei or rodar_sincronizacao),
                permitir_fallback_rest_leitura=bool(executar_fase_sei and dry_run_acoes_sei),
            )
            cliente_proprio = True
        if not getattr(cliente_sei, "token", None) and hasattr(cliente_sei, "autenticar"):
            cliente_sei.autenticar()

    configurar_semaforo_sei(max_downloads_sei if (fonte_pdf == "sei" and not somente_sincronizar) else None)

    db_url_exec: str | None = None
    execucao_id: str | None = None
    if registrar_execucao:
        try:
            db_url_exec = resolver_banco_url(is_local)
            execucao_id = iniciar_execucao_pipeline(
                db_url_exec,
                flow_run_id=_obter_flow_run_id_prefect(),
                limite=None if somente_sincronizar else limite_lote,
            )
        except Exception as exc_exec:
            logger.warning("Não foi possível abrir telemetria em caixa.execucoes_pipeline: %s", exc_exec)

    resultados: list[dict[str, Any]] = []
    plano_distribuicao = None
    resultado_acoes_sei = None
    resultado_sincronizacao = None
    estado_execucao = "CONCLUIDA"
    erro_execucao: str | None = None

    try:
        if not somente_distribuir and not somente_sincronizar:
            artefatos = task_carregar_artefatos_referencia(
                is_local=is_local,
                arquivo_prompt=arquivo_prompt,
                infisical_secret_path=infisical_secret_path,
            )
            processos = task_buscar_processos_pendentes(
                is_local=is_local,
                fonte_pdf=fonte_pdf,
                cliente_sei=cliente_sei,
                modo=modo_execucao,
                limite=limite_lote,
                data_inicio=data_inicio,
                data_fim=data_fim,
                arquivos_especificos=arquivos_especificos,
                apenas_nao_atribuidos=apenas_nao_atribuidos,
                ignorar_com_marcador=ignorar_com_marcador,
                ordem_mais_antigos=ordem_mais_antigos,
                pagina_inicial_sei=pagina_inicial_sei,
            )

            if not processos and not executar_fase_sei:
                logger.info("Nenhum processo pendente para triagem. Encerrando execução.")
                return {"status": "SEM_DADOS", "total": 0}

            if processos:
                resultados = executar_lote_com_checkpoint(
                    processos=processos,
                    submeter_processo=lambda proc: task_triar_processo_individual.submit(
                        processo=proc,
                        artefatos=artefatos,
                        is_local=is_local,
                        fonte_pdf=fonte_pdf,
                        cliente_sei=cliente_sei,
                        limiar_alta=limiar_alta,
                        limiar_baixa=limiar_baixa,
                        limiar_dispersao_max=limiar_dispersao,
                        max_paginas=max_paginas,
                        modelo_llm=modelo_llm,
                        reasoning_effort=reasoning_effort,
                        executar_n2=executar_n2,
                    ),
                    aguardar_concluidos=as_completed,
                    ao_concluir_lote=lambda lote: task_persistir_lote_resultados(lote, is_local=is_local),
                    tamanho_lote_persistencia=20,
                    tamanho_onda=20,
                    aquecer_primeiro=True,
                    max_falhas_consecutivas_sistema=5,
                )

        if executar_fase_sei:
            referencias_sei = task_sincronizar_referencias_sei(
                cliente_sei=cliente_sei,
                is_local=is_local,
                jaristas_override=jaristas_override,
            )
            ids_recem_triados: list[str] | None = None
            if not somente_distribuir and resultados:
                ids_validos = [
                    str(r["processo_id"])
                    for r in resultados
                    if r.get("processo_id")
                    and r.get("status_fila") != StatusProcessamento.ERRO_PROCESSAMENTO.value
                ]
                ids_recem_triados = ids_validos or None

            pool_saneado = task_sanear_candidatos_sei(
                cliente_sei=cliente_sei,
                is_local=is_local,
                limite_lote=limite_lote,
                processo_ids=ids_recem_triados,
                classes_auto_parecer=classes_auto_parecer,
                incluir_parecer_verdes=incluir_parecer_verdes,
                cota_por_jarista=cota_por_jarista,
                referencias_sei=referencias_sei,
                jaristas_override=jaristas_override,
                incluir_falhas_parciais=True,
                retomar_todos_parciais=True,
                mapa_modelos=mapa_modelos,
                modo_parecer=modo_parecer,
                dry_run_acoes_sei=dry_run_acoes_sei,
                max_workers_prechecagem_soap=max_workers_prechecagem_soap,
            )

            plano_distribuicao, resultado_acoes_sei = task_aplicar_acoes_sei_dinamicas(
                pool_saneado=pool_saneado,
                cliente_sei=cliente_sei,
                is_local=is_local,
                dry_run_acoes_sei=dry_run_acoes_sei,
                incluir_parecer_verdes=incluir_parecer_verdes,
                classes_auto_parecer=classes_auto_parecer,
                mapa_modelos=mapa_modelos,
                modo_parecer=modo_parecer,
                referencias_sei=referencias_sei,
                processos_recem_triados=ids_recem_triados,
                execucao_id=execucao_id,
                max_workers_acoes_sei=max_workers_acoes_sei,
                max_workers_prechecagem_soap=max_workers_prechecagem_soap,
            )
            if getattr(resultado_acoes_sei, "circuit_breaker_acionado", False):
                estado_execucao = "INTERROMPIDA"
                erro_execucao = (
                    f"CircuitBreakerSEI(erros={resultado_acoes_sei.erros},"
                    f"parciais={resultado_acoes_sei.falhas_parciais})"
                )

        if rodar_sincronizacao and not getattr(resultado_acoes_sei, "circuit_breaker_acionado", False):
            resultado_sincronizacao = task_sincronizar_caixa_sei(
                cliente_sei=cliente_sei,
                is_local=is_local,
                dry_run=dry_run_sync,
                estrategia_saidas=estrategia_saidas_sync,
                max_rps_soap=max_rps_soap,
                max_workers_soap=max_workers_prechecagem_soap,
            )

        if somente_sincronizar:
            tempos_rodada = _consolidar_tempos_por_etapa(
                resultados,
                resultado_acoes_sei,
                resultado_sincronizacao,
            )
            sumario_sync: dict[str, Any] = {
                "modo_apenas_sincronizacao": True,
                "sincronizacao_caixa": (
                    resultado_sincronizacao.como_dict() if resultado_sincronizacao is not None else {}
                ),
            }
            if execucao_id is not None:
                sumario_sync["execucao_pipeline_id"] = execucao_id
            if tempos_rodada:
                sumario_sync["tempos_por_etapa"] = tempos_rodada
            if cliente_sei is not None:
                if hasattr(cliente_sei, "metricas_rest"):
                    sumario_sync["telemetria_sei_rest"] = cliente_sei.metricas_rest
                if hasattr(cliente_sei, "metricas_soap") and cliente_sei.metricas_soap is not None:
                    sumario_sync["telemetria_sei_soap"] = cliente_sei.metricas_soap
            return sumario_sync

        if not resultados and plano_distribuicao is None and resultado_sincronizacao is None:
            return {"status": "SEM_DADOS", "total": 0}

        sumario_final = task_gerar_sumario_lote(
            resultados,
            plano_distribuicao=plano_distribuicao,
            resultado_acoes_sei=resultado_acoes_sei,
        )
        tempos_rodada = _consolidar_tempos_por_etapa(
            resultados,
            resultado_acoes_sei,
            resultado_sincronizacao,
        )
        if isinstance(sumario_final, dict):
            if resultado_sincronizacao is not None:
                sumario_final["sincronizacao_caixa"] = resultado_sincronizacao.como_dict()
            if execucao_id is not None:
                sumario_final["execucao_pipeline_id"] = execucao_id
            if tempos_rodada:
                sumario_final["tempos_por_etapa"] = tempos_rodada
            if cliente_sei is not None:
                if hasattr(cliente_sei, "metricas_rest"):
                    sumario_final["telemetria_sei_rest"] = cliente_sei.metricas_rest
                if hasattr(cliente_sei, "metricas_soap") and cliente_sei.metricas_soap is not None:
                    sumario_final["telemetria_sei_soap"] = cliente_sei.metricas_soap
                if hasattr(cliente_sei, "metricas_cache"):
                    sumario_final["telemetria_sei_cache"] = cliente_sei.metricas_cache
        return sumario_final
    except CircuitBreakerTriagemError as exc:
        estado_execucao = "INTERROMPIDA"
        erro_execucao = (
            f"CircuitBreakerTriagemError(falhas={exc.falhas_consecutivas},"
            f"motivo={exc.motivo})"
        )
        raise
    except Exception as exc:
        estado_execucao = "ERRO"
        erro_execucao = type(exc).__name__
        raise
    finally:
        if db_url_exec and execucao_id:
            try:
                qtd_proc, qtd_err = _contar_processados_e_erros(
                    resultados,
                    resultado_acoes_sei,
                    somente_distribuir=somente_distribuir,
                    resultado_sincronizacao=resultado_sincronizacao,
                    somente_sincronizar=somente_sincronizar,
                )
                erro_final_exec = erro_execucao
                if erro_final_exec is None and resultado_acoes_sei is not None:
                    erros_sei_lista = _converter_resultados_para_erros_db(resultado_acoes_sei.resultados)
                    erro_final_exec = resumir_erros_execucao_texto(erros_sei_lista)
                if (
                    erro_final_exec is None
                    and resultado_sincronizacao is not None
                    and resultado_sincronizacao.erros_por_tipo
                ):
                    erro_final_exec = "; ".join(
                        f"{k}={v}" for k, v in resultado_sincronizacao.erros_por_tipo.items()
                    )[:400]
                finalizar_execucao_pipeline(
                    db_url_exec,
                    execucao_id,
                    estado=estado_execucao,
                    processados=qtd_proc,
                    erros=qtd_err,
                    tempos_por_etapa=_consolidar_tempos_por_etapa(
                        resultados,
                        resultado_acoes_sei,
                        resultado_sincronizacao,
                    ),
                    erro=erro_final_exec,
                )
            except Exception as exc_fin:
                logger.warning("Não foi possível encerrar telemetria em caixa.execucoes_pipeline: %s", exc_fin)
        configurar_semaforo_sei(None)
        limpar_cache_cliente_llm()
        if cliente_proprio and cliente_sei is not None:
            close_fn = getattr(cliente_sei, "close", None)
            if callable(close_fn):
                close_fn()
