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
from prefect.task_runners import ThreadPoolTaskRunner

from pipelines.rj_smtr__triagem_recursos.constants import (
    LIMIAR_ALTA,
    LIMIAR_BAIXA,
    LIMIAR_DISPERSAO_COT_MAX,
    MAX_DOWNLOADS_SEI_SIMULTANEOS,
    MAX_PAGINAS_PDF,
    MAX_RPS_SOAP_PADRAO,
    MAX_WORKERS_PIPELINE,
    VERSAO_PROMPT_PADRAO,
    VERTEX_LLM_MODEL,
    StatusProcessamento,
    obter_env,
    resolver_banco_url,
)
from pipelines.rj_smtr__triagem_recursos.helpers import garantir_nivel_logs_pipeline
from pipelines.rj_smtr__triagem_recursos.helpers.db_repository import (
    concluir_execucao_pipeline,
    iniciar_execucao_pipeline,
)
from pipelines.rj_smtr__triagem_recursos.helpers.execucoes import resumir_rodada
from pipelines.rj_smtr__triagem_recursos.helpers.infisical import carregar_secrets_infisical_se_necessario
from pipelines.rj_smtr__triagem_recursos.helpers.sei_client import SeiConfig, SeiHybridClient
from pipelines.rj_smtr__triagem_recursos.helpers.sei_soap import SeiSoapConfig
from pipelines.rj_smtr__triagem_recursos.helpers.triage import (
    configurar_semaforo_sei,
    executar_lote_com_checkpoint,
    limpar_cache_cliente_llm,
)
from pipelines.rj_smtr__triagem_recursos.tasks import (
    task_aplicar_acoes_sei_lote,
    task_buscar_processos_pendentes,
    task_carregar_artefatos_referencia,
    task_gerar_sumario_lote,
    task_persistir_lote_resultados,
    task_planejar_distribuicao_lote,
    task_sincronizar_referencias_sei,
    task_triar_processo_individual,
)
from prefect_rj_iplanrio.logging import get_logger

logger = get_logger(__name__)


def _id_flow_run() -> str | None:
    """Id da execução no Prefect (para cruzar a rodada com o log); ``None`` fora de um flow run."""
    try:
        from prefect.runtime import flow_run  # noqa: PLC0415

        valor = flow_run.get_id()
    except Exception:
        return None
    return str(valor) if valor else None


def _criar_cliente_sei_padrao(
    *,
    is_local: bool,
    max_downloads_sei: int,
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
    incluir_parecer_verdes: bool = True,
    classes_auto_parecer: list[str] | None = None,
    max_rps_soap: float = MAX_RPS_SOAP_PADRAO,
    cota_por_jarista: int | None = None,
    jaristas_override: list[str] | None = None,
    mapa_modelos: dict[str, Any] | None = None,
    modo_parecer: str | None = None,
    registrar_execucao: bool = True,
) -> dict[str, Any]:
    """Orquestra triagem por IA, distribuição equilibrada entre jaristas e ações seguras no SEI."""
    garantir_nivel_logs_pipeline()
    somente_distribuir = bool(apenas_distribuicao or str(modo_execucao).strip().upper() == "DISTRIBUIR_TRIADOS")
    executar_fase_sei = bool(aplicar_acoes_sei or somente_distribuir)

    logger.info(
        "Iniciando pipeline | Local=%s | Fonte=%s | Modo=%s | ApenasDistribuicao=%s | AcoesSEI=%s (dry_run=%s) | "
        "Limite=%d | DownloadsSEI=%d | MaxRpsSOAP=%.1f",
        is_local,
        fonte_pdf,
        modo_execucao,
        somente_distribuir,
        executar_fase_sei,
        dry_run_acoes_sei,
        limite_lote,
        max_downloads_sei,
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
    precisa_cliente_sei = (fonte_pdf == "sei" and not somente_distribuir) or executar_fase_sei
    if precisa_cliente_sei:
        if cliente_sei is None:
            cliente_sei = _criar_cliente_sei_padrao(
                is_local=is_local,
                max_downloads_sei=max_downloads_sei,
                max_rps_soap=max_rps_soap,
                habilitar_soap=executar_fase_sei,
                permitir_fallback_rest_leitura=bool(executar_fase_sei and dry_run_acoes_sei),
            )
            cliente_proprio = True
        if not getattr(cliente_sei, "token", None) and hasattr(cliente_sei, "autenticar"):
            cliente_sei.autenticar()

    # Migração 014: uma linha por rodada em caixa.execucoes_pipeline (falha de registro nunca para a pipeline)
    db_url_execucao: str | None = None
    if registrar_execucao:
        try:
            db_url_execucao = resolver_banco_url(is_local)
        except RuntimeError:
            logger.warning("Rodada não registrada: URL do banco ausente.")
    execucao_id = (
        iniciar_execucao_pipeline(db_url_execucao, flow_run_id=_id_flow_run(), limite=limite_lote)
        if db_url_execucao
        else None
    )
    estado_execucao, erro_execucao = "CONCLUIDA", None
    resultados: list[dict[str, Any]] = []
    resultado_acoes_sei = None

    configurar_semaforo_sei(max_downloads_sei if fonte_pdf == "sei" else None)
    try:

        if not somente_distribuir:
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

        plano_distribuicao = None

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

            plano_distribuicao = task_planejar_distribuicao_lote(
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
            )

            if plano_distribuicao.total_alocados > 0:
                resultado_acoes_sei = task_aplicar_acoes_sei_lote(
                    plano=plano_distribuicao,
                    cliente_sei=cliente_sei,
                    is_local=is_local,
                    dry_run_acoes_sei=dry_run_acoes_sei,
                    incluir_parecer_verdes=incluir_parecer_verdes,
                    classes_auto_parecer=classes_auto_parecer,
                    mapa_modelos=mapa_modelos,
                    modo_parecer=modo_parecer,
                    referencias_sei=referencias_sei,
                    processos_recem_triados=ids_recem_triados,
                )

        if not resultados and plano_distribuicao is None:
            return {"status": "SEM_DADOS", "total": 0}

        sumario_final = task_gerar_sumario_lote(
            resultados,
            plano_distribuicao=plano_distribuicao,
            resultado_acoes_sei=resultado_acoes_sei,
        )
        if cliente_sei is not None and isinstance(sumario_final, dict):
            if hasattr(cliente_sei, "metricas_rest"):
                sumario_final["telemetria_sei_rest"] = cliente_sei.metricas_rest
            if hasattr(cliente_sei, "metricas_soap") and cliente_sei.metricas_soap is not None:
                sumario_final["telemetria_sei_soap"] = cliente_sei.metricas_soap
            if hasattr(cliente_sei, "metricas_cache"):
                sumario_final["telemetria_sei_cache"] = cliente_sei.metricas_cache
        return sumario_final
    except BaseException as exc:
        estado_execucao = "INTERROMPIDA" if isinstance(exc, KeyboardInterrupt) else "ERRO"
        erro_execucao = type(exc).__name__  # só o tipo: a mensagem pode trazer dado de processo
        raise
    finally:
        if execucao_id and db_url_execucao:
            processados, erros, tempos = resumir_rodada(resultados, resultado_acoes_sei)
            concluir_execucao_pipeline(
                db_url_execucao,
                execucao_id,
                estado=estado_execucao,
                processados=processados,
                erros=erros,
                tempos_por_etapa=tempos,
                erro=erro_execucao,
            )
        configurar_semaforo_sei(None)
        limpar_cache_cliente_llm()
        if cliente_proprio and cliente_sei is not None:
            close_fn = getattr(cliente_sei, "close", None)
            if callable(close_fn):
                close_fn()
