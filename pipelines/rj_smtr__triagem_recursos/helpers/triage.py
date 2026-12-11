"""Motor analítico de triagem processual individual e consolidação operacional do lote.

Descrição Técnica & Arquitetura:
Coordena a esteira analítica completa para cada recurso administrativo individual.
Opera estritamente em memória RAM para garantir conformidade com a LGPD (sem salvar PDFs
em disco nem no Cloud Storage). Executa o fluxo em etapas:
1. Obtenção do stream binário do PDF (via pasta local ou API REST do SEI-Rio).
2. Smart Windowing para retenção seletiva das primeiras laudas (núcleo da petição).
3. Inferência primária N=1 (T=0.0) com a LLM (Gemini 3.7 Flash via Bifrost).
4. Saneamento por guardrails epistêmicos e extração lazy de OCR na lauda citada.
5. Extração dos 8 sinais epistêmicos e meta-calibração probabilística via LightGBM (P_cal).
6. Construção do conjunto conformal condicional por classe (CCCP).
7. Bifurcação sequencial adaptativa:
   - Se P_cal >= 0.85 e |C(X)| == 1: promoção direta para Faixa Verde.
   - Se 0.50 <= P_cal < 0.85: disparo obrigatório do Estágio N=2 (T=0.70), medição de
     dispersão semântica (Delta_CoT) e atualização Bayesiana em escala de log-odds.
   - Se P_cal < 0.50: roteamento direto para Faixa Vermelha / HITL.
8. Contabilidade analítica de tokens, custos reais e economia de Prompt Caching.

Fluxo de Dependências:
- Consumidores Diretos:
  * `tasks.py`: invocado por `task_triar_processo_individual` para cada processo do lote
    e por `task_gerar_sumario_lote` para consolidar o sumário estatístico-financeiro.
- Dependências Diretas:
  * `constants.py`: importa limiares de confiança (0.85 e 0.50), parâmetros e enums de rotas e faixas.
  * `helpers/storage.py`: carrega os bytes do PDF diretamente em buffer de memória RAM.
  * `helpers/windowing.py`: trunca o PDF para a janela de contexto configurada (máximo 20 laudas).
  * `helpers/providers/openai_client.py`: efetua a chamada multimodal estruturada no gateway Bifrost.
  * `helpers/guardrails.py`: valida e corrige alucinações epistêmicas na resposta da LLM.
  * `helpers/ocr_engine.py`: extrai o texto físico da página apontada como evidência pelo modelo.
  * `helpers/feature_extractor.py`: calcula os 8 sinais epistêmicos (similaridade, Mahalanobis, k-NN).
  * `helpers/meta_calibrator.py`: computa a probabilidade calibrada supervisionada P_cal.
  * `helpers/conformal.py`: constrói o prediction set conforme para mensurar ambiguidade de classes.
  * `helpers/router.py`: provê a lógica de N=2 sob incerteza moderada, cálculo de Delta_CoT e Bayes log-odds.
  * `helpers/cost_analyzer.py`: apura o custo de tokens em dólares e o valor economizado com cache.
"""

import threading
import time
from collections import deque
from collections.abc import Callable, Iterable
from contextlib import nullcontext
from datetime import UTC, datetime
from typing import Any, Protocol

import polars as pl

from pipelines.rj_smtr__triagem_recursos.constants import (
    BETA_CONSENSO,
    BETA_DIVERGENCIA,
    LIMIAR_ALTA,
    LIMIAR_BAIXA,
    LIMIAR_DISPERSAO_COT_MAX,
    LIMIAR_FAIXA_AMARELA_PISO,
    LLM_PROVIDER,
    MAX_PAGINAS_PDF,
    VERTEX_LLM_MODEL,
    FaixaOperacional,
    RotaExecucao,
    StatusProcessamento,
    obter_env,
)
from pipelines.rj_smtr__triagem_recursos.helpers.cost_analyzer import (
    calcular_custo_chamada,
)
from pipelines.rj_smtr__triagem_recursos.helpers.feature_extractor import (
    extrair_sinais_epistemicos,
)
from pipelines.rj_smtr__triagem_recursos.helpers.guardrails import (
    aplicar_guardrail_epistemico,
)
from pipelines.rj_smtr__triagem_recursos.helpers.meta_calibrator import (
    predizer_probabilidade_calibrada,
)
from pipelines.rj_smtr__triagem_recursos.helpers.ocr_engine import (
    extrair_ocr_pagina_especifica,
)
from pipelines.rj_smtr__triagem_recursos.helpers.providers.base import BaseLLMClient
from pipelines.rj_smtr__triagem_recursos.helpers.router import (
    atualizar_probabilidade_bayesiana_log_odds,
    calcular_dispersao_cot,
    construir_prediction_set_aps,
)
from pipelines.rj_smtr__triagem_recursos.helpers.storage import carregar_bytes_pdf
from pipelines.rj_smtr__triagem_recursos.helpers.windowing import (
    extrair_smart_window_pdf,
)
from prefect_rj_iplanrio.logging import get_logger

logger = get_logger(__name__)

_TAMANHO_TUPLA_PAR = 2
_LLM_CLIENT_LOCK = threading.Lock()
_LLM_CLIENT_CACHE: dict[tuple[str, str, str], BaseLLMClient] = {}
_SEI_SEMAPHORE_LOCK = threading.Lock()
_SEI_SEMAPHORE_STATE: dict[str, threading.Semaphore | None] = {"semaphore": None}


def configurar_semaforo_sei(max_downloads: int | None) -> None:
    """Define ou remove o semáforo compartilhado de downloads simultâneos no SEI."""
    with _SEI_SEMAPHORE_LOCK:
        _SEI_SEMAPHORE_STATE["semaphore"] = threading.Semaphore(max(1, max_downloads)) if max_downloads else None


def obter_semaforo_sei() -> threading.Semaphore | None:
    """Retorna o semáforo ativo de controle de downloads no SEI (ou None se ilimitado)."""
    with _SEI_SEMAPHORE_LOCK:
        return _SEI_SEMAPHORE_STATE["semaphore"]


def limpar_cache_cliente_llm() -> None:
    """Limpa e fecha instâncias em cache de clientes LLM (uso em testes/shutdown)."""
    with _LLM_CLIENT_LOCK:
        clientes = list(_LLM_CLIENT_CACHE.values())
        _LLM_CLIENT_CACHE.clear()
    for cliente in clientes:
        close_fn = getattr(cliente, "close", None)
        if callable(close_fn):
            close_fn()


def obter_cliente_llm(modelo: str | None = None) -> BaseLLMClient:
    """Return a thread-safe cached LLM client reusing persistent HTTP connections."""
    p = (obter_env("LLM_PROVIDER") or LLM_PROVIDER or "openai").strip().lower()
    target_model = modelo or obter_env("LLM_MODEL") or VERTEX_LLM_MODEL
    base_url = (obter_env("BIFROST_BASE_URL") or "") if p not in ("google", "vertex", "gemini") else "google"
    chave = (p, target_model, base_url)

    with _LLM_CLIENT_LOCK:
        cached = _LLM_CLIENT_CACHE.get(chave)
        if cached is not None:
            return cached

        if p in ("google", "vertex", "gemini"):
            from pipelines.rj_smtr__triagem_recursos.helpers.providers.google_client import (  # noqa: PLC0415
                GoogleLLMClient,
            )

            cliente: BaseLLMClient = GoogleLLMClient(default_model=target_model)
        else:
            from pipelines.rj_smtr__triagem_recursos.helpers.providers.openai_client import (  # noqa: PLC0415
                OpenAILLMClient,
            )

            cliente = OpenAILLMClient(default_model=target_model)

        _LLM_CLIENT_CACHE[chave] = cliente
        return cliente


def montar_resultado_erro_arquivo(  # noqa: PLR0913, PLR0917
    processo_id: str,
    id_doc_sei: Any,
    numero_sei: str,
    calibracao_id: Any,
    modelo_llm: str,
    versao_prompt: str,
    exc: Exception,
    t_inicio: float,
    protocolo_documento_sei: str | None = None,
) -> dict[str, Any]:
    """Constrói payload canônico HITL_ERRO_ARQUIVO para falhas de obtenção/leitura de PDF."""
    return {
        "processo_id": processo_id,
        "id_documento_sei": id_doc_sei,
        "protocolo_documento_sei": protocolo_documento_sei,
        "numero_processo_sei": numero_sei,
        "calibracao_id": calibracao_id,
        "modelo_llm": modelo_llm,
        "versao_prompt": versao_prompt,
        "n1_classe_predita": "OUTROS",
        "n1_encaminhamento": "REVISAO_HUMANA",
        "n1_cot_justificativa": f"Falha de integridade do documento ou download no SEI: {exc}",
        "n1_lauda_evidencia": 1,
        "n1_frase_citada": "",
        "n1_tipo_citacao": "DOCUMENTO_ILEGIVEL",
        "sinais_epistemicos": {},
        "probabilidade_calibrada": 0.0,
        "probabilidade_final": 0.0,
        "conjunto_conformal": ["OUTROS"],
        "tamanho_conjunto_conformal": 1,
        "rota_execucao": "HITL_ERRO_ARQUIVO",
        "faixa_operacional": "VERMELHA",
        "estagio2_executado": False,
        "n2_classe_predita": None,
        "n2_cot_justificativa": None,
        "n2_delta_cot_dispersao": None,
        "n2_log_odds_atualizado": None,
        "status_fila": StatusProcessamento.ERRO_PROCESSAMENTO.value,
        "status_triagem": "ERRO_PDF_CORROMPIDO",
        "tokens_prompt_total": 0,
        "tokens_completion": 0,
        "tokens_cached": 0,
        "custo_real_usd": 0.0,
        "custo_sem_cache_usd": 0.0,
        "economia_cache_usd": 0.0,
        "tempo_execucao_s": round(time.time() - t_inicio, 3),
        "auditoria_sistema": {
            "erro_detalhado": str(exc),
            "status": "ERRO_PDF_CORROMPIDO",
        },
    }


def preparar_documento_processo(  # noqa: PLR0913, PLR0917
    processo: dict[str, Any],
    artefatos: dict[str, Any],
    fonte_pdf: str = "sei",
    cliente_sei: Any | None = None,
    max_paginas: int = MAX_PAGINAS_PDF,
    modelo_llm: str = VERTEX_LLM_MODEL,
) -> dict[str, Any]:
    """Executa o estágio 1: download em RAM e recorte Smart Window do PDF (descartando bruto)."""
    id_procedimento_sei = processo.get("id_procedimento_sei")
    id_doc_sei = processo.get("id_documento_sei")
    protocolo_doc_sei: str | None = processo.get("protocolo_documento_sei")
    processo_id = str(processo.get("processo_id", ""))
    numero_sei = str(processo.get("numero_processo_sei", "SEI_SEM_NUMERO"))
    calibracao_id = artefatos.get("calibracao_id")
    versao_prompt = artefatos.get("versao_prompt", "v4_baseline")

    t_inicio = time.time()
    logger.info(
        "Iniciando triagem do processo SEI: %s (Fonte: %s)",
        numero_sei,
        fonte_pdf,
    )

    t0_download = time.perf_counter()
    try:
        if fonte_pdf == "sei" and cliente_sei is not None:
            if hasattr(cliente_sei, "obter_pdf_recurso_com_metadados") and id_procedimento_sei:
                id_doc_sei, proto_obtido, pdf_bytes = cliente_sei.obter_pdf_recurso_com_metadados(
                    id_procedimento_sei
                )
                protocolo_doc_sei = proto_obtido or protocolo_doc_sei
                processo["id_documento_sei"] = id_doc_sei
                if protocolo_doc_sei:
                    processo["protocolo_documento_sei"] = protocolo_doc_sei
                if not processo.get("data_autuacao") and hasattr(cliente_sei, "obter_data_autuacao_em_cache"):
                    dt_cache = cliente_sei.obter_data_autuacao_em_cache(id_procedimento_sei)
                    if dt_cache:
                        processo["data_autuacao"] = dt_cache
            elif hasattr(cliente_sei, "obter_pdf_recurso_processo") and id_procedimento_sei:
                id_doc_sei, pdf_bytes = cliente_sei.obter_pdf_recurso_processo(id_procedimento_sei)
                processo["id_documento_sei"] = id_doc_sei
            else:
                pdf_bytes = carregar_bytes_pdf(
                    identificador=id_doc_sei or processo.get("nome_arquivo_origem", ""),
                    fonte_pdf=fonte_pdf,
                    cliente_sei=cliente_sei,
                )
        else:
            pdf_bytes = carregar_bytes_pdf(
                identificador=processo["nome_arquivo_origem"],
                fonte_pdf=fonte_pdf,
                cliente_sei=cliente_sei,
            )

        if not pdf_bytes:
            raise ValueError(f"Arquivo de recurso vazio ou nulo para o processo {numero_sei}.")

        t_download = time.perf_counter() - t0_download
        t0_window = time.perf_counter()
        pdf_window_bytes = extrair_smart_window_pdf(pdf_bytes, max_paginas=max_paginas)
        del pdf_bytes
        t_window = time.perf_counter() - t0_window
    except Exception as exc:
        t_download = time.perf_counter() - t0_download
        logger.error(
            "Falha na obtenção/validação do PDF para o processo %s (%.2fs): %s",
            numero_sei,
            t_download,
            exc,
        )
        return {
            "ok": False,
            "processo": processo,
            "resultado_erro": montar_resultado_erro_arquivo(
                processo_id=processo_id,
                id_doc_sei=id_doc_sei,
                numero_sei=numero_sei,
                calibracao_id=calibracao_id,
                modelo_llm=modelo_llm,
                versao_prompt=versao_prompt,
                exc=exc,
                t_inicio=t_inicio,
                protocolo_documento_sei=protocolo_doc_sei,
            ),
        }

    return {
        "ok": True,
        "processo": processo,
        "id_documento_sei": id_doc_sei,
        "protocolo_documento_sei": protocolo_doc_sei,
        "pdf_window_bytes": pdf_window_bytes,
        "t_download": t_download,
        "t_window": t_window,
        "t_inicio": t_inicio,
    }


def classificar_documento_preparado(  # noqa: PLR0912, PLR0913, PLR0915, PLR0917
    documento_preparado: dict[str, Any],
    artefatos: dict[str, Any],
    limiar_alta: float = LIMIAR_ALTA,
    limiar_baixa: float = LIMIAR_BAIXA,
    limiar_dispersao_max: float = LIMIAR_DISPERSAO_COT_MAX,
    modelo_llm: str = VERTEX_LLM_MODEL,
    reasoning_effort: str = "medium",
    executar_n2: bool = True,
) -> dict[str, Any]:
    """Executa o estágio 2: inferência multimodal, OCR, calibração e roteamento N=2."""
    if not documento_preparado.get("ok"):
        return dict(documento_preparado["resultado_erro"])

    processo: dict[str, Any] = documento_preparado["processo"]
    id_doc_sei = documento_preparado.get("id_documento_sei")
    protocolo_doc_sei = documento_preparado.get("protocolo_documento_sei") or processo.get("protocolo_documento_sei")
    # Consome e descarta referencias binarias do payload assim que capturadas em variaveis locais
    pdf_window_bytes: bytes = documento_preparado.pop("pdf_window_bytes")
    pdf_ocr_bytes: bytes = documento_preparado.pop("pdf_bytes", None) or pdf_window_bytes
    t_download = float(documento_preparado.get("t_download", 0.0))
    t_window = float(documento_preparado.get("t_window", 0.0))
    t_inicio = float(documento_preparado.get("t_inicio", time.time()))

    nome_arquivo = processo.get("nome_arquivo_origem") or f"{processo.get('numero_processo_sei', 'doc')}.pdf"
    processo_id = str(processo.get("processo_id", ""))
    numero_sei = str(processo.get("numero_processo_sei", "SEI_SEM_NUMERO"))

    calibrador = artefatos["calibrador"]
    conformal = artefatos["conformal"]
    prompt_sistema = artefatos["prompt_sistema"]
    calibracao_id = artefatos.get("calibracao_id")
    versao_prompt = artefatos.get("versao_prompt", "v4_baseline")
    stats_classes = getattr(calibrador, "estatisticas_classes", None)

    cliente_llm = obter_cliente_llm(modelo=modelo_llm)

    # 2. Inferência Primária N=1 (T=0.0)
    t0_gemini_n1 = time.perf_counter()
    decisao_1, usage_1 = cliente_llm.classificar(
        pdf_bytes=pdf_window_bytes,
        prompt_sistema=prompt_sistema,
        modelo=modelo_llm,
        temperature=0.0,
        reasoning_effort=reasoning_effort,
    )
    t_gemini_n1 = time.perf_counter() - t0_gemini_n1
    if decisao_1 is None:
        raise ValueError(f"A LLM retornou decisão nula para o processo {numero_sei}")

    decisao_1 = aplicar_guardrail_epistemico(decisao_1)
    hipotese_1_str = str(
        decisao_1.hipotese_legal.value if hasattr(decisao_1.hipotese_legal, "value") else decisao_1.hipotese_legal
    )

    # 3. Lazy OCR com tolerância de lauda adjacente
    t0_ocr = time.perf_counter()
    texto_ocr, ocr_conf = "", 0.0
    if decisao_1.pagina_evidencia and decisao_1.pagina_evidencia > 0:
        resultado_ocr = extrair_ocr_pagina_especifica(
            pdf_origem=pdf_ocr_bytes,
            num_pagina=decisao_1.pagina_evidencia,
            dpi=150,
            idioma="por",
            frase_procurada=decisao_1.frase_justificativa,
        )
        if resultado_ocr and isinstance(resultado_ocr, tuple) and len(resultado_ocr) == _TAMANHO_TUPLA_PAR:
            texto_ocr, ocr_conf = resultado_ocr
    t_ocr = time.perf_counter() - t0_ocr

    # 4. Extração das 8 features ativas
    t0_signals = time.perf_counter()
    sinais_1 = extrair_sinais_epistemicos(
        decisao=decisao_1,
        texto_ocr_pagina=texto_ocr,
        tesseract_mean_conf=ocr_conf,
        estatisticas_classes=stats_classes,
    )
    t_signals = time.perf_counter() - t0_signals

    # 5. Meta-calibração tabular supervisionada
    t0_calib = time.perf_counter()
    p_cal_1 = predizer_probabilidade_calibrada(sinais_1, calibrador)
    set_conformal = construir_prediction_set_aps(
        decisao=decisao_1,
        p_cal=p_cal_1,
        estatisticas_classes=stats_classes,
        alpha=getattr(conformal, "alpha", 0.05),
    )
    t_calib = time.perf_counter() - t0_calib

    # 6. Avaliação do roteamento adaptativo
    if p_cal_1 >= limiar_alta and len(set_conformal) <= 1:
        rota_inicial = RotaExecucao.N1_DIRETO.value
    elif p_cal_1 < limiar_baixa or len(set_conformal) == 0:
        rota_inicial = RotaExecucao.HITL_BAIXA_CONFIANCA.value
    else:
        rota_inicial = "CANDIDATO_N2"

    estagio2_executado = False
    delta_cot = None
    log_odds_atualizado = None
    p_final = p_cal_1
    decisao_2 = None
    usage_2 = {"prompt_tokens": 0, "completion_tokens": 0, "cached_tokens": 0}
    t_gemini_n2 = 0.0

    # 7. Estágio N=2 Condicional (T=0.7)
    if rota_inicial == "CANDIDATO_N2":
        if executar_n2:
            logger.info(
                "Incerteza operacional em %s (p1=%.3f). Disparando N=2 (T=0.7)...",
                numero_sei,
                p_cal_1,
            )
            t0_gemini_n2 = time.perf_counter()
            decisao_2, usage_2 = cliente_llm.classificar(
                pdf_bytes=pdf_window_bytes,
                prompt_sistema=prompt_sistema,
                modelo=modelo_llm,
                temperature=0.7,
                reasoning_effort=reasoning_effort,
            )
            t_gemini_n2 = time.perf_counter() - t0_gemini_n2
            decisao_2 = aplicar_guardrail_epistemico(decisao_2)
            estagio2_executado = True

            hip_1 = hipotese_1_str
            hip_2 = str(
                decisao_2.hipotese_legal.value
                if hasattr(decisao_2.hipotese_legal, "value")
                else decisao_2.hipotese_legal
            )

            delta_cot = calcular_dispersao_cot(
                decisao_1.justificativa_analise_previa,
                decisao_2.justificativa_analise_previa,
            )

            resultado_bayes = atualizar_probabilidade_bayesiana_log_odds(
                p_1=p_cal_1,
                hip_1=hip_1,
                hip_2=hip_2,
                delta_cot=delta_cot,
                beta_consenso=BETA_CONSENSO,
                beta_divergencia=BETA_DIVERGENCIA,
            )
            if resultado_bayes and isinstance(resultado_bayes, tuple) and len(resultado_bayes) == _TAMANHO_TUPLA_PAR:
                p_final, rota_final = resultado_bayes
            else:
                p_final = p_cal_1
                if hip_1 == hip_2 and (delta_cot or 0.0) <= limiar_dispersao_max:
                    rota_final = RotaExecucao.N2_CONSENSO.value
                else:
                    rota_final = RotaExecucao.HITL_DIVERGENCIA_DUPLA.value

            log_odds_atualizado = p_final
            if rota_final == RotaExecucao.HITL_DIVERGENCIA_DUPLA.value:
                set_conformal = {hip_1, hip_2}
        else:
            # Sem N=2, NUNCA registrar falso consenso de segundo estagio
            rota_final = RotaExecucao.HITL_BAIXA_CONFIANCA.value
    else:
        rota_final = rota_inicial

    # 8. Faixa Operacional (Piso de 0.50 fixo para Faixa Amarela)
    if p_final >= limiar_alta:
        faixa = FaixaOperacional.VERDE.value
    elif p_final >= LIMIAR_FAIXA_AMARELA_PISO:
        faixa = FaixaOperacional.AMARELA.value
    else:
        faixa = FaixaOperacional.VERMELHA.value

    # 9. Consolidação dos tokens reais consumidos
    total_prompt_tokens = usage_1.get("prompt_tokens", 0) + usage_2.get("prompt_tokens", 0)
    total_completion_tokens = usage_1.get("completion_tokens", 0) + usage_2.get("completion_tokens", 0)
    total_cached_tokens = usage_1.get("cached_tokens", 0) + usage_2.get("cached_tokens", 0)

    tempo_total = round(time.time() - t_inicio, 2)
    tempos_etapas = {
        "download_sei_s": round(t_download, 3),
        "janela_extracao_s": round(t_window, 3),
        "gemini_n1_s": round(t_gemini_n1, 3),
        "ocr_s": round(t_ocr, 3),
        "sinais_s": round(t_signals, 3),
        "calibracao_s": round(t_calib, 3),
        "gemini_n2_s": round(t_gemini_n2, 3),
        "tempo_total_s": tempo_total,
    }

    info_custo = calcular_custo_chamada(
        modelo=modelo_llm,
        prompt_tokens=total_prompt_tokens,
        completion_tokens=total_completion_tokens,
        cached_tokens=total_cached_tokens,
        aplicar_cache_estatico=False,
    )

    aud_dict = {}
    if hasattr(decisao_1, "auditoria_sistema") and decisao_1.auditoria_sistema:
        aud = decisao_1.auditoria_sistema
        aud_dict = {
            "prefixo_auto": getattr(aud, "prefixo_auto", None),
            "codigo_status": getattr(aud, "codigo_status", None),
            "fase_descricao": getattr(aud, "fase_descricao", None),
            "possui_espelho_nada_consta": getattr(aud, "possui_espelho_nada_consta", True),
        }

    logger.info(
        "ETAPAS [%s]: SEI Download=%.2fs | Window=%.2fs | Gemini N=1=%.2fs "
        "| OCR=%.2fs | Sinais=%.2fs | Calibração=%.2fs | N=2=%.2fs | TOTAL=%.2fs",
        numero_sei,
        t_download,
        t_window,
        t_gemini_n1,
        t_ocr,
        t_signals,
        t_calib,
        t_gemini_n2,
        tempo_total,
    )
    logger.info(
        "Triagem de %s concluída em %.2fs | Faixa: %s | p_final: %.4f | Rota: %s | Tokens: In=%d, Out=%d",
        numero_sei,
        tempo_total,
        faixa,
        p_final,
        rota_final,
        total_prompt_tokens,
        total_completion_tokens,
    )

    return {
        "processo_id": processo_id,
        "numero_processo_sei": numero_sei,
        "nome_arquivo_origem": nome_arquivo,
        "ouro_hipotese": processo.get("ouro_hipotese"),
        "ouro_encaminhamento": processo.get("ouro_encaminhamento"),
        "calibracao_id": calibracao_id,
        "modelo_llm": modelo_llm,
        "versao_prompt": versao_prompt,
        "id_documento_sei": id_doc_sei,
        "protocolo_documento_sei": protocolo_doc_sei,
        "n1_classe_predita": hipotese_1_str,
        "n1_encaminhamento": str(
            decisao_1.encaminhamento.value if hasattr(decisao_1.encaminhamento, "value") else decisao_1.encaminhamento
        ),
        "n1_cot_justificativa": decisao_1.justificativa_analise_previa,
        "n1_lauda_evidencia": decisao_1.pagina_evidencia,
        "n1_frase_citada": decisao_1.frase_justificativa,
        "n1_tipo_citacao": str(
            decisao_1.tipo_citacao.value if hasattr(decisao_1.tipo_citacao, "value") else decisao_1.tipo_citacao
        ),
        "sinais_epistemicos": sinais_1.to_dict(),
        "auditoria_sistema": aud_dict,
        "probabilidade_calibrada": p_cal_1,
        "conjunto_conformal": list(set_conformal),
        "tamanho_conjunto_conformal": len(set_conformal),
        "estagio2_executado": estagio2_executado,
        "n2_classe_predita": (
            str(
                decisao_2.hipotese_legal.value
                if hasattr(decisao_2.hipotese_legal, "value")
                else decisao_2.hipotese_legal
            )
            if decisao_2
            else None
        ),
        "n2_cot_justificativa": (decisao_2.justificativa_analise_previa if decisao_2 else None),
        "n2_delta_cot_dispersao": delta_cot,
        "n2_log_odds_atualizado": log_odds_atualizado,
        "probabilidade_final": p_final,
        "rota_execucao": rota_final,
        "faixa_operacional": faixa,
        "tokens_prompt_total": total_prompt_tokens,
        "tokens_completion": total_completion_tokens,
        "tokens_cached": total_cached_tokens,
        "custo_real_usd": info_custo["custo_total_usd"],
        "custo_sem_cache_usd": info_custo["custo_sem_cache_usd"],
        "economia_cache_usd": info_custo["economia_cache_usd"],
        "custo_estimado_usd": info_custo["custo_total_usd"],
        "tempo_execucao_s": tempo_total,
        "tempos_etapas": tempos_etapas,
        "data_autuacao": processo.get("data_autuacao"),
    }


def triar_processo(  # noqa: PLR0913, PLR0917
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
    """Executa estágio 1 (download sob semáforo SEI) e estágio 2 (classificação) em RAM."""
    _ = is_local
    semaforo = obter_semaforo_sei() if fonte_pdf == "sei" else None
    with semaforo if semaforo is not None else nullcontext():
        documento = preparar_documento_processo(
            processo=processo,
            artefatos=artefatos,
            fonte_pdf=fonte_pdf,
            cliente_sei=cliente_sei,
            max_paginas=max_paginas,
            modelo_llm=modelo_llm,
        )
    try:
        return classificar_documento_preparado(
            documento_preparado=documento,
            artefatos=artefatos,
            limiar_alta=limiar_alta,
            limiar_baixa=limiar_baixa,
            limiar_dispersao_max=limiar_dispersao_max,
            modelo_llm=modelo_llm,
            reasoning_effort=reasoning_effort,
            executar_n2=executar_n2,
        )
    finally:
        documento.pop("pdf_window_bytes", None)
        documento.pop("pdf_bytes", None)


class FutureProtocol(Protocol):
    """Contrato mínimo de futuros compatível com Prefect e ThreadPoolExecutor."""

    def result(self, timeout: float | None = None) -> Any:
        """Obtém o resultado do futuro."""
        ...


_STATUS_HTTP_NAO_RETENTAVEIS = frozenset({400, 401, 402, 403})
_PADROES_ERRO_PERMANENTE_LLM = (
    "budget exceeded",
    "not allowed for virtual key",
    "cannot exceed",
    "invalid api key",
    "permissiondenied",
    "authenticationerror",
    "badrequesterror",
    "error code: 400",
    "error code: 401",
    "error code: 402",
    "error code: 403",
)
_PADROES_ERRO_DADO_ISOLADO_SEI = (
    "documento não encontrado",
    "documento nao encontrado",
    "arquivo não encontrado no repositório",
    "arquivo nao encontrado no repositorio",
    "nenhum documento anexado",
    "nenhum pdf valido",
    "nenhum pdf válido",
)
_PADROES_ERRO_INFRA_SEI = (
    "502",
    "503",
    "504",
    "upstream request timeout",
    "timed out",
    "timeout",
    "erro de transporte",
    "indisponivel",
    "indisponível",
    "connection",
)


class CircuitBreakerTriagemError(RuntimeError):
    """Exceção levantada quando falhas consecutivas de sistema acionam parada segura com checkpoint salvo."""

    def __init__(
        self,
        mensagem: str,
        *,
        motivo: str,
        falhas_consecutivas: int,
        total_processados: int,
        total_persistidos: int,
    ) -> None:
        super().__init__(mensagem)
        self.motivo = motivo
        self.falhas_consecutivas = falhas_consecutivas
        self.total_processados = total_processados
        self.total_persistidos = total_persistidos


def eh_erro_permanente_llm(exc_or_msg: Any) -> bool:
    """Identifica falhas não retentáveis de billing/auth/payload (HTTP 400/401/402/403)."""
    if exc_or_msg is None:
        return False
    status_code = getattr(exc_or_msg, "status_code", None)
    if isinstance(status_code, int) and status_code in _STATUS_HTTP_NAO_RETENTAVEIS:
        return True
    nome_cls = type(exc_or_msg).__name__.lower() if isinstance(exc_or_msg, BaseException) else ""
    texto = f"{nome_cls} {exc_or_msg}".lower()
    return any(p in texto for p in _PADROES_ERRO_PERMANENTE_LLM)


def eh_erro_infra_sei(erro_detalhado: str | None) -> bool:
    """Diferencia falha sistêmica/timeout no SEI de processo isolado sem anexo/arquivo."""
    texto = str(erro_detalhado or "").strip().lower()
    if not texto or any(p in texto for p in _PADROES_ERRO_DADO_ISOLADO_SEI):
        return False
    return any(p in texto for p in _PADROES_ERRO_INFRA_SEI)


def resolver_futuro_com_diagnostico(futuro: Any, etapa: str) -> tuple[Any | None, str | None]:
    """Resolve futuro Prefect ou padrão retornando ``(resultado, erro_texto)`` sem interromper o lote."""
    try:
        res = futuro.result(raise_on_failure=False)
    except TypeError:
        try:
            return futuro.result(), None
        except Exception as exc:
            logger.error("Falha irrecuperável na etapa %s: %s", etapa, exc)
            return None, f"{type(exc).__name__}: {exc}"
    except Exception as exc:
        logger.error("Falha irrecuperável na etapa %s: %s", etapa, exc)
        return None, f"{type(exc).__name__}: {exc}"

    if isinstance(res, BaseException):
        logger.error("Falha irrecuperável na etapa %s: %s", etapa, res)
        return None, f"{type(res).__name__}: {res}"
    if hasattr(res, "is_failed") and callable(res.is_failed) and res.is_failed():
        msg = str(getattr(res, "message", None) or res)
        logger.error("Falha irrecuperável na etapa %s: %s", etapa, msg)
        return None, msg
    return res, None


def resolver_futuro_seguro(futuro: Any, etapa: str) -> Any | None:
    """Resolve futuro Prefect ou padrão registrando falha sem interromper o lote."""
    res, _ = resolver_futuro_com_diagnostico(futuro, etapa)
    return res


def _registrar_resultado_e_flush(
    res: dict[str, Any],
    resultados: list[dict[str, Any]],
    buffer_lote: list[dict[str, Any]],
    ao_concluir_lote: Callable[[list[dict[str, Any]]], None] | None,
    tamanho_lote_persistencia: int,
) -> None:
    """Acumula resultado valido e dispara checkpoint incremental quando atingir o tamanho do lote."""
    resultados.append(res)
    buffer_lote.append(res)
    if ao_concluir_lote is not None and len(buffer_lote) >= tamanho_lote_persistencia:
        ao_concluir_lote(list(buffer_lote))
        buffer_lote.clear()


def _classificar_falha_sistema(res: Any, erro_texto: str | None) -> tuple[bool, str | None]:
    """Indica se o desfecho do item representa falha sistêmica contável para circuit breaker."""
    if not isinstance(res, dict) or "processo_id" not in res:
        return True, erro_texto or "excecao_ou_timeout_task"
    if res.get("status_fila") == StatusProcessamento.ERRO_PROCESSAMENTO.value:
        aud = res.get("auditoria_sistema") or {}
        det = str(aud.get("erro_detalhado") or res.get("n1_cot_justificativa") or "").strip()
        if eh_erro_infra_sei(det):
            return True, det
        return False, None
    return False, None


def _desarmar_futuros_e_flush(  # noqa: PLR0913
    *,
    futuros_restantes: list[Any],
    buffer_lote: list[dict[str, Any]],
    ao_concluir_lote: Callable[[list[dict[str, Any]]], None] | None,
    resultados: list[dict[str, Any]],
    falhas_consecutivas: int,
    erros_recentes: list[str],
) -> None:
    """Cancela futuros ainda não iniciados, salva resultados pendentes e levanta erro descritivo."""
    for fut in futuros_restantes:
        cancel_fn = getattr(fut, "cancel", None)
        if callable(cancel_fn):
            try:
                cancel_fn()
            except Exception:
                pass

    persistidos_flush = 0
    if buffer_lote and ao_concluir_lote is not None:
        persistidos_flush = len(buffer_lote)
        ao_concluir_lote(list(buffer_lote))
        buffer_lote.clear()

    ultimo_erro = (erros_recentes[-1] if erros_recentes else "erro_sistema")[:220]
    msg = (
        f"CIRCUIT BREAKER ACIONADO após {falhas_consecutivas} falhas consecutivas de sistema "
        f"(ex.: {ultimo_erro}). {len(resultados)} resultado(s) processado(s) e salvos com segurança no banco "
        f"(flush final={persistidos_flush})."
    )
    logger.error(msg)
    raise CircuitBreakerTriagemError(
        msg,
        motivo=ultimo_erro,
        falhas_consecutivas=falhas_consecutivas,
        total_processados=len(resultados),
        total_persistidos=len(resultados),
    )


def executar_lote_com_checkpoint(  # noqa: PLR0913, PLR0917
    processos: list[dict[str, Any]],
    submeter_processo: Callable[[dict[str, Any]], FutureProtocol],
    aguardar_concluidos: Callable[[list[Any]], Iterable[Any]],
    ao_concluir_lote: Callable[[list[dict[str, Any]]], None] | None = None,
    tamanho_lote_persistencia: int = 20,
    tamanho_onda: int = 100,
    aquecer_primeiro: bool = True,
    max_falhas_consecutivas_sistema: int = 5,
) -> list[dict[str, Any]]:
    """Orquestra triagem por processo único com warmup, ondas, checkpoint e circuit breaker seguro."""
    if not processos:
        return []

    pendentes: deque[dict[str, Any]] = deque(processos)
    resultados: list[dict[str, Any]] = []
    buffer_lote: list[dict[str, Any]] = []
    lote_cap = max(1, tamanho_lote_persistencia)
    limite_cb = max(0, int(max_falhas_consecutivas_sistema))
    falhas_consecutivas = 0
    erros_recentes: list[str] = []

    def _contabilizar_e_checar_cb(res: Any, erro_texto: str | None, futuros_em_aberto: list[Any]) -> None:
        nonlocal falhas_consecutivas
        eh_falha_sis, desc = _classificar_falha_sistema(res, erro_texto)
        if eh_falha_sis:
            falhas_consecutivas += 1
            if desc:
                erros_recentes.append(desc)
        elif isinstance(res, dict) and res.get("status_fila") != StatusProcessamento.ERRO_PROCESSAMENTO.value:
            falhas_consecutivas = 0
            erros_recentes.clear()

        if limite_cb > 0 and falhas_consecutivas >= limite_cb:
            _desarmar_futuros_e_flush(
                futuros_restantes=futuros_em_aberto,
                buffer_lote=buffer_lote,
                ao_concluir_lote=ao_concluir_lote,
                resultados=resultados,
                falhas_consecutivas=falhas_consecutivas,
                erros_recentes=erros_recentes,
            )

    if aquecer_primeiro and len(pendentes) > 1:
        while pendentes:
            proc_warmup = pendentes.popleft()
            res_warmup, err_warmup = resolver_futuro_com_diagnostico(
                submeter_processo(proc_warmup),
                f"warmup_triagem[{proc_warmup.get('numero_processo_sei', '?')}]",
            )
            if isinstance(res_warmup, dict) and "processo_id" in res_warmup:
                _registrar_resultado_e_flush(res_warmup, resultados, buffer_lote, ao_concluir_lote, lote_cap)
            _contabilizar_e_checar_cb(res_warmup, err_warmup, [])
            if (
                isinstance(res_warmup, dict)
                and "processo_id" in res_warmup
                and res_warmup.get("status_fila") != StatusProcessamento.ERRO_PROCESSAMENTO.value
            ):
                break

    onda_cap = max(lote_cap, tamanho_onda)
    while pendentes:
        lote_atual: list[dict[str, Any]] = []
        while pendentes and len(lote_atual) < onda_cap:
            lote_atual.append(pendentes.popleft())

        futuros = [submeter_processo(proc) for proc in lote_atual]
        concluidos_set: set[int] = set()
        for done_fut in aguardar_concluidos(futuros):
            concluidos_set.add(id(done_fut))
            res, err_txt = resolver_futuro_com_diagnostico(done_fut, "triagem_individual")
            if isinstance(res, dict) and "processo_id" in res:
                _registrar_resultado_e_flush(res, resultados, buffer_lote, ao_concluir_lote, lote_cap)
            restantes = [f for f in futuros if id(f) not in concluidos_set]
            _contabilizar_e_checar_cb(res, err_txt, restantes)

    if buffer_lote and ao_concluir_lote is not None:
        ao_concluir_lote(list(buffer_lote))
        buffer_lote.clear()

    return resultados


def _resumir_distribuicao_sei(
    plano_distribuicao: Any | None,
    resultado_acoes_sei: Any | None,
) -> dict[str, Any]:
    """Consolida métricas de distribuição justa e ações executadas/planejadas no SEI."""
    bloco: dict[str, Any] = {}
    if plano_distribuicao is not None:
        bloco.update(
            {
                "total_elegiveis": int(plano_distribuicao.total_elegiveis),
                "total_alocados": int(plano_distribuicao.total_alocados),
                "nao_alocados": int(plano_distribuicao.nao_alocados),
                "classes_auto_parecer": sorted(plano_distribuicao.classes_auto_parecer),
                "equilibrio_hitl_antes_dif": int(plano_distribuicao.equilibrio_antes.hitl.diferenca),
                "equilibrio_hitl_depois_dif": int(plano_distribuicao.equilibrio_depois.hitl.diferenca),
                "equilibrio_total_antes_dif": int(plano_distribuicao.equilibrio_antes.total.diferenca),
                "equilibrio_total_depois_dif": int(plano_distribuicao.equilibrio_depois.total.diferenca),
                "volume_por_jarista": {
                    atrib.jarista.login: {
                        "novos_total": int(atrib.novos_total),
                        "novos_hitl": int(atrib.novos_hitl),
                        "novos_verde_auto": int(atrib.novos_por_bucket.get("VERDE_AUTO", 0)),
                        "final_total": int(atrib.final_total),
                        "final_hitl": int(atrib.final_hitl),
                    }
                    for atrib in plano_distribuicao.atribuicoes
                },
            }
        )
    if resultado_acoes_sei is not None:
        resultados_sei = list(resultado_acoes_sei.resultados)
        pareceres_inseridos = sum(1 for r in resultados_sei if r.etapa_parecer == "EXECUTADA")
        pareceres_planejados = sum(1 for r in resultados_sei if r.etapa_parecer == "PLANEJADA")
        marcadores_aplicados = sum(1 for r in resultados_sei if r.etapa_marcador == "EXECUTADA")
        marcadores_planejados = sum(1 for r in resultados_sei if r.etapa_marcador == "PLANEJADA")
        tempos_sei = getattr(resultado_acoes_sei, "tempos_por_etapa", None) or {}
        bloco.update(
            {
                "dry_run": bool(resultado_acoes_sei.dry_run),
                "total_planejados": int(resultado_acoes_sei.total_planejados),
                "concluidos": int(resultado_acoes_sei.concluidos),
                "planejados_dry_run": int(resultado_acoes_sei.planejados_dry_run),
                "pareceres_inseridos": pareceres_inseridos,
                "pareceres_planejados": pareceres_planejados,
                "marcadores_aplicados": marcadores_aplicados,
                "marcadores_planejados": marcadores_planejados,
                "processos_pulados_guardrail": int(resultado_acoes_sei.ignorados_guardrail),
                "falhas_parciais": int(resultado_acoes_sei.falhas_parciais),
                "erros": int(resultado_acoes_sei.erros),
                "contagem_por_status": dict(resultado_acoes_sei.contagem_por_status),
                "contagem_por_motivo": dict(resultado_acoes_sei.contagem_por_motivo),
                "circuit_breaker_acionado": bool(getattr(resultado_acoes_sei, "circuit_breaker_acionado", False)),
                "tempos_por_etapa_sei": dict(tempos_sei),
            }
        )
    return bloco


def gerar_sumario_lote(
    resultados: list[dict[str, Any]],
    *,
    plano_distribuicao: Any | None = None,
    resultado_acoes_sei: Any | None = None,
) -> dict[str, Any]:
    """Consolida as métricas operacionais, financeiras e de distribuição/ações no SEI do lote."""
    total = len(resultados)
    bloco_sei = (
        _resumir_distribuicao_sei(plano_distribuicao, resultado_acoes_sei)
        if (plano_distribuicao is not None or resultado_acoes_sei is not None)
        else None
    )

    if total == 0:
        if bloco_sei is None:
            return {}
        sumario_dist = {
            "timestamp": datetime.now(UTC).isoformat(),
            "total": 0,
            "modo_apenas_distribuicao": True,
            "distribuicao_sei": bloco_sei,
        }
        logger.info(
            "SUMÁRIO DISTRIBUIÇÃO / SEI (apenas_distribuicao) | dry_run=%s | alocados=%d | "
            "equilibrio_hitl_dif=%s | pareceres=%d | marcadores=%d | pulados_guardrail=%d",
            bloco_sei.get("dry_run"),
            bloco_sei.get("total_alocados", 0),
            bloco_sei.get("equilibrio_hitl_depois_dif"),
            bloco_sei.get("pareceres_inseridos", 0),
            bloco_sei.get("marcadores_aplicados", 0),
            bloco_sei.get("processos_pulados_guardrail", 0),
        )
        return sumario_dist

    df = pl.DataFrame(resultados)
    colunas = set(df.columns)

    qtd_verde = (
        int((df["faixa_operacional"] == FaixaOperacional.VERDE.value).sum()) if "faixa_operacional" in colunas else 0
    )
    qtd_amarela = (
        int((df["faixa_operacional"] == FaixaOperacional.AMARELA.value).sum()) if "faixa_operacional" in colunas else 0
    )
    qtd_vermelha = (
        int((df["faixa_operacional"] == FaixaOperacional.VERMELHA.value).sum()) if "faixa_operacional" in colunas else 0
    )

    estagio2_sum = int(df["estagio2_executado"].sum()) if "estagio2_executado" in colunas else 0
    total_chamadas = estagio2_sum + total
    mult_chamadas = round(total_chamadas / total, 2)

    custo_total = round(float(df["custo_estimado_usd"].sum()), 4) if "custo_estimado_usd" in colunas else 0.0
    custo_sem_cache = (
        round(float(df["custo_sem_cache_usd"].sum()), 4) if "custo_sem_cache_usd" in colunas else custo_total
    )
    economia_cache = round(float(df["economia_cache_usd"].sum()), 4) if "economia_cache_usd" in colunas else 0.0

    total_tokens_in = int(df["tokens_prompt_total"].sum()) if "tokens_prompt_total" in colunas else 0
    total_tokens_out = int(df["tokens_completion"].sum()) if "tokens_completion" in colunas else 0
    total_tokens_cache = int(df["tokens_cached"].sum()) if "tokens_cached" in colunas else 0
    pct_cache = round((total_tokens_cache / total_tokens_in * 100), 1) if total_tokens_in > 0 else 0.0

    sumario: dict[str, Any] = {
        "timestamp": datetime.now(UTC).isoformat(),
        "total": total,
        "faixa_verde": qtd_verde,
        "faixa_amarela": qtd_amarela,
        "faixa_vermelha": qtd_vermelha,
        "multiplicador_chamadas": mult_chamadas,
        "tokens_prompt_total": total_tokens_in,
        "tokens_cached": total_tokens_cache,
        "tokens_completion": total_tokens_out,
        "taxa_aproveitamento_cache_pct": pct_cache,
        "custo_real_usd": custo_total,
        "custo_sem_cache_usd": custo_sem_cache,
        "economia_cache_usd": economia_cache,
        "custo_usd": custo_total,
        "detalhes": resultados,
    }
    if bloco_sei is not None:
        sumario["distribuicao_sei"] = bloco_sei

    logger.info(
        "SUMÁRIO OPERACIONAL: Total: %d | Verde: %d | Amarela: %d | Vermelha: %d | Chamadas: %.2fx",
        total,
        qtd_verde,
        qtd_amarela,
        qtd_vermelha,
        mult_chamadas,
    )
    logger.info(
        "SUMÁRIO FINANCEIRO / CACHE: Tokens In: %d (Cached: %d | %.1f%%) | Tokens Out: %d "
        "| Custo Real: $%.4f USD | Economia Cache: $%.4f USD",
        total_tokens_in,
        total_tokens_cache,
        pct_cache,
        total_tokens_out,
        custo_total,
        economia_cache,
    )
    if bloco_sei is not None:
        logger.info(
            "SUMÁRIO DISTRIBUIÇÃO / SEI: dry_run=%s | Alocados: %d | Equilíbrio HITL (max-min): %s | "
            "Pareceres: %d | Marcadores: %d | Pulados guardrail: %d",
            bloco_sei.get("dry_run"),
            bloco_sei.get("total_alocados", 0),
            bloco_sei.get("equilibrio_hitl_depois_dif"),
            bloco_sei.get("pareceres_inseridos", 0),
            bloco_sei.get("marcadores_aplicados", 0),
            bloco_sei.get("processos_pulados_guardrail", 0),
        )
    return sumario
