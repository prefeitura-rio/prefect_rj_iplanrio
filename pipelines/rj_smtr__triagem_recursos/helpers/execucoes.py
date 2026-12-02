"""Resumo de uma rodada da pipeline para ``caixa.execucoes_pipeline`` (migração 014).

Soma os segundos de cada etapa no lote inteiro. O painel do gestor tira a média por documento dividindo pela
quantidade de processados, e o tempo por lote de ``concluido_em - iniciado_em``. Nada aqui carrega dado de processo.
"""

from __future__ import annotations

from collections.abc import Iterable
from typing import Any

from pipelines.rj_smtr__triagem_recursos.constants import StatusProcessamento

# Etapas da triagem (``tempos_etapas`` de cada resultado) que contam como "ia".
_ETAPAS_IA = ("janela_extracao_s", "gemini_n1_s", "ocr_s", "sinais_s", "calibracao_s", "gemini_n2_s")
_STATUS_ACAO_ERRO = frozenset({"ERRO_EXECUCAO", "FALHA_PARCIAL", "ERRO_CONFIGURACAO"})


def _num(valor: Any) -> float:
    try:
        return max(0.0, float(valor or 0.0))
    except (TypeError, ValueError):
        return 0.0


def resumir_rodada(
    resultados_triagem: Iterable[dict[str, Any]] | None,
    resultado_acoes: Any | None = None,
) -> tuple[int, int, dict[str, float]]:
    """Calcula ``(processados, erros, tempos_por_etapa)`` de uma rodada.

    :param resultados_triagem: Dicionários devolvidos pela triagem (com ``tempos_etapas`` e ``status_fila``).
    :param resultado_acoes: ``ResultadoExecucaoAcoesSEI`` da fase de ações no SEI (ou ``None``).
    :returns: processos distintos tocados, quantos deram erro (triagem ou ação) e segundos somados por etapa
        (``download``, ``ia``, ``atribuicao``, ``parecer``, ``marcador``; só as etapas que rodaram).
    """
    tempos: dict[str, float] = {}
    processados: set[str] = set()
    com_erro: set[str] = set()
    anonimos = 0

    for res in resultados_triagem or []:
        pid = str(res.get("processo_id") or "").strip()
        if pid:
            processados.add(pid)
        else:
            anonimos += 1
        if res.get("status_fila") == StatusProcessamento.ERRO_PROCESSAMENTO.value:
            com_erro.add(pid or f"anonimo-{anonimos}")
        etapas = res.get("tempos_etapas") or {}
        if "download_sei_s" in etapas:
            tempos["download"] = tempos.get("download", 0.0) + _num(etapas["download_sei_s"])
        if any(k in etapas for k in _ETAPAS_IA):
            tempos["ia"] = tempos.get("ia", 0.0) + sum(_num(etapas.get(k)) for k in _ETAPAS_IA)

    for acao in getattr(resultado_acoes, "resultados", None) or ():
        processados.add(acao.processo_id)
        if acao.status in _STATUS_ACAO_ERRO:
            com_erro.add(acao.processo_id)
        for etapa, segundos in (getattr(acao, "tempos_s", None) or {}).items():
            tempos[etapa] = tempos.get(etapa, 0.0) + _num(segundos)

    return len(processados) + anonimos, len(com_erro), {k: round(v, 3) for k, v in tempos.items()}
