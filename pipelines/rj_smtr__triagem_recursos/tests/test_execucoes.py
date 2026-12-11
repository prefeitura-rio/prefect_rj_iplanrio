"""Resumo da rodada para caixa.execucoes_pipeline (migração 014)."""

from __future__ import annotations

from types import SimpleNamespace

from pipelines.rj_smtr__triagem_recursos.helpers.execucoes import resumir_rodada


def test_soma_tempos_da_triagem_e_das_acoes_e_conta_erros() -> None:
    triagem = [
        {"processo_id": "a", "status_fila": "CONCLUIDO_IA",
         "tempos_etapas": {"download_sei_s": 2.0, "gemini_n1_s": 10.0, "ocr_s": 1.0, "tempo_total_s": 99}},
        {"processo_id": "b", "status_fila": "ERRO_PROCESSAMENTO", "tempo_execucao_s": 0.5},
    ]
    acoes = SimpleNamespace(resultados=(
        SimpleNamespace(processo_id="a", status="CONCLUIDO", tempos_s={"atribuicao": 0.6, "parecer": 3.0}),
        SimpleNamespace(processo_id="c", status="FALHA_PARCIAL", tempos_s={"atribuicao": 0.4, "marcador": 2.7}),
    ))
    processados, erros, tempos = resumir_rodada(triagem, acoes)
    assert (processados, erros) == (3, 2)
    assert tempos == {"download": 2.0, "ia": 11.0, "atribuicao": 1.0, "parecer": 3.0, "marcador": 2.7}


def test_rodada_vazia() -> None:
    assert resumir_rodada([], None) == (0, 0, {})
