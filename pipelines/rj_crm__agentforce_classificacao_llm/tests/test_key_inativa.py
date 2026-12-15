# -*- coding: utf-8 -*-
"""BF_KEY desativada no Bifrost: para na primeira recusa e derruba o run, sem gravar o lote."""

import time
from types import SimpleNamespace

import pandas as pd
import pytest

from pipelines.rj_crm__agentforce_classificacao_llm.tasks import classify, juiz

INATIVA = {"error": {"code": 403, "status": "", "message": "virtual key is inactive"}}
SOBRECARGA = {"error": {"code": 429, "status": "", "message": "rate limit"}}
NAO_RELEVANTE = {"candidates": [{"content": {"parts": [{"text": '{"conteudo_relevante": false}'}]}}]}
N = 50


def _bifrost(monkeypatch, responde):
    """Troca o HTTP por `responde(n_da_chamada)`; devolve a lista de chamadas feitas."""
    chamadas = []

    def post(*_, **__):
        time.sleep(0.01)
        chamadas.append(1)
        corpo = responde(len(chamadas))
        return SimpleNamespace(json=lambda: corpo, raise_for_status=lambda: None, status_code=200)

    monkeypatch.setattr(classify.requests, "Session", lambda: SimpleNamespace(post=post))
    return chamadas


def _classifica(monkeypatch, carrega):
    monkeypatch.setattr(classify, "monta_dataframe_final", lambda df_classificadas, **_: df_classificadas)
    monkeypatch.setattr(classify, "aplica_taxonomia", lambda df_final, **_: df_final)
    monkeypatch.setattr(classify, "carrega_classificacoes", carrega)
    df = pd.DataFrame([{c: None for c in classify._COLUNAS_METADADO_SESSAO} for _ in range(N)])
    df = df.assign(id_sessao=[str(i) for i in range(N)], tipo_prompt="sem_hsm", prompt="p")
    vazios = dict.fromkeys(
        ["df_regras_tema", "df_regras_motivo", "cfg_juiz", "classificacao_resposta_atrasada", "taxonomia",
         "justificativa_resposta_atrasada", "prompt_versao", "project_id", "dataset_id", "table_id", "tmp_table_id"]
    )
    return classify.classifica_sessoes.fn(
        df_prompts=df, bf_key="x", base_url="x", model="x", max_workers=1, max_tentativas=3, espera_inicial=0,
        classificacao_sem_hsm="SEM_HSM_ASSOCIADO", tamanho_lote=10, **vazios,
    )


def test_cliente_nao_repete_com_key_inativa_mas_repete_outros_erros(monkeypatch):
    chamadas = _bifrost(monkeypatch, lambda n: INATIVA)
    with pytest.raises(classify.KeyInativaError):
        classify.BifrostClient("x", "x", "x").ask("p", espera_inicial=0)
    assert len(chamadas) == 1

    chamadas = _bifrost(monkeypatch, lambda n: SOBRECARGA)
    with pytest.raises(RuntimeError) as e:
        classify.BifrostClient("x", "x", "x").ask("p", espera_inicial=0)
    assert not isinstance(e.value, classify.KeyInativaError)
    assert len(chamadas) == 3


def test_classificacao_para_e_mantem_so_os_lotes_ja_gravados(monkeypatch):
    gravadas = []
    chamadas = _bifrost(monkeypatch, lambda n: NAO_RELEVANTE if n <= 15 else INATIVA)
    with pytest.raises(classify.KeyInativaError):
        _classifica(monkeypatch, lambda df_final, **_: gravadas.append(len(df_final)) or len(df_final))
    assert gravadas == [10]
    assert len(chamadas) <= 20


def test_classificacao_normal_grava_tudo(monkeypatch):
    _bifrost(monkeypatch, lambda n: NAO_RELEVANTE)
    assert _classifica(monkeypatch, lambda df_final, **_: len(df_final)) == (N, 0, N)


def test_juiz_para_com_key_inativa(monkeypatch):
    chamadas = _bifrost(monkeypatch, lambda n: INATIVA)
    cfg = juiz.ConfigJuiz("x", "x", "x", "v1", 1, 0, 10, 3, 1, 3, 0)
    regra = {"agrupamento": "A", "categoria_pai": None, "nome_funcao": "f", "nome": "F", "descricao": "d",
             "inclui": "i", "nao_inclui": "n"}
    with pytest.raises(classify.KeyInativaError):
        juiz.julga(cfg, [{"escopo": "tema", "regra": regra, "texto": "t"}] * N)
    assert len(chamadas) <= 5
