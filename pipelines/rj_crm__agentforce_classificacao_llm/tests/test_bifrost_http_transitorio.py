# -*- coding: utf-8 -*-
"""BifrostClient: 429 e 5xx são repetidos mesmo sem corpo de erro JSON do Bifrost (HTML de proxy, JSON
sem a chave "error"); 4xx, que repetir não resolve, sobe sem retry."""

import json
from types import SimpleNamespace

import pytest
import requests

from pipelines.rj_crm__agentforce_classificacao_llm.tasks import classify

HTML_PROXY = "<html><body><h1>Bad Gateway</h1></body></html>"
SUCESSO = {"candidates": [{"content": {"parts": [{"text": "ok"}]}}]}
ERRO_JSON = {"error": {"code": 503, "status": "UNAVAILABLE", "message": "overloaded"}}
KEY_INATIVA = {"error": {"code": 403, "status": "", "message": "virtual key is inactive"}}


def _resposta(status: int, corpo) -> requests.Response:
    """Resposta HTTP de verdade (raise_for_status e json() reais); corpo dict vira JSON, str vira texto cru."""
    resp = requests.Response()
    resp.status_code = status
    resp.encoding = "utf-8"
    resp.url = "https://bifrost.test/genai/v1beta/models/m:generateContent"
    resp._content = (json.dumps(corpo) if isinstance(corpo, dict) else corpo).encode()
    return resp


def _bifrost(monkeypatch, *respostas):
    """Troca o HTTP por uma fila de respostas (ou exceções); devolve (chamadas, esperas do backoff)."""
    fila = list(respostas)
    chamadas, esperas = [], []

    def post(*_, **__):
        chamadas.append(1)
        item = fila.pop(0)
        if isinstance(item, Exception):
            raise item
        return item

    monkeypatch.setattr(classify.requests, "Session", lambda: SimpleNamespace(post=post))
    monkeypatch.setattr(classify.time, "sleep", esperas.append)
    return chamadas, esperas


def _cliente() -> classify.BifrostClient:
    return classify.BifrostClient("x", "https://bifrost.test", "m")


@pytest.mark.parametrize(
    ("status", "corpo"),
    [
        (502, HTML_PROXY),
        (503, HTML_PROXY),
        (504, HTML_PROXY),
        (500, {"detail": "erro interno"}),
        (503, {"message": "indisponível"}),
        (429, ""),
        (429, HTML_PROXY),
    ],
)
def test_resposta_transitoria_sem_corpo_de_erro_json_e_repetida(monkeypatch, status, corpo):
    chamadas, esperas = _bifrost(monkeypatch, _resposta(status, corpo), _resposta(200, SUCESSO))

    resposta = _cliente().ask("p")

    assert classify.BifrostClient.extract_text(resposta) == "ok"
    assert len(chamadas) == 2
    assert esperas == [2]


def test_5xx_sem_corpo_de_erro_json_esgota_as_tentativas_com_o_mesmo_backoff(monkeypatch):
    chamadas, esperas = _bifrost(monkeypatch, *[_resposta(502, HTML_PROXY)] * 3)

    with pytest.raises(RuntimeError, match="HTTP 502") as e:
        _cliente().ask("p")

    assert not isinstance(e.value, classify.KeyInativaError)
    assert isinstance(e.value.__cause__, requests.HTTPError)
    assert len(chamadas) == 3
    assert esperas == [2, 4]


def test_respeita_max_tentativas_e_espera_inicial(monkeypatch):
    chamadas, esperas = _bifrost(monkeypatch, *[_resposta(503, {"detail": "x"})] * 2)

    with pytest.raises(RuntimeError, match="HTTP 503"):
        _cliente().ask("p", max_tentativas=2, espera_inicial=5)

    assert len(chamadas) == 2
    assert esperas == [5]


@pytest.mark.parametrize(
    ("status", "corpo"),
    [(400, HTML_PROXY), (401, {"detail": "não autorizado"}), (404, ""), (422, {"message": "payload inválido"})],
)
def test_4xx_sem_corpo_de_erro_json_nao_e_repetido(monkeypatch, status, corpo):
    chamadas, esperas = _bifrost(monkeypatch, _resposta(status, corpo), _resposta(200, SUCESSO))

    with pytest.raises(requests.HTTPError):
        _cliente().ask("p")

    assert len(chamadas) == 1
    assert esperas == []


@pytest.mark.parametrize(
    "falha",
    [
        _resposta(429, {"error": {"code": 429, "status": "RESOURCE_EXHAUSTED", "message": "rate limit"}}),
        _resposta(503, ERRO_JSON),
        _resposta(200, HTML_PROXY),
        requests.Timeout("timeout"),
        requests.ConnectionError("conexão recusada"),
    ],
    ids=["429 com erro JSON", "503 com erro JSON", "200 não-JSON", "timeout", "erro de conexão"],
)
def test_o_que_ja_era_repetido_continua_sendo(monkeypatch, falha):
    chamadas, _ = _bifrost(monkeypatch, falha, _resposta(200, SUCESSO))

    assert classify.BifrostClient.extract_text(_cliente().ask("p")) == "ok"
    assert len(chamadas) == 2


def test_key_inativa_continua_sem_retry(monkeypatch):
    chamadas, esperas = _bifrost(monkeypatch, _resposta(403, KEY_INATIVA), _resposta(200, SUCESSO))

    with pytest.raises(classify.KeyInativaError):
        _cliente().ask("p")

    assert len(chamadas) == 1
    assert esperas == []


def test_sucesso_na_primeira_chamada_nao_espera(monkeypatch):
    chamadas, esperas = _bifrost(monkeypatch, _resposta(200, SUCESSO))

    assert classify.BifrostClient.extract_text(_cliente().ask("p")) == "ok"
    assert len(chamadas) == 1
    assert esperas == []
