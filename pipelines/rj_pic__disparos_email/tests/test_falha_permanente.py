"""Erro HTTP 400/401/403 do Data Relay é falha permanente: não é retentado.

Dados sintéticos; a API do Data Relay é trocada por um dublê, sem rede.
"""

import pytest
import requests

from pipelines.rj_pic__disparos_email import engine

EMAIL = "destinatario.sintetico@exemplo-sintetico.test"


def _resposta(status: int) -> requests.Response:
    """`requests.Response` de verdade: `bool(resposta)` é `resposta.ok`, falso em qualquer 4xx/5xx."""
    resposta = requests.Response()
    resposta.status_code = status
    resposta.reason = "Sintetico"
    resposta.url = "https://relay.invalid/data/mailman"
    resposta._content = b'{"success": true}' if status < 400 else b"{}"  # noqa: PLR2004
    return resposta


@pytest.fixture(autouse=True)
def sem_espera(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(engine, "DATA_RELAY_API_KEY", "chave-sintetica")
    monkeypatch.setattr(engine, "DATA_RELAY_URL", "https://relay.invalid/data/mailman")
    monkeypatch.setattr(engine, "THROTTLE_DELAY", 0)
    monkeypatch.setattr(engine, "RETRY_DELAY", 0)
    monkeypatch.setattr(engine, "MAX_RETRIES", 3)
    monkeypatch.setattr(engine.time, "sleep", lambda _segundos: None)


def _duble(monkeypatch: pytest.MonkeyPatch, status: int) -> list[int]:
    chamadas: list[int] = []

    def _post(*_args, **_kwargs) -> requests.Response:
        chamadas.append(status)
        return _resposta(status)

    monkeypatch.setattr(engine.requests, "post", _post)
    return chamadas


def _enviar() -> bool:
    return engine.EmailSender().send_email(to_email=EMAIL, subject="Assunto", html_body="<p>corpo</p>")


@pytest.mark.parametrize("status", [400, 401, 403])
def test_erro_de_autenticacao_ou_validacao_nao_e_retentado(monkeypatch: pytest.MonkeyPatch, status: int) -> None:
    chamadas = _duble(monkeypatch, status)

    assert _enviar() is False
    assert len(chamadas) == 1


@pytest.mark.parametrize("status", [429, 500, 503])
def test_outros_erros_http_sao_retentados(monkeypatch: pytest.MonkeyPatch, status: int) -> None:
    chamadas = _duble(monkeypatch, status)

    assert _enviar() is False
    assert len(chamadas) == engine.MAX_RETRIES


def test_sucesso_envia_uma_vez(monkeypatch: pytest.MonkeyPatch) -> None:
    chamadas = _duble(monkeypatch, 200)

    assert _enviar() is True
    assert len(chamadas) == 1
