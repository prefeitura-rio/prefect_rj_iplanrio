# Fixture usada só pelo efeito e asserts com contagens esperadas literais.
# ruff: noqa: ARG001, PLR2004
"""Autenticação do enricher consulta_debitos: token do Keycloak, reuso e falhas. Só dados sintéticos."""

import pandas as pd
import pytest
import requests
from prefect.logging import disable_run_logger

from pipelines.rj_crm__disparo_template.utils.enrichers import consulta_debitos as cd

API_URL = "https://mcp.exemplo.test/consulta_debitos"
TOKEN_URL = "https://keycloak.exemplo.test/realms/teste/protocol/openid-connect/token"
SECRET = "segredo-sintetico"


def _resposta(status: int, corpo: dict) -> requests.Response:
    response = requests.Response()
    response.status_code = status
    response.json = lambda: corpo
    return response


class Servidor:
    """Substitui requests.post: responde como Keycloak ou MCP conforme a URL e guarda as chamadas."""

    def __init__(self) -> None:
        self.token = (200, {"access_token": "tok", "expires_in": 300})
        self.pedidos_token: list[dict] = []
        self.headers_mcp: list[dict] = []

    def post(self, url: str, **kwargs) -> requests.Response:
        if url == TOKEN_URL:
            self.pedidos_token.append(kwargs["data"])
            status, corpo = self.token
            if "access_token" in corpo:
                corpo = {**corpo, "access_token": f"{corpo['access_token']}-{len(self.pedidos_token)}"}
            return _resposta(status, corpo)
        assert url == API_URL
        self.headers_mcp.append(kwargs["headers"])
        return _resposta(200, {"api_resposta_sucesso": True, "dicionario_itens": {"1": "x"}})


@pytest.fixture
def servidor(monkeypatch):
    monkeypatch.setenv("CONSULTA_DEBITOS_ISSUER", "https://keycloak.exemplo.test/realms/teste/")
    monkeypatch.setenv("CONSULTA_DEBITOS_CLIENT_ID", "cliente-teste")
    monkeypatch.setenv("CONSULTA_DEBITOS_CLIENT_SECRET", SECRET)
    fake = Servidor()
    monkeypatch.setattr(cd.requests, "post", fake.post)
    monkeypatch.setattr(cd.time, "sleep", lambda _: None)
    with disable_run_logger():
        yield fake


def _enriquecer() -> pd.DataFrame:
    return cd.enrich_with_debitos_api(pd.DataFrame({"cpf": ["1", "2", "3"]}), {"api_url": API_URL})


def test_envia_bearer_e_reaproveita_o_token(servidor):
    assert len(_enriquecer()) == 3
    assert servidor.pedidos_token == [
        {"grant_type": "client_credentials", "client_id": "cliente-teste", "client_secret": SECRET}
    ]
    assert servidor.headers_mcp == [{"Authorization": "Bearer tok-1"}] * 3


def test_renova_o_token_perto_de_expirar(servidor, monkeypatch):
    agora = [1000.0]
    monkeypatch.setattr(cd.time, "monotonic", lambda: agora[0])
    provider = cd.KeycloakTokenProvider()
    assert provider.get_token() == "tok-1"
    agora[0] += 269
    assert provider.get_token() == "tok-1"
    agora[0] += 1
    assert provider.get_token() == "tok-2"


@pytest.mark.parametrize(
    ("token", "motivo"),
    [((401, {"error": "invalid_client"}), "HTTPError, status=401"), ((200, {}), "KeyError")],
)
def test_sem_token_para_com_erro_claro_e_sem_vazar_o_secret(servidor, monkeypatch, token, motivo):
    logs: list[str] = []
    monkeypatch.setattr(cd, "log", logs.append)
    servidor.token = token
    with pytest.raises(RuntimeError, match="Não foi possível obter o token do Keycloak") as erro:
        _enriquecer()
    assert motivo in str(erro.value)
    assert servidor.headers_mcp == []
    assert len(servidor.pedidos_token) == 3
    assert SECRET not in str(erro.value) + "".join(logs)


def test_variavel_ausente_para_com_erro_que_diz_qual(servidor, monkeypatch):
    monkeypatch.delenv("CONSULTA_DEBITOS_CLIENT_ID")
    with pytest.raises(ValueError, match="CONSULTA_DEBITOS_CLIENT_ID"):
        _enriquecer()
    assert servidor.headers_mcp == []
