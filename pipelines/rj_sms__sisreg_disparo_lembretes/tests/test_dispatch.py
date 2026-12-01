# -*- coding: utf-8 -*-
"""dispatch() não pode levar o corpo da resposta do WeTalkie ao log nem à exceção (DEV-891)."""

import copy
import json

import pytest
import requests

from pipelines.rj_sms__sisreg_disparo_lembretes import tasks

# Dados sintéticos: nenhum valor abaixo pertence a uma pessoa real.
DESTINOS = [
    {
        "to": "5521900000001",
        "externalId": "00000000191",
        "vars": {
            "NOME": "Paciente Sintetico Um",
            "TIPO_AGENDAMENTO": "Consulta Ficticia",
            "DATA": "02/12/2026",
            "HORA": "08:30:00",
            "UNIDADE": "Unidade Ficticia A",
            "ENDERECO": "Rua Inventada, 1 - Bairro Falso, Rio de Janeiro",
        },
    },
    {
        "to": "5521900000002",
        "externalId": "00000000272",
        "vars": {
            "NOME": "Paciente Sintetico Dois",
            "TIPO_AGENDAMENTO": "Exame Ficticio",
            "DATA": "02/12/2026",
            "HORA": "09:45:00",
            "UNIDADE": "Unidade Ficticia B",
            "ENDERECO": "Avenida Imaginaria, 22 - Bairro Falso, Rio de Janeiro",
        },
    },
]

LIMITE_MENSAGEM = 400

DADOS_PESSOAIS = [
    valor for destino in DESTINOS for valor in (destino["to"], destino["externalId"], *destino["vars"].values())
]


def _resposta(status: int, corpo: bytes, content_type: str = "application/json") -> requests.Response:
    response = requests.Response()
    response.status_code = status
    response._content = corpo
    response.headers["Content-Type"] = content_type
    response.encoding = "utf-8"
    return response


class _Api:
    def __init__(self, *respostas: requests.Response) -> None:
        self._respostas = list(respostas)
        self.chamadas: list[dict] = []

    def post(self, path: str, json: dict | None = None) -> requests.Response:
        self.chamadas.append({"path": path, "json": copy.deepcopy(json)})
        return self._respostas.pop(0)


def _payload() -> dict:
    return {"campaignName": "campanha-teste", "costCenterId": 1, "destinations": copy.deepcopy(DESTINOS)}


@pytest.fixture
def logs(monkeypatch):
    mensagens: list[str] = []

    def _log(msg: object, *_args: object, **_kwargs: object) -> None:
        mensagens.append(str(msg))

    monkeypatch.setattr(tasks, "log", _log)
    return mensagens


def _falha(api: _Api, logs: list[str], chunk: int = 2) -> str:
    with pytest.raises(Exception, match="Dispatch failed for batch") as erro:
        tasks.dispatch.fn(api=api, id_hsm=99, dispatch_payload=_payload(), chunk=chunk)
    return "\n".join([*logs, str(erro.value)])


def _vazados(texto: str) -> list[str]:
    return [valor for valor in DADOS_PESSOAIS if valor in texto]


def test_corpo_que_repete_os_destinos_nao_vai_ao_log_nem_a_excecao(logs):
    corpo = json.dumps(
        {
            "code": "INVALID_DESTINATION",
            "message": f"Destino invalido: {DESTINOS[0]['to']} ({DESTINOS[0]['vars']['NOME']})",
            "destinations": DESTINOS,
        }
    ).encode()
    texto = _falha(_Api(_resposta(400, corpo)), logs)

    assert _vazados(texto) == []
    assert "400" in texto
    assert "INVALID_DESTINATION" in texto
    assert "Destino invalido" in texto


def test_corpo_nao_json_nao_vai_ao_log_nem_a_excecao(logs):
    corpo = f"<html><body>erro ao enviar para {DESTINOS[1]['to']} cpf {DESTINOS[1]['externalId']}</body></html>"
    texto = _falha(_Api(_resposta(502, corpo.encode(), "text/html")), logs)

    assert _vazados(texto) == []
    assert "502" in texto
    assert "<html>" not in texto


def test_mensagem_com_numero_ou_email_fora_do_lote_e_mascarada(logs):
    corpo = json.dumps({"error": "telefone 5521988887777 e email fulano.sintetico@exemplo.com recusados"}).encode()
    texto = _falha(_Api(_resposta(422, corpo)), logs)

    assert "5521988887777" not in texto
    assert "fulano.sintetico@exemplo.com" not in texto
    assert "[omitido]" in texto


def test_valor_do_lote_com_outra_caixa_ou_espacos_e_mascarado(logs):
    nome = DESTINOS[0]["vars"]["NOME"]
    endereco = DESTINOS[1]["vars"]["ENDERECO"]
    corpo = json.dumps({"message": f"{nome.upper()} /  {'   '.join(endereco.lower().split())} recusado"}).encode()
    texto = _falha(_Api(_resposta(400, corpo)), logs)

    assert nome.lower() not in texto.lower()
    assert "avenida imaginaria" not in texto.lower()
    assert "recusado" in texto


def test_resumo_tem_tamanho_limitado(logs):
    corpo = json.dumps({"message": "x" * 5000}).encode()
    with pytest.raises(Exception, match="Dispatch failed for batch") as erro:
        tasks.dispatch.fn(api=_Api(_resposta(500, corpo)), id_hsm=99, dispatch_payload=_payload(), chunk=2)

    resumo = tasks.summarize_dispatch_error(_resposta(500, corpo), DESTINOS)
    assert len(resumo) <= tasks.MAX_ERROR_SUMMARY_LENGTH
    assert len(str(erro.value)) < LIMITE_MENSAGEM
    assert all(len(mensagem) < LIMITE_MENSAGEM for mensagem in logs)


def test_corpo_vazio_traz_so_o_status(logs):
    texto = _falha(_Api(_resposta(503, b"", "text/plain")), logs)

    assert "503" in texto
    assert _vazados(texto) == []


def test_lista_de_erros_e_corpo_json_nao_objeto_nao_vazam(logs):
    corpo = json.dumps([{"to": DESTINOS[0]["to"], "error": "bloqueado"}]).encode()
    texto = _falha(_Api(_resposta(400, corpo)), logs)

    assert _vazados(texto) == []
    assert "400" in texto


def test_falha_no_segundo_lote_identifica_o_lote(logs):
    api = _Api(_resposta(201, b"{}"), _resposta(400, json.dumps({"code": "LIMIT"}).encode()))
    texto = _falha(api, logs, chunk=1)

    assert "lote 2" in texto.lower() or "batch 2" in texto.lower()
    assert "LIMIT" in texto
    assert _vazados(texto) == []


def test_sucesso_envia_todos_os_lotes_sem_mudar_o_payload(logs):
    api = _Api(_resposta(201, b"{}"), _resposta(201, b"{}"))

    data = tasks.dispatch.fn(api=api, id_hsm=99, dispatch_payload=_payload(), chunk=1)

    assert isinstance(data, str)
    assert [c["path"] for c in api.chamadas] == ["/callcenter/hsm/send/99"] * 2
    assert [c["json"]["destinations"] for c in api.chamadas] == [[DESTINOS[0]], [DESTINOS[1]]]
    assert _vazados("\n".join(logs)) == []
