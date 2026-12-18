# -*- coding: utf-8 -*-
"""get_destinations não grava no log telefone, CPF nem as vars do HSM do destinatário.

Todos os dados abaixo são sintéticos.
"""

import json
import logging

import pandas as pd
import pytest

from pipelines.rj_crm__disparo_template.utils import dispatch, validators

CPF = "00011122233"
TELEFONE = "5521900000001"
TELEFONE_RETENTATIVA = "5521900000002"
NOME = "Fulana Sintetica"
DATA_EVENTO = "31/12/2099"

DADOS_PESSOAIS = (CPF, TELEFONE, TELEFONE_RETENTATIVA, NOME, DATA_EVENTO)


def _destino_da_query() -> dict:
    """Destino como a query devolve, com as chaves antes da normalização."""
    return {
        "celular_disparo": TELEFONE,
        "externalId": CPF,
        "vars": {"nome": NOME, "data_evento": DATA_EVENTO},
        "others": [TELEFONE_RETENTATIVA],
    }


@pytest.fixture
def registros(monkeypatch, caplog):
    """Junta tudo o que vai para o log do flow: stdout (log_prints), logging e o `log` do iplanrio."""
    mensagens_log: list[str] = []

    def _log(msg, *_args, **_kwargs):
        mensagens_log.append(str(msg))

    for modulo in (dispatch, validators):
        monkeypatch.setattr(modulo, "log", _log)
    caplog.set_level(logging.DEBUG)

    def _texto(capsys) -> str:
        saida = capsys.readouterr()
        logs = "\n".join(record.getMessage() for record in caplog.records)
        return "\n".join([saida.out, saida.err, logs, *mensagens_log])

    return _texto


def _vazados(texto: str) -> list[str]:
    return [dado for dado in DADOS_PESSOAIS if dado in texto]


def test_get_destinations_da_query_sem_dado_pessoal(monkeypatch, registros, capsys) -> None:
    """Destinos lidos da query: o log traz só chaves e contagens, nenhum valor do destino."""
    resposta = pd.DataFrame({"destination_data": [json.dumps(_destino_da_query())]})
    monkeypatch.setattr(dispatch, "download_data_from_bigquery", lambda **_kwargs: resposta)

    destinos = dispatch.get_destinations.fn(destinations=None, query="SELECT 1", billing_project_id="projeto")

    assert destinos == [
        {"telefone": TELEFONE, "cpf": CPF, "vars": {"nome": NOME, "data_evento": DATA_EVENTO},
         "others": [TELEFONE_RETENTATIVA]}
    ]
    texto = registros(capsys)
    assert _vazados(texto) == []
    assert "Chaves do primeiro destino após a normalização: ['cpf', 'others', 'telefone', 'vars']" in texto
    assert "Resposta da query: 1 linha(s), colunas=['destination_data']" in texto


def test_get_destinations_do_parametro_sem_dado_pessoal(registros, capsys) -> None:
    """Destinos passados como JSON no parâmetro: o mesmo log sem valores."""
    destinos = dispatch.get_destinations.fn(destinations=json.dumps([_destino_da_query()]), query="")

    assert [destino["telefone"] for destino in destinos] == [TELEFONE]
    texto = registros(capsys)
    assert _vazados(texto) == []
    chaves_originais = "['celular_disparo', 'externalId', 'others', 'vars']"
    assert f"Chaves do primeiro destino antes da normalização: {chaves_originais}" in texto
