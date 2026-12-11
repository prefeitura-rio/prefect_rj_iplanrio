# -*- coding: utf-8 -*-
"""get_destinations() não pode logar dados pessoais dos pacientes do SISREG (DEV-889)."""

import json
import re

import pandas as pd
import pytest

from pipelines.rj_sms__sisreg_disparo_lembretes import tasks

# Dados sintéticos: nenhum valor abaixo pertence a uma pessoa real.
PACIENTES = [
    {
        "celular_disparo": "5521900000001",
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
        "celular_disparo": "5521900000002",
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

DADOS_PESSOAIS = [
    valor
    for paciente in PACIENTES
    for valor in (
        paciente["celular_disparo"],
        paciente["externalId"],
        *paciente["vars"].values(),
    )
]


@pytest.fixture
def logs(monkeypatch):
    mensagens: list[str] = []
    monkeypatch.setattr(tasks, "log", lambda msg, *args, **kwargs: mensagens.append(str(msg)))
    return mensagens


@pytest.fixture
def bigquery(monkeypatch):
    linhas = pd.DataFrame({"destination": [json.dumps(p) for p in PACIENTES]})
    monkeypatch.setattr(tasks, "download_data_from_bigquery", lambda **kwargs: linhas)


def test_get_destinations_da_query_nao_loga_dados_pessoais(logs, bigquery):
    tasks.get_destinations.fn(destinations=None, query="SELECT 1", billing_project_id="projeto-teste")

    texto = "\n".join(logs)
    vazados = [valor for valor in DADOS_PESSOAIS if valor in texto]
    assert vazados == []


def test_get_destinations_da_query_loga_a_contagem(logs, bigquery):
    tasks.get_destinations.fn(destinations=None, query="SELECT 1", billing_project_id="projeto-teste")

    assert any(re.search(r"\b2\b", mensagem) and "destinations" in mensagem.lower() for mensagem in logs)


def test_get_destinations_da_query_monta_os_destinos(logs, bigquery):
    destinos = tasks.get_destinations.fn(destinations=None, query="SELECT 1", billing_project_id="projeto-teste")

    assert [d["to"] for d in destinos] == ["5521900000001", "5521900000002"]
    assert [d["externalId"] for d in destinos] == ["00000000191", "00000000272"]
    assert destinos[0]["vars"] == PACIENTES[0]["vars"]
    assert all("celular_disparo" not in d for d in destinos)


def test_get_destinations_sem_registros_devolve_lista_vazia(logs, monkeypatch):
    monkeypatch.setattr(tasks, "download_data_from_bigquery", lambda **kwargs: pd.DataFrame({"destination": []}))

    assert tasks.get_destinations.fn(destinations=None, query="SELECT 1", billing_project_id="projeto-teste") == []


def test_get_destinations_por_parametro_nao_loga_dados_pessoais(logs):
    destinos = tasks.get_destinations.fn(destinations=json.dumps(PACIENTES), query=None)

    assert len(destinos) == 2
    texto = "\n".join(logs)
    assert [valor for valor in DADOS_PESSOAIS if valor in texto] == []
