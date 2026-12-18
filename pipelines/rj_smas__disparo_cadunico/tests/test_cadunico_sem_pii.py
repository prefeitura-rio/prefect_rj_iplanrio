# -*- coding: utf-8 -*-
"""O flow do disparo CadÚnico não grava no log telefone, CPF nem as vars do HSM dos destinos.

Todos os dados abaixo são sintéticos.
"""

import logging

import pandas as pd
import pytest

from pipelines.rj_smas__disparo_cadunico import flow

CPF = "00011122233"
TELEFONE = "5521900000001"
NOME = "Fulana Sintetica"
DATA_AGENDAMENTO = "31/12/2099"

DADOS_PESSOAIS = (CPF, TELEFONE, NOME, DATA_AGENDAMENTO)

DESTINOS = [{"telefone": TELEFONE, "cpf": CPF, "vars": {"nome": NOME, "data": DATA_AGENDAMENTO}, "others": []}]


@pytest.fixture
def flow_sem_rede(monkeypatch):
    """Troca BigQuery, WeTalkie, Discord, Prefect e esperas por substitutos sem rede."""
    disparos: list[dict] = []

    def _dispatch(**kwargs):
        disparos.append(kwargs)
        return "2099-12-31 10:00:00"

    substituicoes = {
        "getenv_or_action": lambda *_args, **_kwargs: None,
        "rename_current_flow_run_task": lambda **_kwargs: None,
        "inject_bd_credentials_task": lambda **_kwargs: None,
        "access_api": lambda *_args, **_kwargs: object(),
        "check_api_status": lambda _api: True,
        "check_flow_status": lambda **_kwargs: "ativo",
        "format_query": lambda **_kwargs: "SELECT 1",
        "get_destinations": lambda **_kwargs: DESTINOS,
        "skip_flow_if_empty": lambda data, **_kwargs: data,
        "remove_duplicate_phones": lambda destinations: destinations,
        "add_contacts_to_whitelist": lambda **_kwargs: None,
        "create_dispatch_payload": lambda **kwargs: {"destinations": kwargs["destinations"]},
        "dispatch": _dispatch,
        "send_dispatch_success_notification": lambda **_kwargs: None,
        "send_dispatch_no_destinations_found": lambda *_args, **_kwargs: None,
        "create_dispatch_dfr": lambda **kwargs: pd.DataFrame(kwargs["original_destinations"]),
        "send_dispatch_result_notification": lambda **_kwargs: None,
    }
    for nome, substituto in substituicoes.items():
        monkeypatch.setattr(flow, nome, substituto)
    monkeypatch.setattr(flow.time, "sleep", lambda _segundos: None)
    return disparos


def test_disparo_cadunico_sem_dado_pessoal_no_log(flow_sem_rede, capsys, caplog) -> None:
    """O aviso de início do disparo traz só a quantidade de destinos, sem nenhum valor deles."""
    caplog.set_level(logging.DEBUG)

    flow.rj_smas__disparo_cadunico.fn(test_mode=True, whitelist_percentage=0, sleep_minutes=0)

    assert len(flow_sem_rede) == 1
    saida = capsys.readouterr()
    texto = "\n".join([saida.out, saida.err, *(record.getMessage() for record in caplog.records)])
    assert [dado for dado in DADOS_PESSOAIS if dado in texto] == []
    assert "destinations=1" in texto
