# -*- coding: utf-8 -*-
"""O flow do disparo PIC não grava no log telefone, CPF nem as vars do HSM dos destinos.

Todos os dados abaixo são sintéticos.
"""

import logging

import pandas as pd
import pytest

from pipelines.rj_smas__disparo_pic import flow

CPF = "00011122233"
TELEFONE = "5521900000001"
NOME = "Fulana Sintetica"
DATA_ENTREGA = "31/12/2099"

DADOS_PESSOAIS = (CPF, TELEFONE, NOME, DATA_ENTREGA)

DESTINOS = [{"telefone": TELEFONE, "cpf": CPF, "vars": {"nome": NOME, "data_entrega": DATA_ENTREGA}, "others": []}]


@pytest.fixture
def flow_sem_rede(monkeypatch):
    """Troca BigQuery, WeTalkie, Discord, Prefect e esperas por substitutos sem rede."""
    disparos: list[dict] = []

    def _dispatch(**kwargs):
        disparos.append(kwargs)
        return "2099-12-31 10:00:00"

    substituicoes = {
        "task_download_data_from_bigquery": lambda **_kwargs: pd.DataFrame(),
        "getenv_or_action": lambda *_args, **_kwargs: None,
        "rename_current_flow_run_task": lambda **_kwargs: None,
        "inject_bd_credentials_task": lambda **_kwargs: None,
        "check_flow_status": lambda **_kwargs: "ativo",
        "check_if_dispatch_approved": lambda *_args, **_kwargs: ("2099-12-30", True),
        "format_query": lambda **_kwargs: "SELECT 1",
        "access_api": lambda *_args, **_kwargs: object(),
        "check_api_status": lambda _api: True,
        "get_destinations": lambda **_kwargs: DESTINOS,
        "skip_flow_if_empty": lambda data, **_kwargs: data,
        "remove_duplicate_phones": lambda destinations: destinations,
        "remove_duplicate_cpfs": lambda destinations: destinations,
        "add_contacts_to_whitelist": lambda **_kwargs: None,
        "create_dispatch_payload": lambda **kwargs: {"destinations": kwargs["destinations"]},
        "printar": lambda _texto: None,
        "dispatch": _dispatch,
        "send_dispatch_success_notification": lambda **_kwargs: None,
        "create_dispatch_dfr": lambda **kwargs: pd.DataFrame(kwargs["original_destinations"]),
        "send_dispatch_result_notification": lambda **_kwargs: None,
    }
    for nome, substituto in substituicoes.items():
        monkeypatch.setattr(flow, nome, substituto)
    monkeypatch.setattr(flow.time, "sleep", lambda _segundos: None)
    return disparos


def test_disparo_pic_sem_dado_pessoal_no_log(flow_sem_rede, capsys, caplog) -> None:
    """O aviso de início do disparo traz só a quantidade de destinos, sem nenhum valor deles."""
    caplog.set_level(logging.DEBUG)

    flow.rj_smas__disparo_pic.fn(test_mode=True, whitelist_percentage=0, sleep_minutes=0)

    assert len(flow_sem_rede) == 1
    saida = capsys.readouterr()
    texto = "\n".join([saida.out, saida.err, *(record.getMessage() for record in caplog.records)])
    assert [dado for dado in DADOS_PESSOAIS if dado in texto] == []
    assert "destinations=1" in texto
