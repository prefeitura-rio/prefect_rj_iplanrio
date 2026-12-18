# -*- coding: utf-8 -*-
"""Remoção de duplicados sem CPF nem telefone completos no log (DEV-859)."""

import pytest
from prefect.logging import disable_run_logger

from pipelines.rj_crm__disparo_template.utils import dispatch, validators
from pipelines.rj_crm__disparo_template.utils.dispatch import (
    _mask_cpf,
    _mask_phone,
    remove_duplicate_cpfs,
    remove_duplicate_phones,
)

# Dados sintéticos: não são CPFs nem telefones de pessoas.
CPF_A = "00011122233"
CPF_B = "99988877766"
TEL_A = "5521900001111"
TEL_B = "5521900002222"


@pytest.fixture
def mensagens(monkeypatch):
    capturadas = []

    def _log(msg, *_args, **_kwargs):
        capturadas.append(str(msg))

    monkeypatch.setattr(dispatch, "log", _log)
    monkeypatch.setattr(validators, "log", _log)
    return capturadas


def _sem_pii(mensagens):
    texto = "\n".join(mensagens)
    for valor in (CPF_A, CPF_B, TEL_A, TEL_B):
        assert valor not in texto


def test_telefone_duplicado_nao_loga_cpf_nem_telefone_completos(mensagens):
    destinos = [
        {"cpf": CPF_A, "telefone": TEL_A},
        {"cpf": CPF_B, "telefone": TEL_A},
        {"cpf": CPF_B, "telefone": TEL_B},
    ]

    with disable_run_logger():
        unicos = remove_duplicate_phones.fn(destinos)

    assert [(d["cpf"], d["telefone"]) for d in unicos] == [(CPF_A, TEL_A), (CPF_B, TEL_B)]
    assert any(m == "Duplicate phone removed: 55219000**** (cpf: 9998****)" for m in mensagens)
    _sem_pii(mensagens)


def test_cpf_duplicado_nao_loga_cpf_nem_telefone_completos(mensagens):
    destinos = [
        {"cpf": CPF_A, "telefone": TEL_A},
        {"cpf": CPF_A, "telefone": TEL_B},
        {"cpf": CPF_B, "telefone": TEL_B},
    ]

    with disable_run_logger():
        unicos = remove_duplicate_cpfs.fn(destinos)

    assert [(d["cpf"], d["telefone"]) for d in unicos] == [(CPF_A, TEL_A), (CPF_B, TEL_B)]
    assert any(m == "Duplicate CPF removed: 0001**** (phone: 55219000****)" for m in mensagens)
    _sem_pii(mensagens)


@pytest.mark.parametrize("valor", ["", "1", "1234", None])
def test_valor_curto_ou_vazio_e_mascarado_por_inteiro(valor):
    assert _mask_cpf(valor) == "****"


@pytest.mark.parametrize("valor", ["", "55219", "55219000", None])
def test_telefone_curto_ou_vazio_e_mascarado_por_inteiro(valor):
    assert _mask_phone(valor) == "****"
