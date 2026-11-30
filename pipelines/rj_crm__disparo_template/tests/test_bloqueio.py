# -*- coding: utf-8 -*-
"""Bloqueio de contatos antes do disparo: opt-out, não pertence e quarentena."""

import json

import numpy as np
import pandas as pd
import pytest
from prefect.logging import disable_run_logger

from pipelines.rj_crm__disparo_template.utils.bloqueio import (
    COLUNAS_LOG_BLOQUEADOS,
    aplicar_bloqueios,
    descartar_telefones_teste,
    montar_log_bloqueados,
    montar_parametros_quarentena,
)
from pipelines.rj_crm__disparo_template.utils.dispatch import create_log_df

DATA = pd.Timestamp("2026-11-30 10:00:00", tz="UTC")


def _bloqueados(*linhas):
    return pd.DataFrame(
        [{"telefone": t, "cpf": c, "motivo": m, "bloqueio_datahora": DATA} for t, c, m in linhas],
        columns=["telefone", "cpf", "motivo", "bloqueio_datahora"],
    )


def _disparo(*linhas, com_others=True):
    registros = []
    for cpf, telefone, others in linhas:
        r = {"cpf": cpf, "telefone": telefone, "nome": f"pessoa {cpf}"}
        if com_others:
            r["others"] = others
        registros.append(r)
    return pd.DataFrame(registros)


def test_optout_no_principal_promove_o_proximo_numero_e_tira_o_bloqueado_de_others():
    df = _disparo(("111", "5521900000001", ["5521900000002", "5521900000003"]))
    filtrado, retirados = aplicar_bloqueios(df, _bloqueados(("5521900000001", None, "optout")))

    assert filtrado.to_dict("records") == [
        {"cpf": "111", "telefone": "5521900000002", "nome": "pessoa 111", "others": ["5521900000003"]}
    ]
    colunas = ["telefone", "motivo", "telefone_principal_indicador", "cpf_sem_disparo"]
    assert retirados[colunas].to_dict("records") == [
        {
            "telefone": "5521900000001",
            "motivo": "optout",
            "telefone_principal_indicador": True,
            "cpf_sem_disparo": False,
        }
    ]


def test_bloqueado_em_others_sai_da_lista_e_o_principal_continua():
    df = _disparo(("111", "5521900000001", ["5521900000002", "5521900000003"]))
    filtrado, retirados = aplicar_bloqueios(df, _bloqueados(("5521900000002", None, "quarentena")))

    assert filtrado.iloc[0]["telefone"] == "5521900000001"
    assert filtrado.iloc[0]["others"] == ["5521900000003"]
    assert not retirados.iloc[0]["telefone_principal_indicador"]


def test_nao_pertence_vale_so_para_o_par_cpf_telefone():
    # o mesmo telefone é de uma pessoa (222) e não é de outra (111)
    df = _disparo(("111", "5521900000001", []), ("222", "5521900000001", []))
    filtrado, retirados = aplicar_bloqueios(df, _bloqueados(("5521900000001", "111", "nao_pertence")))

    assert filtrado["cpf"].tolist() == ["222"]
    assert retirados[["cpf", "motivo", "cpf_sem_disparo"]].to_dict("records") == [
        {"cpf": "111", "motivo": "nao_pertence", "cpf_sem_disparo": True}
    ]


def test_nao_pertence_casa_mesmo_com_cpf_vindo_como_numero():
    # a query devolveu o cpf como inteiro e perdeu o zero à esquerda
    df = pd.DataFrame([{"cpf": 1234567890, "telefone": "5521900000001"}])
    filtrado, retirados = aplicar_bloqueios(df, _bloqueados(("5521900000001", "01234567890", "nao_pertence")))

    assert filtrado.empty
    assert retirados["motivo"].tolist() == ["nao_pertence"]


def test_cpf_canonico_igual_a_macro_do_dbt():
    from pipelines.rj_crm__disparo_template.utils.bloqueio import _cpf_canonico  # noqa: PLC0415

    assert _cpf_canonico("01234567890") == "01234567890"
    assert _cpf_canonico(1234567890) == "01234567890"
    assert _cpf_canonico(1234567890.0) == "01234567890"
    assert _cpf_canonico("012.345.678-90") == "012345678-90"  # como a macro: só tira o ponto
    assert _cpf_canonico("0") is None
    assert _cpf_canonico(None) is None


def test_pessoa_sem_nenhum_numero_permitido_sai_do_disparo():
    df = _disparo(("111", "5521900000001", ["5521900000002"]), ("222", "5521900000009", []))
    bloqueados = _bloqueados(("5521900000001", None, "optout"), ("5521900000002", None, "quarentena"))
    filtrado, retirados = aplicar_bloqueios(df, bloqueados)

    assert filtrado["cpf"].tolist() == ["222"]
    assert sorted(retirados["motivo"].tolist()) == ["optout", "quarentena"]
    assert retirados["cpf_sem_disparo"].all()


def test_mesmo_telefone_com_dois_motivos_registra_o_mais_forte():
    df = _disparo(("111", "5521900000001", []))
    bloqueados = _bloqueados(
        ("5521900000001", None, "quarentena"),
        ("5521900000001", None, "optout"),
        ("5521900000001", "111", "nao_pertence"),
    )
    _, retirados = aplicar_bloqueios(df, bloqueados)

    assert retirados["motivo"].tolist() == ["optout"]


def test_sem_coluna_others_so_olha_o_principal():
    df = _disparo(("111", "5521900000001", None), ("222", "5521900000002", None), com_others=False)
    filtrado, _ = aplicar_bloqueios(df, _bloqueados(("5521900000001", None, "optout")))

    assert filtrado["cpf"].tolist() == ["222"]
    assert "others" not in filtrado.columns


def test_others_como_array_e_com_vazios_e_repetidos():
    others = np.array(["5521900000001", "", None, "5521900000002"], dtype=object)
    df = _disparo(("111", "5521900000001", others))
    filtrado, _ = aplicar_bloqueios(df, _bloqueados(("5521900000009", None, "optout")))

    assert filtrado.iloc[0]["telefone"] == "5521900000001"
    assert filtrado.iloc[0]["others"] == ["5521900000002"]


def test_sem_bloqueados_devolve_o_mesmo_disparo():
    df = _disparo(("111", "5521900000001", ["5521900000002"]))
    filtrado, retirados = aplicar_bloqueios(df, _bloqueados())

    assert filtrado is df
    assert retirados.empty


def test_parametros_da_quarentena():
    p = montar_parametros_quarentena(True, 90, None)
    assert p == {"incluir_quarentena": "true", "quarentena_dias": "90", "quarentena_codigos": "'131026'"}

    p = montar_parametros_quarentena(False, 30, ["131026", "130472", "SF-3003"])
    assert p["incluir_quarentena"] == "false"
    assert p["quarentena_codigos"] == "'131026', '130472', 'SF-3003'"


@pytest.mark.parametrize(
    ("dias", "codigos"),
    [(0, None), (-5, None), ("90", None), (True, None), (90, []), (90, ["131026'; drop table x; --"])],
)
def test_parametros_invalidos_da_quarentena(dias, codigos):
    with pytest.raises(ValueError, match="quarantine_"):
        montar_parametros_quarentena(True, dias, codigos)


def _log(df, bloqueados):
    _, retirados = aplicar_bloqueios(df, bloqueados)
    return montar_log_bloqueados(df, retirados, "campanha_x", "2026-11-30 10:00:00")


def test_log_so_tem_quem_saiu_do_disparo():
    df = _disparo(
        ("111", "5521900000001", ["5521900000002"]),  # redirecionada para o 0002
        ("222", "5521900000003", []),  # sai do disparo
    )
    log_df = _log(df, _bloqueados(("5521900000001", None, "optout"), ("5521900000003", None, "quarentena")))

    colunas = ["SubscriberKey", "telefone", "motivo", "telefone_principal_indicador"]
    assert log_df[colunas].to_dict("records") == [
        {
            "SubscriberKey": "222",
            "telefone": "5521900000003",
            "motivo": "quarentena",
            "telefone_principal_indicador": True,
        }
    ]
    assert list(log_df.columns) == COLUNAS_LOG_BLOQUEADOS


def test_log_tem_uma_linha_por_numero_bloqueado_da_pessoa():
    df = _disparo(("111", "5521900000001", ["5521900000002"]))
    log_df = _log(df, _bloqueados(("5521900000001", None, "optout"), ("5521900000002", None, "quarentena")))

    assert log_df[["telefone", "motivo", "telefone_principal_indicador"]].to_dict("records") == [
        {"telefone": "5521900000001", "motivo": "optout", "telefone_principal_indicador": True},
        {"telefone": "5521900000002", "motivo": "quarentena", "telefone_principal_indicador": False},
    ]


def test_log_guarda_o_data_de_cada_linha_da_mesma_pessoa():
    # duas candidaturas do mesmo cpf no mesmo disparo
    df = pd.DataFrame(
        [
            {"cpf": "111", "telefone": "5521900000001", "id_candidatura": "a", "LOCALE": "BR"},
            {"cpf": "111", "telefone": "5521900000001", "id_candidatura": "b", "LOCALE": "BR"},
        ]
    )
    log_df = _log(df, _bloqueados(("5521900000001", None, "optout")))

    assert [json.loads(d)["id_candidatura"] for d in log_df["data"]] == ["a", "b"]


def test_log_data_igual_ao_do_log_de_disparos():
    df = pd.DataFrame(
        [{"cpf": "11122233344", "telefone": "5521900000001", "nome": "Ana", "valor": np.int64(3), "LOCALE": "BR"}]
    )
    log_df = _log(df, _bloqueados(("5521900000001", None, "optout")))
    with disable_run_logger():
        esperado = create_log_df.fn(
            df=df.rename(columns={"cpf": "SubscriberKey"}),
            dispatch_date="2026-11-30 10:00:00",
            campaign_name="campanha_x",
        )

    assert log_df["data"].tolist() == esperado["data"].tolist()
    assert log_df["SubscriberKey"].tolist() == esperado["SubscriberKey"].tolist()


def test_log_vazio_quando_ninguem_sai():
    df = _disparo(("111", "5521900000001", ["5521900000002"]))
    log_df = _log(df, _bloqueados(("5521900000001", None, "optout")))

    assert log_df.empty
    assert list(log_df.columns) == COLUNAS_LOG_BLOQUEADOS


def test_telefones_de_teste_saem_da_lista_de_bloqueios():
    bloqueados = _bloqueados(
        ("5521900000001", None, "optout"),
        ("5521900000002", None, "quarentena"),
    ).assign(telefone_teste_indicador=[True, False])

    with disable_run_logger():
        validos = descartar_telefones_teste(bloqueados)

    assert validos["telefone"].tolist() == ["5521900000002"]
    assert "telefone_teste_indicador" not in validos.columns
