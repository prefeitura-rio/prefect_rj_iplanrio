# -*- coding: utf-8 -*-
# Os asserts comparam contagens esperadas literais.
# ruff: noqa: PLR2004
"""Métricas de execução do flow de disparo e quantidades filtradas na notificação."""

import json
from unittest.mock import patch

import numpy as np
import pandas as pd
from prefect.logging import disable_run_logger

from pipelines.rj_crm__disparo_template.utils import metrics as m
from pipelines.rj_crm__disparo_template.utils.discord import ROTULOS_FILTROS, formatar_filtrados
from pipelines.rj_crm__disparo_template.utils.metrics import (
    COLUNAS_METRICAS,
    DispatchMetrics,
    capturar_parametros,
    registrar_filtro,
    resumo_bloqueio,
    resumo_query,
    salvar_metricas,
)


def _metrics():
    return DispatchMetrics(nome_hsm="camp_teste", parametros={"campaign_name": "camp_teste", "batch_size": 100})


def test_parametros_truncam_texto_longo_e_convertem_tipos_numpy():
    p = capturar_parametros(
        {"query": "x" * 5000, "n": np.int64(3), "f": np.float64("nan"), "lista": ["a", np.int64(1)], "none": None}
    )
    assert p["query"].startswith("x" * 2000)
    assert "truncado, 5000 caracteres" in p["query"]
    assert p["n"] == 3
    assert p["f"] is None
    assert p["lista"] == ["a", 1]
    assert p["none"] is None
    json.dumps(p)  # tem de serializar


def test_resumo_query_conta_unicos_e_nulos_sem_expor_dados():
    df = pd.DataFrame({"cpf": ["1", "1", "2", None], "telefone": ["a", "b", "b", None], "nome": list("wxyz")})
    r = resumo_query(df)
    assert r["linhas"] == 4
    assert r["cpfs_unicos"] == 2
    assert r["cpfs_nulos"] == 1
    assert r["telefones_unicos"] == 2
    assert r["telefones_nulos"] == 1
    assert "1" not in json.dumps(r["colunas"])  # só nomes de coluna, nenhum valor


def test_resumo_query_vazio_e_none():
    assert resumo_query(None)["linhas"] == 0
    assert resumo_query(pd.DataFrame(columns=["cpf"]))["linhas"] == 0


def test_filtro_calcula_removidos_e_aparece_nos_filtrados():
    mt = _metrics()
    mt.filtro("dedup_cpf", 100, 90, ativo=True)
    mt.filtro("bloqueio", 90, 85)
    mt.filtro("enricher", 85, 85)
    t = mt.nova_tentativa(0)
    t["sem_telefone"] = 2
    registrar_filtro(t, "mesma_campanha", 83, 80)
    registrar_filtro(t, "ja_recebeu_hoje", 80, 70)
    registrar_filtro(t, "dedup_telefone", 70, 70)
    assert mt.etapa_global("dedup_cpf")["removidos"] == 10
    # só entram os filtros com quantidade maior que zero
    assert mt.filtrados(t) == {
        "cpfs_duplicados": 10,
        "bloqueados": 5,
        "sem_telefone": 2,
        "mesma_campanha": 3,
        "ja_recebeu_hoje": 10,
    }
    assert mt.filtrados() == {"cpfs_duplicados": 10, "bloqueados": 5}


def test_resumo_bloqueio():
    ret = pd.DataFrame(
        {
            "cpf": ["1", "2", "2"],
            "motivo": ["optout", "quarentena", "quarentena"],
            "cpf_sem_disparo": [True, False, False],
            "telefone_principal_indicador": [True, True, False],
        }
    )
    r = resumo_bloqueio(ret)
    assert r == {
        "telefones_retirados": 3,
        "por_motivo": {"quarentena": 2, "optout": 1},
        "pessoas_sem_numero": 1,
        "pessoas_trocaram_numero": 1,
    }
    assert resumo_bloqueio(pd.DataFrame())["telefones_retirados"] == 0


def test_primeiro_status_final_vale_e_erro_sobrescreve():
    mt = _metrics()
    mt.finalizar("query_vazia")
    mt.finalizar("concluido")  # return antecipado não pode ser sobrescrito pelo finally
    assert mt.status == "query_vazia"
    mt.falha(ValueError("quebrou"))
    assert mt.status == "erro"
    assert mt.erro == "ValueError: quebrou"


def test_linha_tem_schema_da_tabela_e_json_valido():
    mt = _metrics()
    mt.linhas_query = 10
    mt.filtro("dedup_cpf", 10, 8)
    mt.finalizar("concluido", total_disparado=8)
    row = mt.to_row()
    assert list(row.columns) == COLUNAS_METRICAS == ["nome_hsm", "data_hora", "parametros", "resumo_execucao"]
    assert len(row) == 1
    assert row.loc[0, "nome_hsm"] == "camp_teste"
    resumo = json.loads(row.loc[0, "resumo_execucao"])
    assert resumo["status"] == "concluido"
    assert resumo["linhas_iniciais"] == 10
    assert resumo["total_disparado"] == 8
    assert resumo["etapas"][0]["etapa"] == "dedup_cpf"
    assert resumo["etapas"][0]["removidos"] == 2
    assert json.loads(row.loc[0, "parametros"])["batch_size"] == 100
    pd.to_datetime(row.loc[0, "data_hora"])  # parseável, é o que vira partição


def test_salvar_usa_pasta_propria_e_nao_levanta_erro_se_falhar(tmp_path):
    mt = _metrics()
    with (
        disable_run_logger(),
        patch.object(m, "create_date_partitions", return_value=str(tmp_path)) as part,
        patch.object(m, "create_table_and_upload_to_gcs_task") as up,
    ):
        assert salvar_metricas(mt, "brutos_salesforce", "disparos_efetuados_metricas") is True
    assert part.call_args.kwargs["root_folder"] == "./data_dispatch_metricas/"
    assert part.call_args.kwargs["partition_column"] == "data_hora"
    assert up.call_args.kwargs["table_id"] == "disparos_efetuados_metricas"
    assert up.call_args.kwargs["dump_mode"] == "append"

    with disable_run_logger(), patch.object(m, "create_date_partitions", side_effect=RuntimeError("gcs fora")):
        assert salvar_metricas(mt, "brutos_salesforce", "disparos_efetuados_metricas") is False


def test_formatar_filtrados_omite_zeros_e_aceita_chamada_antiga():
    assert formatar_filtrados() == ""  # chamada antiga: sem informação extra
    txt = formatar_filtrados(1000, {"cpfs_duplicados": 50, "bloqueados": 0, "ja_recebeu_hoje": 7})
    assert "Saída da query:** 1000" in txt
    assert "CPFs duplicados -50" in txt
    assert "já receberam hoje -7" in txt
    assert "bloqueados" not in txt
    assert "Filtrados:** nenhum" in formatar_filtrados(1000, {})
    assert set(ROTULOS_FILTROS) >= {
        "cpfs_duplicados",
        "bloqueados",
        "enricher",
        "sem_telefone",
        "mesma_campanha",
        "ja_recebeu_hoje",
        "telefones_duplicados",
    }
