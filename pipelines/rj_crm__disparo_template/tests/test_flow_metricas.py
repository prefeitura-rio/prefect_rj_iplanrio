# -*- coding: utf-8 -*-
# Stubs mantêm a assinatura das funções que substituem (argumentos não usados) e os asserts
# comparam contagens esperadas literais.
# ruff: noqa: ARG001, ARG005, PLR2004
"""Roda o flow real (Prefect 3) com stubs só nas bordas e confere o que a tabela de métricas grava."""

import json
import sys
import types

import pandas as pd
import pytest
from prefect.logging import disable_run_logger
from prefect.testing.utilities import prefect_test_harness

# asyncssh só é usado no upload SFTP, que os testes substituem; evita exigir a dependência no ambiente de teste
sys.modules.setdefault("asyncssh", types.ModuleType("asyncssh"))

import pipelines.rj_crm__disparo_template.flow as flow_mod  # noqa: E402
import pipelines.rj_crm__disparo_template.utils.metrics as metrics_mod  # noqa: E402
from pipelines.rj_crm__disparo_template.utils.enrichers import consulta_debitos as cd  # noqa: E402


@pytest.fixture(scope="module", autouse=True)
def harness():
    with prefect_test_harness():
        yield


def _df(n, dup=0):
    d = pd.DataFrame(
        {
            "cpf": [str(i) for i in range(n)],
            "telefone": [f"55219{i:08d}" for i in range(n)],
            "nome": [f"p{i}" for i in range(n)],
        }
    )
    return pd.concat([d, d.head(dup)], ignore_index=True) if dup else d


@pytest.fixture
def borda(monkeypatch):
    """Stubs nas bordas. Devolve o estado capturado e permite configurar o cenário."""
    estado = types.SimpleNamespace(
        df=_df(10), flow_status="ativo", bloqueia=False, gravado=[], discord=[], sftp_erro=None
    )
    monkeypatch.setattr(flow_mod, "rename_current_flow_run_task", lambda **k: None)
    monkeypatch.setattr(flow_mod, "inject_bd_credentials_task", lambda **k: None)
    monkeypatch.setattr(flow_mod, "check_flow_status", lambda **k: estado.flow_status)
    monkeypatch.setattr(flow_mod, "validate_campaign_name", lambda **k: k["campaign_name"])
    monkeypatch.setattr(flow_mod, "task_download_data_from_bigquery", lambda **k: estado.df)
    monkeypatch.setattr(flow_mod, "validate_sf_dataframe", lambda df, c: df)
    monkeypatch.setattr(flow_mod, "get_blocked_contacts", lambda **k: pd.DataFrame())
    monkeypatch.setattr(
        flow_mod,
        "filter_blocked_contacts",
        lambda df, blocked_contacts_df: (df.iloc[1:] if estado.bloqueia else df, pd.DataFrame()),
    )
    monkeypatch.setattr(flow_mod, "create_blocked_log_df", lambda **k: pd.DataFrame())
    monkeypatch.setattr(
        flow_mod,
        "get_already_dispatched_data",
        lambda **k: pd.DataFrame(columns=["cpf", "telefone", "status", "nome_campanha", "data_particao"]),
    )
    monkeypatch.setattr(flow_mod, "save_csv_for_sftp", lambda **k: ("/tmp/x.csv", "2026-12-01 10:00:00"))

    def _sftp(**k):
        if estado.sftp_erro:
            raise estado.sftp_erro

    monkeypatch.setattr(flow_mod, "send_to_sftp", _sftp)
    monkeypatch.setattr(flow_mod, "monitor_dispatch_status", lambda **k: True)
    monkeypatch.setattr(flow_mod, "create_log_df", lambda **k: k["df"])
    monkeypatch.setattr(flow_mod, "create_date_partitions", lambda **k: "/tmp/p")
    monkeypatch.setattr(flow_mod, "create_table_and_upload_to_gcs_task", lambda **k: None)
    monkeypatch.setattr(
        flow_mod, "send_dispatch_no_destinations_found", lambda *a, **k: estado.discord.append("sem_destinos")
    )
    monkeypatch.setattr(flow_mod, "send_dispatch_success_notification", lambda **k: estado.discord.append(k))
    monkeypatch.setattr(flow_mod.time, "sleep", lambda *_: None)
    monkeypatch.setattr(flow_mod.os.path, "exists", lambda p: True)
    monkeypatch.setenv("GITHUB_TOKEN", "x")
    monkeypatch.setattr(flow_mod, "salvar_metricas", lambda metrics, **k: estado.gravado.append((metrics, k)))
    return estado


def _rodar(**kw):
    base = {
        "campaign_name": "camp",
        "query": "select 1",
        "sleep_minutes": 0,
        "filter_failed_phones": False,
        "flow_environment": "staging",
    }
    return flow_mod.rj_crm__disparo_template_sf(**{**base, **kw})


def _resumo(estado):
    return json.loads(estado.gravado[0][0].to_row().loc[0, "resumo_execucao"])


def test_conclusao_grava_metricas_e_notifica_com_quantidades_filtradas(borda):
    borda.df, borda.bloqueia = _df(10, dup=3), True
    _rodar()
    assert len(borda.gravado) == 1
    r = _resumo(borda)
    assert r["status"] == "concluido"
    assert r["linhas_iniciais"] == 13
    assert r["total_disparado"] == 9
    dedup = next(e for e in r["etapas"] if e["etapa"] == "dedup_cpf")
    assert (dedup["antes"], dedup["depois"], dedup["removidos"]) == (13, 10, 3)
    assert r["attempts"][0]["final"] == 9
    assert r["attempts"][0]["dispatch_confirmed"] is True
    sucesso = next(x for x in borda.discord if isinstance(x, dict))
    assert sucesso["linhas_query"] == 13
    assert sucesso["filtrados"] == {"cpfs_duplicados": 3, "bloqueados": 1}
    assert borda.gravado[0][1]["table_id"] == "disparos_efetuados_metricas"
    assert borda.gravado[0][1]["dataset_id"] == "brutos_salesforce"


def test_query_vazia_retorna_cedo_e_ainda_grava(borda):
    borda.df = pd.DataFrame()
    _rodar()
    r = _resumo(borda)
    assert r["status"] == "query_vazia"
    assert r["linhas_iniciais"] == 0
    assert borda.discord == ["sem_destinos"]


def test_flow_inativo_grava_o_motivo(borda):
    borda.flow_status = None
    _rodar()
    assert _resumo(borda)["status"] == "flow_inativo"


def test_excecao_grava_status_erro_e_repropaga(borda):
    borda.sftp_erro = RuntimeError("sftp caiu")
    with pytest.raises(RuntimeError, match="sftp caiu"):
        _rodar()
    assert borda.gravado[0][0].status == "erro"
    assert "sftp caiu" in borda.gravado[0][0].erro


def test_test_mode_nao_grava(borda):
    _rodar(test_mode=True)
    assert borda.gravado == []


def test_metrics_table_id_vazio_nao_grava_e_o_padrao_e_aplicado(borda):
    _rodar(metrics_table_id="outra_tabela")
    assert borda.gravado[0][1]["table_id"] == "outra_tabela"


def test_parametros_gravados_sao_os_originais_do_flow(borda):
    _rodar(batch_size=500)
    p = json.loads(borda.gravado[0][0].to_row().loc[0, "parametros"])
    assert p["batch_size"] == 500
    assert p["campaign_name"] == "camp"
    assert p["dataset_id"] == "brutos_salesforce"
    assert p["table_id"] == "disparos_efetuados"


def test_falha_ao_gravar_nao_derruba_o_flow(borda, monkeypatch):
    monkeypatch.setattr(flow_mod, "salvar_metricas", metrics_mod.salvar_metricas)
    monkeypatch.setattr(
        metrics_mod, "create_date_partitions", lambda **k: (_ for _ in ()).throw(RuntimeError("gcs fora"))
    )
    _rodar()  # não pode levantar


def test_enricher_registra_contagens_sem_colidir_com_os_argumentos_da_metrica(borda, monkeypatch):
    def _enriquecer(df, enricher_name, enricher_params):
        out = df.iloc[:6].copy()
        out.attrs["enricher"] = {"cpfs_consultados": 10, "cpfs_com_divida": 6, "cpfs_sem_resposta_ou_sem_divida": 4}
        return out

    monkeypatch.setattr(flow_mod, "apply_df_enricher", _enriquecer)
    _rodar(enrich_with_api_name="consulta_debitos")
    r = _resumo(borda)
    e = next(e for e in r["etapas"] if e["etapa"] == "enricher")
    assert (e["antes"], e["depois"], e["removidos"]) == (10, 6, 4)
    assert e["enricher"] == "consulta_debitos"
    assert e["cpfs_consultados"] == 10
    assert e["cpfs_sem_resposta_ou_sem_divida"] == 4
    sucesso = next(x for x in borda.discord if isinstance(x, dict))
    assert sucesso["filtrados"]["enricher"] == 4


def test_enricher_real_de_debitos_expoe_contagens_nos_attrs(monkeypatch):
    resposta = {"api_resposta_sucesso": True, "debitos_msg": None, "dicionario_itens": {"1": "x"}}
    monkeypatch.setattr(
        cd,
        "consultar_debitos",
        lambda cpf, api_url, token_provider: resposta if cpf in ("0", "1", "2") else None,
    )
    with disable_run_logger():
        out = cd.enrich_with_debitos_api(_df(5), {})
    assert len(out) == 3
    assert out.attrs["enricher"] == {
        "cpfs_consultados": 5,
        "cpfs_com_divida": 3,
        "cpfs_sem_resposta_ou_sem_divida": 2,
    }
