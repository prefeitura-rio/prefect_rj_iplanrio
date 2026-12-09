# -*- coding: utf-8 -*-
"""Link do flow run no Discord: endereço público da UI, na aba de logs."""

from prefect_rj_iplanrio import prefect_ui
from prefect_rj_iplanrio.prefect_ui import flow_run_url

RUN_ID = "01a2412e-7988-748e-8a29-bdc4aee96467"


def test_monta_link_publico_na_aba_de_logs(monkeypatch):
    monkeypatch.delenv("PREFECT_PUBLIC_URL", raising=False)
    url = flow_run_url(RUN_ID)
    assert url == f"https://prefect.squirrel-regulus.ts.net/v2/runs/flow-run/{RUN_ID}?tab=Logs"
    assert "svc.cluster.local" not in url


def test_usa_o_id_do_run_em_execucao(monkeypatch):
    monkeypatch.delenv("PREFECT_PUBLIC_URL", raising=False)
    monkeypatch.setattr(prefect_ui.prefect_flow_run, "id", RUN_ID, raising=False)
    assert flow_run_url() == f"https://prefect.squirrel-regulus.ts.net/v2/runs/flow-run/{RUN_ID}?tab=Logs"


def test_fora_de_flow_run_devolve_none(monkeypatch):
    monkeypatch.setattr(prefect_ui.prefect_flow_run, "id", None, raising=False)
    assert flow_run_url() is None


def test_prefect_public_url_sobrescreve_o_padrao(monkeypatch):
    monkeypatch.setenv("PREFECT_PUBLIC_URL", "https://outro.dominio/")
    assert flow_run_url(RUN_ID) == f"https://outro.dominio/v2/runs/flow-run/{RUN_ID}?tab=Logs"
