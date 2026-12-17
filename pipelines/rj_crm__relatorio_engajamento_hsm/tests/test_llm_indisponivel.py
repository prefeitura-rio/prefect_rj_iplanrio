# -*- coding: utf-8 -*-
"""LLM indisponível (BF_KEY inativa ou Bifrost recusando tudo): o relatório NÃO é publicado
como concluído. A solicitação recebe o status de erro com o id do run e o flow termina Failed.

Tudo sem rede e com dados fictícios: o HTTP do Bifrost, o Drive, o Sheets e o BigQuery são
dublês; a classificação e o juiz são os reais."""

import json
import re
from types import SimpleNamespace

import numpy as np
import pandas as pd
import pytest

from pipelines.rj_crm__relatorio_engajamento_hsm import flow as flow_mod
from pipelines.rj_crm__relatorio_engajamento_hsm.config import MAX_TENTATIVAS_LLM, STATUS_CONCLUIDO, TIPO_RELATORIO
from pipelines.rj_crm__relatorio_engajamento_hsm.tasks import classify, discovery, judge, relatorio
from pipelines.rj_crm__relatorio_engajamento_hsm.tasks.extract import Engajamento
from pipelines.rj_crm__relatorio_engajamento_hsm.tasks.rag import BancoExemplos
from pipelines.rj_crm__relatorio_engajamento_hsm.tasks.solicitacoes import Solicitacao
from pipelines.rj_crm__relatorio_engajamento_hsm.utils import bifrost
from pipelines.rj_crm__relatorio_engajamento_hsm.utils.catalogo import CatalogoCategorias, interpreta_catalogo

INATIVA = {"error": {"code": 403, "status": "", "message": "virtual key is inactive"}}
FORA_DO_AR = {"error": {"code": 503, "status": "UNAVAILABLE", "message": "upstream indisponivel"}}
N = 20
CONCORRENCIA = 8
RUN_ID = "0123abcd-0000-0000-0000-000000000000"


def _resposta_llm(texto: str) -> dict:
    return {"candidates": [{"content": {"parts": [{"text": texto}]}}]}


def _llm_ok(prompt: str) -> dict:
    """Responde como a LLM: o prompt do juiz traz as conversas numeradas, o da classificação não."""
    if "id_sessao_48h=" in prompt:  # juiz: 1 veredito por conversa do lote
        n = prompt.count("### CONVERSA ")
        return _resposta_llm(json.dumps([{"id": i, "veredito": "CORRETO"} for i in range(1, n + 1)]))
    return _resposta_llm(
        json.dumps({"categorias": ["Duvida"], "justificativa": "j", "resumo": "r", "sentimento": "Neutro"})
    )


class Cenario:
    """Dublês do Bifrost (HTTP) e do mundo externo do `gera_relatorio`."""

    def __init__(self, monkeypatch, responde):
        self.chamadas: list[str] = []
        self.publicados: list = []
        self.status_gravados: list[tuple[str, str]] = []

        def post(*_, **kwargs):
            prompt = kwargs["json"]["contents"][0]["parts"][0]["text"]
            self.chamadas.append(prompt)
            corpo = responde(prompt)
            return SimpleNamespace(json=lambda: corpo, raise_for_status=lambda: None, status_code=200)

        monkeypatch.setattr(bifrost.requests, "Session", lambda: SimpleNamespace(post=post))
        monkeypatch.setattr(bifrost.time, "sleep", lambda _segundos: None)  # backoff sem esperar

        sessoes = pd.DataFrame(
            {
                "id_sessao_48h": [f"s{i}" for i in range(N)],
                "nome_eixo": ["Eixo"] * N,
                "nome_hsm": ["hsm_ficticio"] * N,
                "hsm_texto": ["Texto do HSM fictício"] * N,
                "conversa_completa": [f"CIDADÃO: mensagem fictícia {i}" for i in range(N)],
            }
        )
        catalogo = pd.DataFrame(
            {
                "Categoria": ["Duvida", "Reclamacao"],
                "Descrição": ["Dúvida sobre o serviço", "Reclamação do serviço"],
                "Decisão": ["Manter", "Manter"],
            }
        )
        monkeypatch.setattr(relatorio, "get_drive_service", object)
        monkeypatch.setattr(relatorio, "get_sheets_service", object)
        monkeypatch.setattr(relatorio, "confirma_pasta_raiz", lambda *_: None)
        monkeypatch.setattr(relatorio, "garante_pasta", lambda *_: "pasta")
        monkeypatch.setattr(relatorio, "busca_pasta", lambda *_, **__: None)
        monkeypatch.setattr(relatorio, "le_catalogo", lambda *_: interpreta_catalogo(catalogo))
        monkeypatch.setattr(relatorio, "extrai_conversas", lambda *_: (sessoes, Engajamento(total_disparos=N)))
        monkeypatch.setattr(relatorio, "ingere_revisoes", lambda *_: {})
        monkeypatch.setattr(relatorio, "carrega_exemplos", lambda *_: BancoExemplos(pd.DataFrame(), np.empty((0, 0))))
        monkeypatch.setattr(relatorio, "classifica_conversas", classify.classifica_conversas.fn)
        monkeypatch.setattr(relatorio, "julga_classificacoes", judge.julga_classificacoes.fn)
        monkeypatch.setattr(relatorio, "publica_relatorio", lambda *args, **__: self.publicados.append(args) or "link")

    def solicitacao(self) -> Solicitacao:
        dia = pd.Timestamp("2026-12-01").date()
        return Solicitacao(
            linha=2,
            carimbo="01/12/2026 10:00:00",
            email="pessoa@exemplo.invalid",
            campanha="campanha_ficticia",
            tipo=TIPO_RELATORIO,
            data_inicio=dia,
            data_fim=dia,
            data_geracao=dia,
        )

    def gera(self, sugerir_categorias: bool = False):
        params = relatorio.ParametrosRelatorio(
            drive_pasta_raiz_id="raiz",
            concorrencia_llm=CONCORRENCIA,
            n_exemplos_rag=0,
            sugerir_categorias=sugerir_categorias,
        )
        return relatorio.gera_relatorio.fn(self.solicitacao(), bifrost.BifrostClient("chave", "x", "x"), params)


def test_cliente_nao_repete_key_inativa_mas_repete_outros_erros(monkeypatch):
    c = Cenario(monkeypatch, lambda _prompt: INATIVA)
    with pytest.raises(bifrost.KeyInativaError, match="virtual key is inactive"):
        bifrost.BifrostClient("chave", "x", "x").ask("p")
    assert len(c.chamadas) == 1

    c = Cenario(monkeypatch, lambda _prompt: FORA_DO_AR)
    with pytest.raises(RuntimeError) as erro:
        bifrost.BifrostClient("chave", "x", "x").ask("p")
    assert not isinstance(erro.value, bifrost.KeyInativaError)
    assert len(c.chamadas) == MAX_TENTATIVAS_LLM


def test_key_inativa_derruba_a_solicitacao_sem_repetir_por_conversa(monkeypatch):
    c = Cenario(monkeypatch, lambda _prompt: INATIVA)
    with pytest.raises(bifrost.KeyInativaError):
        c.gera()
    assert 1 <= len(c.chamadas) <= CONCORRENCIA  # antes: 3 por conversa (60), todas recusadas
    assert c.publicados == []


def test_toda_chamada_falhando_nao_publica_como_concluido(monkeypatch):
    c = Cenario(monkeypatch, lambda _prompt: FORA_DO_AR)
    with pytest.raises(RuntimeError, match=rf"nenhuma das {N} conversa") as erro:
        c.gera()
    assert not isinstance(erro.value, bifrost.KeyInativaError)
    assert "upstream indisponivel" in str(erro.value)  # o motivo da falha aparece no status
    assert c.publicados == []


def test_key_inativa_com_sugestao_de_categorias_derruba_a_solicitacao(monkeypatch):
    """A sugestão de categorias é acessória e engole falha, mas a classificação que vem depois
    não: a solicitação cai, e a sugestão não repete a recusa por lote."""
    c = Cenario(monkeypatch, lambda _prompt: INATIVA)
    with pytest.raises(bifrost.KeyInativaError):
        c.gera(sugerir_categorias=True)
    assert 1 < len(c.chamadas) <= 1 + CONCORRENCIA  # 1 da sugestão + até 1 por worker na classificação
    assert c.publicados == []


def test_descoberta_para_na_primeira_recusa(monkeypatch):
    c = Cenario(monkeypatch, lambda _prompt: INATIVA)
    sessoes = pd.DataFrame(
        {
            "id_sessao_48h": [f"s{i}" for i in range(N)],
            "hsm_texto": [""] * N,
            "nome_hsm": ["hsm_ficticio"] * N,
            "conversa_completa": [f"CIDADÃO: mensagem fictícia {i}" for i in range(N)],
        }
    )
    with pytest.raises(bifrost.KeyInativaError):
        discovery.descobre_categorias(sessoes, bifrost.BifrostClient("chave", "x", "x"), CatalogoCategorias(), 5, 100)
    assert len(c.chamadas) == 1  # antes: os lotes seguintes eram tentados (3 chamadas cada)


def test_key_inativa_no_juiz_derruba_a_solicitacao(monkeypatch):
    c = Cenario(monkeypatch, lambda prompt: INATIVA if "id_sessao_48h=" in prompt else _llm_ok(prompt))
    with pytest.raises(bifrost.KeyInativaError):
        c.gera()
    assert len(c.chamadas) == N + 1  # as N classificações e a 1ª chamada do juiz, sem repetir
    assert c.publicados == []


def test_caso_normal_publica_e_conclui(monkeypatch):
    c = Cenario(monkeypatch, _llm_ok)
    resultado = c.gera()
    assert resultado.status == STATUS_CONCLUIDO
    assert len(c.publicados) == 1
    assert len(c.chamadas) == N + 1  # N classificações + 1 lote do juiz


def test_falha_parcial_continua_publicando(monkeypatch):
    """Parte das conversas falhar não faz parte desta correção: o relatório sai, como antes."""

    def responde(prompt):
        if "CIDADÃO: mensagem fictícia 3" in prompt and "id_sessao_48h=" not in prompt:
            return _resposta_llm("não é json")
        return _llm_ok(prompt)

    c = Cenario(monkeypatch, responde)
    resultado = c.gera()
    assert resultado.status == STATUS_CONCLUIDO
    assert len(c.publicados) == 1
    df = c.publicados[0][3].df
    assert (df["falha_classificacao"] != "").sum() == 1


@pytest.mark.parametrize(
    ("resposta", "motivo"),
    [(INATIVA, "KeyInativaError: .*virtual key is inactive"), (FORA_DO_AR, f"nenhuma das {N} conversa")],
    ids=["key_inativa", "bifrost_fora_do_ar"],
)
def test_flow_grava_erro_com_o_run_e_termina_failed(monkeypatch, resposta, motivo):
    c = Cenario(monkeypatch, lambda _prompt: resposta)
    monkeypatch.setenv("BF_KEY", "chave-ficticia")
    monkeypatch.setattr(flow_mod, "rename_current_flow_run_task", lambda **_: None)
    monkeypatch.setattr(flow_mod, "inject_bd_credentials_task", lambda **_: None)
    monkeypatch.setattr(flow_mod, "flow_run", SimpleNamespace(id=RUN_ID))
    monkeypatch.setattr(flow_mod, "carrega_solicitacoes", lambda *_: [c.solicitacao()])
    monkeypatch.setattr(
        flow_mod, "registra_status", lambda _solicitacao, status, link="": c.status_gravados.append((status, link))
    )
    monkeypatch.setattr(flow_mod, "gera_relatorio", relatorio.gera_relatorio.fn)

    with pytest.raises(RuntimeError, match="1 solicitação"):
        flow_mod.rj_crm__relatorio_engajamento_hsm.fn(
            data_referencia="2026-12-01", concorrencia_llm=CONCORRENCIA, n_exemplos_rag=0, sugerir_categorias=False
        )

    assert len(c.status_gravados) == 1
    status, link = c.status_gravados[0]
    assert status.startswith("erro: ")
    assert re.search(motivo, status)
    assert status.endswith(f"(run {RUN_ID[:8]})")
    assert STATUS_CONCLUIDO not in status
    assert link == ""
    assert c.publicados == []
