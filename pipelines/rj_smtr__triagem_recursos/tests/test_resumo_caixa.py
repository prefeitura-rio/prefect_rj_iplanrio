"""Série diária do passivo: a sincronização grava o total da caixa inteira em caixa.caixa_resumo."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

import pytest

from pipelines.rj_smtr__triagem_recursos.helpers import sincronizacao_caixa as sync
from pipelines.rj_smtr__triagem_recursos.helpers.sincronizacao_caixa import (
    ConfigSincronizacaoCaixa,
    executar_sincronizacao_diaria_caixa,
)

AGORA = datetime(2026, 12, 9, 9, 0, tzinfo=timezone.utc)


class _Cliente:
    def __init__(self, total: int | None = 28000, erro: Exception | None = None) -> None:
        self.total, self.erro, self.chamadas = total, erro, 0

    def listar_pagina_caixa_com_total(self, limit: int = 100, start: int = 0, **_: Any) -> tuple[list, int]:
        self.chamadas += 1
        if self.erro:
            raise self.erro
        return [], int(self.total or 0)


@pytest.fixture
def gravados(monkeypatch: pytest.MonkeyPatch) -> list[dict[str, Any]]:
    linhas: list[dict[str, Any]] = []

    def _fake(db_url: str, **kw: Any) -> str:
        linhas.append(kw)
        return "id"

    monkeypatch.setattr(sync, "registrar_resumo_caixa", _fake)
    return linhas


def _rodar(cliente: _Cliente, **cfg: Any) -> Any:
    return executar_sincronizacao_diaria_caixa(
        db_url="postgresql://x",
        cliente_sei=cliente,
        config=ConfigSincronizacaoCaixa(conferir_assinaturas=False, conferir_saidas=False, **cfg),
        agora_fn=lambda: AGORA,
    )


def test_grava_total_da_caixa_com_uma_chamada_de_um_item(gravados: list[dict[str, Any]]) -> None:
    cliente = _Cliente(total=28000)
    res = _rodar(cliente)
    assert gravados == [{"observado_em": AGORA, "total_caixa": 28000}]
    assert res.resumo_gravado is True and res.total_caixa_sei == 28000 and cliente.chamadas == 1


def test_dry_run_le_mas_nao_grava(gravados: list[dict[str, Any]]) -> None:
    res = _rodar(_Cliente(total=10), dry_run=True)
    assert gravados == []
    assert res.resumo_gravado is False and res.total_caixa_sei == 10


def test_total_desconhecido_nao_grava_zero(gravados: list[dict[str, Any]]) -> None:
    res = _rodar(_Cliente(total=0))
    assert gravados == [] and res.resumo_gravado is False and res.erros_resumo == 0


def test_falha_do_sei_vira_erro_agregado_sem_derrubar(gravados: list[dict[str, Any]]) -> None:
    res = _rodar(_Cliente(erro=TimeoutError("lento")))
    assert gravados == [] and res.erros_resumo == 1
    assert res.erros_por_tipo == {"rest_total_resumo:TimeoutError": 1}
    assert res.total_erros == 1


def test_falha_do_banco_vira_erro_agregado(monkeypatch: pytest.MonkeyPatch) -> None:
    def _quebra(*_: Any, **__: Any) -> str:
        raise RuntimeError("sem permissão")

    monkeypatch.setattr(sync, "registrar_resumo_caixa", _quebra)
    res = _rodar(_Cliente(total=5))
    assert res.resumo_gravado is False and res.erros_por_tipo == {"resumo_gravar:RuntimeError": 1}


def test_pode_ser_desligado(gravados: list[dict[str, Any]]) -> None:
    cliente = _Cliente()
    _rodar(cliente, registrar_resumo=False)
    assert gravados == [] and cliente.chamadas == 0
