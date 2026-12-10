"""A sincronização aproveita a consulta SOAP da saída para atualizar o responsável; nunca o apaga."""

from __future__ import annotations

from datetime import datetime, timezone
from types import SimpleNamespace
from typing import Any

import pytest

from pipelines.rj_smtr__triagem_recursos.helpers import sincronizacao_caixa as sync
from pipelines.rj_smtr__triagem_recursos.helpers.db_repository import ItemNaCaixaEspelho
from pipelines.rj_smtr__triagem_recursos.helpers.sincronizacao_caixa import (
    ConfigSincronizacaoCaixa,
    executar_sincronizacao_diaria_caixa,
)

AGORA = datetime(2026, 12, 10, 9, 0, tzinfo=timezone.utc)


def _item(n: int) -> ItemNaCaixaEspelho:
    return ItemNaCaixaEspelho(f"p{n}", f"00031{n}", f"id{n}", None, None, AGORA)


class _Sei:
    """Cada protocolo responde (aberto_na_unidade, atribuido_id, sigla, nome)."""

    def __init__(self, respostas: dict[str, tuple[bool, str | None, str | None, str | None]]) -> None:
        self.respostas = respostas

    def consultar_procedimento_soap(self, protocolo: str, *, id_procedimento: str | None = None) -> Any:
        aberto, aid, sigla, nome = self.respostas[protocolo]
        return SimpleNamespace(aberto_na_unidade=aberto, atribuido_id=aid, atribuido_sigla=sigla, atribuido_nome=nome)


@pytest.fixture
def gravado(monkeypatch: pytest.MonkeyPatch) -> dict[str, list[Any]]:
    cap: dict[str, list[Any]] = {"atribuicoes": [], "saidas": []}
    monkeypatch.setattr(sync, "listar_na_caixa_espelho", lambda db, limite: [_item(1), _item(2), _item(3)])
    monkeypatch.setattr(sync, "marcar_saidas_caixa_espelho", lambda db, ids, observado_em: cap["saidas"].extend(ids) or len(ids))
    monkeypatch.setattr(sync, "atualizar_atribuicoes_espelho", lambda db, itens: cap["atribuicoes"].extend(itens) or len(itens))
    monkeypatch.setattr(sync, "registrar_resumo_caixa", lambda *a, **k: "id")
    return cap


def _rodar(sei: _Sei, **cfg: Any) -> Any:
    return executar_sincronizacao_diaria_caixa(
        db_url="postgresql://x",
        cliente_sei=sei,
        config=ConfigSincronizacaoCaixa(conferir_assinaturas=False, estrategia_saidas="soap_direto", **cfg),
        agora_fn=lambda: AGORA,
    )


SEI = {
    "000311": (True, "26235578", "JOAO.SILVA", "João Silva"),   # na caixa, com atribuído: grava
    "000312": (False, "26235578", "JOAO.SILVA", "João Silva"),  # saiu da caixa: marca saída e NÃO mexe no responsável
    "000313": (True, None, None, None),                          # na caixa sem atribuído: mantém o último conhecido
}


def test_grava_so_quem_esta_na_caixa_e_tem_atribuido(gravado: dict[str, list[Any]]) -> None:
    res = _rodar(_Sei(SEI))
    assert [a.processo_id for a in gravado["atribuicoes"]] == ["p1"]
    a = gravado["atribuicoes"][0]
    assert (a.responsavel_id, a.responsavel_login, a.responsavel_nome) == ("26235578", "JOAO.SILVA", "João Silva")
    assert gravado["saidas"] == ["p2"]
    assert res.atribuicoes_gravadas == 1 and res.saidas_gravadas == 1


def test_dry_run_nao_grava_atribuicao(gravado: dict[str, list[Any]]) -> None:
    res = _rodar(_Sei(SEI), dry_run=True)
    assert gravado["atribuicoes"] == [] and gravado["saidas"] == []
    assert res.atribuicoes_gravadas == 0
