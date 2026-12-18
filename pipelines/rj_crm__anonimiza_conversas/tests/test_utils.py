"""Lote e SQL da pipeline, sem BigQuery. Só texto inventado."""

import pytest

from pipelines.rj_crm__anonimiza_conversas import utils
from prefect_rj_iplanrio.sql import load_query


class DetectorContador:
    def __init__(self):
        self.chamadas = 0

    def __call__(self, pedaco: str) -> list[dict]:
        self.chamadas += 1
        return []


def mensagem(id_mensagem: str, texto: str, contato: str | None = None) -> dict:
    return {"id_mensagem": id_mensagem, "data_particao": "2026-12-18", "texto": texto, "contato_nome": contato}


def test_texto_repetido_com_mesmo_contato_roda_uma_vez():
    detector = DetectorContador()
    lote = [mensagem("a", "Sim"), mensagem("b", "Sim"), mensagem("c", "Não"), mensagem("d", "Sim", "Fulana")]
    linhas = utils.anonimiza_lote(detector, lote, "1")
    assert [linha["id_mensagem"] for linha in linhas] == ["a", "b", "c", "d"]
    assert detector.chamadas == 3


def test_linha_gravada_tem_versao_e_texto_anonimizado():
    (linha,) = utils.anonimiza_lote(DetectorContador(), [mensagem("a", "Oi, Fulana!", "Fulana")], "7")
    assert linha["mensagem_texto_anonimizado"] == "Oi, [NOME]!"
    assert linha["versao_anonimizador"] == "7"
    assert linha["data_particao"] == "2026-12-18"
    assert set(linha) == {field.name for field in utils.SCHEMA}


def test_lote_imprime_andamento(capsys):
    lote = [mensagem(str(n), f"texto {n}") for n in range(5)]
    utils.anonimiza_lote(DetectorContador(), lote, "1", progresso_a_cada=2)
    linhas = capsys.readouterr().out.splitlines()
    assert [linha.split(" ")[0] for linha in linhas] == ["2/5", "4/5"]


@pytest.mark.parametrize(
    "nome, tabelas",
    [
        ("cria_tabelas", {"destino": "p.d.t", "tmp": "p.d.t_tmp"}),
        ("extrai_mensagens", {"origem": "p.d.o", "destino": "p.d.t"}),
        ("merge_mensagens", {"destino": "p.d.t", "tmp": "p.d.t_tmp"}),
    ],
)
def test_sql_renderiza_com_as_tabelas(nome, tabelas):
    sql = load_query(utils.__file__, nome, **tabelas)
    assert "$" not in sql
    for tabela in tabelas.values():
        assert f"`{tabela}`" in sql
