"""SQL da pipeline: tudo em queries/, carregado por load_query (STYLEGUIDE §7)."""

import re
from pathlib import Path

import pytest

from pipelines.rj_seconserva__infraestrutura_siscor_obras import constants
from pipelines.rj_seconserva__infraestrutura_siscor_obras.constants import TABLE_CONFIGS

PIPELINE = Path(constants.__file__).parent
QUERIES = sorted((PIPELINE / "queries").glob("*.sql"))
SQL_INLINE = re.compile(r"\b(SELECT|INSERT|UPDATE|DELETE|MERGE|WITH)\b\s", re.IGNORECASE)
PARTES_DO_UNION = 2
INNER_JOINS_POR_PARTE = 7
LEFT_JOINS_POR_PARTE = 4


def test_cada_tabela_tem_o_seu_arquivo_sql() -> None:
    """Confere que há um ``queries/<table_id>.sql`` por tabela e nenhum arquivo sobrando."""
    assert {q.stem for q in QUERIES} == set(TABLE_CONFIGS)


@pytest.mark.parametrize("table_id", sorted(TABLE_CONFIGS))
def test_execute_query_e_o_conteudo_do_arquivo(table_id: str) -> None:
    """Confere que a query da tabela é exatamente o texto do arquivo em ``queries/``."""
    arquivo = PIPELINE / "queries" / f"{table_id}.sql"
    assert TABLE_CONFIGS[table_id].execute_query == arquivo.read_text(encoding="utf-8")


@pytest.mark.parametrize("arquivo", QUERIES, ids=lambda q: q.stem)
def test_query_sem_placeholder(arquivo: Path) -> None:
    """Confere que o SQL não tem ``$`` de ``string.Template`` nem ``{}`` de ``str.format``."""
    texto = arquivo.read_text(encoding="utf-8")
    assert "$" not in texto
    assert not re.search(r"\{\w*\}", texto)


def test_modulos_python_sem_sql_inline() -> None:
    """Confere que nenhum módulo Python da pipeline guarda SQL em string (STYLEGUIDE §7.1)."""
    for modulo in sorted(PIPELINE.glob("*.py")):
        assert not SQL_INLINE.search(modulo.read_text(encoding="utf-8")), modulo.name


def test_processo_autorizacao_obra_une_as_duas_secretarias() -> None:
    """Confere as duas partes do UNION: SECONSERVA (26) no banco padrão e 06 em ``siscor.dbo``."""
    sql = TABLE_CONFIGS["processo_autorizacao_obra"].execute_query
    partes = re.split(r"^union$", sql, flags=re.IGNORECASE | re.MULTILINE)
    assert len(partes) == PARTES_DO_UNION
    seconserva, siscor = partes
    assert "distinct '26' as Secretaria" in seconserva
    assert "FROM PROCESSO_OCOR po" in seconserva
    assert "siscor.dbo." not in seconserva
    assert "distinct '06' as Secretaria" in siscor
    assert "FROM siscor.dbo.PROCESSO_OCOR po" in siscor
    for parte in partes:
        assert parte.count("INNER JOIN") + parte.count("INNER join") == INNER_JOINS_POR_PARTE
        assert parte.count("left join") == LEFT_JOINS_POR_PARTE
