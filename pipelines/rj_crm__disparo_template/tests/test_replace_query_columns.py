# -*- coding: utf-8 -*-
"""Troca de coluna na query antes de executar: telefone.*.completo_validado -> VALIDATE_AND_FORMAT_PHONE."""

from prefect.logging import disable_run_logger

from pipelines.rj_crm__disparo_template.utils.dispatch import replace_query_columns, replace_query_tables


def _expr(campo):
    return (
        "`rj-crm-registry.udf.VALIDATE_AND_FORMAT_PHONE`(CONCAT("
        f"IFNULL({campo}ddi, '55'), IFNULL({campo}ddd, '21'), {campo}valor))"
    )


def test_troca_principal_sem_alias():
    with disable_run_logger():
        resultado = replace_query_columns("select telefone.principal.completo_validado as telefone from t")
    assert resultado == f"select {_expr('telefone.principal.')} as telefone from t"


def test_troca_principal_com_alias():
    with disable_run_logger():
        resultado = replace_query_columns("select pf.telefone.principal.completo_validado from t pf")
    assert resultado == f"select {_expr('pf.telefone.principal.')} from t pf"


def test_troca_alternativo_literal():
    with disable_run_logger():
        resultado = replace_query_columns("select pf.telefone.alternativo.completo_validado from t pf")
    assert resultado == f"select {_expr('pf.telefone.alternativo.')} from t pf"


def test_troca_alias_do_unnest_do_alternativo():
    query = (
        "select (select a.completo_validado from unnest(pf.telefone.alternativo) as a "
        "where a.completo_validado is not null limit 1) from t pf"
    )
    with disable_run_logger():
        resultado = replace_query_columns(query)
    assert resultado == (
        f"select (select {_expr('a.')} from unnest(pf.telefone.alternativo) as a "
        f"where {_expr('a.')} is not null limit 1) from t pf"
    )


def test_alias_de_outro_unnest_nao_e_trocado():
    query = "select x.completo_validado from unnest(pf.documentos.cns) as x"
    with disable_run_logger():
        assert replace_query_columns(query) == query


def test_query_sem_a_coluna_volta_igual():
    query = "select telefone.principal.valor from t"
    with disable_run_logger():
        assert replace_query_columns(query) == query
        assert replace_query_columns(None) is None
        assert replace_query_columns("") == ""


def test_tabela_e_coluna_juntas_como_no_flow():
    query = (
        "select pf.cpf, pf.telefone.principal.completo_validado as telefone "
        "from `rj-crm-registry.rmi_dados_mestres.pessoa_fisica_hash` pf"
    )
    with disable_run_logger():
        resultado = replace_query_columns(replace_query_tables(query))
    assert resultado == (
        f"select pf.cpf, {_expr('pf.telefone.principal.')} as telefone "
        "from `rj-rmi.rmi_dados_mestres.pessoa_fisica` pf"
    )
