# -*- coding: utf-8 -*-
"""Troca de tabela na query antes de executar: pessoa_fisica_hash -> rj-rmi.pessoa_fisica."""

from prefect.logging import disable_run_logger

from pipelines.rj_crm__disparo_template.utils.dispatch import replace_query_tables

HASH = "rj-crm-registry.rmi_dados_mestres.pessoa_fisica_hash"
RMI = "rj-rmi.rmi_dados_mestres.pessoa_fisica"


def test_troca_todas_as_ocorrencias_da_tabela_hash():
    query = f"select cpf from `{HASH}` a join `{HASH}` b using (cpf) where a.obito.indicador is false"
    with disable_run_logger():
        resultado = replace_query_tables(query)
    assert resultado == f"select cpf from `{RMI}` a join `{RMI}` b using (cpf) where a.obito.indicador is false"


def test_troca_pessoa_fisica_do_crm_registry():
    query = "select cpf from `rj-crm-registry.rmi_dados_mestres.pessoa_fisica` where menor_idade is false"
    with disable_run_logger():
        resultado = replace_query_tables(query)
    assert resultado == f"select cpf from `{RMI}` where menor_idade is false"


def test_pessoa_fisica_nao_casa_dentro_de_outra_tabela():
    # pessoa_fisica_hash vira rj-rmi...pessoa_fisica inteira (sem sobrar "_hash") e
    # tabelas com o mesmo prefixo que não estão no mapa ficam como estão
    query = (
        f"select * from `{HASH}` h "
        "join `rj-crm-registry.rmi_dados_mestres.pessoa_fisica_teste` t using (cpf)"
    )
    with disable_run_logger():
        resultado = replace_query_tables(query)
    assert resultado == (
        f"select * from `{RMI}` h "
        "join `rj-crm-registry.rmi_dados_mestres.pessoa_fisica_teste` t using (cpf)"
    )


def test_nao_altera_query_sem_tabela_do_mapa():
    query = f"select cpf from `{RMI}` join `rj-crm-registry.rmi_dados_mestres.pet` using (cpf)"
    with disable_run_logger():
        assert replace_query_tables(query) == query


def test_query_vazia_ou_none_volta_igual():
    with disable_run_logger():
        assert replace_query_tables(None) is None
        assert replace_query_tables("") == ""


def test_aceita_mapa_de_troca_informado():
    with disable_run_logger():
        resultado = replace_query_tables("select * from `a.b.c`", {"a.b.c": "x.y.z"})
    assert resultado == "select * from `x.y.z`"
