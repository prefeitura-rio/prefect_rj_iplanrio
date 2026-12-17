# -*- coding: utf-8 -*-
"""
Constantes e configurações para o pipeline de Infraestrutura SISCOR Obras - SECONSERVA.

Este módulo contém as configurações de tabelas para o dump do banco de dados
SISCOR (Sistema de Conservação e Obras). O SQL de cada tabela fica em
``queries/<table_id>.sql`` e é carregado por ``load_query`` (STYLEGUIDE §7).
"""

from dataclasses import dataclass
from enum import Enum

from prefect_rj_iplanrio.sql import load_query


class Constants(Enum):
    """Constantes gerais do pipeline de Infraestrutura SISCOR Obras."""

    DATASET_ID = "infraestrutura_siscor_obras"
    DB_DATABASE = "siscor_seconserva"
    DB_HOST = "10.70.11.61"
    DB_PORT = "1433"
    DB_TYPE = "sql_server"
    INFISICAL_SECRET_PATH = "/db-siscor"


@dataclass
class TableConfig:
    """
    Configuração de uma tabela para dump.

    Attributes:
        table_id: Nome da tabela no BigQuery
        execute_query: Query SQL para extrair os dados
        dump_mode: Modo de dump ('overwrite' ou 'append')
        biglake_table: Se deve criar tabela BigLake
        materialize_after_dump: Se deve materializar após dump
        materialization_mode: Modo de materialização ('prod' ou 'dev')
        materialize_to_datario: Se deve materializar para DataRio
        dump_to_gcs: Se deve fazer dump para GCS
    """

    table_id: str
    execute_query: str
    dump_mode: str = "overwrite"
    biglake_table: bool = True
    materialize_after_dump: bool = True
    materialization_mode: str = "prod"
    materialize_to_datario: bool = False
    dump_to_gcs: bool = False


# Configurações de todas as tabelas do pipeline
TABLE_CONFIGS = {
    "processo_autorizacao_obra": TableConfig(
        table_id="processo_autorizacao_obra",
        execute_query=load_query(__file__, "processo_autorizacao_obra"),
    ),
}
