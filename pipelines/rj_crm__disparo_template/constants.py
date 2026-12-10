# -*- coding: utf-8 -*-
"""
Constantes específicas para pipeline de template
"""

from enum import Enum

# Âncora do load_query: resolve queries/ da raiz da pipeline.
QUERIES_ANCHOR = __file__


class TemplateConstants(Enum):
    """
    Constantes para o pipeline de disparo de template
    """

    # HSM Template ID para mensagens
    ID_HSM = 101

    # Nome da campanha
    CAMPAIGN_NAME = "template"

    # Cost Center ID
    COST_CENTER_ID = 71

    # Billing Project ID
    BILLING_PROJECT_ID = "rj-crm-registry"

    # Query processor name
    QUERY_PROCESSOR_NAME = ""

    # Configurações de dataset
    # Dataset dos logs de disparo (disparos_efetuados, disparos_bloqueados). Os
    # deployments já passam brutos_salesforce; este é o padrão quando não passam
    DATASET_ID = "brutos_salesforce"
    TABLE_ID = "disparos_efetuados"
    # Log de quem saiu do disparo pelo bloqueio de contatos (utils/bloqueio.py); vai
    # para o mesmo dataset_id do log de disparos
    BLOCKED_TABLE_ID = "disparos_bloqueados"
    # Métricas de cada execução do flow (utils/metrics.py): uma linha por execução, no
    # mesmo dataset_id do log de disparos
    METRICS_TABLE_ID = "disparos_efetuados_metricas"
    DUMP_MODE = "append"
    CHUNK_SIZE = 1000

    # Troca de tabela aplicada em toda query antes de executar (utils/dispatch.py,
    # replace_query_tables): a pessoa_fisica_hash e a pessoa_fisica do rj-crm-registry
    # viram a pessoa_fisica do rj-rmi. Só troca projeto e tabela (nome exato, então
    # pessoa_fisica não casa dentro de pessoa_fisica_hash); o resto da query fica igual
    QUERY_TABLE_REPLACEMENTS = {
        "rj-crm-registry.rmi_dados_mestres.pessoa_fisica_hash": "rj-rmi.rmi_dados_mestres.pessoa_fisica",
        "rj-crm-registry.rmi_dados_mestres.pessoa_fisica": "rj-rmi.rmi_dados_mestres.pessoa_fisica",
    }

    # Troca de coluna aplicada depois da de tabela (utils/dispatch.py, replace_query_columns):
    # telefone.principal.completo_validado e telefone.alternativo.completo_validado só existem
    # na pessoa_fisica_hash, onde vêm em hash. Na pessoa_fisica do rj-rmi viram esta expressão,
    # com {campo} = o caminho do telefone (ex.: "pf.telefone.principal.", "tel_alt.")
    QUERY_PHONE_EXPRESSION = (
        "`rj-crm-registry.udf.VALIDATE_AND_FORMAT_PHONE`(CONCAT("
        "IFNULL({campo}ddi, '55'), IFNULL({campo}ddd, '21'), {campo}valor))"
    )

