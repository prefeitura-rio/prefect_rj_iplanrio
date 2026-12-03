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

