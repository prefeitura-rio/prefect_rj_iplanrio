# -*- coding: utf-8 -*-
# flake8: noqa:E501
# pylint: disable='line-too-long'

"""
Módulo de notificações Discord para pipeline de disparo PIC lembrete.
"""

import asyncio
import json
import os
from datetime import datetime

import aiohttp  # pylint: disable=E0611, E0401
from discord import Webhook  # pylint: disable=E0611, E0401
from pytz import timezone
from prefect.runtime import flow_run as prefect_flow_run  # pylint: disable=E0611, E0401
from iplanrio.pipelines_utils.logging import log  # pylint: disable=E0611, E0401

# pylint: disable=E0611, E0401
from pipelines.rj_crm__disparo_template.utils.tasks import (
    download_data_from_bigquery,
)


async def _send_discord_webhook(webhook_url: str, message: str):
    """
    Envia mensagem simples para webhook do Discord.

    Args:
        webhook_url: URL do webhook do Discord
        message: Mensagem de texto a ser enviada
    """
    if len(message) > 2000:
        raise ValueError(f"Message content is too long: {len(message)} > 2000 characters.")

    async with aiohttp.ClientSession() as session:
        webhook = Webhook.from_url(webhook_url, session=session)
        try:
            await webhook.send(content=message)
        except Exception as error:
            raise ValueError(f"Error sending message to Discord webhook: {error}")


def send_discord_notification(webhook_url: str = None, message: str = 'No message provided'):
    """
    Envia uma notificação genérica para um webhook do Discord.

    Args:
        webhook_url: URL do webhook do Discord
        message: Mensagem de texto a ser enviada
    """
    if not webhook_url:
        log(
            "Discord webhook URL not provided. Skipping notification.",
            level="warning",
        )
        return

    try:
        asyncio.run(_send_discord_webhook(webhook_url, message))
        log("Discord notification sent successfully")
    except Exception as error:
        log(f"Failed to send Discord notification: {error}", level="error")


def send_dispatch_no_destinations_found(
    campaign_name: str,
    test_mode: bool = False,
):
    """
    Envia notificação para Discord quando nenhum destinatário é encontrado na query.

    Args:
        campaign_name: Nome da campanha
        test_mode: Indica se é um disparo de teste (opcional)
    """

    # Adicionar indicador [TESTE] no título se test_mode=True
    title = "⚠️ **[TESTE] Disparo não realizado pois nenhum destinatário foi encontrado.**" if test_mode else "⚠️ **Disparo não realizado pois nenhum destinatário foi encontrado.**"

    # Formatar mensagem com contexto e resultados
    message = f"""{title}

📋 **Campanha:** {campaign_name}
🕐 **Disparo realizado em:** {datetime.now(timezone("America/Sao_Paulo")).date()}
🔗 **Link:** {prefect_flow_run.ui_url or "URL indisponível"}

"""

    webhook_url = os.getenv("DISCORD_WEBHOOK_URL_DISPAROS")
    send_discord_notification(webhook_url, message)


# Rótulos das quantidades filtradas na notificação de sucesso (chave -> texto exibido)
ROTULOS_FILTROS = {
    "cpfs_duplicados": "CPFs duplicados",
    "bloqueados": "bloqueados (opt-out/quarentena)",
    "enricher": "sem dado na API",
    "sem_telefone": "sem telefone",
    "mesma_campanha": "já receberam a campanha",
    "ja_recebeu_hoje": "já receberam hoje",
    "telefones_duplicados": "telefones duplicados",
}


def formatar_filtrados(linhas_query: int | None = None, filtrados: dict | None = None) -> str:
    """
    Monta as linhas da notificação de sucesso com a saída da query e o que foi filtrado.

    Só entram os filtros com quantidade maior que zero. Retorna string vazia se não
    houver nenhuma das duas informações.
    """
    partes = []
    if linhas_query is not None:
        partes.append(f"📥 **Saída da query:** {linhas_query}")
    if filtrados is not None:
        itens = [
            f"{ROTULOS_FILTROS.get(chave, chave)} -{int(qtd)}"
            for chave, qtd in filtrados.items()
            if qtd and int(qtd) > 0
        ]
        partes.append(f"🔻 **Filtrados:** {' | '.join(itens) if itens else 'nenhum'}")
    return "\n".join(partes) + ("\n" if partes else "")


def send_dispatch_success_notification(
    total_dispatches: int,
    dispatch_date: str,
    campaign_name: str,
    total_batches: int,
    sample_destination: dict = None,
    test_mode: bool = False,
    # whitelist_percentage: int = 0,
    attempt_number: int = 1,
    total_attempt_number: int = 1,
    linhas_query: int | None = None,
    filtrados: dict | None = None,
):
    """
    Envia notificação de sucesso de disparo para Discord.

    Args:
        total_dispatches: Quantidade total de disparos realizados
        dispatch_date: Data/hora do disparo (formato: YYYY-MM-DD HH:MM:SS)
        id_hsm: ID do template HSM utilizado
        campaign_name: Nome da campanha
        cost_center_id: ID do centro de custo
        total_batches: Número total de lotes enviados
        sample_destination: Exemplo de destinatário (opcional)
        test_mode: Indica se é um disparo de teste (opcional)
        attempt_number: Número da tentativa de repescagem
        max_dispatch_retries: Número máximo de tentativas de repescagem
        linhas_query: Quantidade de linhas que saíram da query, antes de qualquer filtro (opcional)
        filtrados: Quantidade removida por cada filtro, por tipo (opcional, ver ROTULOS_FILTROS)
    """

    # Adicionar indicador [TESTE] no título se test_mode=True
    title = "✅ **[TESTE] Disparo Realizado com Sucesso**" if test_mode else "✅ **Disparo Realizado com Sucesso**"

    message = f"""{title}

📊 **Quantidade:** {total_dispatches} disparos
{formatar_filtrados(linhas_query, filtrados)}📦 **Lotes:** {total_batches} lotes
🕐 **Hora:** {dispatch_date}
📋 **Campanha:** {campaign_name}
*️⃣ **Tentativa:** {attempt_number} de {total_attempt_number}
🔗 **Link:** {prefect_flow_run.ui_url or "URL indisponível"}
"""
# 📄 **Porcentagem de pessoas na Whitelist:** {whitelist_percentage}%
# 📖 **Quantidade de pessoas na Whitelist:** {int(whitelist_percentage*total_dispatches/100)}

    # Add sample destination if provided
    if sample_destination:
        message += f"""
📱 **Exemplo de Disparo:**
```json
{_format_sample_destination(sample_destination)}
```
"""
    webhook_url = os.getenv("DISCORD_WEBHOOK_URL_DISPAROS")
    send_discord_notification(webhook_url, message)


def send_dispatch_result_notification(
    total_dispatches: int,
    dispatch_date: str,
    campaign_name: str,
    total_batches: int,
    test_mode: bool = False,
):
    """
    Envia notificação com resultados do disparo após consulta no BigQuery.

    Executa query para verificar status dos disparos realizados e envia
    resumo formatado para Discord.

    Args:
        total_dispatches: Quantidade total de disparos realizados
        dispatch_date: Data/hora do disparo (formato: YYYY-MM-DD HH:MM:SS)
        campaign_name: Nome da campanha (filtra pela coluna nome_hsm)
        total_batches: Número total de lotes enviados
        test_mode: Indica se é um disparo de teste (opcional)
    """

    webhook_url = os.getenv("DISCORD_WEBHOOK_URL_DISPAROS")

    # Query sobre rj-crm-registry.brutos_salesforce.status_disparo
    results_query = f"""
        WITH
        source AS (
            SELECT *
            FROM `rj-crm-registry.brutos_salesforce.status_disparo`
            WHERE nome_hsm = '{campaign_name}'
                AND processado_datahora >= DATETIME_SUB(CURRENT_DATETIME("America/Sao_Paulo"), INTERVAL 90 MINUTE)
        ),
        total AS (
            SELECT COUNT(DISTINCT cpf) AS total_disparos
            FROM source
        ),
        aggregated AS (
            SELECT
                status_disparo AS status,
                CASE
                    WHEN status_disparo = "sent" THEN 2
                    WHEN status_disparo = "delivered" THEN 3
                    WHEN status_disparo = "read" THEN 4
                    WHEN status_disparo = "failed" THEN 5
                END AS status_ranking,
                COUNT(DISTINCT cpf) AS quantidade_cpfs,
                COUNT(*) AS quantidade_disparos
            FROM source
            GROUP BY status_disparo, status_ranking
        )
        SELECT
            status,
            quantidade_cpfs,
            quantidade_disparos,
            ROUND(quantidade_cpfs * 100.0 / total_disparos, 1) AS percentual
        FROM aggregated
        CROSS JOIN total
        ORDER BY status_ranking
    """

    log("Querying BigQuery for dispatch results...")

    # Executar query no BigQuery
    results_df = download_data_from_bigquery(
        query=results_query, billing_project_id="rj-crm-registry", bucket_name="rj-crm-registry"
    )

    # Adicionar indicador [TESTE] no título se test_mode=True
    title = "📊 **[TESTE] Resultados do Disparo**" if test_mode else "📊 **Resultados do Disparo**"

    # Formatar mensagem com contexto e resultados
    message = f"""{title}

📋 **Campanha:** {campaign_name}
🕐 **Disparo realizado em:** {dispatch_date}
📦 **Total enviado:** {total_dispatches} disparos em {total_batches} lotes
🔗 **Link:** {prefect_flow_run.ui_url or "URL indisponível"}

**Status dos Disparos:**
"""

    # Adicionar resultados da query formatados
    if len(results_df) > 0:
        for _, row in results_df.iterrows():
            status = str(row["status"])
            cpfs = int(row["quantidade_cpfs"])
            disparos = int(row["quantidade_disparos"])
            percent = float(row["percentual"])

            message += f"• **{status}**: {cpfs} CPFs - {percent:.1f}%\n"
    else:
        message += "⚠️ Nenhum resultado encontrado ainda.\n"
        message += "Os dados podem ainda não ter sido processados."

    send_discord_notification(webhook_url, message)


def send_retry_dispatch_result_notification(
    total_dispatches: int,
    dispatch_date: str,
    id_hsm: int,
    campaign_name: str,
    cost_center_id: int,
    total_batches: int,
    test_mode: bool = False,
):
    """
    Envia notificação com resultados finais considerando retentativas.
    """
    webhook_url = os.getenv("DISCORD_WEBHOOK_URL_DISPAROS")

    # Query que agrupa por CPF e pega o status mais recente
    results_query = f"""
        WITH ranked_messages AS (
            SELECT
                targetExternalId,
                status,
                ROW_NUMBER() OVER(PARTITION BY targetExternalId ORDER BY datarelay_timestamp DESC) as rn
            FROM `rj-crm-registry.brutos_wetalkie_staging.fluxo_atendimento_*`
            WHERE templateId = {id_hsm}
                AND sendDate >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 2 HOUR)
        ),
        latest_status AS (
            SELECT status, targetExternalId FROM ranked_messages WHERE rn = 1
        ),
        total AS (
            SELECT COUNT(DISTINCT targetExternalId) as total_cpfs FROM latest_status
        ),
        aggregated AS (
            SELECT
                status,
                CASE
                    WHEN status = "PROCESSING" THEN 1
                    WHEN status = "SENT" THEN 2
                    WHEN status = "DELIVERED" THEN 3
                    WHEN status = "READ" THEN 4
                    WHEN status = "FAILED" THEN 5
                    ELSE 6
                END AS status_ranking,
                COUNT(*) as quantidade_cpfs
            FROM latest_status
            GROUP BY status, status_ranking
        )
        SELECT
            status,
            quantidade_cpfs,
            ROUND(quantidade_cpfs * 100.0 / total_cpfs, 1) as percentual
        FROM aggregated
        CROSS JOIN total
        ORDER BY status_ranking
    """

    log("Querying BigQuery for final retry results...")
    results_df = download_data_from_bigquery(
        query=results_query, billing_project_id="rj-crm-registry", bucket_name="rj-crm-registry"
    )

    title = "🔄 **[TESTE] Resultados Finais (Pós-Retentativa)**" if test_mode else "🔄 **Resultados Finais (Pós-Retentativa)**"

    message = f"""{title}

📋 **Campanha:** {campaign_name}
🆔 **Template ID:** {id_hsm}
🕐 **Início do Disparo:** {dispatch_date}
📦 **Total de CPFs alvo:** {total_dispatches}
🔗 **Link:** {prefect_flow_run.ui_url or "URL indisponível"}

**Status Final por CPF:**
"""
    if len(results_df) > 0:
        for _, row in results_df.iterrows():
            message += f"• **{row['status']}**: {int(row['quantidade_cpfs'])} CPFs ({row['percentual']}%)\n"
    else:
        message += "⚠️ Nenhum resultado processado até o momento."

    send_discord_notification(webhook_url, message)


def _format_sample_destination(destination: dict) -> str:
    """
    Formata um destinatário de exemplo para exibição.

    Args:
        destination: Dicionário com dados do destinatário

    Returns:
        String formatada em JSON
    """

    # Mascarar CPF exibindo apenas os 3 primeiros dígitos
    raw_cpf = destination.get("cpf", "") or ""
    masked_cpf = raw_cpf[:3] + "*" * max(0, len(str(raw_cpf)) - 3)

    # Campos excluídos do sample (exibidos com tratamento especial ou omitidos)
    excluded_fields = {"telefone", "cpf"}

    # Todos os demais campos do destination, sem telefone e cpf
    extra_fields = {
        k: v for k, v in destination.items()
        if k not in excluded_fields
    }

    # Create a clean sample: telefone, cpf mascarado e demais campos na raiz
    sample = {
        "telefone": destination.get("telefone", ""),
        "cpf": masked_cpf,
        **extra_fields,
    }

    sample = {k: str(v) for k, v in sample.items()}

    return json.dumps(sample, indent=2, ensure_ascii=False)

