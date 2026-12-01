# -*- coding: utf-8 -*-
# flake8: noqa:E501
# pylint: disable='line-too-long'
"""
Dispatch Flow for agendamento cadunico
"""
from math import ceil
import os
import time

import pendulum
from iplanrio.pipelines_utils.bd import create_table_and_upload_to_gcs_task  # pylint: disable=E0611, E0401
from iplanrio.pipelines_utils.env import getenv_or_action, inject_bd_credentials_task  # pylint: disable=E0611, E0401
from iplanrio.pipelines_utils.prefect import rename_current_flow_run_task  # pylint: disable=E0611, E0401
from prefect import flow  # pylint: disable=E0611, E0401
from prefect.client.schemas.objects import Flow, FlowRun, State  # pylint: disable=E0611, E0401

from pipelines.rj_smas__disparo_cadunico.constants import CadunicoConstants  # pylint: disable=E0611, E0401
# pylint: disable=E0611, E0401
from pipelines.rj_crm__disparo_template.utils.dispatch import (
    check_api_status,
    check_flow_status,
    create_dispatch_dfr,
    create_dispatch_payload,
    dispatch,
    format_query,
    get_destinations,
    remove_duplicate_phones,
    add_contacts_to_whitelist,
)
# pylint: disable=E0611, E0401
from pipelines.rj_crm__disparo_template.utils.tasks import (
    access_api,
    create_date_partitions,
    skip_flow_if_empty,
)
# pylint: disable=E0611, E0401
from pipelines.rj_crm__disparo_template.utils.discord import (
    send_discord_notification,
    send_dispatch_no_destinations_found,
    send_dispatch_result_notification,
    send_dispatch_success_notification,
)

def send_discord_notification_on_failure(flow: Flow, flow_run: FlowRun, state: State):
    """
    Sends a Discord notification when a flow run fails.
    """
    webhook_url = os.getenv("DISCORD_WEBHOOK_URL_ERRORS")
    if not webhook_url:
        print("DISCORD_WEBHOOK_URL_ERRORS environment variable not set on Infisical. Cannot send notification.")
        return

    campaign_name = flow_run.parameters.get("campaign_name", "N/A")
    id_hsm = flow_run.parameters.get("id_hsm", "N/A")
    cost_center_id = flow_run.parameters.get("cost_center_id", "N/A")

    message = f"""
    <@821121576455634955> <@1458456241683824744> <@302518123066556426>
    Prefect flow run failed!
    📋 **Campanha:** {campaign_name}
    🆔 **Template ID:** {id_hsm}
    💰 **Centro de Custo:** {cost_center_id}
    ⚠️ **Mensagem:** {state.message}
    """
    send_discord_notification(webhook_url, message)


@flow(log_prints=True, on_failure=[send_discord_notification_on_failure])
def rj_smas__disparo_cadunico(
    # Parâmetros opcionais para override manual na UI.
    id_hsm: int | None = None,
    campaign_name: str | None = None,
    cost_center_id: int | None = 71,
    chunk_size: int | None = None,
    dataset_id: str | None = None,
    table_id: str | None = None,
    dump_mode: str | None = None,
    test_mode: bool | None = True,
    query: str | None = None,
    query_processor_name: str | None = "skip_weekends",
    sleep_minutes: int | None = 5,
    days_ahead: str | None = 2,
    infisical_secret_path: str = "/wetalkie",
    whitelist_percentage: int = 30,
    whitelist_environment: str = "staging",
    flow_environment: str = "staging",
):
    dataset_id = dataset_id or CadunicoConstants.CADUNICO_DATASET_ID.value
    table_id = table_id or CadunicoConstants.CADUNICO_TABLE_ID.value
    dump_mode = dump_mode or CadunicoConstants.CADUNICO_DUMP_MODE.value
    id_hsm = id_hsm or CadunicoConstants.CADUNICO_ID_HSM.value
    campaign_name = campaign_name or CadunicoConstants.CADUNICO_CAMPAIGN_NAME.value
    cost_center_id = cost_center_id or CadunicoConstants.CADUNICO_COST_CENTER_ID.value
    chunk_size = chunk_size or CadunicoConstants.CADUNICO_CHUNK_SIZE.value
    days_ahead = days_ahead or CadunicoConstants.DAYS_AHEAD.value
    query = query or CadunicoConstants.CADUNICO_QUERY.value
    query_processor_name = (
        query_processor_name or CadunicoConstants.CADUNICO_QUERY_PROCESSOR_NAME.value
    )
    billing_project_id = CadunicoConstants.CADUNICO_BILLING_PROJECT_ID.value

    destinations = getenv_or_action("CADUNICO__DESTINATIONS", action="ignore")

    rename_flow_run = rename_current_flow_run_task(new_name=f"{table_id}_{dataset_id}")
    crd = inject_bd_credentials_task(environment="prod")  # noqa

    if test_mode:
        campaign_name = "teste-" + campaign_name
        query = CadunicoConstants.QUERY_MOCK.value
        print("⚠️  MODO DE TESTE ATIVADO - Disparos para números de teste apenas")

    api = access_api(
        infisical_secret_path,
        "wetalkie_url",
        "wetalkie_user",
        "wetalkie_pass",
        login_route="users/login",
    )

    api_status = check_api_status(api)

    flow_status = check_flow_status(
        flow_environment=flow_environment,
        id_hsm=id_hsm,
        billing_project_id=billing_project_id,
        bucket_name=billing_project_id,
    )
    if flow_status is None:
        print("Ending flow due to inactive status.")
        return  # flow termina aqui, nada downstream é agendado

    query_replacements = {
        "id_hsm_placeholder": id_hsm,
        "days_ahead_placeholder": days_ahead,
    }
    query_complete = format_query(
        raw_query=query,
        replacements=query_replacements,
        query_processor_name=query_processor_name,
    )
    print(f"\n⚠️  Query dispatch:\n{query_complete}")

    destinations_result = get_destinations(
        destinations=destinations,
        query=query_complete,
        billing_project_id=billing_project_id,
    )

    validated_destinations = skip_flow_if_empty(
        data=destinations_result,
        message="No destinations found from query. Skipping flow execution.",
    )
    if validated_destinations is None:
        send_dispatch_no_destinations_found(
            id_hsm,
            campaign_name,
            cost_center_id,
            test_mode
        )
        return  # flow termina aqui, nada downstream é agendado

    unique_destinations = remove_duplicate_phones(validated_destinations)

    # Add contacts to whitelist if percentage is set
    if whitelist_percentage > 0:
        whitelist_group_name = f"citizen-hsm-{campaign_name}-{pendulum.now('America/Sao_Paulo').to_date_string()}"
        add_contacts_to_whitelist(
            destinations=unique_destinations,
            percentage_to_insert=whitelist_percentage,
            group_name=whitelist_group_name,
            environment=whitelist_environment,
        )
        print(f"{whitelist_percentage}% ({int(len(unique_destinations)*whitelist_percentage/100)}) \
             of numbers were added to whitelist on group {whitelist_group_name} inside \
             environment {whitelist_environment}.")

    # Log destination counts for tracking
    print(f"Total unique destinations to dispatch: {len(unique_destinations)}")

    if api_status:
        dispatch_payload = create_dispatch_payload(
            campaign_name=campaign_name,
            cost_center_id=cost_center_id,
            destinations=unique_destinations,
        )

        print(
            f"\n⚠️  Starting dispatch for id_hsm={id_hsm}, campaign_name={campaign_name}, destinations={len(unique_destinations)}\n"
        )
        # TODO: adicionar print da hsm
        print(
            f"\n⚠️  Sleep {sleep_minutes} minutes before dispatch. Check if event date and id_hsm is correct!!"
        )
        time.sleep(sleep_minutes * 60)

        dispatch_date = dispatch(
            api=api,
            id_hsm=id_hsm,
            dispatch_payload=dispatch_payload,
            chunk=chunk_size,
        )

        print(
            f"✅  Dispatch completed successfully for {len(unique_destinations)} destinations"
        )

        total_batches = ceil(len(unique_destinations) / chunk_size)

        # Send Discord notification
        send_dispatch_success_notification(
            total_dispatches=len(unique_destinations),
            dispatch_date=dispatch_date,
            id_hsm=id_hsm,
            campaign_name=campaign_name,
            cost_center_id=cost_center_id,
            total_batches=total_batches,
            sample_destination=(
                unique_destinations[0] if unique_destinations else None
            ),
            test_mode=test_mode,
            whitelist_percentage=whitelist_percentage,
        )

        dfr = create_dispatch_dfr(
            id_hsm=id_hsm,
            original_destinations=unique_destinations,
            campaign_name=campaign_name,
            cost_center_id=cost_center_id,
            dispatch_date=dispatch_date,
        )

        print(f"DataFrame created with {len(dfr)} records for BigQuery upload")

        if not test_mode:
            partitions_path = create_date_partitions(
                dataframe=dfr,
                partition_column="dispatch_date",
                file_format="csv",
                root_folder="./data_dispatch/",
            )

            if not partitions_path:
                raise ValueError("partitions_path is None - partition creation failed")

            if not os.path.exists(partitions_path):
                raise ValueError(f"partitions_path does not exist: {partitions_path}")

            print(f"Generated partitions_path: {partitions_path}")
            if os.path.exists(partitions_path):
                files_in_path = []
                for root, dirs, files in os.walk(partitions_path):
                    files_in_path.extend([os.path.join(root, f) for f in files])
                print(f"Files in partitions path: {files_in_path}")

            create_table = create_table_and_upload_to_gcs_task(
                data_path=partitions_path,
                dataset_id=dataset_id,
                table_id=table_id,
                dump_mode=dump_mode,
                biglake_table=False,
            )

        # Wait 15 minutes before querying results
        print("⚠️  Waiting 15 minutes before checking dispatch results...")
        time.sleep(15 * 60)
        print("force deploy")
        # Send results notification with BigQuery data
        send_dispatch_result_notification(
            total_dispatches=len(unique_destinations),
            dispatch_date=dispatch_date,
            id_hsm=id_hsm,
            campaign_name=campaign_name,
            cost_center_id=cost_center_id,
            total_batches=total_batches,
            test_mode=test_mode,
        )

        print("force deploy")
