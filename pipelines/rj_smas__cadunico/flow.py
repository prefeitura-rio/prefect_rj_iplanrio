"""Flow for rj_smas__cadunico."""

from time import monotonic

from prefect import flow
from toolkit.dbt import DbtRun
from toolkit.telemetry import logger

from pipelines.rj_smas__cadunico.constants import DEFAULT_CLOUD, DEFAULT_RAW, DEFAULT_TABLES, MODELS_FOLDER
from pipelines.rj_smas__cadunico.helpers.models import plan_dbt_run
from pipelines.rj_smas__cadunico.helpers.report import bucket_url, format_duration, repository_url, table_url
from pipelines.rj_smas__cadunico.tasks import (
    control_versions_task,
    ingest_archives_task,
    list_new_archives_task,
    push_models_task,
    read_layout_task,
    sync_layouts_task,
)
from pipelines.rj_smas__cadunico.types import RawFolders, Tables
from utils.hooks import notify_failure
from utils.tasks import run_dbt
from utils.types import Cloud


@flow(log_prints=True, flow_run_name="cadunico-{tables[dataset_id]}", on_failure=[notify_failure])
async def rj_smas__cadunico(
    *,
    cloud: Cloud = DEFAULT_CLOUD,
    dbt: DbtRun,
    raw: RawFolders = DEFAULT_RAW,
    tables: Tables = DEFAULT_TABLES,
    force_create_models: bool = False,
) -> None:
    """Load the records of CadÚnico, and build their dbt models and tables.

    1. Each ZIP in `raw` whose date is not in the staging table becomes one day of it.
    2. With a new ZIP, or with `force_create_models`, the layout spreadsheets load to
       the layout table if the bucket has a new version.
    3. With a new layout, or with `force_create_models`, the flow reads the layout with
       the dictionary of its columns, writes one dbt model for each type of record and
       pushes the models to the branch of `dbt`.
    4. The flow runs the dbt command of `dbt` on that branch. If step 3 changed the
       models, it is a full refresh. Otherwise the models read only the months of the
       new ZIPs, and with no new ZIP the dbt does not run. A run with no new ZIP and no
       `force_create_models` ends after step 1.

    `dbt` is a `DbtRun`: the repository of the queries, the branch that has the models,
    the target and the selection of the models.
    """
    started = monotonic()
    logger.info(
        "🚀 CadÚnico: raw=gs://%s/%s | staging=gs://%s/staging/%s/%s | projeto=%s | force_create_models=%s",
        raw["bucket"],
        raw["records_prefix"],
        cloud["bucket"],
        tables["dataset_id"],
        tables["records"],
        cloud["project"],
        force_create_models,
    )
    logger.info(
        "   dbt: repositório=%s | branch=%s | target=%s | select=%s",
        dbt.repository.rpartition("@")[-1],
        dbt.branch,
        dbt.target,
        dbt.select,
    )

    logger.info(
        "   🔗 raw: %s | staging: %s | tabela: %s",
        bucket_url(raw["bucket"], raw["records_prefix"]),
        bucket_url(cloud["bucket"], f"staging/{tables['dataset_id']}/{tables['records']}"),
        table_url(cloud["project"], f"{tables['dataset_id']}_staging", tables["records"]),
    )
    logger.info("   🔗 modelos dbt: %s", repository_url(dbt.repository, f"tree/{dbt.branch}/{MODELS_FOLDER}"))

    logger.info("▶️ Etapa 1/4: ZIPs de registros")
    new = await list_new_archives_task(raw, tables, cloud)

    if new:
        await ingest_archives_task(new, raw, tables, cloud)

    if not (new or force_create_models):
        logger.info(
            "⏭️ Sem ZIP novo e sem force_create_models: o flow termina aqui, sem layout, modelos nem dbt (%s)",
            format_duration(monotonic() - started),
        )
        return

    logger.info("▶️ Etapa 2/4: layouts")
    layout_changed = await sync_layouts_task(raw, tables, cloud)

    models_changed = False

    if layout_changed or force_create_models:
        logger.info(
            "▶️ Etapa 3/4: modelos dbt (layout novo=%s, force_create_models=%s)", layout_changed, force_create_models
        )
        layout = await read_layout_task(tables, cloud)
        controlled = await control_versions_task(layout, tables, cloud)
        models_changed = await push_models_task(controlled, tables, cloud, dbt)
    else:
        logger.info("⏭️ Etapa 3/4: sem layout novo, os modelos da branch %s ficam como estão", dbt.branch)

    run = plan_dbt_run(dbt, new, rebuilt=models_changed)

    if run is None:
        logger.info(
            "⏭️ Etapa 4/4: sem ZIP novo e sem mudança nos modelos, o dbt não roda (%s)",
            format_duration(monotonic() - started),
        )
        return

    logger.info(
        "▶️ Etapa 4/4: dbt %s | target=%s | select=%s | %s",
        run.command,
        run.target,
        run.select,
        "full refresh (modelos mudaram ou pedido)" if run.full_refresh else f"incremental | {run.flag}",
    )
    dbt_started = monotonic()
    await run_dbt(run)
    logger.info("✅ dbt concluído em %s", format_duration(monotonic() - dbt_started))
    logger.info("🏁 CadÚnico concluído em %s", format_duration(monotonic() - started))
