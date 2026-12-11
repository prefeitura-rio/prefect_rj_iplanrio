"""Flow for rj_cvl__osinfo_mongo pipeline.

Downloads and reconstructs PDFs from OSINFO MongoDB, partitioned by mes_envio,
into GCS bucket rj-agent-cgm-triagem-nf/staging/brutos_osinfo_mongo/, and
updates BigQuery table files_pdfs_download.
"""

from iplanrio.pipelines_templates.dump_db.tasks import (
    get_database_username_and_password_from_secret_task,
)
from iplanrio.pipelines_utils.env import inject_bd_credentials_task
from iplanrio.pipelines_utils.prefect import rename_current_flow_run_task
from prefect import flow
from prefect.task_runners import ConcurrentTaskRunner

from pipelines.rj_cvl__osinfo_mongo.tasks import (
    check_mongo_indexes_task,
    dump_files_to_gcs_task,
    get_pendentes_task,
    map_filenames_to_files_ids_task,
    refresh_files_pdfs_download_task,
    refresh_metadata_cache_task,
)
from pipelines.rj_cvl__osinfo_mongo.utils.bigquery import (
    DEFAULT_DESPESAS_DATA_INICIO,
    DEFAULT_DOWNLOAD_TABLE_DATASET,
    DEFAULT_DOWNLOAD_TABLE_ID,
    DEFAULT_DOWNLOAD_TABLE_PROJECT,
    DEFAULT_METADATA_TABLE_ID,
    resolve_despesas_date_range,
    validate_month_range,
)
from pipelines.rj_cvl__osinfo_mongo.utils.log import get_logger
from pipelines.rj_cvl__osinfo_mongo.utils.mongodb import MongoConnectionConfig

logger = get_logger(__name__)


@flow(log_prints=True, task_runner=ConcurrentTaskRunner())
def rj_cvl__osinfo_mongo(
    mes_inicio: str | None = "2023-01-01",
    mes_fim: str | None = "2023-01-01",
    db_host: str = "187.111.98.189",
    db_port: str = "27017",
    db_database: str = "OSINFO_FILES",
    db_auth_source: str = "OSINFO_FILES",
    infisical_secret_path: str = "/db-osinfo-mongo",
    gcs_bucket_name: str = "rj-agent-cgm-triagem-nf",
    gcs_base_path: str = "staging/brutos_osinfo_mongo",
    files_id_batch_size: int = 100,
    batch_workers: int = 4,
    upload_max_workers: int = 20,
    check_indexes_only: bool = False,
    bq_files_limit: int | None = 10000,
    max_file_size_mb: int = 100,
    max_batch_mb: int = 200,
    save_chunks: bool = False,
    data_inicio_despesas: str = DEFAULT_DESPESAS_DATA_INICIO,
    data_fim_despesas: str | None = None,
) -> None:
    """Download and reconstruct PDFs from OSINFO MongoDB by ``mes_envio`` range.

    Usage modes for ``mes_inicio`` and ``mes_fim`` (both in ``YYYY-MM-DD`` format):
    - Single month: pass only ``mes_inicio`` (e.g., ``mes_inicio="2022-08-01"``) and leave
      ``mes_fim=None`` (or set ``mes_fim`` equal to ``mes_inicio``).
    - Inclusive month range: pass both ``mes_inicio`` and ``mes_fim`` (e.g.,
      ``mes_inicio="2022-07-01"``, ``mes_fim="2022-08-01"``) to download all pending files
      with ``mes_envio`` between those dates, inclusive.
    - Diagnostic mode: set ``check_indexes_only=True`` (both ``mes_inicio`` and ``mes_fim``
      can be omitted).

    Raises ``ValueError`` if ``check_indexes_only=False`` and both ``mes_inicio`` and
    ``mes_fim`` are ``None``/empty, if only ``mes_fim`` is provided without ``mes_inicio``,
    if any date is not a valid ``YYYY-MM-DD`` string, or if ``mes_inicio > mes_fim``.

    :param mes_inicio: Start month in ``YYYY-MM-DD`` format (e.g., ``"2022-08-01"``). Required
        unless ``check_indexes_only=True``.
    :param mes_fim: Optional end month in ``YYYY-MM-DD`` format (inclusive). When ``None`` or
        empty, defaults to ``mes_inicio`` so only a single month is processed.
    :param db_host: MongoDB hostname.
    :param db_port: MongoDB port.
    :param db_database: MongoDB database name.
    :param db_auth_source: MongoDB auth source database.
    :param infisical_secret_path: Infisical path for DB credentials.
    :param gcs_bucket_name: GCS bucket name for uploads.
    :param gcs_base_path: Base path in GCS bucket.
    :param files_id_batch_size: Maximum number of files per batch.
    :param batch_workers: Number of concurrent batches per wave.
    :param upload_max_workers: Max workers for parallel uploads within each batch.
    :param check_indexes_only: If ``True``, only run the MongoDB connectivity/index check
        (``FILES.chunks`` and ``FILES.files``) and exit.
    :param bq_files_limit: Optional positive limit on pending rows returned by BigQuery.
    :param max_file_size_mb: Files larger than this (MB) are skipped with a warning to protect
        pod memory. ``0`` disables the check.
    :param max_batch_mb: Maximum total size (MB) of files in one batch, besides
        ``files_id_batch_size``, to bound memory per concurrent batch. ``0`` disables the check.
    :param save_chunks: If ``True``, also upload raw chunk Parquets to ``chunks/`` after PDF upload.
    :param data_inicio_despesas: Inclusive start date (``YYYY-MM-DD``) for ``data_envio`` when
        materializing ``files_pdfs_download``. Defaults to ``"2021-11-01"``.
    :param data_fim_despesas: Optional inclusive end date (``YYYY-MM-DD``) for ``data_envio`` when
        materializing ``files_pdfs_download``. When ``None`` or empty, uses today's date in
        ``America/Sao_Paulo`` so older runs never shrink the table.
    :raises TypeError: If ``mes_inicio`` or ``mes_fim`` is not a string or ``None``.
    :raises ValueError: If month parameters are invalid or both are omitted when
        ``check_indexes_only=False``.
    :raises RuntimeError: If one or more files fail during download, validation, or upload.
    """
    mes_inicio_norm: str | None = None
    mes_fim_norm: str | None = None
    data_inicio_norm: str | None = None
    data_fim_norm: str | None = None
    if not check_indexes_only:
        mes_inicio_norm, mes_fim_norm = validate_month_range(mes_inicio=mes_inicio, mes_fim=mes_fim)
        data_inicio_norm, data_fim_norm = resolve_despesas_date_range(
            data_inicio=data_inicio_despesas,
            data_fim=data_fim_despesas,
        )

    inject_bd_credentials_task(environment="prod")
    # Get DB credentials from Infisical
    secrets = get_database_username_and_password_from_secret_task(infisical_secret_path=infisical_secret_path)

    # Build MongoDB connection config
    mongo_config = MongoConnectionConfig(
        hostname=db_host,
        port=db_port,
        user=secrets["DB_USERNAME"],
        password=secrets["DB_PASSWORD"],
        database=db_database,
        auth_source=db_auth_source,
    )

    if check_indexes_only:
        rename_current_flow_run_task(new_name="check_mongo_indexes")
        check_mongo_indexes_task(mongo_config=mongo_config)
        return

    if mes_inicio_norm is None or mes_fim_norm is None:
        raise ValueError("mes_inicio and mes_fim cannot both be None or empty.")

    # Rename flow run to show target month or inclusive range
    flow_run_name = mes_inicio_norm if mes_inicio_norm == mes_fim_norm else f"{mes_inicio_norm}..{mes_fim_norm}"
    rename_current_flow_run_task(new_name=flow_run_name)

    # Get pending files from BigQuery
    pendentes = get_pendentes_task(mes_inicio=mes_inicio_norm, mes_fim=mes_fim_norm, bq_files_limit=bq_files_limit)

    # Map filenames to files_id in MongoDB
    files_map = map_filenames_to_files_ids_task(pendentes=pendentes, mongo_config=mongo_config)

    # Process batches: fetch chunks, reconstruct PDF, upload
    batch_stats = dump_files_to_gcs_task(
        pendentes=pendentes,
        files_map=files_map,
        mongo_config=mongo_config,
        bucket_name=gcs_bucket_name,
        base_path=gcs_base_path,
        files_id_batch_size=files_id_batch_size,
        batch_workers=batch_workers,
        upload_max_workers=upload_max_workers,
        max_file_size_mb=max_file_size_mb,
        max_batch_mb=max_batch_mb,
        save_chunks=save_chunks,
    )

    if data_inicio_norm is None or data_fim_norm is None:
        raise ValueError("data_inicio_despesas and data_fim_despesas cannot be None.")

    # Always refresh external metadata cache first, then materialize files_pdfs_download idempotently
    total_processed = sum(s.get("processed", 0) for s in batch_stats)
    total_failed = sum(s.get("failed", 0) for s in batch_stats)
    logger.info(
        f"Download stage complete ({total_processed} processed, {total_failed} failed); refreshing BigQuery tables"
    )
    refresh_metadata_cache_task(
        project_id=DEFAULT_DOWNLOAD_TABLE_PROJECT,
        dataset_id=DEFAULT_DOWNLOAD_TABLE_DATASET,
        table_id=DEFAULT_METADATA_TABLE_ID,
    )
    refresh_files_pdfs_download_task(
        data_inicio=data_inicio_norm,
        data_fim=data_fim_norm,
        project_id=DEFAULT_DOWNLOAD_TABLE_PROJECT,
        dataset_id=DEFAULT_DOWNLOAD_TABLE_DATASET,
        table_id=DEFAULT_DOWNLOAD_TABLE_ID,
        metadata_table_id=DEFAULT_METADATA_TABLE_ID,
    )
    if total_failed > 0:
        raise RuntimeError(f"Download stage finished with {total_failed} failed file(s); see batch logs for details.")
