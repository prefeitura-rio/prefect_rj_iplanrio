"""Flow for rj_cvl__osinfo_mongo pipeline.

Downloads and reconstructs PDFs from OSINFO MongoDB, partitioned by mes_envio,
into GCS bucket rj-agent-cgm-triagem-nf/staging/brutos_osinfo_mongo/, and
updates BigQuery table files_pdfs_download.
"""

from iplanrio.pipelines_utils.env import inject_bd_credentials_task
from iplanrio.pipelines_utils.prefect import rename_current_flow_run_task
from prefect import flow

from pipelines.rj_cvl__osinfo_mongo import constants
from pipelines.rj_cvl__osinfo_mongo.tasks import (
    check_mongo_indexes_task,
    dump_files_to_gcs_task,
    get_pendentes_task,
    map_filenames_to_files_ids_task,
    refresh_files_pdfs_download_task,
    refresh_metadata_cache_task,
    resolve_run_config_task,
    summarize_batches_task,
    validate_download_completion_task,
)


@flow(log_prints=True)
def rj_cvl__osinfo_mongo(  # noqa: PLR0913, PLR0917
    mes_inicio: str | None = constants.DEFAULT_MES_INICIO,
    mes_fim: str | None = constants.DEFAULT_MES_FIM,
    db_host: str = constants.DEFAULT_DB_HOST,
    db_port: str = constants.DEFAULT_DB_PORT,
    db_database: str = constants.DEFAULT_DB_DATABASE,
    db_auth_source: str = constants.DEFAULT_DB_AUTH_SOURCE,
    infisical_secret_path: str = constants.DEFAULT_INFISICAL_SECRET_PATH,
    gcs_bucket_name: str = constants.DEFAULT_GCS_BUCKET_NAME,
    gcs_base_path: str = constants.DEFAULT_GCS_BASE_PATH,
    files_id_batch_size: int = constants.DEFAULT_FILES_ID_BATCH_SIZE,
    batch_workers: int = constants.DEFAULT_BATCH_WORKERS,
    upload_max_workers: int = constants.DEFAULT_UPLOAD_MAX_WORKERS,
    check_indexes_only: bool = False,
    bq_files_limit: int | None = constants.DEFAULT_BQ_FILES_LIMIT,
    max_file_size_mb: int = constants.DEFAULT_MAX_FILE_SIZE_MB,
    max_batch_mb: int = constants.DEFAULT_MAX_BATCH_MB,
    save_chunks: bool = False,
    data_inicio_despesas: str = constants.DEFAULT_DESPESAS_DATA_INICIO,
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

    :param mes_inicio: Start month in ``YYYY-MM-DD`` format (e.g., ``"2022-08-01"``). Required
        unless ``check_indexes_only=True``.
    :param mes_fim: Optional end month in ``YYYY-MM-DD`` format (inclusive). When ``None`` or
        empty, defaults to ``mes_inicio`` so only a single month is processed.
    :param db_host: MongoDB fallback hostname when ``DB_HOST`` is absent from Infisical.
    :param db_port: MongoDB port.
    :param db_database: MongoDB database name.
    :param db_auth_source: MongoDB auth source database.
    :param infisical_secret_path: Infisical path for DB credentials.
    :param gcs_bucket_name: GCS bucket name for uploads.
    :param gcs_base_path: Base path in GCS bucket.
    :param files_id_batch_size: Maximum number of files per batch.
    :param batch_workers: Number of concurrent batches in the sliding window.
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
    :raises ValueError: If date parameters are invalid or omitted when ``check_indexes_only=False``.
    :raises RuntimeError: If one or more files fail during download, validation, or upload.
    """
    run_config = resolve_run_config_task(
        mes_inicio=mes_inicio,
        mes_fim=mes_fim,
        data_inicio_despesas=data_inicio_despesas,
        data_fim_despesas=data_fim_despesas,
        check_indexes_only=check_indexes_only,
    )
    inject_bd_credentials_task(environment="prod")
    rename_current_flow_run_task(new_name=run_config["flow_run_name"])

    if check_indexes_only:
        check_mongo_indexes_task(
            db_host=db_host,
            db_port=db_port,
            db_database=db_database,
            db_auth_source=db_auth_source,
            infisical_secret_path=infisical_secret_path,
        )
        return

    pendentes_path = get_pendentes_task(
        mes_inicio=run_config["mes_inicio"],
        mes_fim=run_config["mes_fim"],
        bq_files_limit=bq_files_limit,
    )
    files_map = map_filenames_to_files_ids_task(
        pendentes_path=pendentes_path,
        db_host=db_host,
        db_port=db_port,
        db_database=db_database,
        db_auth_source=db_auth_source,
        infisical_secret_path=infisical_secret_path,
    )
    batch_stats = dump_files_to_gcs_task(
        pendentes_path=pendentes_path,
        files_map=files_map,
        db_host=db_host,
        db_port=db_port,
        db_database=db_database,
        db_auth_source=db_auth_source,
        infisical_secret_path=infisical_secret_path,
        bucket_name=gcs_bucket_name,
        base_path=gcs_base_path,
        files_id_batch_size=files_id_batch_size,
        batch_workers=batch_workers,
        upload_max_workers=upload_max_workers,
        max_file_size_mb=max_file_size_mb,
        max_batch_mb=max_batch_mb,
        save_chunks=save_chunks,
    )
    batch_summary = summarize_batches_task(batch_stats=batch_stats)
    refresh_metadata_cache_task(
        project_id=constants.DEFAULT_DOWNLOAD_TABLE_PROJECT,
        dataset_id=constants.DEFAULT_DOWNLOAD_TABLE_DATASET,
        table_id=constants.DEFAULT_METADATA_TABLE_ID,
    )
    download_summary = refresh_files_pdfs_download_task(
        data_inicio=run_config["data_inicio_despesas"],
        data_fim=run_config["data_fim_despesas"],
        project_id=constants.DEFAULT_DOWNLOAD_TABLE_PROJECT,
        dataset_id=constants.DEFAULT_DOWNLOAD_TABLE_DATASET,
        table_id=constants.DEFAULT_DOWNLOAD_TABLE_ID,
        metadata_table_id=constants.DEFAULT_METADATA_TABLE_ID,
    )
    validate_download_completion_task(
        batch_summary=batch_summary,
        download_summary=download_summary,
    )
