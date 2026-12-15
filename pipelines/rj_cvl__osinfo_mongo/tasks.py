"""Tasks for rj_cvl__osinfo_mongo download pipeline.

Thin Prefect task wrappers delegating domain logic to ``utils/``.
"""

from typing import Any

from prefect import task

from pipelines.rj_cvl__osinfo_mongo import constants
from pipelines.rj_cvl__osinfo_mongo.utils import batch, bq, mongodb
from pipelines.rj_cvl__osinfo_mongo.utils.batch import BatchProcessConfig, DumpFilesConfig, GcsDestination
from pipelines.rj_cvl__osinfo_mongo.utils.bq import BigQueryTableConfig
from pipelines.rj_cvl__osinfo_mongo.utils.mongodb import MongoEndpoint


@task
def resolve_run_config_task(
    mes_inicio: str | None,
    mes_fim: str | None,
    data_inicio_despesas: str,
    data_fim_despesas: str | None,
    check_indexes_only: bool,
) -> dict[str, str]:
    """Validate run date inputs and derive flow run metadata."""
    return bq.resolve_run_config(
        mes_inicio=mes_inicio,
        mes_fim=mes_fim,
        data_inicio_despesas=data_inicio_despesas,
        data_fim_despesas=data_fim_despesas,
        check_indexes_only=check_indexes_only,
    )


@task
def check_mongo_indexes_task(
    db_host: str,
    db_port: str,
    db_database: str,
    db_auth_source: str,
    infisical_secret_path: str,
) -> dict[str, dict]:
    """Connect to MongoDB and return index metadata for ``FILES.chunks`` and ``FILES.files``."""
    mongo_config = mongodb.build_mongo_config(
        MongoEndpoint(
            host=db_host,
            port=db_port,
            database=db_database,
            auth_source=db_auth_source,
            infisical_secret_path=infisical_secret_path,
        )
    )
    return mongodb.check_mongo_indexes(mongo_config)


@task
def get_pendentes_task(
    mes_inicio: str | None,
    mes_fim: str | None = None,
    bq_files_limit: int | None = None,
) -> str:
    """Query pending PDFs from BigQuery and persist the artifact path."""
    return bq.fetch_and_save_pendentes(mes_inicio=mes_inicio, mes_fim=mes_fim, bq_files_limit=bq_files_limit)


@task
def map_filenames_to_files_ids_task(  # noqa: PLR0913, PLR0917
    pendentes_path: str,
    db_host: str,
    db_port: str,
    db_database: str,
    db_auth_source: str,
    infisical_secret_path: str,
) -> dict[str, list[str]]:
    """Map pending filenames to MongoDB ``files_id`` versions."""
    mongo_config = mongodb.build_mongo_config(
        MongoEndpoint(
            host=db_host,
            port=db_port,
            database=db_database,
            auth_source=db_auth_source,
            infisical_secret_path=infisical_secret_path,
        )
    )
    return batch.map_pendentes_to_files_ids(pendentes_path=pendentes_path, mongo_config=mongo_config)


@task
def process_batch_task(  # noqa: PLR0913, PLR0917
    batch_idx: int,
    batch_items: list[dict[str, Any]],
    db_host: str,
    db_port: str,
    db_database: str,
    db_auth_source: str,
    infisical_secret_path: str,
    bucket_name: str,
    base_path: str = constants.DEFAULT_GCS_BASE_PATH,
    upload_max_workers: int = constants.DEFAULT_UPLOAD_MAX_WORKERS,
    save_chunks: bool = False,
    skip_gcs_check: bool = False,
) -> dict[str, int]:
    """Fetch chunks, reconstruct/validate PDFs, and upload a single batch to GCS."""
    mongo_config = mongodb.build_mongo_config(
        MongoEndpoint(
            host=db_host,
            port=db_port,
            database=db_database,
            auth_source=db_auth_source,
            infisical_secret_path=infisical_secret_path,
        )
    )
    return batch.process_batch(
        BatchProcessConfig(
            batch_idx=batch_idx,
            batch_items=batch_items,
            mongo_config=mongo_config,
            gcs_destination=GcsDestination(bucket_name=bucket_name, base_path=base_path),
            upload_max_workers=upload_max_workers,
            save_chunks=save_chunks,
            skip_gcs_check=skip_gcs_check,
        )
    )


@task
def dump_files_to_gcs_task(  # noqa: PLR0913, PLR0917
    pendentes_path: str,
    files_map: dict[str, list[str]],
    db_host: str,
    db_port: str,
    db_database: str,
    db_auth_source: str,
    infisical_secret_path: str,
    bucket_name: str,
    base_path: str = constants.DEFAULT_GCS_BASE_PATH,
    files_id_batch_size: int = constants.DEFAULT_FILES_ID_BATCH_SIZE,
    batch_workers: int = constants.DEFAULT_BATCH_WORKERS,
    upload_max_workers: int = constants.DEFAULT_UPLOAD_MAX_WORKERS,
    max_file_size_mb: int = constants.DEFAULT_MAX_FILE_SIZE_MB,
    max_batch_mb: int = constants.DEFAULT_MAX_BATCH_MB,
    save_chunks: bool = False,
) -> list[dict[str, int]]:
    """Orchestrate bounded sliding-window batch downloads and GCS uploads."""
    mongo_config = mongodb.build_mongo_config(
        MongoEndpoint(
            host=db_host,
            port=db_port,
            database=db_database,
            auth_source=db_auth_source,
            infisical_secret_path=infisical_secret_path,
        )
    )

    def run_batch(batch_idx: int, items_chunk: list[dict[str, Any]]) -> dict[str, int]:
        """Dispatch one batch as a child Prefect task run."""
        return process_batch_task(
            batch_idx=batch_idx,
            batch_items=items_chunk,
            db_host=db_host,
            db_port=db_port,
            db_database=db_database,
            db_auth_source=db_auth_source,
            infisical_secret_path=infisical_secret_path,
            bucket_name=bucket_name,
            base_path=base_path,
            upload_max_workers=upload_max_workers,
            save_chunks=save_chunks,
            skip_gcs_check=True,
        )

    return batch.dump_files_to_gcs(
        config=DumpFilesConfig(
            pendentes_path=pendentes_path,
            files_map=files_map,
            mongo_config=mongo_config,
            gcs_destination=GcsDestination(bucket_name=bucket_name, base_path=base_path),
            files_id_batch_size=files_id_batch_size,
            batch_workers=batch_workers,
            upload_max_workers=upload_max_workers,
            max_file_size_mb=max_file_size_mb,
            max_batch_mb=max_batch_mb,
            save_chunks=save_chunks,
            cleanup_pendentes=True,
        ),
        batch_runner=run_batch,
    )


@task
def summarize_batches_task(batch_stats: list[dict[str, int]]) -> dict[str, int]:
    """Summarize processed and failed file counts across all batches."""
    return batch.summarize_batches(batch_stats)


@task
def refresh_metadata_cache_task(project_id: str, dataset_id: str, table_id: str) -> None:
    """Refresh BigQuery external table metadata cache."""
    bq.refresh_metadata_cache(project_id, dataset_id, table_id)


@task
def refresh_files_pdfs_download_task(  # noqa: PLR0913, PLR0917
    data_inicio: str,
    data_fim: str,
    project_id: str = constants.DEFAULT_DOWNLOAD_TABLE_PROJECT,
    dataset_id: str = constants.DEFAULT_DOWNLOAD_TABLE_DATASET,
    table_id: str = constants.DEFAULT_DOWNLOAD_TABLE_ID,
    metadata_table_id: str = constants.DEFAULT_METADATA_TABLE_ID,
) -> dict[str, Any]:
    """Materialize the ``files_pdfs_download`` consolidated table in BigQuery."""
    return bq.refresh_files_pdfs_download(
        data_inicio=data_inicio,
        data_fim=data_fim,
        table_config=BigQueryTableConfig(
            project_id=project_id,
            dataset_id=dataset_id,
            table_id=table_id,
            metadata_table_id=metadata_table_id,
        ),
    )


@task
def validate_download_completion_task(batch_summary: dict[str, int], download_summary: dict[str, Any]) -> None:
    """Fail the run after BigQuery refresh when one or more files failed."""
    batch.validate_download_completion(batch_summary=batch_summary, download_summary=download_summary)
