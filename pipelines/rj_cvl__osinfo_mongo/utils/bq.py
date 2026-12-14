"""BigQuery utilities for rj_cvl__osinfo_mongo pipeline.

Functions for validating month ranges, querying BigQuery, managing pending
file artifacts, and refreshing external table metadata caches and derived tables.
"""

import re
import tempfile
from dataclasses import dataclass
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any

import pandas as pd
from google.api_core.exceptions import GoogleAPIError
from google.cloud import bigquery

from pipelines.rj_cvl__osinfo_mongo.constants import (
    DEFAULT_DESPESAS_DATA_INICIO,
    DEFAULT_DESPESAS_SOURCE_DATASET,
    DEFAULT_DESPESAS_SOURCE_PROJECT,
    DEFAULT_DESPESAS_SOURCE_TABLE,
    DEFAULT_DOWNLOAD_TABLE_DATASET,
    DEFAULT_DOWNLOAD_TABLE_ID,
    DEFAULT_DOWNLOAD_TABLE_PROJECT,
    DEFAULT_DOWNLOAD_VIEW_ID,
    DEFAULT_METADATA_TABLE_ID,
    QUERIES_ANCHOR,
    SP_TZ,
)
from prefect_rj_iplanrio.logging import get_logger
from prefect_rj_iplanrio.sql import load_query

logger = get_logger(__name__)

DATE_PATTERN = re.compile(r"^\d{4}-\d{2}-\d{2}$")
IDENTIFIER_PATTERN = re.compile(r"^[a-zA-Z0-9_-]+$")
MONTHS_PER_YEAR = 12


@dataclass(frozen=True)
class BigQueryTableConfig:
    """Group BigQuery identifiers used to materialize ``files_pdfs_download``."""

    project_id: str = DEFAULT_DOWNLOAD_TABLE_PROJECT
    dataset_id: str = DEFAULT_DOWNLOAD_TABLE_DATASET
    table_id: str = DEFAULT_DOWNLOAD_TABLE_ID
    metadata_table_id: str = DEFAULT_METADATA_TABLE_ID
    source_project: str = DEFAULT_DESPESAS_SOURCE_PROJECT
    source_dataset: str = DEFAULT_DESPESAS_SOURCE_DATASET
    source_table: str = DEFAULT_DESPESAS_SOURCE_TABLE


def parse_date_param(value: str | None, param_name: str) -> date | None:
    """Validate and parse an optional ``YYYY-MM-DD`` date parameter.

    :param value: Date string in ``YYYY-MM-DD`` format, empty string, or ``None``.
    :param param_name: Parameter name used in error messages.
    :returns: Parsed ``date`` object, or ``None`` if empty or ``None``.
    :raises TypeError: If ``value`` is neither ``None`` nor ``str``.
    :raises ValueError: If ``value`` is not a valid calendar date in ``YYYY-MM-DD`` format.
    """
    if value is None:
        return None

    if not isinstance(value, str):
        raise TypeError(f"{param_name} must be a str in YYYY-MM-DD format, got {type(value).__name__}")

    stripped = value.strip()
    if not stripped:
        return None

    if not DATE_PATTERN.fullmatch(stripped):
        raise ValueError(f"Invalid {param_name}: '{value}'. Expected YYYY-MM-DD format (e.g., '2022-08-01').")

    try:
        return date.fromisoformat(stripped)
    except ValueError as exc:
        raise ValueError(
            f"Invalid {param_name}: '{value}'. Expected a valid calendar date in YYYY-MM-DD format."
        ) from exc


def validate_identifier(param_name: str, param_value: str) -> str:
    """Validate a BigQuery project, dataset, or table identifier.

    :param param_name: Parameter name used in error messages.
    :param param_value: Identifier value to validate.
    :returns: Validated identifier string.
    :raises ValueError: If ``param_value`` is empty or contains invalid characters.
    """
    if not param_value:
        raise ValueError(f"{param_name} cannot be empty")

    if not IDENTIFIER_PATTERN.match(param_value):
        raise ValueError(
            f"{param_name} contains invalid characters: '{param_value}'. "
            "Only alphanumeric, underscore, and hyphen characters are allowed."
        )

    return param_value


def normalize_month_param(value: str | None, param_name: str) -> str | None:
    """Validate and normalize an optional ``YYYY-MM-DD`` month parameter.

    :param value: Date string in ``YYYY-MM-DD`` format, empty string, or ``None``.
    :param param_name: Parameter name used in error and warning messages.
    :returns: Normalized ISO date string, or ``None`` if empty/``None``.
    :raises TypeError: If ``value`` is neither ``None`` nor ``str``.
    :raises ValueError: If ``value`` does not match ``YYYY-MM-DD`` or is an invalid date.
    """
    parsed = parse_date_param(value, param_name)
    if parsed is None:
        return None

    if parsed.day != 1:
        logger.warning(
            "%s '%s' does not use day '01'; mes_envio partitions in BigQuery use the 1st of the month.",
            param_name,
            parsed.isoformat(),
        )

    return parsed.isoformat()


def resolve_despesas_date_range(
    data_inicio: str | None = DEFAULT_DESPESAS_DATA_INICIO,
    data_fim: str | None = None,
) -> tuple[str, str]:
    """Resolve the inclusive ``data_envio`` range for ``files_pdfs_download``.

    When ``data_fim`` is ``None`` or empty, resolves to today's date in ``America/Sao_Paulo``
    so backfilling older months never shrinks newer rows in ``files_pdfs_download``.

    :param data_inicio: Inclusive start date in ``YYYY-MM-DD`` format.
    :param data_fim: Optional inclusive end date in ``YYYY-MM-DD`` format.
    :returns: Tuple ``(data_inicio, data_fim)`` as normalized ``YYYY-MM-DD`` strings.
    :raises TypeError: If any date parameter is not ``str | None``.
    :raises ValueError: If required dates are missing, invalid, or ``data_inicio > data_fim``.
    """
    parsed_inicio = parse_date_param(data_inicio, "data_inicio_despesas")
    if parsed_inicio is None:
        raise ValueError("data_inicio_despesas cannot be None or empty.")

    parsed_fim = parse_date_param(data_fim, "data_fim_despesas")
    if parsed_fim is None:
        parsed_fim = datetime.now(SP_TZ).date()

    if parsed_inicio > parsed_fim:
        raise ValueError(
            f"data_inicio_despesas ({parsed_inicio.isoformat()}) must be <= "
            f"data_fim_despesas ({parsed_fim.isoformat()})."
        )

    return parsed_inicio.isoformat(), parsed_fim.isoformat()


def validate_month_range(mes_inicio: str | None, mes_fim: str | None = None) -> tuple[str, str]:
    """Validate and resolve the inclusive month range ``[mes_inicio, mes_fim]``.

    :param mes_inicio: Start month in ``YYYY-MM-DD`` format (e.g., ``"2022-08-01"``).
    :param mes_fim: Optional end month in ``YYYY-MM-DD`` format. Defaults to ``mes_inicio``.
    :returns: Tuple ``(mes_inicio, mes_fim)`` as normalized ``YYYY-MM-DD`` strings.
    :raises TypeError: If either parameter is not ``str | None``.
    :raises ValueError: If both parameters are ``None``/empty, ``mes_inicio`` is missing, format is
        invalid, or ``mes_inicio > mes_fim``.
    """
    inicio = normalize_month_param(mes_inicio, "mes_inicio")
    fim = normalize_month_param(mes_fim, "mes_fim")

    if inicio is None and fim is None:
        raise ValueError(
            "mes_inicio and mes_fim cannot both be None or empty. "
            "Provide mes_inicio (and optionally mes_fim) in YYYY-MM-DD format (e.g., '2022-08-01')."
        )

    if inicio is None:
        raise ValueError(
            "mes_inicio is required when mes_fim is provided. "
            "Pass only mes_inicio for a single month, or both mes_inicio and mes_fim for an inclusive range."
        )

    if fim is None:
        fim = inicio

    if date.fromisoformat(inicio) > date.fromisoformat(fim):
        raise ValueError(f"mes_inicio ({inicio}) must be <= mes_fim ({fim}).")

    return inicio, fim


def resolve_run_config(
    mes_inicio: str | None,
    mes_fim: str | None,
    data_inicio_despesas: str,
    data_fim_despesas: str | None,
    check_indexes_only: bool,
) -> dict[str, str]:
    """Validate run date inputs and derive flow run metadata.

    :param mes_inicio: Optional start month filter (``YYYY-MM-DD``).
    :param mes_fim: Optional inclusive end month filter (``YYYY-MM-DD``).
    :param data_inicio_despesas: Inclusive start date for ``despesas.data_envio``.
    :param data_fim_despesas: Optional inclusive end date for ``despesas.data_envio``.
    :param check_indexes_only: When ``True``, skip date validation and name the run for index check.
    :returns: Normalized configuration dictionary for downstream tasks.
    :raises TypeError: If any date parameter has an invalid type.
    :raises ValueError: If any date parameter is invalid for a download run.
    """
    if check_indexes_only:
        return {"flow_run_name": "check_mongo_indexes"}

    mes_inicio_norm, mes_fim_norm = validate_month_range(mes_inicio=mes_inicio, mes_fim=mes_fim)
    data_inicio_norm, data_fim_norm = resolve_despesas_date_range(
        data_inicio=data_inicio_despesas,
        data_fim=data_fim_despesas,
    )
    flow_run_name = mes_inicio_norm if mes_inicio_norm == mes_fim_norm else f"{mes_inicio_norm}..{mes_fim_norm}"
    return {
        "flow_run_name": flow_run_name,
        "mes_inicio": mes_inicio_norm,
        "mes_fim": mes_fim_norm,
        "data_inicio_despesas": data_inicio_norm,
        "data_fim_despesas": data_fim_norm,
    }


def get_pendentes(
    mes_inicio: str | None,
    mes_fim: str | None = None,
    bq_files_limit: int | None = None,
) -> pd.DataFrame:
    """Query BigQuery for pending PDFs (``n_arquivos_gcs = 0``) within ``[mes_inicio, mes_fim]``.

    :param mes_inicio: Start month in ``YYYY-MM-DD`` format (e.g., ``"2022-08-01"``).
    :param mes_fim: Optional end month in ``YYYY-MM-DD`` format. Defaults to ``mes_inicio``.
    :param bq_files_limit: Optional positive limit on the number of rows returned by BigQuery.
    :returns: DataFrame with columns ``mes_envio`` (DATE) and ``filename`` (STRING).
    :raises TypeError: If ``mes_inicio``, ``mes_fim``, or ``bq_files_limit`` has an invalid type.
    :raises ValueError: If the month range or ``bq_files_limit`` is invalid.
    :raises FileNotFoundError: If ``queries/get_meses_pendentes.sql`` is missing.
    :raises KeyError: If the SQL template is missing required placeholders.
    :raises GoogleAPIError: If BigQuery query execution fails.
    """
    inicio, fim = validate_month_range(mes_inicio, mes_fim)

    if bq_files_limit is not None:
        if isinstance(bq_files_limit, bool) or not isinstance(bq_files_limit, int):
            raise TypeError(f"bq_files_limit must be an int or None, got {type(bq_files_limit).__name__}")
        if bq_files_limit <= 0:
            raise ValueError(f"bq_files_limit must be positive, got {bq_files_limit}")

    limit_clause = f"LIMIT {bq_files_limit}" if bq_files_limit else ""
    try:
        query = load_query(
            QUERIES_ANCHOR,
            "get_meses_pendentes",
            project=DEFAULT_DOWNLOAD_TABLE_PROJECT,
            dataset_id=DEFAULT_DOWNLOAD_TABLE_DATASET,
            view_id=DEFAULT_DOWNLOAD_VIEW_ID,
            mes_inicio=inicio,
            mes_fim=fim,
            bq_files_limit_clause=limit_clause,
        )
    except FileNotFoundError as exc:
        logger.error("Cannot load query template: %s", exc)
        raise
    except KeyError as exc:
        logger.error("Query template missing required variable: %s", exc)
        raise KeyError(
            f"Query template 'get_meses_pendentes.sql' is missing required variable: {exc}. "
            "Expected variables: $project, $dataset_id, $view_id, $mes_inicio, $mes_fim, $bq_files_limit_clause"
        ) from exc

    try:
        client = bigquery.Client()
        df = client.query(query).result().to_dataframe()
    except GoogleAPIError as exc:
        logger.error("BigQuery error executing query: %s", exc)
        raise
    except Exception as exc:
        logger.error("Unexpected error querying BigQuery: %s", exc)
        raise

    d_inicio = date.fromisoformat(inicio)
    d_fim = date.fromisoformat(fim)
    meses_count = (d_fim.year - d_inicio.year) * MONTHS_PER_YEAR + (d_fim.month - d_inicio.month) + 1

    logger.info(
        "Fetched %s pending files for range %s to %s (%s month(s))",
        len(df),
        inicio,
        fim,
        meses_count,
        extra={"meses_count": meses_count, "files_count": len(df)},
    )
    return df


def save_pendentes_artifact(pendentes_df: pd.DataFrame) -> str:
    """Persist pending files DataFrame to a temporary Parquet artifact.

    :param pendentes_df: DataFrame with ``mes_envio`` and ``filename`` columns.
    :returns: Filesystem path to the created temporary Parquet file.
    :raises OSError: If writing the temporary artifact fails.
    """
    with tempfile.NamedTemporaryFile(prefix="osinfo_pendentes_", suffix=".parquet", delete=False) as tmp:
        artifact_path = Path(tmp.name)

    normalized = pendentes_df.copy()
    if "mes_envio" in normalized.columns:
        normalized["mes_envio"] = normalized["mes_envio"].astype(str)
    normalized.to_parquet(artifact_path, index=False)
    return str(artifact_path)


def fetch_and_save_pendentes(
    mes_inicio: str | None,
    mes_fim: str | None = None,
    bq_files_limit: int | None = None,
) -> str:
    """Fetch pending PDFs from BigQuery and store them as a local Parquet artifact.

    :param mes_inicio: Start month in ``YYYY-MM-DD`` format.
    :param mes_fim: Optional inclusive end month in ``YYYY-MM-DD`` format.
    :param bq_files_limit: Optional positive limit on returned pending rows.
    :returns: Path to the local Parquet artifact with ``mes_envio`` and ``filename``.
    :raises TypeError: If ``mes_inicio``, ``mes_fim``, or ``bq_files_limit`` has an invalid type.
    :raises ValueError: If the month range or ``bq_files_limit`` is invalid.
    :raises FileNotFoundError: If ``queries/get_meses_pendentes.sql`` is missing.
    :raises KeyError: If the SQL template is missing required placeholders.
    :raises GoogleAPIError: If BigQuery query execution fails.
    :raises OSError: If saving the local Parquet artifact fails.
    """
    df = get_pendentes(mes_inicio=mes_inicio, mes_fim=mes_fim, bq_files_limit=bq_files_limit)
    return save_pendentes_artifact(df)


def refresh_metadata_cache(project_id: str, dataset_id: str, table_id: str) -> None:
    """Refresh BigQuery external table metadata cache via SQL template.

    :param project_id: GCP project ID.
    :param dataset_id: BigQuery dataset ID.
    :param table_id: BigQuery table ID.
    :raises ValueError: If any parameter is empty or contains invalid characters.
    :raises FileNotFoundError: If ``queries/refresh_metadata_cache.sql`` is missing.
    :raises KeyError: If ``refresh_metadata_cache.sql`` is missing ``$table_ref``.
    :raises GoogleAPIError: If BigQuery procedure call fails.
    """
    for param_name, param_value in [
        ("project_id", project_id),
        ("dataset_id", dataset_id),
        ("table_id", table_id),
    ]:
        validate_identifier(param_name, param_value)

    table_ref = f"{project_id}.{dataset_id}.{table_id}"
    query = load_query(QUERIES_ANCHOR, "refresh_metadata_cache", table_ref=table_ref)

    try:
        client = bigquery.Client()
        logger.info("Refreshing metadata cache for %s", table_ref)
        client.query(query).result()
        logger.info("Metadata cache successfully refreshed for %s", table_ref)
    except GoogleAPIError as exc:
        logger.error("BigQuery error refreshing metadata cache for %s: %s", table_ref, exc)
        raise
    except Exception as exc:
        logger.error("Unexpected error refreshing metadata cache for %s: %s", table_ref, exc)
        raise


def refresh_files_pdfs_download(
    data_inicio: str,
    data_fim: str,
    table_config: BigQueryTableConfig | None = None,
    updated_at: datetime | None = None,
) -> dict[str, Any]:
    """Materialize ``files_pdfs_download`` idempotently with a single run ``updated_at``.

    :param data_inicio: Inclusive start date for ``data_envio`` (``YYYY-MM-DD``).
    :param data_fim: Inclusive end date for ``data_envio`` (``YYYY-MM-DD``).
    :param table_config: Optional BigQuery table identifiers configuration.
    :param updated_at: Optional explicit timestamp for the execution. Defaults to current UTC time.
    :returns: Summary dictionary with table, date range, ``updated_at``, and ``total_rows``.
    :raises TypeError: If ``data_inicio`` or ``data_fim`` is not a string.
    :raises ValueError: If identifiers are invalid, dates are missing/invalid, or ``data_inicio > data_fim``.
    :raises FileNotFoundError: If ``queries/update_files_pdfs_download.sql`` is missing.
    :raises KeyError: If the SQL template is missing required placeholders.
    :raises GoogleAPIError: If BigQuery query execution fails.
    """
    cfg = table_config or BigQueryTableConfig()
    for param_name, param_value in [
        ("project_id", cfg.project_id),
        ("dataset_id", cfg.dataset_id),
        ("table_id", cfg.table_id),
        ("metadata_table_id", cfg.metadata_table_id),
        ("source_project", cfg.source_project),
        ("source_dataset", cfg.source_dataset),
        ("source_table", cfg.source_table),
    ]:
        validate_identifier(param_name, param_value)

    parsed_inicio = parse_date_param(data_inicio, "data_inicio")
    if parsed_inicio is None:
        raise ValueError("data_inicio cannot be None or empty.")
    parsed_fim = parse_date_param(data_fim, "data_fim")
    if parsed_fim is None:
        raise ValueError("data_fim cannot be None or empty.")
    if parsed_inicio > parsed_fim:
        raise ValueError(f"data_inicio ({parsed_inicio.isoformat()}) must be <= data_fim ({parsed_fim.isoformat()}).")

    run_timestamp = updated_at or datetime.now(timezone.utc)
    if run_timestamp.tzinfo is None:
        run_timestamp = run_timestamp.replace(tzinfo=timezone.utc)

    table_ref = f"{cfg.project_id}.{cfg.dataset_id}.{cfg.table_id}"
    metadata_ref = f"{cfg.project_id}.{cfg.dataset_id}.{cfg.metadata_table_id}"
    query = load_query(
        QUERIES_ANCHOR,
        "update_files_pdfs_download",
        project=cfg.project_id,
        dataset_id=cfg.dataset_id,
        metadata_table_id=cfg.metadata_table_id,
        source_project=cfg.source_project,
        source_dataset=cfg.source_dataset,
        source_table=cfg.source_table,
    )

    job_config = bigquery.QueryJobConfig(
        destination=table_ref,
        write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
        query_parameters=[
            bigquery.ScalarQueryParameter("data_inicio", "DATE", parsed_inicio),
            bigquery.ScalarQueryParameter("data_fim", "DATE", parsed_fim),
            bigquery.ScalarQueryParameter("updated_at", "TIMESTAMP", run_timestamp),
        ],
    )

    try:
        client = bigquery.Client()
        logger.info(
            "Materializing %s from %s (data_envio: %s..%s, updated_at=%s)",
            table_ref,
            metadata_ref,
            parsed_inicio.isoformat(),
            parsed_fim.isoformat(),
            run_timestamp.isoformat(),
        )
        result = client.query(query, job_config=job_config).result()
        raw_total_rows = getattr(result, "total_rows", None)
        total_rows = raw_total_rows if isinstance(raw_total_rows, int) else None
        logger.info(
            "Successfully updated %s%s",
            table_ref,
            f" ({total_rows} rows)" if total_rows is not None else "",
        )
        return {
            "table": table_ref,
            "data_inicio": parsed_inicio.isoformat(),
            "data_fim": parsed_fim.isoformat(),
            "updated_at": run_timestamp.isoformat(),
            "total_rows": total_rows,
        }
    except GoogleAPIError as exc:
        logger.error("BigQuery error updating %s: %s", table_ref, exc)
        raise
    except Exception as exc:
        logger.error("Unexpected error updating %s: %s", table_ref, exc)
        raise
