"""BigQuery utilities for rj_cvl__osinfo_mongo pipeline.

Functions for querying BigQuery, loading SQL queries, and refreshing
external table metadata caches.
"""

import calendar
import re
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any

import pandas as pd
from google.api_core.exceptions import GoogleAPIError
from google.cloud import bigquery
from prefect_rj_iplanrio.sql import load_query as render_query_template

from .log import get_logger

logger = get_logger(__name__)

DATE_PATTERN = re.compile(r"^\d{4}-\d{2}-\d{2}$")
IDENTIFIER_PATTERN = re.compile(r"^[a-zA-Z0-9_-]+$")
DEFAULT_DESPESAS_DATA_INICIO = "2021-11-01"
DEFAULT_DOWNLOAD_TABLE_PROJECT = "rj-agent-cgm-triagem-nf"
DEFAULT_DOWNLOAD_TABLE_DATASET = "brutos_osinfo_mongo"
DEFAULT_METADATA_TABLE_ID = "files_pdfs_metadata"
DEFAULT_DOWNLOAD_TABLE_ID = "files_pdfs_download"


def read_sql_file(query_name: str) -> str:
    """Read a raw SQL file from the pipeline ``queries/`` directory without template substitution.

    Use this helper for queries parameterized via BigQuery ``QueryJobConfig`` (``@param``)
    that may contain literal ``$`` regex anchors (which would collide with ``string.Template``).

    :param query_name: Query name without the ``.sql`` extension.
    :returns: Raw SQL query string.
    :raises FileNotFoundError: If query file does not exist.
    :raises OSError: If query file cannot be read.
    """
    query_file = Path(__file__).resolve().parent.parent / "queries" / f"{query_name}.sql"

    if not query_file.exists():
        raise FileNotFoundError(
            f"Query file not found: {query_file}. "
            f"Expected location: {query_file.parent}/{query_name}.sql"
        )

    try:
        return query_file.read_text(encoding="utf-8")
    except OSError as e:
        logger.error(f"Failed to read query file {query_file}: {e}")
        raise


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
    except ValueError as e:
        raise ValueError(
            f"Invalid {param_name}: '{value}'. Expected a valid calendar date in YYYY-MM-DD format."
        ) from e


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
            f"{param_name} '{parsed.isoformat()}' does not use day '01'; "
            "mes_envio partitions in BigQuery use the 1st of the month."
        )

    return parsed.isoformat()


def resolve_despesas_date_range(
    mes_fim: str,
    data_inicio: str | None = DEFAULT_DESPESAS_DATA_INICIO,
    data_fim: str | None = None,
) -> tuple[str, str]:
    """Resolve the inclusive ``data_envio`` range for ``files_pdfs_download``.

    When ``data_fim`` is ``None`` or empty, resolves to the last calendar day of ``mes_fim``.

    :param mes_fim: End month in ``YYYY-MM-DD`` format.
    :param data_inicio: Inclusive start date in ``YYYY-MM-DD`` format.
    :param data_fim: Optional inclusive end date in ``YYYY-MM-DD`` format.
    :returns: Tuple ``(data_inicio, data_fim)`` as normalized ``YYYY-MM-DD`` strings.
    :raises TypeError: If any date parameter is not ``str | None``.
    :raises ValueError: If required dates are missing, invalid, or ``data_inicio > data_fim``.
    """
    parsed_mes_fim = parse_date_param(mes_fim, "mes_fim")
    if parsed_mes_fim is None:
        raise ValueError("mes_fim cannot be None or empty.")

    parsed_inicio = parse_date_param(data_inicio, "data_inicio_despesas")
    if parsed_inicio is None:
        raise ValueError("data_inicio_despesas cannot be None or empty.")

    parsed_fim = parse_date_param(data_fim, "data_fim_despesas")
    if parsed_fim is None:
        last_day = calendar.monthrange(parsed_mes_fim.year, parsed_mes_fim.month)[1]
        parsed_fim = date(parsed_mes_fim.year, parsed_mes_fim.month, last_day)

    if parsed_inicio > parsed_fim:
        raise ValueError(
            f"data_inicio_despesas ({parsed_inicio.isoformat()}) must be <= "
            f"data_fim_despesas ({parsed_fim.isoformat()})."
        )

    return parsed_inicio.isoformat(), parsed_fim.isoformat()


def validate_month_range(mes_inicio: str | None, mes_fim: str | None = None) -> tuple[str, str]:
    """Validate and resolve the inclusive month range ``[mes_inicio, mes_fim]``.

    Usage rules:
    - Both ``mes_inicio`` and ``mes_fim`` ``None``/empty -> raises ``ValueError``.
    - Only ``mes_fim`` provided (``mes_inicio`` ``None``/empty) -> raises ``ValueError`` to prevent
      accidental full-history backfills.
    - Only ``mes_inicio`` provided (``mes_fim`` ``None``/empty) -> resolves ``mes_fim = mes_inicio``
      (processes only that single month).
    - Both provided -> validates ``YYYY-MM-DD`` format and ``mes_inicio <= mes_fim``.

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


def get_pendentes(
    mes_inicio: str | None,
    mes_fim: str | None = None,
    bq_files_limit: int | None = None,
) -> pd.DataFrame:
    """Query BigQuery for pending PDFs (``n_arquivos_gcs = 0``) within ``[mes_inicio, mes_fim]``.

    Pass only ``mes_inicio`` (leaving ``mes_fim=None``) to process a single month, or both
    ``mes_inicio`` and ``mes_fim`` to process an inclusive range of months.

    :param mes_inicio: Start month in ``YYYY-MM-DD`` format (e.g., ``"2022-08-01"``).
    :param mes_fim: Optional end month in ``YYYY-MM-DD`` format. Defaults to ``mes_inicio``.
    :param bq_files_limit: Optional positive limit on the number of rows returned by BigQuery.
    :returns: DataFrame with columns ``mes_envio`` (DATE) and ``filename`` (STRING).
    :raises TypeError: If ``mes_inicio`` or ``mes_fim`` has an invalid type.
    :raises ValueError: If the month range or ``bq_files_limit`` is invalid.
    :raises FileNotFoundError: If ``queries/get_meses_pendentes.sql`` is missing.
    :raises KeyError: If the SQL template is missing required placeholders.
    :raises GoogleAPIError: If BigQuery query execution fails.
    """
    inicio, fim = validate_month_range(mes_inicio, mes_fim)

    # Validate bq_files_limit (reject bool since bool is a subclass of int)
    if bq_files_limit is not None:
        if isinstance(bq_files_limit, bool) or not isinstance(bq_files_limit, int):
            raise TypeError(f"bq_files_limit must be an int or None, got {type(bq_files_limit).__name__}")
        if bq_files_limit <= 0:
            raise ValueError(f"bq_files_limit must be positive, got {bq_files_limit}")

    # Format LIMIT clause if bq_files_limit is provided
    limit_clause = f"LIMIT {bq_files_limit}" if bq_files_limit else ""

    # Use shared workspace loader (parent is utils/, whose parent is pipeline root)
    pipeline_utils_dir = str(Path(__file__).resolve().parent)
    try:
        query = render_query_template(
            pipeline_utils_dir,
            "get_meses_pendentes",
            mes_inicio=inicio,
            mes_fim=fim,
            bq_files_limit_clause=limit_clause,
        )
    except FileNotFoundError as e:
        logger.error(f"Cannot load query template: {e}")
        raise
    except KeyError as e:
        logger.error(f"Query template missing required variable: {e}")
        raise KeyError(
            f"Query template 'get_meses_pendentes.sql' is missing required variable: {e}. "
            "Expected variables: $mes_inicio, $mes_fim, $bq_files_limit_clause"
        ) from e

    # Execute BigQuery query with error handling
    try:
        client = bigquery.Client()
        df = client.query(query).result().to_dataframe()
    except GoogleAPIError as e:
        logger.error(f"BigQuery error executing query: {e}")
        raise
    except Exception as e:
        logger.error(f"Unexpected error querying BigQuery: {e}")
        raise

    d_inicio = date.fromisoformat(inicio)
    d_fim = date.fromisoformat(fim)
    meses_count = (d_fim.year - d_inicio.year) * 12 + (d_fim.month - d_inicio.month) + 1

    logger.info(
        f"Fetched {len(df)} pending files for range {inicio} to {fim} ({meses_count} month(s))",
        extra={"meses_count": meses_count, "files_count": len(df)},
    )
    return df


def refresh_metadata_cache(project_id: str, dataset_id: str, table_id: str) -> None:
    """Refresh BigQuery external table metadata cache.

    Executes ``CALL BQ.REFRESH_EXTERNAL_METADATA_CACHE(...)`` to force refresh
    of external table metadata (for BigLake tables using GCS).

    :param project_id: GCP project ID.
    :param dataset_id: BigQuery dataset ID.
    :param table_id: BigQuery table ID.
    :raises ValueError: If any parameter is empty or contains invalid characters.
    :raises GoogleAPIError: If BigQuery procedure call fails.
    """
    for param_name, param_value in [
        ("project_id", project_id),
        ("dataset_id", dataset_id),
        ("table_id", table_id),
    ]:
        validate_identifier(param_name, param_value)

    table_ref = f"{project_id}.{dataset_id}.{table_id}"
    query = f"CALL BQ.REFRESH_EXTERNAL_METADATA_CACHE('{table_ref}')"

    try:
        client = bigquery.Client()
        logger.info(f"Refreshing metadata cache for {table_ref}")
        client.query(query).result()
        logger.info(f"Metadata cache successfully refreshed for {table_ref}")
    except GoogleAPIError as e:
        logger.error(f"BigQuery error refreshing metadata cache for {table_ref}: {e}")
        raise
    except Exception as e:
        logger.error(f"Unexpected error refreshing metadata cache for {table_ref}: {e}")
        raise


def refresh_files_pdfs_download(
    data_inicio: str,
    data_fim: str,
    project_id: str = DEFAULT_DOWNLOAD_TABLE_PROJECT,
    dataset_id: str = DEFAULT_DOWNLOAD_TABLE_DATASET,
    table_id: str = DEFAULT_DOWNLOAD_TABLE_ID,
    metadata_table_id: str = DEFAULT_METADATA_TABLE_ID,
    updated_at: datetime | None = None,
) -> dict[str, Any]:
    """Materialize ``files_pdfs_download`` idempotently with a single run ``updated_at``.

    Executes ``queries/update_files_pdfs_download.sql`` using ``WRITE_TRUNCATE`` so each
    ``filename`` appears at most once and all rows share the same ``updated_at`` timestamp.

    :param data_inicio: Inclusive start date for ``data_envio`` (``YYYY-MM-DD``).
    :param data_fim: Inclusive end date for ``data_envio`` (``YYYY-MM-DD``).
    :param project_id: GCP project ID.
    :param dataset_id: BigQuery dataset ID.
    :param table_id: Target BigQuery table ID.
    :param metadata_table_id: Source GCS metadata table ID.
    :param updated_at: Optional explicit timestamp for the execution. Defaults to current UTC time.
    :returns: Summary dictionary with table, date range, ``updated_at``, and ``total_rows``.
    :raises TypeError: If ``data_inicio`` or ``data_fim`` is not a string.
    :raises ValueError: If identifiers are invalid, dates are missing/invalid, or ``data_inicio > data_fim``.
    :raises FileNotFoundError: If ``queries/update_files_pdfs_download.sql`` is missing.
    :raises GoogleAPIError: If BigQuery query execution fails.
    """
    for param_name, param_value in [
        ("project_id", project_id),
        ("dataset_id", dataset_id),
        ("table_id", table_id),
        ("metadata_table_id", metadata_table_id),
    ]:
        validate_identifier(param_name, param_value)

    parsed_inicio = parse_date_param(data_inicio, "data_inicio")
    if parsed_inicio is None:
        raise ValueError("data_inicio cannot be None or empty.")
    parsed_fim = parse_date_param(data_fim, "data_fim")
    if parsed_fim is None:
        raise ValueError("data_fim cannot be None or empty.")
    if parsed_inicio > parsed_fim:
        raise ValueError(
            f"data_inicio ({parsed_inicio.isoformat()}) must be <= data_fim ({parsed_fim.isoformat()})."
        )

    run_timestamp = updated_at or datetime.now(timezone.utc)
    if run_timestamp.tzinfo is None:
        run_timestamp = run_timestamp.replace(tzinfo=timezone.utc)

    table_ref = f"{project_id}.{dataset_id}.{table_id}"
    metadata_ref = f"{project_id}.{dataset_id}.{metadata_table_id}"
    default_metadata_ref = (
        f"{DEFAULT_DOWNLOAD_TABLE_PROJECT}.{DEFAULT_DOWNLOAD_TABLE_DATASET}.{DEFAULT_METADATA_TABLE_ID}"
    )

    query = read_sql_file("update_files_pdfs_download")
    if metadata_ref != default_metadata_ref:
        query = query.replace(f"`{default_metadata_ref}`", f"`{metadata_ref}`")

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
            f"Materializing {table_ref} from {metadata_ref} "
            f"(data_envio: {parsed_inicio.isoformat()}..{parsed_fim.isoformat()}, "
            f"updated_at={run_timestamp.isoformat()})"
        )
        result = client.query(query, job_config=job_config).result()
        raw_total_rows = getattr(result, "total_rows", None)
        total_rows = raw_total_rows if isinstance(raw_total_rows, int) else None
        logger.info(
            f"Successfully updated {table_ref}"
            + (f" ({total_rows} rows)" if total_rows is not None else "")
        )
        return {
            "table": table_ref,
            "data_inicio": parsed_inicio.isoformat(),
            "data_fim": parsed_fim.isoformat(),
            "updated_at": run_timestamp.isoformat(),
            "total_rows": total_rows,
        }
    except GoogleAPIError as e:
        logger.error(f"BigQuery error updating {table_ref}: {e}")
        raise
    except Exception as e:
        logger.error(f"Unexpected error updating {table_ref}: {e}")
        raise
