"""BigQuery utilities for rj_cvl__osinfo_mongo pipeline.

Functions for querying BigQuery, loading SQL queries, and refreshing
external table metadata caches.
"""

import os
import re
from datetime import date
from string import Template

import pandas as pd
from google.api_core.exceptions import GoogleAPIError
from google.cloud import bigquery

from .log import get_logger

logger = get_logger(__name__)

DATE_PATTERN = re.compile(r"^\d{4}-\d{2}-\d{2}$")


def load_query(package_path: str, query_name: str) -> str:
    """Load SQL query from file.

    :param package_path: Path to the package (pass ``__file__``).
    :param query_name: Query name (without ``.sql`` extension).
    :returns: SQL query as string.
    :raises FileNotFoundError: If query file does not exist.
    :raises OSError: If query file cannot be read.
    """
    # Go up one level from utils/ to pipeline root
    pipeline_dir = os.path.dirname(os.path.dirname(package_path))
    query_dir = os.path.join(pipeline_dir, "queries")
    query_file = os.path.join(query_dir, f"{query_name}.sql")

    if not os.path.exists(query_file):
        raise FileNotFoundError(
            f"Query file not found: {query_file}. "
            f"Expected location: {query_dir}/{query_name}.sql"
        )

    try:
        with open(query_file, encoding="utf-8") as f:
            return f.read()
    except OSError as e:
        logger.error(f"Failed to read query file {query_file}: {e}")
        raise


def normalize_month_param(value: str | None, param_name: str) -> str | None:
    """Validate and normalize an optional ``YYYY-MM-DD`` month parameter.

    :param value: Date string in ``YYYY-MM-DD`` format, empty string, or ``None``.
    :param param_name: Parameter name used in error and warning messages.
    :returns: Normalized ISO date string, or ``None`` if empty/``None``.
    :raises TypeError: If ``value`` is neither ``None`` nor ``str``.
    :raises ValueError: If ``value`` does not match ``YYYY-MM-DD`` or is an invalid date.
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
        parsed = date.fromisoformat(stripped)
    except ValueError as e:
        raise ValueError(
            f"Invalid {param_name}: '{value}'. Expected a valid calendar date in YYYY-MM-DD format."
        ) from e

    if parsed.day != 1:
        logger.warning(
            f"{param_name} '{stripped}' does not use day '01'; "
            "mes_envio partitions in BigQuery use the 1st of the month."
        )

    return parsed.isoformat()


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

    try:
        query_template = load_query(__file__, "get_meses_pendentes")
    except FileNotFoundError as e:
        logger.error(f"Cannot load query template: {e}")
        raise

    # Format LIMIT clause if bq_files_limit is provided
    limit_clause = f"LIMIT {bq_files_limit}" if bq_files_limit else ""

    # Use string.Template for substitution with error handling
    template = Template(query_template)
    try:
        query = template.substitute(
            mes_inicio=inicio,
            mes_fim=fim,
            bq_files_limit_clause=limit_clause,
        )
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

    Executes CALL BQ.REFRESH_EXTERNAL_METADATA_CACHE(...) to force refresh
    of external table metadata (for BigLake tables using GCS).

    Args:
        project_id: GCP project ID.
        dataset_id: BigQuery dataset ID.
        table_id: BigQuery table ID.

    Raises:
        ValueError: If any parameter is empty or contains invalid characters.
        GoogleAPIError: If BigQuery procedure call fails.
    """
    # Validate and sanitize inputs to prevent SQL injection
    # BigQuery identifiers should match: [a-zA-Z0-9_-]
    identifier_pattern = r"^[a-zA-Z0-9_-]+$"

    for param_name, param_value in [
        ("project_id", project_id),
        ("dataset_id", dataset_id),
        ("table_id", table_id),
    ]:
        if not param_value:
            raise ValueError(f"{param_name} cannot be empty")

        if not re.match(identifier_pattern, param_value):
            raise ValueError(
                f"{param_name} contains invalid characters: '{param_value}'. "
                f"Only alphanumeric, underscore, and hyphen characters are allowed."
            )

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
