"""GCS (Google Cloud Storage) utilities for rj_cvl__osinfo_mongo pipeline.

Functions for uploading and checking PDF and chunk files in GCS.
"""

from datetime import datetime, timezone
from functools import lru_cache

import pandas as pd
from google.cloud import storage

from .log import get_logger

logger = get_logger(__name__)


@lru_cache(maxsize=1)
def get_storage_client() -> storage.Client:
    """Return a single GCS client shared by every call and thread.

    A new ``storage.Client()`` starts without an access token, so creating one
    per call makes every exists/upload request a fresh token from Google.
    Sharing one client fetches the token once and refreshes it as needed.
    """
    return storage.Client()


def save_chunks_to_gcs(
    chunks_df: pd.DataFrame, files_id: str, bucket_name: str, base_path: str = "staging/brutos_osinfo_mongo"
) -> str:
    """Save chunk data to GCS as Parquet.

    Args:
        chunks_df: DataFrame with chunk data.
        files_id: The files_id (used for path).
        bucket_name: GCS bucket name.
        base_path: Base path in bucket.

    Returns:
        GCS path (blob name) of saved file.
    """
    timestamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S_%f")
    blob_name = f"{base_path}/chunks/files_id={files_id}/{timestamp}.parquet"

    client = get_storage_client()
    bucket = client.bucket(bucket_name)
    blob = bucket.blob(blob_name)

    # Convert to parquet bytes and upload
    parquet_bytes = chunks_df.to_parquet(index=False)
    blob.upload_from_string(parquet_bytes, content_type="application/octet-stream")

    logger.info(f"Saved chunks to GCS: {blob_name}")
    return blob_name


def save_pdf_to_gcs(
    pdf_bytes: bytes, filename: str, mes_envio: str, bucket_name: str, base_path: str = "staging/brutos_osinfo_mongo"
) -> str:
    """Save reconstructed PDF to GCS.

    Args:
        pdf_bytes: PDF content as bytes.
        filename: Filename (without extension).
        mes_envio: Month of sending in YYYY-MM-DD format.
        bucket_name: GCS bucket name.
        base_path: Base path in bucket.

    Returns:
        GCS path (blob name) of saved file.
    """
    blob_name = f"{base_path}/files_pdfs/mes_envio={mes_envio}/{filename}"

    client = get_storage_client()
    bucket = client.bucket(bucket_name)
    blob = bucket.blob(blob_name)

    blob.upload_from_string(pdf_bytes, content_type="application/pdf")

    logger.info(f"Saved PDF to GCS: {blob_name} ({len(pdf_bytes)} bytes)")
    return blob_name


def pdf_exists_in_gcs(
    filename: str, mes_envio: str, bucket_name: str, base_path: str = "staging/brutos_osinfo_mongo"
) -> bool:
    """Check if PDF already exists in GCS (skip-check to avoid reprocessing after crashes).

    Args:
        filename: Filename (without extension).
        mes_envio: Month of sending in YYYY-MM-DD format.
        bucket_name: GCS bucket name.
        base_path: Base path in bucket.

    Returns:
        True if PDF exists in GCS, False otherwise.
    """
    blob_name = f"{base_path}/files_pdfs/mes_envio={mes_envio}/{filename}"

    client = get_storage_client()
    exists = client.bucket(bucket_name).blob(blob_name).exists()

    if exists:
        logger.debug(f"PDF already exists in GCS: {blob_name}")
    return exists


def list_existing_pdfs_by_month(
    meses_envio: set[str] | list[str],
    bucket_name: str,
    base_path: str = "staging/brutos_osinfo_mongo",
) -> set[tuple[str, str]]:
    """List existing PDFs in GCS for the given ``mes_envio`` partitions.

    Issues one ``list_blobs`` call per unique ``mes_envio`` instead of one
    ``blob.exists()`` HTTP request per file.

    :param meses_envio: Collection of ``mes_envio`` strings (``YYYY-MM-DD``).
    :param bucket_name: GCS bucket name.
    :param base_path: Base path in GCS bucket.
    :returns: Set of ``(mes_envio, filename)`` pairs already present in GCS.
    """
    if not meses_envio:
        return set()

    client = get_storage_client()
    bucket = client.bucket(bucket_name)
    existing: set[tuple[str, str]] = set()
    for mes_envio in sorted(set(meses_envio)):
        prefix = f"{base_path}/files_pdfs/mes_envio={mes_envio}/"
        for blob in bucket.list_blobs(prefix=prefix):
            filename = blob.name[len(prefix) :]
            if filename:
                existing.add((mes_envio, filename))
    return existing
