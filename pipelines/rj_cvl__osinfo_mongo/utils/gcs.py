"""GCS (Google Cloud Storage) utilities for rj_cvl__osinfo_mongo pipeline.

Functions for uploading and listing PDF and chunk files in GCS.
"""

from datetime import datetime, timezone
from functools import lru_cache

import pandas as pd
from google.api_core.exceptions import GoogleAPIError
from google.cloud import storage
from requests.exceptions import ConnectionError as RequestsConnectionError
from requests.exceptions import Timeout as RequestsTimeout
from tenacity import retry, retry_if_exception_type, stop_after_attempt, wait_exponential

from pipelines.rj_cvl__osinfo_mongo.constants import DEFAULT_GCS_BASE_PATH, DEFAULT_GCS_UPLOAD_TIMEOUT
from prefect_rj_iplanrio.logging import get_logger

logger = get_logger(__name__)

TRANSIENT_GCS_ERRORS = (
    GoogleAPIError,
    TimeoutError,
    ConnectionError,
    RequestsTimeout,
    RequestsConnectionError,
)


@lru_cache(maxsize=1)
def get_storage_client() -> storage.Client:
    """Return a single GCS client shared by every call and thread.

    A new ``storage.Client()`` starts without an access token, so creating one
    per call makes every exists/upload request a fresh token from Google.
    Sharing one client fetches the token once and refreshes it as needed.

    :returns: Cached ``google.cloud.storage.Client`` instance.
    """
    return storage.Client()


@retry(
    stop=stop_after_attempt(3),
    wait=wait_exponential(multiplier=1, min=2, max=10),
    retry=retry_if_exception_type(TRANSIENT_GCS_ERRORS),
    reraise=True,
)
def upload_blob_bytes(
    blob: storage.Blob,
    payload: bytes,
    content_type: str,
    timeout: float = DEFAULT_GCS_UPLOAD_TIMEOUT,
) -> None:
    """Upload bytes to a GCS blob with explicit timeout and transient retry.

    :param blob: Target GCS blob handle.
    :param payload: Raw payload bytes to upload.
    :param content_type: MIME content type for the GCS object.
    :param timeout: Upload request timeout in seconds.
    :raises GoogleAPIError: If GCS returns an API error after retries.
    :raises TimeoutError: If the upload write operation times out after retries.
    :raises ConnectionError: If the underlying network connection fails after retries.
    """
    blob.upload_from_string(payload, content_type=content_type, timeout=timeout)


def save_chunks_to_gcs(
    chunks_df: pd.DataFrame, files_id: str, bucket_name: str, base_path: str = DEFAULT_GCS_BASE_PATH
) -> str:
    """Save chunk data to GCS as Parquet.

    :param chunks_df: DataFrame with chunk data.
    :param files_id: File ID used for partitioning path.
    :param bucket_name: GCS bucket name.
    :param base_path: Base path in GCS bucket.
    :returns: GCS blob path of saved Parquet file.
    :raises GoogleAPIError: If GCS upload fails after retries.
    :raises TimeoutError: If GCS upload times out after retries.
    """
    timestamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S_%f")
    blob_name = f"{base_path}/chunks/files_id={files_id}/{timestamp}.parquet"

    client = get_storage_client()
    bucket = client.bucket(bucket_name)
    blob = bucket.blob(blob_name)

    parquet_bytes = chunks_df.to_parquet(index=False)
    upload_blob_bytes(blob, parquet_bytes, content_type="application/octet-stream")

    logger.info("Saved chunks to GCS: %s", blob_name)
    return blob_name


def save_pdf_to_gcs(
    pdf_bytes: bytes, filename: str, mes_envio: str, bucket_name: str, base_path: str = DEFAULT_GCS_BASE_PATH
) -> str:
    """Save reconstructed PDF to GCS.

    :param pdf_bytes: PDF content as bytes.
    :param filename: Filename without extension.
    :param mes_envio: Month of sending in ``YYYY-MM-DD`` format.
    :param bucket_name: GCS bucket name.
    :param base_path: Base path in GCS bucket.
    :returns: GCS blob path of saved PDF file.
    :raises GoogleAPIError: If GCS upload fails after retries.
    :raises TimeoutError: If GCS upload times out after retries.
    """
    blob_name = f"{base_path}/files_pdfs/mes_envio={mes_envio}/{filename}"

    client = get_storage_client()
    bucket = client.bucket(bucket_name)
    blob = bucket.blob(blob_name)

    upload_blob_bytes(blob, pdf_bytes, content_type="application/pdf")

    logger.info("Saved PDF to GCS: %s (%s bytes)", blob_name, len(pdf_bytes))
    return blob_name


def list_existing_pdfs_by_month(
    meses_envio: set[str] | list[str],
    bucket_name: str,
    base_path: str = DEFAULT_GCS_BASE_PATH,
) -> set[tuple[str, str]]:
    """List existing PDFs in GCS for the given ``mes_envio`` partitions.

    Issues one ``list_blobs`` call per unique ``mes_envio`` instead of one
    ``blob.exists()`` HTTP request per file.

    :param meses_envio: Collection of ``mes_envio`` strings (``YYYY-MM-DD``).
    :param bucket_name: GCS bucket name.
    :param base_path: Base path in GCS bucket.
    :returns: Set of ``(mes_envio, filename)`` pairs already present in GCS.
    :raises GoogleAPIError: If listing blobs in GCS fails.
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
