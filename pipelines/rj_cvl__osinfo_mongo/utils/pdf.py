"""PDF reconstruction utilities for rj_cvl__osinfo_mongo pipeline.

Functions for reconstructing PDF files from MongoDB chunks.
"""

import hashlib

import pandas as pd

from prefect_rj_iplanrio.logging import get_logger

logger = get_logger(__name__)


def chunk_list(items: list, chunk_size: int) -> list[list]:
    """Split a list into chunks of specified size.

    :param items: List to chunk.
    :param chunk_size: Size of each chunk.
    :returns: List of chunks.
    """
    return [items[i : i + chunk_size] for i in range(0, len(items), chunk_size)]


def chunk_by_size(items: list[dict], max_items: int, max_bytes: int | None, default_bytes: int) -> list[list[dict]]:
    """Split items into batches bounded by both count and total bytes.

    Keeps the original order. A batch is closed when adding the next item would
    exceed ``max_items`` or ``max_bytes``; an item bigger than ``max_bytes``
    still gets a batch of its own.

    :param items: Dicts with an optional ``length`` (bytes).
    :param max_items: Maximum number of items per batch.
    :param max_bytes: Maximum total bytes per batch, or ``None``/``0`` to disable.
    :param default_bytes: Size assumed for items without a known length.
    :returns: List of batches.
    """
    batches: list[list[dict]] = []
    current: list[dict] = []
    current_bytes = 0
    for item in items:
        size = item.get("length") or default_bytes
        if current and (len(current) >= max_items or (max_bytes and current_bytes + size > max_bytes)):
            batches.append(current)
            current, current_bytes = [], 0
        current.append(item)
        current_bytes += size
    if current:
        batches.append(current)
    return batches


def reconstruct_pdf_bytes(
    chunks_df: pd.DataFrame,
    expected_length: int | None = None,
    expected_md5: str | None = None,
) -> bytes:
    """Reconstruct and validate PDF bytes from ordered GridFS chunks.

    Verifies that chunk indices ``n`` are contiguous ``0..N-1`` without gaps or
    duplicates, and validates final byte length and MD5 checksum when provided.

    :param chunks_df: DataFrame with columns ``n`` (int) and ``data`` (bytes).
    :param expected_length: Expected byte size from GridFS ``FILES.files.length``.
    :param expected_md5: Expected hex MD5 digest from GridFS ``FILES.files.md5``.
    :returns: Validated PDF content as bytes.
    :raises ValueError: If chunks are empty, non-contiguous/duplicated, or fail length/MD5 validation.
    """
    if chunks_df.empty:
        logger.error("Cannot reconstruct PDF from empty chunks")
        raise ValueError("No chunks provided")

    if chunks_df["n"].isna().any():
        logger.error("Cannot reconstruct PDF: missing chunk index n")
        raise ValueError("Missing chunk index 'n'")

    # Sort by n and verify contiguous 0..N-1 sequence (no missing or duplicate chunks)
    chunks_df = chunks_df.sort_values("n")
    raw_indices = chunks_df["n"].tolist()
    indices: list[int] = []
    for raw in raw_indices:
        if isinstance(raw, bool) or (isinstance(raw, float) and not raw.is_integer()):
            raise ValueError(f"Invalid chunk index 'n': {raw!r}")
        indices.append(int(raw))

    expected_indices = list(range(len(chunks_df)))
    if indices != expected_indices:
        last_idx = len(expected_indices) - 1
        logger.error(
            "Non-contiguous or duplicate chunks: expected %s chunks 0..%s, got %s",
            len(expected_indices),
            last_idx,
            indices[:10],
        )
        raise ValueError(f"Non-contiguous or duplicate chunks: expected 0..{last_idx}, got {indices[:10]}")

    pdf_bytes = b"".join(chunks_df["data"])

    if expected_length is not None and len(pdf_bytes) != expected_length:
        logger.error("PDF length mismatch: got %s bytes, expected %s bytes", len(pdf_bytes), expected_length)
        raise ValueError(f"PDF length mismatch: got {len(pdf_bytes)} bytes, expected {expected_length} bytes")

    if expected_md5:
        actual_md5 = hashlib.md5(pdf_bytes).hexdigest()
        if actual_md5.lower() != expected_md5.lower():
            logger.error("PDF MD5 mismatch: got %s, expected %s", actual_md5, expected_md5)
            raise ValueError(f"PDF MD5 mismatch: got {actual_md5}, expected {expected_md5}")

    logger.info("Reconstructed PDF: %s bytes from %s chunks", len(pdf_bytes), len(chunks_df))
    return pdf_bytes
