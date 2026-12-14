"""Batch orchestration, pre-filtering, PDF validation, and upload helpers."""

from collections.abc import Callable
from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, as_completed, wait
from contextvars import copy_context
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pandas as pd

from pipelines.rj_cvl__osinfo_mongo.constants import (
    DEFAULT_BATCH_WORKERS,
    DEFAULT_FILE_BYTES,
    DEFAULT_FILES_ID_BATCH_SIZE,
    DEFAULT_GCS_BASE_PATH,
    DEFAULT_MAX_BATCH_MB,
    DEFAULT_MAX_FILE_SIZE_MB,
    DEFAULT_UPLOAD_MAX_WORKERS,
)
from pipelines.rj_cvl__osinfo_mongo.utils import gcs, memory, mongodb, pdf
from pipelines.rj_cvl__osinfo_mongo.utils.mongodb import MongoConnectionConfig
from prefect_rj_iplanrio.logging import get_logger

logger = get_logger(__name__)

BYTES_PER_MEGABYTE = 1_000_000
TOP_LARGEST_LOG_LIMIT = 5
ERROR_SUMMARY_LIMIT = 10


@dataclass(frozen=True)
class GcsDestination:
    """Group GCS bucket and base prefix destination parameters."""

    bucket_name: str
    base_path: str = DEFAULT_GCS_BASE_PATH


@dataclass(frozen=True)
class BatchProcessConfig:
    """Group configuration for processing a single MongoDB/GCS file batch."""

    batch_idx: int
    batch_items: list[dict[str, Any]]
    mongo_config: MongoConnectionConfig
    gcs_destination: GcsDestination
    upload_max_workers: int = DEFAULT_UPLOAD_MAX_WORKERS
    save_chunks: bool = False
    skip_gcs_check: bool = False


@dataclass(frozen=True)
class DumpFilesConfig:
    """Group configuration for orchestrating batch downloads across pending files."""

    pendentes_path: str
    files_map: dict[str, list[str]]
    mongo_config: MongoConnectionConfig
    gcs_destination: GcsDestination
    files_id_batch_size: int = DEFAULT_FILES_ID_BATCH_SIZE
    batch_workers: int = DEFAULT_BATCH_WORKERS
    upload_max_workers: int = DEFAULT_UPLOAD_MAX_WORKERS
    max_file_size_mb: int = DEFAULT_MAX_FILE_SIZE_MB
    max_batch_mb: int = DEFAULT_MAX_BATCH_MB
    save_chunks: bool = False
    cleanup_pendentes: bool = False


def read_pendentes_df(pendentes_path: str) -> pd.DataFrame:
    """Read pending files metadata from the local Parquet artifact.

    :param pendentes_path: Path to Parquet file written by ``fetch_and_save_pendentes``.
    :returns: DataFrame with ``mes_envio`` and ``filename`` columns.
    :raises FileNotFoundError: If ``pendentes_path`` does not exist.
    """
    return pd.read_parquet(Path(pendentes_path))


def map_pendentes_to_files_ids(pendentes_path: str, mongo_config: MongoConnectionConfig) -> dict[str, list[str]]:
    """Map pending filenames stored in ``pendentes_path`` to MongoDB ``files_id`` lists.

    :param pendentes_path: Path to Parquet artifact with pending files.
    :param mongo_config: MongoDB connection configuration.
    :returns: Mapping of ``filename -> [files_id, ...]`` newest first.
    :raises FileNotFoundError: If ``pendentes_path`` does not exist.
    """
    pendentes = read_pendentes_df(pendentes_path)
    filenames = pendentes["filename"].unique().tolist()
    return mongodb.map_filenames_to_files_ids(filenames, mongo_config)


def build_pending_items(pendentes: pd.DataFrame, files_map: dict[str, list[str]]) -> list[dict[str, Any]]:
    """Pair pending BigQuery rows with their newest MongoDB ``files_id``.

    :param pendentes: DataFrame with ``mes_envio`` and ``filename`` columns.
    :param files_map: Mapping of ``filename -> [files_id, ...]`` newest first.
    :returns: List of pending item dictionaries ready for size and GCS filtering.
    """
    items: list[dict[str, Any]] = []
    for _, row in pendentes.iterrows():
        filename = str(row["filename"])
        mes_envio = str(row["mes_envio"])
        if filename in files_map:
            items.append({"files_id": files_map[filename][0], "filename": filename, "mes_envio": mes_envio})
        else:
            logger.warning("No files_id found for filename: %s", filename)
    return items


def filter_oversized_items(
    items: list[dict[str, Any]],
    mongo_config: MongoConnectionConfig,
    max_file_size_mb: int,
) -> list[dict[str, Any]]:
    """Attach GridFS size/MD5 metadata and exclude files above ``max_file_size_mb``.

    :param items: Candidate item dictionaries containing ``files_id`` and ``filename``.
    :param mongo_config: MongoDB connection configuration.
    :param max_file_size_mb: Maximum allowed size in MB; ``0`` disables filtering.
    :returns: Filtered list of items with ``length`` and ``md5`` populated.
    """
    files_info = mongodb.fetch_files_info([item["files_id"] for item in items], mongo_config)
    max_bytes = max_file_size_mb * BYTES_PER_MEGABYTE if max_file_size_mb else None
    kept_items: list[dict[str, Any]] = []
    too_large: list[dict[str, Any]] = []

    for item in items:
        info = files_info.get(item["files_id"], {})
        item["length"] = info.get("length")
        item["md5"] = info.get("md5")
        if max_bytes and item["length"] and item["length"] > max_bytes:
            too_large.append(item)
        else:
            kept_items.append(item)

    for item in too_large:
        logger.warning(
            "⊘ Skipped (too large): %s (%.0f MB, files_id=%s, limit %s MB)",
            item["filename"],
            item["length"] / BYTES_PER_MEGABYTE,
            item["files_id"],
            max_file_size_mb,
        )
    if too_large:
        logger.warning("%s file(s) above %s MB were skipped", len(too_large), max_file_size_mb)
    return kept_items


def filter_existing_in_gcs(
    items: list[dict[str, Any]],
    gcs_destination: GcsDestination,
) -> tuple[list[dict[str, Any]], int]:
    """Filter out items whose PDF object already exists in GCS.

    :param items: Candidate items with ``mes_envio`` and ``filename``.
    :param gcs_destination: Target GCS bucket and base path.
    :returns: Tuple ``(remaining_items, pre_skipped_count)``.
    """
    existing_pdfs = gcs.list_existing_pdfs_by_month(
        {item["mes_envio"] for item in items},
        gcs_destination.bucket_name,
        gcs_destination.base_path,
    )
    remaining: list[dict[str, Any]] = []
    pre_skipped = 0
    for item in items:
        if (item["mes_envio"], item["filename"]) in existing_pdfs:
            logger.info("⊘ Skipped: %s (already in GCS)", item["filename"])
            pre_skipped += 1
        else:
            remaining.append(item)
    return remaining, pre_skipped


def log_download_diagnostics(items: list[dict[str, Any]]) -> None:
    """Log payload volume, largest files, and MD5 duplication statistics.

    :param items: Remaining items queued for batch download.
    """
    sized = sorted((i for i in items if i["length"]), key=lambda i: i["length"], reverse=True)
    if sized:
        total_mb = sum(i["length"] for i in sized) / BYTES_PER_MEGABYTE
        top = ", ".join(
            f"{i['filename'][:40]} ({i['length'] / BYTES_PER_MEGABYTE:.0f} MB)" for i in sized[:TOP_LARGEST_LOG_LIMIT]
        )
        logger.info("Total size to download: %s MB; largest: %s", f"{total_mb:,.0f}", top)

    by_md5: dict[str, list[dict[str, Any]]] = {}
    for item in items:
        if item["md5"] and item["length"]:
            by_md5.setdefault(item["md5"], []).append(item)
    duplicated = [group for group in by_md5.values() if len(group) > 1]
    redundant_mb = sum(sum(i["length"] for i in group[1:]) for group in duplicated) / BYTES_PER_MEGABYTE
    logger.info(
        "md5 known for %s of %s files; %s contents repeated, %s MB redundant",
        sum(len(g) for g in by_md5.values()),
        len(items),
        len(duplicated),
        f"{redundant_mb:,.0f}",
    )


def prefilter_batch_items(batch_idx: int, config: BatchProcessConfig) -> tuple[dict[str, dict[str, Any]], int]:
    """Run Phase 0 GCS existence check for a single batch when enabled.

    :param batch_idx: Zero-based batch index.
    :param config: Batch processing configuration.
    :returns: Tuple ``(items_by_files_id, skipped_count)``.
    """
    items_by_files_id: dict[str, dict[str, Any]] = {}
    skipped = 0
    if config.skip_gcs_check:
        for item in config.batch_items:
            items_by_files_id[item["files_id"]] = item
        return items_by_files_id, skipped

    existing_pdfs = gcs.list_existing_pdfs_by_month(
        {item["mes_envio"] for item in config.batch_items},
        config.gcs_destination.bucket_name,
        config.gcs_destination.base_path,
    )
    for item in config.batch_items:
        filename = item["filename"]
        mes_envio = item["mes_envio"]
        if (mes_envio, filename) in existing_pdfs:
            logger.info("⊘ Skipped: %s (already in GCS)", filename)
            skipped += 1
        else:
            items_by_files_id[item["files_id"]] = item

    logger.info("Batch %s Phase 0 complete: %s files to fetch from Mongo", batch_idx + 1, len(items_by_files_id))
    return items_by_files_id, skipped


def upload_single_file(
    item: dict[str, Any],
    file_chunks_df: pd.DataFrame,
    gcs_destination: GcsDestination,
    save_chunks: bool,
) -> dict[str, str]:
    """Validate, reconstruct, and upload a single PDF under the memory byte budget.

    :param item: File descriptor dictionary with ``files_id``, ``filename``, and ``mes_envio``.
    :param file_chunks_df: Chunk rows belonging to ``item["files_id"]``.
    :param gcs_destination: Target GCS bucket and base path.
    :param save_chunks: Whether to also write raw chunk Parquet to GCS.
    :returns: Result dictionary with ``status`` (``"success"`` or ``"error"``) and details.
    """
    files_id = item["files_id"]
    filename = item["filename"]
    mes_envio = item["mes_envio"]
    budget = memory.get_upload_budget()
    weight = memory.upload_weight(item.get("length"))
    budget.acquire(weight)
    try:
        pdf_bytes = pdf.reconstruct_pdf_bytes(
            file_chunks_df,
            expected_length=item.get("length"),
            expected_md5=item.get("md5"),
        )
        gcs.save_pdf_to_gcs(
            pdf_bytes,
            filename,
            mes_envio,
            gcs_destination.bucket_name,
            gcs_destination.base_path,
        )
        if save_chunks:
            gcs.save_chunks_to_gcs(
                file_chunks_df,
                files_id,
                gcs_destination.bucket_name,
                gcs_destination.base_path,
            )
        logger.info("✓ Processed: %s (files_id=%s...)", filename, files_id[:8])
        return {"status": "success", "filename": filename}
    except Exception as exc:
        logger.error("✗ Failed (upload): %s (files_id=%s...): %s", filename, files_id[:8], exc)
        return {"status": "error", "filename": filename, "error": str(exc)}
    finally:
        budget.release(weight)


def log_batch_errors(batch_idx: int, errors: list[dict[str, str]]) -> None:
    """Log bounded batch error details as a warning.

    :param batch_idx: Zero-based batch index.
    :param errors: List of ``{"filename": ..., "error": ...}`` records.
    """
    if not errors:
        return
    error_summary = "; ".join(f"{err['filename']}: {err['error']}" for err in errors[:ERROR_SUMMARY_LIMIT])
    suffix = f" (+{len(errors) - ERROR_SUMMARY_LIMIT} more)" if len(errors) > ERROR_SUMMARY_LIMIT else ""
    logger.warning(
        "Batch %s had %s error(s): %s%s",
        batch_idx + 1,
        len(errors),
        error_summary,
        suffix,
        extra={"errors": errors},
    )


def upload_grouped_chunks(
    grouped: Any,
    items_by_files_id: dict[str, dict[str, Any]],
    config: BatchProcessConfig,
) -> tuple[int, int, list[dict[str, str]]]:
    """Reconstruct and upload all grouped chunk DataFrames concurrently.

    :param grouped: ``DataFrameGroupBy`` grouped by ``files_id``.
    :param items_by_files_id: Lookup table mapping ``files_id -> item``.
    :param config: Batch processing configuration.
    :returns: Tuple ``(processed_count, failed_count, error_records)``.
    """
    processed = 0
    failed = 0
    errors: list[dict[str, str]] = []

    with ThreadPoolExecutor(max_workers=config.upload_max_workers) as executor:
        futures = {
            executor.submit(
                copy_context().run,
                upload_single_file,
                items_by_files_id[files_id],
                file_chunks_df,
                config.gcs_destination,
                config.save_chunks,
            ): files_id
            for files_id, file_chunks_df in grouped
        }

        for future in as_completed(futures):
            files_id = futures[future]
            try:
                result = future.result()
            except Exception as exc:
                filename = items_by_files_id[files_id]["filename"]
                logger.exception("Unhandled error uploading %s: %s", filename, exc)
                result = {"status": "error", "filename": filename, "error": str(exc)}

            if result.get("status") == "success":
                processed += 1
            else:
                failed += 1
                errors.append(result)

    return processed, failed, errors


def process_batch(config: BatchProcessConfig) -> dict[str, int]:
    """Fetch chunks in one MongoDB query, validate PDFs, and upload a batch to GCS.

    :param config: Configuration describing the batch items, MongoDB, and GCS target.
    :returns: Batch summary counts (``batch_idx``, ``total``, ``processed``, ``skipped``, ``failed``).
    """
    batch_idx = config.batch_idx
    logger.info("Processing batch %s: %s files", batch_idx + 1, len(config.batch_items))

    items_by_files_id, skipped = prefilter_batch_items(batch_idx, config)
    if config.skip_gcs_check:
        logger.info("Batch %s Phase 0 complete: %s files to fetch from Mongo", batch_idx + 1, len(items_by_files_id))

    files_ids_to_fetch = list(items_by_files_id.keys())
    if not files_ids_to_fetch:
        batch_stats = {
            "batch_idx": batch_idx,
            "total": len(config.batch_items),
            "processed": 0,
            "skipped": skipped,
            "failed": 0,
        }
        logger.info("Batch %s complete (nothing to fetch): %s", batch_idx + 1, batch_stats)
        return batch_stats

    client = mongodb.get_mongo_connection(config.mongo_config)
    try:
        chunks_df = mongodb.fetch_chunks_batch(client, config.mongo_config.database, files_ids_to_fetch)
    finally:
        mongodb.close_mongo_connection(client)

    if chunks_df.empty:
        errors = [{"filename": item["filename"], "error": "No chunks found"} for item in items_by_files_id.values()]
        error_summary = "; ".join(f"{err['filename']}: {err['error']}" for err in errors[:ERROR_SUMMARY_LIMIT])
        suffix = f" (+{len(errors) - ERROR_SUMMARY_LIMIT} more)" if len(errors) > ERROR_SUMMARY_LIMIT else ""
        logger.warning(
            "Batch %s: no chunks found for any of %s files_id: %s%s",
            batch_idx + 1,
            len(files_ids_to_fetch),
            error_summary,
            suffix,
        )
        return {
            "batch_idx": batch_idx,
            "total": len(config.batch_items),
            "processed": 0,
            "skipped": skipped,
            "failed": len(files_ids_to_fetch),
        }

    grouped = chunks_df.groupby("files_id")
    files_ids_missing = set(files_ids_to_fetch) - set(grouped.groups.keys())
    errors: list[dict[str, str]] = []
    for missing_files_id in files_ids_missing:
        missing_item = items_by_files_id.get(missing_files_id)
        filename = missing_item["filename"] if missing_item else missing_files_id
        logger.warning("⚠ No chunks found: %s (files_id=%s...)", filename, missing_files_id[:8])
        errors.append({"filename": filename, "error": "No chunks found"})

    processed, failed_uploads, upload_errors = upload_grouped_chunks(grouped, items_by_files_id, config)
    errors.extend(upload_errors)
    batch_stats = {
        "batch_idx": batch_idx,
        "total": len(config.batch_items),
        "processed": processed,
        "skipped": skipped,
        "failed": len(files_ids_missing) + failed_uploads,
    }
    logger.info("Batch %s complete: %s", batch_idx + 1, batch_stats)
    log_batch_errors(batch_idx, errors)
    return batch_stats


def execute_sliding_window(
    batches: list[list[dict[str, Any]]],
    batch_workers: int,
    runner: Callable[[int, list[dict[str, Any]]], dict[str, int]],
) -> list[dict[str, int]]:
    """Run batch callbacks concurrently in a bounded sliding window with fault isolation.

    :param batches: Pre-split item batches.
    :param batch_workers: Maximum concurrent batches allowed.
    :param runner: Callable receiving ``(batch_idx, batch_items)`` and returning batch stats.
    :returns: Collected list of batch summary dictionaries.
    """
    if not batches:
        return []

    logger.info("Processing %s batches with up to %s concurrent worker(s)", len(batches), batch_workers)
    all_stats: list[dict[str, int]] = []
    with ThreadPoolExecutor(max_workers=batch_workers) as executor:
        batch_iter = iter(enumerate(batches))
        in_flight: dict[Future[dict[str, int]], int] = {}

        def submit_batch(idx: int, items_chunk: list[dict[str, Any]]) -> Future[dict[str, int]]:
            return executor.submit(copy_context().run, runner, idx, items_chunk)

        for _ in range(min(batch_workers, len(batches))):
            batch_idx, batch_items = next(batch_iter)
            in_flight[submit_batch(batch_idx, batch_items)] = batch_idx

        while in_flight:
            done, _ = wait(in_flight, return_when=FIRST_COMPLETED)
            for fut in done:
                batch_idx = in_flight.pop(fut)
                try:
                    all_stats.append(fut.result())
                except Exception as exc:
                    logger.exception("Unhandled error in batch %s: %s", batch_idx + 1, exc)
                    total = len(batches[batch_idx])
                    all_stats.append(
                        {"batch_idx": batch_idx, "total": total, "processed": 0, "skipped": 0, "failed": total}
                    )

                next_batch = next(batch_iter, None)
                if next_batch is not None:
                    next_idx, next_items = next_batch
                    in_flight[submit_batch(next_idx, next_items)] = next_idx

    return all_stats


def dump_files_to_gcs(
    config: DumpFilesConfig,
    batch_runner: Callable[[int, list[dict[str, Any]]], dict[str, int]] | None = None,
) -> list[dict[str, int]]:
    """Filter pending files, split into byte-bounded batches, and download/upload in parallel.

    :param config: End-to-end download/upload orchestration configuration.
    :param batch_runner: Optional custom runner ``(batch_idx, batch_items) -> stats`` (e.g. a Prefect task).
    :returns: List of per-batch statistics dictionaries.
    """
    try:
        pendentes = read_pendentes_df(config.pendentes_path)
        items = build_pending_items(pendentes, config.files_map)
        items = filter_oversized_items(items, config.mongo_config, config.max_file_size_mb)
        items, pre_skipped = filter_existing_in_gcs(items, config.gcs_destination)

        logger.info("Total items to process: %s (pre-skipped %s already in GCS)", len(items), pre_skipped)
        log_download_diagnostics(items)

        max_batch_bytes = config.max_batch_mb * BYTES_PER_MEGABYTE if config.max_batch_mb else None
        batches = pdf.chunk_by_size(
            items,
            max_items=config.files_id_batch_size,
            max_bytes=max_batch_bytes,
            default_bytes=DEFAULT_FILE_BYTES,
        )
        batch_mb = [sum(i.get("length") or DEFAULT_FILE_BYTES for i in b) / BYTES_PER_MEGABYTE for b in batches]
        logger.info(
            "Split into %s batches (up to %s files / %s MB each); largest batch %.0f MB",
            len(batches),
            config.files_id_batch_size,
            config.max_batch_mb,
            max(batch_mb, default=0),
        )

        def default_runner(idx: int, items_chunk: list[dict[str, Any]]) -> dict[str, int]:
            """Run one pre-filtered batch synchronously inside the worker pool."""
            return process_batch(
                BatchProcessConfig(
                    batch_idx=idx,
                    batch_items=items_chunk,
                    mongo_config=config.mongo_config,
                    gcs_destination=config.gcs_destination,
                    upload_max_workers=config.upload_max_workers,
                    save_chunks=config.save_chunks,
                    skip_gcs_check=True,
                )
            )

        all_stats = execute_sliding_window(batches, config.batch_workers, batch_runner or default_runner)
        total_processed = sum(s.get("processed", 0) for s in all_stats)
        total_skipped = pre_skipped + sum(s.get("skipped", 0) for s in all_stats)
        total_failed = sum(s.get("failed", 0) for s in all_stats)
        logger.info(
            "All batches complete: %s processed, %s skipped, %s failed",
            total_processed,
            total_skipped,
            total_failed,
            extra={"processed": total_processed, "skipped": total_skipped, "failed": total_failed},
        )
        return all_stats
    finally:
        if config.cleanup_pendentes:
            Path(config.pendentes_path).unlink(missing_ok=True)


def summarize_batches(batch_stats: list[dict[str, int]]) -> dict[str, int]:
    """Aggregate batch results and log completion before BigQuery metadata refresh.

    :param batch_stats: List of batch result dictionaries.
    :returns: Summary dict with ``processed`` and ``failed`` totals.
    """
    total_processed = sum(s.get("processed", 0) for s in batch_stats)
    total_failed = sum(s.get("failed", 0) for s in batch_stats)
    logger.info(
        "Download stage complete (%s processed, %s failed); refreshing BigQuery tables",
        total_processed,
        total_failed,
    )
    return {"processed": total_processed, "failed": total_failed}


def validate_download_completion(batch_summary: dict[str, int], download_summary: dict[str, Any]) -> None:
    """Validate final batch outcome after BigQuery download table refresh.

    :param batch_summary: Aggregated batch counters (``processed``, ``failed``).
    :param download_summary: Summary returned by ``refresh_files_pdfs_download``.
    :raises RuntimeError: If one or more files failed during batch download/upload.
    """
    logger.info(
        "BigQuery table %s refreshed (updated_at=%s, rows=%s)",
        download_summary.get("table"),
        download_summary.get("updated_at"),
        download_summary.get("total_rows"),
    )
    total_failed = batch_summary.get("failed", 0)
    if total_failed > 0:
        raise RuntimeError(f"Download stage finished with {total_failed} failed file(s); see batch logs for details.")
