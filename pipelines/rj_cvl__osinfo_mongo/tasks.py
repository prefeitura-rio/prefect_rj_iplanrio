"""Tasks for rj_cvl__osinfo_mongo pipeline.

Task wrappers around utility functions.
"""

from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, as_completed, wait
from contextvars import copy_context

import pandas as pd
from prefect import task

from pipelines.rj_cvl__osinfo_mongo.utils import bigquery, gcs, memory, mongodb, pdf
from pipelines.rj_cvl__osinfo_mongo.utils.log import get_logger
from pipelines.rj_cvl__osinfo_mongo.utils.mongodb import MongoConnectionConfig

logger = get_logger(__name__)


@task
def check_mongo_indexes_task(mongo_config: MongoConnectionConfig) -> dict[str, dict]:
    """Diagnostic task: connect to MongoDB and return index metadata.

    :param mongo_config: MongoDB connection configuration.
    :returns: Dictionary mapping collection name -> ``index_information()`` result.
    """
    return mongodb.check_mongo_indexes(mongo_config)


@task
def get_pendentes_task(
    mes_inicio: str | None,
    mes_fim: str | None = None,
    bq_files_limit: int | None = None,
) -> pd.DataFrame:
    """Get pending PDFs from BigQuery for the inclusive range ``[mes_inicio, mes_fim]``.

    :param mes_inicio: Start month in ``YYYY-MM-DD`` format (e.g., ``"2022-08-01"``).
    :param mes_fim: Optional end month in ``YYYY-MM-DD`` format. Defaults to ``mes_inicio``.
    :param bq_files_limit: Optional positive limit on number of files to retrieve.
    :returns: DataFrame with pending files (``mes_envio``, ``filename``).
    """
    return bigquery.get_pendentes(mes_inicio, mes_fim, bq_files_limit=bq_files_limit)


@task
def map_filenames_to_files_ids_task(
    pendentes: pd.DataFrame, mongo_config: MongoConnectionConfig
) -> dict[str, list[str]]:
    """Map filenames to MongoDB files_id.

    Args:
        pendentes: DataFrame with pending files.
        mongo_config: MongoDB connection configuration.

    Returns:
        Dictionary mapping filename -> list of files_id.
    """
    filenames = pendentes["filename"].unique().tolist()
    return mongodb.map_filenames_to_files_ids(filenames, mongo_config)


@task
def process_batch_task(
    batch_idx: int,
    batch_items: list[dict],
    mongo_config: MongoConnectionConfig,
    bucket_name: str,
    base_path: str = "staging/brutos_osinfo_mongo",
    upload_max_workers: int = 50,
    save_chunks: bool = False,
    skip_gcs_check: bool = False,
) -> dict[str, int]:
    """Process a batch of files with a single Mongo $in query + parallel GCS uploads.

    Architecture (mirrors the batching/concurrency pattern validated in production,
    commit bff7549b, using pymongo directly instead of the iplanrio Mongo wrapper):
    - Phase 0 (pre-filter, no Mongo access): Unless ``skip_gcs_check=True``, list
      existing PDFs in GCS per ``mes_envio`` and exclude them from the Mongo query.
    - Phase 1 (single query): Fetch chunks for ALL remaining files_id in this batch
      with ONE $in query (not one query per file), matching the validated pattern.
    - Phase 2 (parallel): Group chunks by files_id, reconstruct PDFs, upload to GCS
      in parallel (doesn't touch Mongo), and optionally save chunk Parquets.
    - Result: 1 MongoDB query per batch (batch_workers concurrent batches -> at most
      batch_workers concurrent Mongo connections), not one query per file.

    :param batch_idx: Batch index (for logging).
    :param batch_items: List of dicts with keys: ``files_id``, ``filename``, ``mes_envio``.
    :param mongo_config: MongoDB connection configuration.
    :param bucket_name: GCS bucket name.
    :param base_path: Base path in GCS.
    :param upload_max_workers: Max workers for parallel GCS uploads (Phase 2).
    :param save_chunks: If ``True``, also upload raw chunk Parquets to ``chunks/`` after PDF upload.
    :param skip_gcs_check: If ``True``, skip Phase 0 GCS listing (already filtered upstream).
    :returns: Dictionary with batch stats (``processed``, ``skipped``, ``failed``).
    """
    logger.info(f"Processing batch {batch_idx + 1}: {len(batch_items)} files")

    processed = 0
    skipped = 0
    failed = 0
    errors = []

    # ===== PHASE 0: Pre-filter via GCS list_blobs per mes_envio (no Mongo access) =====
    items_by_files_id = {}
    if skip_gcs_check:
        for item in batch_items:
            items_by_files_id[item["files_id"]] = item
    else:
        existing_pdfs = gcs.list_existing_pdfs_by_month(
            {item["mes_envio"] for item in batch_items},
            bucket_name,
            base_path,
        )
        for item in batch_items:
            filename = item["filename"]
            mes_envio = item["mes_envio"]

            if (mes_envio, filename) in existing_pdfs:
                logger.info(f"⊘ Skipped: {filename} (already in GCS)")
                skipped += 1
                continue

            items_by_files_id[item["files_id"]] = item

    files_ids_to_fetch = list(items_by_files_id.keys())
    logger.info(f"Batch {batch_idx + 1} Phase 0 complete: {len(files_ids_to_fetch)} files to fetch from Mongo")

    if not files_ids_to_fetch:
        batch_stats = {
            "batch_idx": batch_idx,
            "total": len(batch_items),
            "processed": 0,
            "skipped": skipped,
            "failed": 0,
        }
        logger.info(f"Batch {batch_idx + 1} complete (nothing to fetch): {batch_stats}")
        return batch_stats

    # ===== PHASE 1: Single MongoDB $in query for the whole batch =====
    client = mongodb.get_mongo_connection(mongo_config)
    try:
        chunks_df = mongodb.fetch_chunks_batch(client, mongo_config.database, files_ids_to_fetch)
    finally:
        mongodb.close_mongo_connection(client)

    if chunks_df.empty:
        errors = [{"filename": item["filename"], "error": "No chunks found"} for item in items_by_files_id.values()]
        error_summary = "; ".join(f"{err['filename']}: {err['error']}" for err in errors[:10])
        suffix = f" (+{len(errors) - 10} more)" if len(errors) > 10 else ""
        logger.warning(
            f"Batch {batch_idx + 1}: no chunks found for any of {len(files_ids_to_fetch)} files_id: "
            f"{error_summary}{suffix}"
        )
        failed += len(files_ids_to_fetch)
        batch_stats = {
            "batch_idx": batch_idx,
            "total": len(batch_items),
            "processed": 0,
            "skipped": skipped,
            "failed": failed,
        }
        return batch_stats

    # Group chunks by files_id (each group is one file's chunks)
    grouped = chunks_df.groupby("files_id")
    files_ids_found = set(grouped.groups.keys())
    files_ids_missing = set(files_ids_to_fetch) - files_ids_found

    for missing_files_id in files_ids_missing:
        missing_item = items_by_files_id.get(missing_files_id)
        filename = missing_item["filename"] if missing_item else missing_files_id
        logger.warning(f"⚠ No chunks found: {filename} (files_id={missing_files_id[:8]}...)")
        failed += 1
        errors.append({"filename": filename, "error": "No chunks found"})

    # ===== PHASE 2: Parallel GCS uploads (no Mongo access) =====
    def upload_file(files_id: str, file_chunks_df: pd.DataFrame) -> dict:
        """Reconstruct and upload PDF (and optionally chunks) for a single file (no Mongo access)."""
        item = items_by_files_id[files_id]
        filename = item["filename"]
        mes_envio = item["mes_envio"]

        # Bound the combined peak memory of concurrent conversions (see utils/memory.py)
        weight = memory.upload_weight(item.get("length"))
        memory.UPLOAD_BUDGET.acquire(weight)
        try:
            # Reconstruct and save PDF first so failures never leave orphan chunk Parquets
            pdf_bytes = pdf.reconstruct_pdf_bytes(file_chunks_df)
            gcs.save_pdf_to_gcs(pdf_bytes, filename, mes_envio, bucket_name, base_path)

            if save_chunks:
                gcs.save_chunks_to_gcs(file_chunks_df, files_id, bucket_name, base_path)

            logger.info(f"✓ Processed: {filename} (files_id={files_id[:8]}...)")
            return {"status": "success", "filename": filename}

        except Exception as e:
            logger.error(f"✗ Failed (upload): {filename} (files_id={files_id[:8]}...): {e}")
            return {"status": "error", "filename": filename, "error": str(e)}

        finally:
            memory.UPLOAD_BUDGET.release(weight)

    with ThreadPoolExecutor(max_workers=upload_max_workers) as executor:
        # copy_context() per task keeps Prefect TaskRunContext/FlowRunContext active in worker threads.
        futures = {
            executor.submit(copy_context().run, upload_file, files_id, file_chunks_df): files_id
            for files_id, file_chunks_df in grouped
        }

        for future in as_completed(futures):
            result = future.result()
            if result.get("status") == "success":
                processed += 1
            else:
                failed += 1
                errors.append(result)

    batch_stats = {
        "batch_idx": batch_idx,
        "total": len(batch_items),
        "processed": processed,
        "skipped": skipped,
        "failed": failed,
    }
    logger.info(f"Batch {batch_idx + 1} complete: {batch_stats}")

    if errors:
        error_summary = "; ".join(f"{err['filename']}: {err['error']}" for err in errors[:10])
        suffix = f" (+{len(errors) - 10} more)" if len(errors) > 10 else ""
        logger.warning(
            f"Batch {batch_idx + 1} had {len(errors)} error(s): {error_summary}{suffix}",
            extra={"errors": errors},
        )

    return batch_stats


@task
def dump_files_to_gcs_task(
    pendentes: pd.DataFrame,
    files_map: dict[str, list[str]],
    mongo_config: MongoConnectionConfig,
    bucket_name: str,
    base_path: str = "staging/brutos_osinfo_mongo",
    files_id_batch_size: int = 5000,
    batch_workers: int = 5,
    upload_max_workers: int = 50,
    max_file_size_mb: int = 200,
    max_batch_mb: int = 400,
    save_chunks: bool = False,
) -> list[dict]:
    """Orchestrate batch processing of files with sliding-window parallelism.

    :param pendentes: DataFrame with pending files (``mes_envio``, ``filename``).
    :param files_map: Dictionary mapping ``filename -> list of files_id``, newest first.
    :param mongo_config: MongoDB connection configuration.
    :param bucket_name: GCS bucket name.
    :param base_path: Base path in GCS.
    :param files_id_batch_size: Number of files per batch.
    :param batch_workers: Maximum number of concurrent batches.
    :param upload_max_workers: Max workers for parallel uploads within each batch.
    :param max_file_size_mb: Files larger than this (MB) are skipped with a warning,
        because converting them can exhaust the pod memory. ``0`` disables the check.
    :param max_batch_mb: Maximum total size (MB) of the files in one batch, on top of
        ``files_id_batch_size``. ``0`` disables the check.
    :param save_chunks: If ``True``, also upload raw chunk Parquets to ``chunks/``.
    :returns: List of batch statistics.
    """
    # Build items from pendentes + files_map
    items = []
    for _, row in pendentes.iterrows():
        filename = row["filename"]
        mes_envio = row["mes_envio"]

        if filename in files_map:
            # files_map lists versions newest first; only the latest is downloaded
            items.append(
                {
                    "files_id": files_map[filename][0],
                    "filename": filename,
                    "mes_envio": str(mes_envio),
                }
            )
        else:
            logger.warning(f"No files_id found for filename: {filename}")

    # Look up file sizes (metadata only) and skip files too large for the pod memory
    files_info = mongodb.fetch_files_info([item["files_id"] for item in items], mongo_config)
    max_bytes = max_file_size_mb * 1_000_000 if max_file_size_mb else None
    kept_items = []
    too_large = []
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
            f"⊘ Skipped (too large): {item['filename']} "
            f"({item['length'] / 1_000_000:.0f} MB, files_id={item['files_id']}, limit {max_file_size_mb} MB)"
        )
    if too_large:
        logger.warning(f"{len(too_large)} file(s) above {max_file_size_mb} MB were skipped")
    items = kept_items

    # Pre-filter files already in GCS once per mes_envio instead of per-file exists() calls
    existing_pdfs = gcs.list_existing_pdfs_by_month(
        {item["mes_envio"] for item in items},
        bucket_name,
        base_path,
    )
    remaining_items = []
    pre_skipped = 0
    for item in items:
        if (item["mes_envio"], item["filename"]) in existing_pdfs:
            logger.info(f"⊘ Skipped: {item['filename']} (already in GCS)")
            pre_skipped += 1
        else:
            remaining_items.append(item)
    items = remaining_items

    logger.info(f"Total items to process: {len(items)} (pre-skipped {pre_skipped} already in GCS)")

    # Diagnostics: biggest files and how much content is duplicated (same md5)
    sized = sorted((i for i in items if i["length"]), key=lambda i: i["length"], reverse=True)
    if sized:
        total_mb = sum(i["length"] for i in sized) / 1_000_000
        top = ", ".join(f"{i['filename'][:40]} ({i['length'] / 1_000_000:.0f} MB)" for i in sized[:5])
        logger.info(f"Total size to download: {total_mb:,.0f} MB; largest: {top}")
    by_md5: dict[str, list[dict]] = {}
    for item in items:
        if item["md5"] and item["length"]:
            by_md5.setdefault(item["md5"], []).append(item)
    duplicated = [group for group in by_md5.values() if len(group) > 1]
    redundant_mb = sum(sum(i["length"] for i in group[1:]) for group in duplicated) / 1_000_000
    logger.info(
        f"md5 known for {sum(len(g) for g in by_md5.values())} of {len(items)} files; "
        f"{len(duplicated)} contents repeated, {redundant_mb:,.0f} MB redundant"
    )

    # Chunk items into batches bounded by count and by total bytes
    batches = pdf.chunk_by_size(
        items,
        max_items=files_id_batch_size,
        max_bytes=max_batch_mb * 1_000_000 if max_batch_mb else None,
        default_bytes=memory.DEFAULT_FILE_BYTES,
    )
    batch_mb = [sum(i.get("length") or memory.DEFAULT_FILE_BYTES for i in b) / 1_000_000 for b in batches]
    logger.info(
        f"Split into {len(batches)} batches (up to {files_id_batch_size} files / {max_batch_mb} MB each); "
        f"largest batch {max(batch_mb, default=0):.0f} MB"
    )

    # Process batches with sliding-window parallelism (keeps batch_workers slots full without wave stalls)
    all_stats = []
    if batches:
        logger.info(f"Processing {len(batches)} batches with up to {batch_workers} concurrent worker(s)")
        with ThreadPoolExecutor(max_workers=batch_workers) as executor:
            batch_iter = iter(enumerate(batches))
            in_flight: dict = {}

            for _ in range(min(batch_workers, len(batches))):
                batch_idx, batch_items = next(batch_iter)
                # copy_context() preserves FlowRunContext/TaskRunContext so batch task logs stay linked.
                fut = executor.submit(
                    copy_context().run,
                    process_batch_task,
                    batch_idx,
                    batch_items,
                    mongo_config,
                    bucket_name,
                    base_path,
                    upload_max_workers,
                    save_chunks,
                    True,
                )
                in_flight[fut] = batch_idx

            while in_flight:
                done, _ = wait(in_flight, return_when=FIRST_COMPLETED)
                for fut in done:
                    in_flight.pop(fut)
                    all_stats.append(fut.result())
                    next_batch = next(batch_iter, None)
                    if next_batch is not None:
                        batch_idx, batch_items = next_batch
                        new_fut = executor.submit(
                            copy_context().run,
                            process_batch_task,
                            batch_idx,
                            batch_items,
                            mongo_config,
                            bucket_name,
                            base_path,
                            upload_max_workers,
                            save_chunks,
                            True,
                        )
                        in_flight[new_fut] = batch_idx

    # Log summary
    total_processed = sum(s.get("processed", 0) for s in all_stats)
    total_skipped = pre_skipped + sum(s.get("skipped", 0) for s in all_stats)
    total_failed = sum(s.get("failed", 0) for s in all_stats)
    logger.info(
        f"All batches complete: {total_processed} processed, {total_skipped} skipped, {total_failed} failed",
        extra={"processed": total_processed, "skipped": total_skipped, "failed": total_failed},
    )

    return all_stats


@task
def refresh_metadata_cache_task(project_id: str, dataset_id: str, table_id: str) -> None:
    """Refresh BigQuery external table metadata cache.

    Args:
        project_id: GCP project ID.
        dataset_id: BigQuery dataset ID.
        table_id: BigQuery table ID.
    """
    bigquery.refresh_metadata_cache(project_id, dataset_id, table_id)


@task
def refresh_files_pdfs_download_task(
    data_inicio: str,
    data_fim: str,
    project_id: str = bigquery.DEFAULT_DOWNLOAD_TABLE_PROJECT,
    dataset_id: str = bigquery.DEFAULT_DOWNLOAD_TABLE_DATASET,
    table_id: str = bigquery.DEFAULT_DOWNLOAD_TABLE_ID,
    metadata_table_id: str = bigquery.DEFAULT_METADATA_TABLE_ID,
) -> dict:
    """Materialize the ``files_pdfs_download`` consolidated table in BigQuery.

    :param data_inicio: Inclusive start date for ``data_envio`` (``YYYY-MM-DD``).
    :param data_fim: Inclusive end date for ``data_envio`` (``YYYY-MM-DD``).
    :param project_id: GCP project ID.
    :param dataset_id: BigQuery dataset ID.
    :param table_id: Target BigQuery table ID.
    :param metadata_table_id: Source GCS metadata table ID.
    :returns: Summary dictionary with table, date range, ``updated_at``, and row count.
    """
    return bigquery.refresh_files_pdfs_download(
        data_inicio=data_inicio,
        data_fim=data_fim,
        project_id=project_id,
        dataset_id=dataset_id,
        table_id=table_id,
        metadata_table_id=metadata_table_id,
    )
