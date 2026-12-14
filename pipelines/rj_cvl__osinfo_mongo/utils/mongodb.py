"""MongoDB utilities for rj_cvl__osinfo_mongo pipeline.

Functions for connecting, querying, and manipulating MongoDB collections.
Uses pymongo directly to avoid dependency conflicts with the iplanrio
database wrapper (which pins basedosdados==2.0.0b23 while other pipelines
require basedosdados==2.0.3).
"""

import base64
import os
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

import pandas as pd
from bson import ObjectId
from iplanrio.pipelines_utils.env import get_database_username_and_password_from_secret_env
from pymongo import MongoClient
from pymongo.errors import AutoReconnect, NetworkTimeout
from tenacity import retry, retry_if_exception_type, stop_after_attempt, wait_exponential

from pipelines.rj_cvl__osinfo_mongo.constants import DEFAULT_DB_AUTH_SOURCE
from pipelines.rj_cvl__osinfo_mongo.utils.pdf import chunk_list
from prefect_rj_iplanrio.logging import get_logger

logger = get_logger(__name__)

MIN_UPLOAD_DATE = datetime(1970, 1, 1, tzinfo=timezone.utc)
MONGO_IN_BATCH_SIZE = 2000
CHUNK_LOG_INTERVAL = 100_000


@dataclass(frozen=True)
class MongoEndpoint:
    """Group non-secret MongoDB connection parameters and Infisical secret path."""

    host: str
    port: str
    database: str
    auth_source: str
    infisical_secret_path: str


@dataclass(frozen=True)
class MongoConnectionConfig:
    """Store MongoDB connection configuration without exposing passwords in ``repr``.

    :param hostname: MongoDB server hostname/IP.
    :param port: MongoDB server port.
    :param user: MongoDB username.
    :param password: MongoDB password (redacted in ``repr``).
    :param database: MongoDB database name.
    :param auth_source: Authentication source database (default: ``"OSINFO_FILES"``).
    """

    hostname: str
    port: str
    user: str
    password: str = field(repr=False)
    database: str
    auth_source: str = DEFAULT_DB_AUTH_SOURCE


def build_mongo_config(endpoint: MongoEndpoint) -> MongoConnectionConfig:
    """Assemble ``MongoConnectionConfig`` using Infisical environment secrets.

    Uses ``<SECRET_PATH>__DB_HOST`` when present in the environment, falling back
    to ``endpoint.host`` until the host secret is provisioned in Infisical.

    :param endpoint: MongoDB endpoint coordinates and Infisical secret path.
    :returns: Immutable connection configuration with redacted password ``repr``.
    :raises ValueError: If required secret keys cannot be resolved.
    """
    secrets = get_database_username_and_password_from_secret_env(secret_path=endpoint.infisical_secret_path)
    normalized_path = endpoint.infisical_secret_path.upper().replace("-", "_").replace("/", "")
    host_from_secret = os.environ.get(f"{normalized_path}__DB_HOST")
    hostname = host_from_secret or endpoint.host
    if not hostname:
        raise ValueError("MongoDB host cannot be empty.")

    return MongoConnectionConfig(
        hostname=hostname,
        port=endpoint.port,
        user=secrets["DB_USERNAME"],
        password=secrets["DB_PASSWORD"],
        database=endpoint.database,
        auth_source=endpoint.auth_source,
    )


def get_mongo_connection(mongo_config: MongoConnectionConfig) -> MongoClient:
    """Open a MongoDB connection using pymongo directly.

    :param mongo_config: MongoDB connection configuration.
    :returns: Connected ``pymongo.MongoClient`` instance.
    :raises ValueError: If ``mongo_config.port`` is not a valid integer string.
    :raises pymongo.errors.ServerSelectionTimeoutError: If the server is unreachable within 5s.
    :raises pymongo.errors.OperationFailure: If authentication or ``server_info()`` fails.
    """
    client: MongoClient = MongoClient(
        host=mongo_config.hostname,
        port=int(mongo_config.port),
        username=mongo_config.user,
        password=mongo_config.password,
        authSource=mongo_config.auth_source,
        serverSelectionTimeoutMS=5000,
    )
    client.server_info()  # force connection check (fail fast on bad credentials/network)
    return client


def close_mongo_connection(client: MongoClient) -> None:
    """Close a MongoDB connection.

    :param client: ``pymongo.MongoClient`` instance to close.
    """
    client.close()


def check_mongo_indexes(mongo_config: MongoConnectionConfig) -> dict[str, dict]:
    """Connect to MongoDB and return index metadata for ``FILES.chunks`` and ``FILES.files``.

    :param mongo_config: MongoDB connection configuration.
    :returns: Dictionary mapping collection name -> ``index_information()`` result.
    :raises ValueError: If ``mongo_config.port`` is not a valid integer string.
    :raises pymongo.errors.ServerSelectionTimeoutError: If the server is unreachable.
    :raises pymongo.errors.OperationFailure: If authentication or index inspection fails.
    """
    client = get_mongo_connection(mongo_config)
    try:
        db = client[mongo_config.database]
        indexes = {
            "FILES.chunks": db["FILES.chunks"].index_information(),
            "FILES.files": db["FILES.files"].index_information(),
        }
    finally:
        close_mongo_connection(client)

    for collection, index_info in indexes.items():
        logger.warning("Indexes on %s: %s", collection, index_info)

    return indexes


@retry(
    stop=stop_after_attempt(2),
    wait=wait_exponential(multiplier=1, min=1, max=2),
    retry=retry_if_exception_type((AutoReconnect, NetworkTimeout)),
    reraise=True,
)
def map_filenames_to_files_ids(filenames: list[str], mongo_config: MongoConnectionConfig) -> dict[str, list[str]]:
    """Map filenames to MongoDB ``files_id`` values.

    Sequential lookup (no parallelism) to avoid overwhelming the MongoDB server.
    Processes in batches of 2000 filenames per ``$in`` query using pymongo directly.

    :param filenames: List of filenames to look up.
    :param mongo_config: MongoDB connection configuration.
    :returns: Dictionary mapping filename -> list of ``files_id`` (newest upload first
        by ``uploadDate``, ties broken by ``_id``).
    :raises ValueError: If ``mongo_config.port`` is invalid.
    :raises pymongo.errors.ServerSelectionTimeoutError: If MongoDB is unreachable.
    :raises pymongo.errors.OperationFailure: If authentication or query fails.
    :raises pymongo.errors.AutoReconnect: If connection drops after retry exhaustion.
    :raises pymongo.errors.NetworkTimeout: If MongoDB query times out after retry exhaustion.
    """
    if not filenames:
        logger.warning("No filenames provided for lookup")
        return {}

    logger.info("Mapping %s filenames to files_id in MongoDB (sequential, batched)", len(filenames))

    client = get_mongo_connection(mongo_config)
    found: dict[str, list[tuple]] = {}

    try:
        db = client[mongo_config.database]
        collection = db["FILES.files"]
        batches = chunk_list(filenames, MONGO_IN_BATCH_SIZE)

        for batch_idx, batch_filenames in enumerate(batches):
            logger.info("Processing filename batch %s/%s (%s files)", batch_idx + 1, len(batches), len(batch_filenames))

            query = {"filename": {"$in": batch_filenames}}
            documents = list(collection.find(query, {"_id": 1, "filename": 1, "uploadDate": 1}))

            for doc in documents:
                filename = doc.get("filename")
                if filename is None:
                    continue

                raw_dt = doc.get("uploadDate")
                if isinstance(raw_dt, datetime):
                    upload_dt = raw_dt if raw_dt.tzinfo is not None else raw_dt.replace(tzinfo=timezone.utc)
                else:
                    upload_dt = MIN_UPLOAD_DATE
                found.setdefault(filename, []).append((upload_dt, doc["_id"]))

            logger.info("Batch %s: found %s documents", batch_idx + 1, len(documents))
    finally:
        close_mongo_connection(client)

    result = {
        filename: [str(files_id) for _, files_id in sorted(versions, reverse=True)]
        for filename, versions in found.items()
    }
    logger.info("Total unique filenames mapped: %s", len(result))
    n_multi = sum(1 for ids in result.values() if len(ids) > 1)
    if n_multi:
        logger.info("%s filenames have more than one version in MongoDB; the newest one is used", n_multi)
    return result


@retry(
    stop=stop_after_attempt(2),
    wait=wait_exponential(multiplier=1, min=1, max=2),
    retry=retry_if_exception_type((AutoReconnect, NetworkTimeout)),
    reraise=True,
)
def fetch_files_info(files_ids: list[str], mongo_config: MongoConnectionConfig) -> dict[str, dict]:
    """Fetch the size in bytes (GridFS ``length``) and ``md5`` of each file from ``FILES.files``.

    Reads metadata only (no chunks), so it is cheap even for thousands of files.

    :param files_ids: ``files_id`` values (as strings) to look up.
    :param mongo_config: MongoDB connection configuration.
    :returns: Dictionary mapping ``files_id`` -> ``{"length": int | None, "md5": str | None}``.
    :raises ValueError: If ``mongo_config.port`` is invalid.
    :raises bson.errors.InvalidId: If any ``files_id`` cannot be parsed as a BSON ``ObjectId``.
    :raises pymongo.errors.ServerSelectionTimeoutError: If MongoDB is unreachable.
    :raises pymongo.errors.OperationFailure: If authentication or query fails.
    :raises pymongo.errors.AutoReconnect: If connection drops after retry exhaustion.
    :raises pymongo.errors.NetworkTimeout: If MongoDB query times out after retry exhaustion.
    """
    if not files_ids:
        return {}

    client = get_mongo_connection(mongo_config)
    info: dict[str, dict] = {}

    try:
        collection = client[mongo_config.database]["FILES.files"]
        for batch in chunk_list(files_ids, MONGO_IN_BATCH_SIZE):
            query = {"_id": {"$in": [ObjectId(files_id) for files_id in batch]}}
            for doc in collection.find(query, {"_id": 1, "length": 1, "md5": 1}):
                length = doc.get("length")
                info[str(doc["_id"])] = {
                    "length": int(length) if length is not None else None,
                    "md5": doc.get("md5"),
                }
    finally:
        close_mongo_connection(client)

    logger.info("Fetched sizes for %s of %s files", len(info), len(files_ids))
    return info


def decode_base64_data(value: Any) -> Any:
    """Decode a base64 string to bytes, if needed.

    pymongo returns BSON binary fields as native bytes, so this is mostly a
    defensive no-op. Kept in case any chunk stores its ``"data"`` field as a
    base64-encoded string instead of native BSON binary.

    :param value: Value from MongoDB chunk data column (may be ``str``, ``bytes``, or other).
    :returns: Decoded bytes if ``value`` was a base64 string, otherwise the original value.
    """
    if isinstance(value, bytes):
        return value
    if isinstance(value, str):
        try:
            return base64.b64decode(value)
        except Exception:
            return value
    return value


@retry(
    stop=stop_after_attempt(2),
    wait=wait_exponential(multiplier=1, min=1, max=2),
    retry=retry_if_exception_type((AutoReconnect, NetworkTimeout)),
    reraise=True,
)
def fetch_chunks_batch(
    client: MongoClient,
    database: str,
    files_ids: list[str],
    mongo_batch_size: int = 20000,
) -> pd.DataFrame:
    """Fetch chunk documents for a batch of ``files_id`` values from MongoDB with ordered pagination.

    Uses a single ``$in`` query for the whole batch sorted by ``_id`` ascending before
    ``skip``/``limit`` so multi-page reads never skip or duplicate chunks.

    :param client: Connected ``pymongo.MongoClient`` instance reused across the batch.
    :param database: MongoDB database name.
    :param files_ids: List of ``files_id`` values (as strings) to fetch chunks for.
    :param mongo_batch_size: Number of chunks to fetch per page (default: 20000).
    :returns: DataFrame with columns ``n``, ``data``, ``files_id`` (empty if no chunks found).
    :raises bson.errors.InvalidId: If any ``files_id`` cannot be parsed as a BSON ``ObjectId``.
    :raises pymongo.errors.AutoReconnect: If connection drops after retry exhaustion.
    :raises pymongo.errors.NetworkTimeout: If MongoDB query times out after retry exhaustion.
    :raises pymongo.errors.OperationFailure: If the MongoDB query fails.
    """
    if not files_ids:
        return pd.DataFrame(columns=["n", "data", "files_id"])

    db = client[database]
    collection = db["FILES.chunks"]

    files_ids_obj = [ObjectId(fid) for fid in files_ids]
    query = {"files_id": {"$in": files_ids_obj}}

    rows = []
    skip = 0
    total_fetched = 0

    while True:
        documents = list(collection.find(query).sort("_id", 1).skip(skip).limit(mongo_batch_size))

        if not documents:
            break

        for doc in documents:
            rows.append(
                {
                    "n": doc.get("n"),
                    "data": doc.get("data"),
                    "files_id": str(doc.get("files_id")),
                }
            )

        total_fetched += len(documents)
        if total_fetched % CHUNK_LOG_INTERVAL == 0:
            logger.info("Fetched %s chunks so far from %s files_id...", f"{total_fetched:,}", len(files_ids))

        skip += mongo_batch_size

    if not rows:
        logger.warning("No chunks found for %s files_id in this batch", len(files_ids))
        return pd.DataFrame(columns=["n", "data", "files_id"])

    df = pd.DataFrame(rows)
    df["data"] = df["data"].apply(decode_base64_data)

    logger.info("Fetched %s total chunk rows for %s files_id", f"{len(df):,}", len(files_ids))
    return df
