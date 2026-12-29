"""Prefect tasks that more than one pipeline uses, built on the toolkit."""

from asyncio import sleep, to_thread
from collections.abc import Mapping, Sequence
from datetime import datetime
from pathlib import Path
from random import Random
from tempfile import TemporaryDirectory
from typing import cast
from zoneinfo import ZoneInfo

from duckdb import BinderException
from google.api_core.exceptions import NotFound
from httpx2 import AsyncClient
from polars import DataFrame, DataType, Float64, Int64, String
from prefect import task
from prefect_dbt import PrefectDbtRunner, PrefectDbtSettings
from psycopg.sql import Literal
from pydantic import JsonValue
from toolkit.bigquery import BigQuery
from toolkit.constants import EXTRACTED_AT_COLUMN, TIMEZONE
from toolkit.dbt import DbtRun, clone_repository, fill_token, find_project_dir, use_profiles
from toolkit.delta import compact, count_rows, find_layout_problems, inspect_table, maintain, read_latest_time
from toolkit.executor.constants import DEFAULT_BATCH_SIZE
from toolkit.executor.engines.duckdb import DuckDBEngine
from toolkit.executor.requests import Files, Layer, Sheet
from toolkit.executor.sources.backends.arcgis import ArcGISSource
from toolkit.executor.sources.backends.couchdb import CouchDBSource
from toolkit.executor.sources.backends.files import FilesSource
from toolkit.executor.sources.backends.gsheets import GSheetsSource
from toolkit.executor.sources.protocols import DBConn
from toolkit.executor.sources.registry import get_source
from toolkit.gcs import create_store
from toolkit.settings import DatabaseSettings, DiscordSettings
from toolkit.telemetry import logger

from .constants import DBT_FAILED, RETRIES, RETRY_DELAY_SECONDS, SINCE_FROM_TABLE, USER_AGENT
from .couchdb import (
    format_load_time,
    format_sequence,
    number_of_sequence,
    read_resume_sequence,
    read_source_sequence,
)
from .delta import (
    Destination,
    bigquery_source,
    clear_legacy,
    discover_tables,
    dump_in_batches,
    files_glob,
    finish_dump,
    load_to_delta,
    publish,
    read_dataframe,
    without_chunks,
)
from .dispatch import Switch, decide_switch, post_notice
from .hooks import retry_on_transient_error
from .hsm import Hsm, HsmRun, Recipient, Sent, build_rows, results_notice, send_batches, success_notice
from .modes import pick_mode
from .origins import epsg_code, expand_database, read_request
from .records import read_json, write_json_lines, write_parquet
from .types import (
    Cloud,
    Database,
    DatabaseDumpOptions,
    DbtOutcome,
    DumpMode,
    DumpOptions,
    FileFormat,
    Maintenance,
    Read,
    Table,
)
from .utils import capture_time, post_discord, read_nodes, render_query, summarize_dbt
from .wetalkie import WetalkieApi
from .whitelist import Selection, Whitelist, add_to_whitelist

retrying = task(retries=RETRIES, retry_delay_seconds=RETRY_DELAY_SECONDS)


@retrying
async def upload_files_to_gcs(
    data_path: Path,
    table: Table,
    *,
    bucket: str,
    dump_mode: DumpMode = "append",
    source_format: FileFormat = "parquet",
    options: DumpOptions | None = None,
) -> None:
    """Load local files into a Delta table in the bucket.

    The files can come from DuckDB or from any other tool, and `data_path` is a file or
    a folder. Parquet, CSV (every column as text) and JSON are read by DuckDB, so
    `options` applies as in `dump_db_to_gcs`, and `merge` mode reads the files into
    memory. A folder name such as `ano=2024` adds no column. Run `publish_table_in_bq`
    after it.
    """
    await load_to_delta(
        FilesSource(origin=Files(files_glob(data_path, source_format), source_format)),
        Destination(bucket, table["dataset_id"], table["table_id"]),
        dump_mode,
        options,
    )


@retrying
async def publish_table_in_bq(table: Table, cloud: Cloud) -> None:
    """Create the BigQuery table over the Delta table in the bucket, or refresh it.

    BigQuery reads a Delta table through a BigLake connection, so `connection`
    in `cloud` is required.
    """
    await publish(
        Destination(cloud["bucket"], table["dataset_id"], table["table_id"]),
        cloud["project"],
        cloud.get("connection"),
    )


@retrying
async def dump_db_to_gcs(
    database: Database,
    table: Table,
    read: Read,
    *,
    bucket: str,
    dump_mode: DumpMode = "append",
    options: DatabaseDumpOptions | None = None,
) -> None:
    """Dump a table or a native query of a database into a Delta table in the bucket.

    DuckDB reads the source one chunk at a time, applies the filters, the columns and
    the normalization, and writes Parquet to a temp folder. A chunk whose content did
    not change is never written again, and a changed one is replaced in one commit. The
    user and the password come from `DB_USERNAME` and `DB_PASSWORD`. The host and the
    name of the database may be `${NAME}`, the environment variable `NAME`. `read` is a
    `table` (`schema.name`) or a native `query`. `options`:

    - `chunks` cuts the table into chunks over a column: `width` is `day`, `month`
      or `year`, or a number of ids. `lookback` re-checks only the last chunks.
    - `filters` narrow the rows and `select` the columns, on the names of the source. A
      filter is one SQL predicate in the dialect of the source, or a JSON selector for
      CouchDB and MongoDB, and the filters join with AND.
    - `batch_size` is the rows of one read from Oracle, or the documents of one page
      from CouchDB or MongoDB. The other databases stream through DuckDB, so it raises
      for them.
    - `concurrency` is the chunks that CouchDB or MongoDB read at the same time, 2
      unless it is set. The other databases read one chunk at a time, so it raises for
      them.
    - `columns` sets `normalize_columns` (a slug, the default), `normalize_values` and
      `transforms`, such as `{"cpf": "normalize_cpf"}`.
    - `probe` is `false` to turn the probe of the source off, and `true` to demand one.
      A probe asks the source for a cheap token of a chunk, the count of its rows and
      the highest value of `range_column`, and an `append` skips the download of a chunk
      whose token the ledger holds. Oracle and CouchDB probe by default. Postgres,
      MySQL, SQL Server and MongoDB probe when `range_column` is set, a column that
      every write changes. `filters` and a native `query` are probed only for Oracle
      (`filters`) and MongoDB (both), where they are native.
    - `range_column` is the column of the probe of a database.
    - `shard` limits the run to its slice of the chunks, and `dump_database` sets it for
      each child run of `shards`. A shard does not publish, sweep or maintain the table.

    A CouchDB `read` with `since: table` resumes the changes from the sequence that the
    table holds (see `read_resume_sequence`). In `append` its rows are the capture of
    the run, added in the chunk of its day, so a retry of the run adds nothing.

    `append` skips what did not change. `overwrite` writes every chunk again and
    deletes the chunks outside the range. `merge` matches the rows to the table by the
    key in `options['merge']` and writes only the new and changed ones: it reads the
    source into memory, so it suits small tables. Run `publish_table_in_bq` after it.
    """
    chosen = options or {}
    source_options: dict[str, JsonValue] = {**database.get("options", {})}

    if "batch_size" in chosen:
        source_options["batch_size"] = chosen["batch_size"]

    if "concurrency" in chosen:
        source_options["concurrency"] = chosen["concurrency"]

    credentials = DatabaseSettings()
    expanded = expand_database(database)

    conn = DBConn(
        expanded["host"],
        expanded["port"],
        expanded["database"],
        credentials.DB_USERNAME,
        credentials.DB_PASSWORD.get_secret_value(),
    )

    destination = Destination(bucket, table["dataset_id"], table["table_id"])
    resumed = read.copy()
    started: str | None = None
    rows_before = 0
    loaded_at = ""
    ahead = 0

    if read.get("since") == SINCE_FROM_TABLE:
        started = await to_thread(read_resume_sequence, destination.uri)
        resumed["since"] = started
        rows_before = await to_thread(count_rows, destination.uri)
        loaded_at = format_load_time(await to_thread(read_latest_time, destination.uri, EXTRACTED_AT_COLUMN))

        if dump_mode == "append" and "capture" not in chosen:
            chosen = chosen.copy()
            chosen["capture"] = capture_time()

    source = get_source(database["type"])(
        conn=conn, origin=read_request(database["type"], resumed, "chunks" in chosen), **source_options
    )

    if started is not None:
        head = await read_source_sequence(cast("CouchDBSource", source))
        ahead = number_of_sequence(head) - number_of_sequence(started)
        logger.info(
            "Changes resumed: %s after change %s (last load %s). The source is at change %s, %s changes ahead",
            conn.database,
            format_sequence(started),
            loaded_at,
            format_sequence(head),
            f"{ahead:,}",
        )

    await load_to_delta(source, destination, dump_mode, chosen)

    if started is not None:
        reached = await to_thread(read_resume_sequence, destination.uri)
        rows_after = await to_thread(count_rows, destination.uri)
        logger.info(
            "Changes loaded: rows before=%d after=%d added=%d", rows_before, rows_after, rows_after - rows_before
        )

        if reached == started and ahead <= 0:
            logger.warning(
                "No new data in %s since %s: the source has no change after %s (rows before=%d after=%d)",
                conn.database,
                loaded_at,
                format_sequence(started),
                rows_before,
                rows_after,
            )
        elif reached == started:
            logger.warning(
                "No new data in %s since %s: the source is %s changes ahead of %s, but the dump loaded none",
                conn.database,
                loaded_at,
                f"{ahead:,}",
                format_sequence(started),
            )


@retrying
async def prepare_delta_table(table: Table, *, bucket: str, dump_mode: DumpMode) -> None:
    """Clear the files of an older layout before the shards of an `overwrite` dump."""
    await clear_legacy(Destination(bucket, table["dataset_id"], table["table_id"]), dump_mode)


@retrying
async def finish_delta_table(
    table: Table, *, bucket: str, dump_mode: DumpMode, options: DatabaseDumpOptions | None
) -> None:
    """Sweep and maintain a Delta table after every shard of its dump has ended.

    `options` are those of the dump. An `overwrite` deletes the chunks outside its
    range, and the table gets a checkpoint and loses the files that no version reads.
    """
    destination = Destination(bucket, table["dataset_id"], table["table_id"])
    await finish_dump(destination.uri, pick_mode(dump_mode, options or {}))


@retrying
async def dump_bq_to_gcs(
    table: Table,
    read: Read,
    *,
    project: str,
    bucket: str,
    dump_mode: DumpMode = "append",
    batch_size: int = DEFAULT_BATCH_SIZE,
) -> None:
    """Copy a BigQuery table or query to Parquet files in the bucket, in batches.

    `project` is the project that runs the read. `read` is a `table` (`dataset.name`) or
    a `query` in the BigQuery dialect. This is plain batching: DuckDB streams
    `batch_size` rows at a time, and each batch is one file. A rerun in `append` adds
    the rows again, and `overwrite` deletes the old files first. `merge` raises: a copy
    of files cannot match rows.
    """
    await dump_in_batches(
        bigquery_source(project, read_request("bigquery", read, batched=False)),
        Destination(bucket, table["dataset_id"], table["table_id"]),
        dump_mode,
        batch_size,
    )


@retrying
async def dump_arcgis_to_gcs(
    table: Table,
    url: str,
    *,
    bucket: str,
    where: str = "1=1",
    crs: str | None = None,
    dump_mode: DumpMode = "append",
    options: DumpOptions | None = None,
) -> None:
    """Load an ArcGIS REST layer into a Delta table in the bucket.

    `url` is the layer URL without `/query`, and `where` is the ArcGIS filter. `crs`,
    such as `EPSG:31983`, makes the server answer in that system, and without it the
    layer keeps its own. The geometry stays a geometry column. The layer is one chunk.
    `options` is as in `dump_db_to_gcs`, without `chunks`.
    """
    await load_to_delta(
        ArcGISSource(origin=Layer(url, where, epsg_code(crs) if crs else None)),
        Destination(bucket, table["dataset_id"], table["table_id"]),
        dump_mode,
        without_chunks(options, "An ArcGIS layer"),
    )


@retrying
async def dump_gsheet_to_gcs(
    table: Table,
    spreadsheet_id: str,
    *,
    bucket: str,
    sheet: str | None = None,
    dump_mode: DumpMode = "append",
    options: DumpOptions | None = None,
) -> None:
    """Load a Google Sheet into a Delta table in the bucket.

    A sheet name picks the sheet, and no name reads the first one. The first row is the
    header. The sheet is one chunk. `options` is as in `dump_db_to_gcs`, without
    `chunks`.
    """
    await load_to_delta(
        GSheetsSource(origin=Sheet(spreadsheet_id, sheet or None)),
        Destination(bucket, table["dataset_id"], table["table_id"]),
        dump_mode,
        without_chunks(options, "A Google Sheet"),
    )


@task
async def write_sheet(
    data_path: Path,
    spreadsheet_id: str,
    *,
    sheet: str,
    source_format: FileFormat = "parquet",
) -> None:
    """Write local files to a Google Sheet, with the header in the first row.

    The service account needs edit access to the spreadsheet.
    """
    files = Files(files_glob(data_path, source_format), source_format)

    async with DuckDBEngine(GSheetsSource()) as engine:
        await engine.write_sheet(files, spreadsheet_id, sheet)


@task(
    retries=RETRIES,
    retry_delay_seconds=RETRY_DELAY_SECONDS,
    retry_condition_fn=retry_on_transient_error,
)
async def request_json(
    url: str,
    *,
    method: str = "GET",
    params: Mapping[str, str] | None = None,
    headers: Mapping[str, str] | None = None,
    body: JsonValue | None = None,
    timeout: float = 60,
) -> JsonValue:
    """Send a request and return its JSON.

    It runs again after a timeout, a network error, a 429 or a 5xx, so a POST must be
    safe to send twice. A 4xx fails at once. The pipeline picks the records out of the
    JSON, or `ingest_api` does.
    """
    async with AsyncClient(timeout=timeout, headers={"User-Agent": USER_AGENT}) as client:
        response = await client.request(method, url, params=params, headers=headers, json=body)
        response.raise_for_status()

    return read_json(response)


@task
async def write_records(records: Sequence[Mapping[str, JsonValue]], folder: Path) -> Path:
    """Write records as JSON lines in a folder, and return the folder.

    The folder is ready for `upload_files_to_gcs` with `source_format="json"`.
    """
    return await to_thread(write_json_lines, records, folder)


@task
async def write_parquet_records(
    records: Sequence[Mapping[str, JsonValue]],
    folder: Path,
    types: Mapping[str, DataType | type[DataType]] | None = None,
) -> Path:
    """Write records as a Parquet file in a folder, and return the folder.

    The folder is ready for `upload_files_to_gcs` with `source_format="parquet"`. A text
    that looks like a date stays text, which JSON lines do not keep. `types` fixes the
    type of the named columns.
    """
    return await to_thread(write_parquet, records, folder, types)


@task
async def read_bq(query: str, *, project: str) -> DataFrame:
    """Run a BigQuery query and return its rows as a Polars dataframe.

    `project` is the project that runs the read. The whole result is in memory, so
    use `dump_bq_to_gcs` for a large one. The read has the Drive scope, so the query can
    use an external table on a Google Sheet.
    """
    origin = read_request("bigquery", {"query": query}, batched=False)
    return await read_dataframe(bigquery_source(project, origin, drive=True))


async def read_bq_if_exists(query: str, *, project: str) -> DataFrame | None:
    """Run a BigQuery query and return its rows, or nothing if the table does not exist.

    The client reports a missing table as `NotFound`, and the DuckDB BigQuery extension
    reports a missing dataset as a `BinderException` whose text has "Not found". Any
    other binder error is a real failure and is raised.
    """
    try:
        return await read_bq(query, project=project)
    except (NotFound, BinderException) as error:
        if isinstance(error, BinderException) and "Not found" not in str(error):
            raise

        return None


@task
async def run_bq_sql(sql: str, *, project: str) -> int:
    """Run a BigQuery statement, such as a `MERGE`, and return how many rows it changed.

    The pipeline writes the statement, so it must not hold a value from outside.
    """
    async with BigQuery.connect(project) as bigquery:
        return await bigquery.execute(sql)


@task
async def notify_discord(message: str, *, webhook: str | None = None) -> str | None:
    """Post a message to Discord and return its id.

    It uses `webhook` or the `DISCORD_WEBHOOK_URL` setting.

    Raise `ValueError` if there is no webhook.
    """
    url = webhook or DiscordSettings().DISCORD_WEBHOOK_URL.get_secret_value()
    if not url:
        raise ValueError("No Discord webhook: pass it or set DISCORD_WEBHOOK_URL")

    return await post_discord(url, message)


@task
async def list_delta_tables(bucket: str) -> list[Table]:
    """List the Delta tables under the staging folder of the bucket."""
    found = await discover_tables(create_store(bucket), bucket)
    return [Table(dataset_id=item.dataset_id, table_id=item.table_id) for item in found]


@retrying
async def maintain_delta_table(table: Table, *, bucket: str) -> Maintenance:
    """Merge the small files of a Delta table and remove the files that nothing reads.

    It writes a checkpoint too, and it returns the state of the table before and after.
    It never changes the rows.
    """
    destination = Destination(bucket, table["dataset_id"], table["table_id"])
    before = await to_thread(inspect_table, destination.uri)
    await to_thread(compact, destination.uri)
    await to_thread(maintain, destination.uri)
    after = await to_thread(inspect_table, destination.uri)

    return Maintenance(
        table=f"{table['dataset_id']}.{table['table_id']}",
        before=before,
        after=after,
        problems=find_layout_problems(after["keys"]),
    )


@task
async def run_dbt(request: DbtRun, *, report: bool = False) -> None:
    """Clone the repository of `request` and run its dbt command in it.

    The clone is temporary, and dbt runs `deps` before the command. A `profiles.yml` in
    the project wins over the one in `~/.dbt`. With `report` and a Discord webhook, the
    result goes to Discord, failed or not. Raise `RuntimeError` if the clone, `deps` or
    a node fails, and `ValueError` for a repository that needs a missing token.
    """

    def run() -> DbtOutcome:
        """Run the command in a clone and return what it did."""
        with TemporaryDirectory(prefix="dbt_repository_") as directory:
            project_dir = find_project_dir(
                clone_repository(fill_token(request.repository), Path(directory) / "repository", request.branch)
            )

            with use_profiles(project_dir):
                settings = PrefectDbtSettings(project_dir=project_dir)
                dependency_runner = PrefectDbtRunner(settings=settings, raise_on_failure=False)
                if not dependency_runner.invoke(["deps"]).success:
                    raise RuntimeError("dbt deps failed")
                command_runner = PrefectDbtRunner(settings=settings, raise_on_failure=False)
                result = command_runner.invoke(request.build_arguments())

        return DbtOutcome(success=result.success, nodes=read_nodes(result))

    outcome = await to_thread(run)
    logger.info("dbt command finished: command=%s success=%s", request.command, outcome["success"])

    webhook = DiscordSettings().DISCORD_WEBHOOK_URL.get_secret_value()

    if report and webhook:
        await post_discord(webhook, summarize_dbt(request, outcome))

    if not outcome["success"]:
        failed = ", ".join(node["name"] for node in outcome["nodes"] if node["status"] in DBT_FAILED)
        raise RuntimeError(f"dbt {request.command} failed: {failed or 'see the log'}")


@task
async def send_hsm(hsm: Hsm, recipients: Sequence[Recipient]) -> tuple[Sent, datetime]:
    """Send the recipients to the Wetalkie API as an HSM campaign, in batches.

    Return what went out.

    The result has the batches that the API took and the reason that one failed, if one
    did, and the time of the dispatch. Raise `RuntimeError` if the API does not answer.
    """
    sent_at = datetime.now(ZoneInfo(TIMEZONE))

    async with WetalkieApi.connect("users/login") as api:
        return await send_batches(api, hsm, recipients, sent_at), sent_at


@task
async def whitelist_phones(phones: Sequence[str], selection: Selection) -> int:
    """Put a random share of the phones on a whitelist group.

    Return how many numbers were sent.
    """
    async with Whitelist.connect() as whitelist:
        return await add_to_whitelist(whitelist, phones, selection, Random())


@task
async def read_switch(campaign: str, environment: str, *, project: str = "rj-crm-registry") -> Switch:
    """Read the campaign row in the dispatch control sheet.

    Decide whether it may run today.
    """
    query = render_query(__file__, "flow_status", campaign=Literal(campaign), environment=Literal(environment))
    frame = await read_bq.fn(query, project=project)
    row = frame.row(0, named=True) if frame.height else None

    return decide_switch(row, campaign, environment, datetime.now(ZoneInfo(TIMEZONE)).date())


@task
async def run_hsm(
    hsm: Hsm, recipients: Sequence[Recipient], selection: Selection | None, pause_minutes: float, *, test_mode: bool
) -> HsmRun:
    """Whitelist a share of the phones, wait, send the HSM and post the notice.

    The HSM goes in batches.

    The wait is for a person to stop a wrong dispatch. The result has the rows of the
    batches that went out, even when one fails later, so the caller can record them
    before it raises the reason.
    """
    if selection is not None and selection.percentage > 0:
        await whitelist_phones.fn([recipient.to for recipient in recipients], selection)

    logger.info("Waiting before the dispatch: minutes=%s", pause_minutes)
    await sleep(pause_minutes * 60)
    sent, sent_at = await send_hsm.fn(hsm, recipients)
    rows = build_rows(hsm, sent.batches, sent_at)
    dispatch_date = f"{sent_at:%Y-%m-%d %H:%M:%S}"

    if sent.error is None and recipients:
        sample = recipients[0].as_destination()
        await post_notice(success_notice(hsm, dispatch_date, len(recipients), sample, test_mode=test_mode))

    return HsmRun(rows, dispatch_date, sent.error)


@task
async def post_hsm_results(hsm: Hsm, dispatch_date: str, total: int, *, test_mode: bool) -> None:
    """Read the status of the HSM messages of the last two hours, and post it."""
    frame = await read_bq.fn(render_query(__file__, "hsm_results", id_hsm=hsm.id_hsm), project="rj-crm-registry")
    names = cast("list[str]", frame.get_column("status").cast(String).to_list())
    counts = cast("list[int]", frame.get_column("quantidade_cpfs").cast(Int64).to_list())
    shares = cast("list[float]", frame.get_column("percentual").cast(Float64).to_list())
    statuses = list(zip(names, counts, shares, strict=True))
    await post_notice(results_notice(hsm, dispatch_date, total, statuses, test_mode=test_mode))
