"""Unit tests for rj_cvl__osinfo_mongo pipeline components and orchestration."""

import hashlib
import logging
import os
import sys
import tempfile
import types
import unittest
from contextlib import ExitStack
from datetime import date, datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import MagicMock, patch
from uuid import uuid4

import pandas as pd
from google.api_core.exceptions import GoogleAPIError

try:
    import bson  # noqa: F401
    import pymongo  # noqa: F401
except ModuleNotFoundError:
    # Root .venv omits pymongo==3.13.0 due to workspace conflict with rj_iplanrio__taxirio.
    bson_stub: Any = types.ModuleType("bson")
    bson_stub.ObjectId = lambda x=None: x
    bson_errors_stub: Any = types.ModuleType("bson.errors")
    bson_errors_stub.InvalidId = type("InvalidId", (Exception,), {})
    pymongo_stub: Any = types.ModuleType("pymongo")
    pymongo_stub.MongoClient = MagicMock()
    pymongo_errors_stub: Any = types.ModuleType("pymongo.errors")
    pymongo_errors_stub.AutoReconnect = type("AutoReconnect", (Exception,), {})
    pymongo_errors_stub.NetworkTimeout = type("NetworkTimeout", (Exception,), {})
    pymongo_errors_stub.OperationFailure = type("OperationFailure", (Exception,), {})
    pymongo_errors_stub.ServerSelectionTimeoutError = type("ServerSelectionTimeoutError", (Exception,), {})
    sys.modules["bson"] = bson_stub
    sys.modules["bson.errors"] = bson_errors_stub
    sys.modules["pymongo"] = pymongo_stub
    sys.modules["pymongo.errors"] = pymongo_errors_stub

from prefect.client.orchestration import SyncPrefectClient
from prefect.client.schemas.objects import FlowRun, TaskRun
from prefect.context import FlowRunContext, TaskRunContext
from prefect.logging.handlers import APILogHandler, APILogWorker
from prefect.results import ResultStore
from prefect.states import Running
from prefect.task_runners import ThreadPoolTaskRunner
from pymongo.errors import AutoReconnect

from pipelines.rj_cvl__osinfo_mongo import constants
from pipelines.rj_cvl__osinfo_mongo import flow as flow_module
from pipelines.rj_cvl__osinfo_mongo import tasks as tasks_module
from pipelines.rj_cvl__osinfo_mongo.utils import batch as batch_utils
from pipelines.rj_cvl__osinfo_mongo.utils import bq as bq_utils
from pipelines.rj_cvl__osinfo_mongo.utils import gcs as gcs_utils
from pipelines.rj_cvl__osinfo_mongo.utils import memory as memory_utils
from pipelines.rj_cvl__osinfo_mongo.utils import mongodb as mongo_utils
from pipelines.rj_cvl__osinfo_mongo.utils import pdf as pdf_utils
from pipelines.rj_cvl__osinfo_mongo.utils.batch import BatchProcessConfig, DumpFilesConfig, GcsDestination
from pipelines.rj_cvl__osinfo_mongo.utils.bq import BigQueryTableConfig
from pipelines.rj_cvl__osinfo_mongo.utils.mongodb import MongoConnectionConfig, MongoEndpoint
from prefect_rj_iplanrio.logging import get_logger


class MonthRangeValidationTests(unittest.TestCase):
    """Tests for month-range validation and BigQuery helpers."""

    def test_both_none_raises_value_error(self) -> None:
        """Raise ValueError when both month parameters are None."""
        with self.assertRaises(ValueError):
            bq_utils.validate_month_range(None, None)

    def test_both_empty_raises_value_error(self) -> None:
        """Raise ValueError when both month parameters are empty strings."""
        with self.assertRaises(ValueError):
            bq_utils.validate_month_range("", "   ")

    def test_only_mes_fim_raises_value_error(self) -> None:
        """Raise ValueError when mes_fim is passed without mes_inicio."""
        with self.assertRaises(ValueError):
            bq_utils.validate_month_range(None, "2022-08-01")

    def test_single_month_with_only_mes_inicio(self) -> None:
        """Default mes_fim to mes_inicio when only mes_inicio is provided."""
        self.assertEqual(
            bq_utils.validate_month_range("2022-08-01", None),
            ("2022-08-01", "2022-08-01"),
        )
        self.assertEqual(
            bq_utils.validate_month_range(" 2022-08-01 ", ""),
            ("2022-08-01", "2022-08-01"),
        )

    def test_valid_range(self) -> None:
        """Accept an ordered inclusive range of months."""
        self.assertEqual(
            bq_utils.validate_month_range("2022-07-01", "2022-08-01"),
            ("2022-07-01", "2022-08-01"),
        )

    def test_inverted_range_raises_value_error(self) -> None:
        """Raise ValueError when mes_inicio is after mes_fim."""
        with self.assertRaises(ValueError):
            bq_utils.validate_month_range("2022-09-01", "2022-08-01")

    def test_invalid_formats_raise_value_error(self) -> None:
        """Reject malformed dates and SQL-injection attempts."""
        for bad_value in ("2022-08", "20220801", "2022-13-01", "2022-08-01'; DROP TABLE x;--"):
            with self.subTest(bad_value=bad_value), self.assertRaises(ValueError):
                bq_utils.validate_month_range(bad_value, None)

    def test_non_string_raises_type_error(self) -> None:
        """Raise TypeError when non-string date arguments are passed."""
        bad_month: Any = 20220801
        bad_end_month: Any = 20220901
        with self.assertRaises(TypeError):
            bq_utils.validate_month_range(bad_month, None)
        with self.assertRaises(TypeError):
            bq_utils.validate_month_range("2022-08-01", bad_end_month)

    def test_get_pendentes_sql_and_month_count(self) -> None:
        """Render get_meses_pendentes template parameters and log month count."""
        captured_queries: list[str] = []
        fake_df = pd.DataFrame({"mes_envio": ["2021-11-01"], "filename": ["doc1"]})
        mock_client = MagicMock()

        def fake_query(sql: str) -> MagicMock:
            """Capture rendered SQL and return mocked query job."""
            captured_queries.append(sql)
            job = MagicMock()
            job.result.return_value.to_dataframe.return_value = fake_df
            return job

        mock_client.query.side_effect = fake_query

        with (
            patch("pipelines.rj_cvl__osinfo_mongo.utils.bq.bigquery.Client", return_value=mock_client),
            patch.object(bq_utils.logger, "info") as mock_info,
        ):
            df = bq_utils.get_pendentes("2021-11-01", "2022-02-01", bq_files_limit=100)

        self.assertEqual(len(df), 1)
        sql = captured_queries[0]
        self.assertIn("`rj-agent-cgm-triagem-nf.brutos_osinfo_mongo.vw_files_pdfs_download`", sql)
        self.assertIn("DATE(d.mes_envio) BETWEEN DATE('2021-11-01') AND DATE('2022-02-01')", sql)
        self.assertIn("LIMIT 100", sql)
        self.assertNotIn("<=", sql)
        self.assertNotIn("=>", sql)
        self.assertNotIn("$", sql)
        mock_info.assert_called_once()
        self.assertEqual(mock_info.call_args.kwargs["extra"]["meses_count"], 4)

    def test_get_pendentes_invalid_limit_raises(self) -> None:
        """Reject non-positive and boolean BigQuery row limits."""
        with self.assertRaises(ValueError):
            bq_utils.get_pendentes("2022-08-01", None, bq_files_limit=0)
        with self.assertRaises(TypeError):
            bq_utils.get_pendentes("2022-08-01", None, bq_files_limit=True)

    def test_fetch_and_save_pendentes_creates_parquet_artifact(self) -> None:
        """Persist pending rows into a temporary Parquet file on disk."""
        fake_df = pd.DataFrame({"mes_envio": [date(2022, 8, 1)], "filename": ["doc_a"]})
        with patch.object(bq_utils, "get_pendentes", return_value=fake_df):
            artifact_path = bq_utils.fetch_and_save_pendentes("2022-08-01", "2022-08-01", bq_files_limit=10)

        try:
            loaded = batch_utils.read_pendentes_df(artifact_path)
            self.assertEqual(loaded["mes_envio"].tolist(), ["2022-08-01"])
            self.assertEqual(loaded["filename"].tolist(), ["doc_a"])
        finally:
            Path(artifact_path).unlink(missing_ok=True)

    def test_resolve_despesas_date_range_defaults_to_today(self) -> None:
        """Resolve omitted data_fim_despesas to today's Sao Paulo calendar date."""
        today_str = datetime.now(constants.SP_TZ).date().isoformat()
        self.assertEqual(
            bq_utils.resolve_despesas_date_range(),
            ("2021-11-01", today_str),
        )
        self.assertEqual(
            bq_utils.resolve_despesas_date_range(data_inicio="2022-01-15", data_fim="2022-09-10"),
            ("2022-01-15", "2022-09-10"),
        )

    def test_resolve_despesas_date_range_inverted_raises(self) -> None:
        """Raise ValueError when data_inicio_despesas is after data_fim_despesas."""
        with self.assertRaises(ValueError):
            bq_utils.resolve_despesas_date_range(data_inicio="2022-09-01", data_fim="2022-08-31")

    def test_resolve_run_config_validates_and_derives_names(self) -> None:
        """Derive flow run names and normalized dates in both normal and index-check modes."""
        idx_cfg = bq_utils.resolve_run_config(None, None, "2021-11-01", None, check_indexes_only=True)
        self.assertEqual(idx_cfg, {"flow_run_name": "check_mongo_indexes"})

        single_cfg = bq_utils.resolve_run_config("2022-08-01", None, "2021-11-01", "2026-12-31", False)
        self.assertEqual(single_cfg["flow_run_name"], "2022-08-01")
        self.assertEqual(single_cfg["mes_fim"], "2022-08-01")

        range_cfg = bq_utils.resolve_run_config("2022-07-01", "2022-08-01", "2021-11-01", "2026-12-31", False)
        self.assertEqual(range_cfg["flow_run_name"], "2022-07-01..2022-08-01")

    def test_refresh_metadata_cache_uses_sql_template(self) -> None:
        """Render refresh_metadata_cache.sql via load_query and validate identifiers."""
        captured_queries: list[str] = []
        mock_client = MagicMock()

        def fake_query(sql: str) -> MagicMock:
            """Capture CALL SQL statement."""
            captured_queries.append(sql)
            return MagicMock()

        mock_client.query.side_effect = fake_query
        with patch("pipelines.rj_cvl__osinfo_mongo.utils.bq.bigquery.Client", return_value=mock_client):
            bq_utils.refresh_metadata_cache("proj-1", "ds_1", "tbl_1")

        self.assertEqual(len(captured_queries), 1)
        self.assertIn("CALL BQ.REFRESH_EXTERNAL_METADATA_CACHE('proj-1.ds_1.tbl_1')", captured_queries[0])
        self.assertNotIn("$table_ref", captured_queries[0])

        with self.assertRaises(ValueError):
            bq_utils.refresh_metadata_cache("bad;proj", "ds_1", "tbl_1")

    def test_refresh_files_pdfs_download_uses_write_truncate_and_single_timestamp(self) -> None:
        """Render update_files_pdfs_download.sql cleanly and execute WRITE_TRUNCATE job."""
        captured: dict[str, Any] = {}
        mock_client = MagicMock()

        def fake_query(sql: str, job_config: Any = None) -> MagicMock:
            """Capture SQL and QueryJobConfig."""
            captured["sql"] = sql
            captured["job_config"] = job_config
            job = MagicMock()
            job.result.return_value = SimpleNamespace(total_rows=42)
            return job

        mock_client.query.side_effect = fake_query
        fixed_ts = datetime(2026, 12, 7, 21, 0, 0, tzinfo=timezone.utc)
        custom_cfg = BigQueryTableConfig(
            project_id="proj-custom",
            dataset_id="ds_custom",
            table_id="dl_custom",
            metadata_table_id="meta_custom",
        )

        with patch("pipelines.rj_cvl__osinfo_mongo.utils.bq.bigquery.Client", return_value=mock_client):
            summary = bq_utils.refresh_files_pdfs_download(
                data_inicio="2021-11-01",
                data_fim="2026-08-31",
                table_config=custom_cfg,
                updated_at=fixed_ts,
            )

        sql = captured["sql"]
        job_config = captured["job_config"]
        self.assertIn("data_envio BETWEEN @data_inicio AND @data_fim", sql)
        self.assertIn("@updated_at AS updated_at", sql)
        self.assertIn("`rj-cvl.adm_contrato_gestao.despesas`", sql)
        self.assertIn("`proj-custom.ds_custom.meta_custom`", sql)
        # Verify $$ in template rendered into single regex end-anchors
        self.assertIn(r"r'(?i)\.pdf$'", sql)
        self.assertIn(r"r'[^/]+$'", sql)
        self.assertNotIn("$$", sql)
        self.assertEqual(str(job_config.destination), "proj-custom.ds_custom.dl_custom")
        self.assertEqual(job_config.write_disposition, "WRITE_TRUNCATE")
        params_by_name = {p.name: p for p in job_config.query_parameters}
        self.assertEqual(params_by_name["data_inicio"].value, date(2021, 11, 1))
        self.assertEqual(params_by_name["data_fim"].value, date(2026, 8, 31))
        self.assertEqual(params_by_name["updated_at"].value, fixed_ts)
        self.assertEqual(summary["total_rows"], 42)
        self.assertEqual(summary["updated_at"], fixed_ts.isoformat())

    def test_refresh_files_pdfs_download_propagates_bigquery_error(self) -> None:
        """Log and re-raise GoogleAPIError when BigQuery execution fails."""
        mock_client = MagicMock()
        mock_client.query.side_effect = GoogleAPIError("bq failure")

        with (
            patch("pipelines.rj_cvl__osinfo_mongo.utils.bq.bigquery.Client", return_value=mock_client),
            patch.object(bq_utils.logger, "error") as mock_error,
            self.assertRaises(GoogleAPIError),
        ):
            bq_utils.refresh_files_pdfs_download("2021-11-01", "2026-08-31")

        mock_error.assert_called_once()


class FlowOrchestrationTests(unittest.TestCase):
    """Tests for rj_cvl__osinfo_mongo pure flow orchestration."""

    def enter_pure_task_wrappers(self, stack: ExitStack) -> None:
        """Bind lightweight flow config/summary tasks to their underlying Python functions."""
        stack.enter_context(
            patch.object(
                flow_module,
                "resolve_run_config_task",
                side_effect=flow_module.resolve_run_config_task.fn,
            )
        )
        stack.enter_context(
            patch.object(
                flow_module,
                "summarize_batches_task",
                side_effect=flow_module.summarize_batches_task.fn,
            )
        )
        stack.enter_context(
            patch.object(
                flow_module,
                "validate_download_completion_task",
                side_effect=flow_module.validate_download_completion_task.fn,
            )
        )

    def test_flow_raises_when_both_months_none(self) -> None:
        """Fail before credential injection when both month bounds are omitted."""
        with ExitStack() as stack:
            self.enter_pure_task_wrappers(stack)
            mock_inject = stack.enter_context(patch.object(flow_module, "inject_bd_credentials_task"))
            with self.assertRaisesRegex(ValueError, "mes_inicio and mes_fim cannot both be None or empty"):
                flow_module.rj_cvl__osinfo_mongo.fn(mes_inicio=None, mes_fim=None)
        mock_inject.assert_not_called()

    def test_flow_allows_none_months_when_check_indexes_only(self) -> None:
        """Allow omitted months when running in check_indexes_only diagnostic mode."""
        with ExitStack() as stack:
            self.enter_pure_task_wrappers(stack)
            stack.enter_context(patch.object(flow_module, "inject_bd_credentials_task"))
            mock_rename = stack.enter_context(patch.object(flow_module, "rename_current_flow_run_task"))
            mock_check = stack.enter_context(patch.object(flow_module, "check_mongo_indexes_task"))
            mock_pend = stack.enter_context(patch.object(flow_module, "get_pendentes_task"))
            flow_module.rj_cvl__osinfo_mongo.fn(mes_inicio=None, mes_fim=None, check_indexes_only=True)

        mock_rename.assert_called_once_with(new_name="check_mongo_indexes")
        mock_check.assert_called_once()
        mock_pend.assert_not_called()

    def test_flow_single_month_and_range_naming(self) -> None:
        """Pass resolved month ranges and primitive config to downstream tasks."""
        with ExitStack() as stack:
            self.enter_pure_task_wrappers(stack)
            stack.enter_context(patch.object(flow_module, "inject_bd_credentials_task"))
            mock_rename = stack.enter_context(patch.object(flow_module, "rename_current_flow_run_task"))
            mock_pend = stack.enter_context(
                patch.object(flow_module, "get_pendentes_task", return_value="/tmp/p.parquet")
            )
            stack.enter_context(patch.object(flow_module, "map_filenames_to_files_ids_task", return_value={}))
            stack.enter_context(patch.object(flow_module, "dump_files_to_gcs_task", return_value=[]))
            stack.enter_context(patch.object(flow_module, "refresh_metadata_cache_task"))
            mock_dl_refresh = stack.enter_context(
                patch.object(
                    flow_module,
                    "refresh_files_pdfs_download_task",
                    return_value={"table": "t", "updated_at": "ts", "total_rows": 0},
                )
            )
            today_str = datetime.now(constants.SP_TZ).date().isoformat()
            flow_module.rj_cvl__osinfo_mongo.fn(mes_inicio="2022-08-01", mes_fim=None, bq_files_limit=None)
            mock_rename.assert_called_with(new_name="2022-08-01")
            mock_pend.assert_called_with(mes_inicio="2022-08-01", mes_fim="2022-08-01", bq_files_limit=None)
            mock_dl_refresh.assert_called_with(
                data_inicio="2021-11-01",
                data_fim=today_str,
                project_id="rj-agent-cgm-triagem-nf",
                dataset_id="brutos_osinfo_mongo",
                table_id="files_pdfs_download",
                metadata_table_id="files_pdfs_metadata",
            )

            flow_module.rj_cvl__osinfo_mongo.fn(
                mes_inicio="2022-07-01",
                mes_fim="2022-08-01",
                bq_files_limit=50,
                data_inicio_despesas="2022-01-01",
                data_fim_despesas="2026-12-31",
            )
            mock_rename.assert_called_with(new_name="2022-07-01..2022-08-01")
            mock_pend.assert_called_with(mes_inicio="2022-07-01", mes_fim="2022-08-01", bq_files_limit=50)
            mock_dl_refresh.assert_called_with(
                data_inicio="2022-01-01",
                data_fim="2026-12-31",
                project_id="rj-agent-cgm-triagem-nf",
                dataset_id="brutos_osinfo_mongo",
                table_id="files_pdfs_download",
                metadata_table_id="files_pdfs_metadata",
            )

    def test_flow_refreshes_metadata_and_download_table_even_when_zero_processed(self) -> None:
        """Refresh BigQuery metadata cache before materializing files_pdfs_download."""
        call_order: list[str] = []

        with ExitStack() as stack:
            self.enter_pure_task_wrappers(stack)
            stack.enter_context(patch.object(flow_module, "inject_bd_credentials_task"))
            stack.enter_context(patch.object(flow_module, "rename_current_flow_run_task"))
            stack.enter_context(patch.object(flow_module, "get_pendentes_task", return_value="/tmp/p.parquet"))
            stack.enter_context(patch.object(flow_module, "map_filenames_to_files_ids_task", return_value={}))
            stack.enter_context(
                patch.object(
                    flow_module,
                    "dump_files_to_gcs_task",
                    return_value=[{"processed": 0, "skipped": 2, "failed": 0}],
                )
            )
            mock_refresh = stack.enter_context(
                patch.object(
                    flow_module,
                    "refresh_metadata_cache_task",
                    side_effect=lambda **_: call_order.append("metadata"),
                )
            )
            mock_dl_refresh = stack.enter_context(
                patch.object(
                    flow_module,
                    "refresh_files_pdfs_download_task",
                    side_effect=lambda **_: call_order.append("download_table") or {"table": "t"},
                )
            )
            flow_module.rj_cvl__osinfo_mongo.fn(mes_inicio="2022-08-01", mes_fim=None)

        today_str = datetime.now(constants.SP_TZ).date().isoformat()
        mock_refresh.assert_called_once_with(
            project_id="rj-agent-cgm-triagem-nf",
            dataset_id="brutos_osinfo_mongo",
            table_id="files_pdfs_metadata",
        )
        mock_dl_refresh.assert_called_once_with(
            data_inicio="2021-11-01",
            data_fim=today_str,
            project_id="rj-agent-cgm-triagem-nf",
            dataset_id="brutos_osinfo_mongo",
            table_id="files_pdfs_download",
            metadata_table_id="files_pdfs_metadata",
        )
        self.assertEqual(call_order, ["metadata", "download_table"])

    def test_flow_raises_when_any_file_fails_after_refreshing_tables(self) -> None:
        """Update BigQuery tables first and raise RuntimeError if any batch failed."""
        call_order: list[str] = []

        with ExitStack() as stack:
            self.enter_pure_task_wrappers(stack)
            stack.enter_context(patch.object(flow_module, "inject_bd_credentials_task"))
            stack.enter_context(patch.object(flow_module, "rename_current_flow_run_task"))
            stack.enter_context(patch.object(flow_module, "get_pendentes_task", return_value="/tmp/p.parquet"))
            stack.enter_context(patch.object(flow_module, "map_filenames_to_files_ids_task", return_value={}))
            stack.enter_context(
                patch.object(
                    flow_module,
                    "dump_files_to_gcs_task",
                    return_value=[{"processed": 2, "skipped": 0, "failed": 1}],
                )
            )
            stack.enter_context(
                patch.object(
                    flow_module,
                    "refresh_metadata_cache_task",
                    side_effect=lambda **_: call_order.append("metadata"),
                )
            )
            stack.enter_context(
                patch.object(
                    flow_module,
                    "refresh_files_pdfs_download_task",
                    side_effect=lambda **_: call_order.append("download_table") or {"table": "t"},
                )
            )
            with self.assertRaisesRegex(RuntimeError, "1 failed file"):
                flow_module.rj_cvl__osinfo_mongo.fn(mes_inicio="2022-08-01", mes_fim=None)

        self.assertEqual(call_order, ["metadata", "download_table"])

    def test_flow_propagates_download_table_update_failure(self) -> None:
        """Propagate BigQuery refresh errors directly from the flow."""
        with ExitStack() as stack:
            self.enter_pure_task_wrappers(stack)
            stack.enter_context(patch.object(flow_module, "inject_bd_credentials_task"))
            stack.enter_context(patch.object(flow_module, "rename_current_flow_run_task"))
            stack.enter_context(patch.object(flow_module, "get_pendentes_task", return_value="/tmp/p.parquet"))
            stack.enter_context(patch.object(flow_module, "map_filenames_to_files_ids_task", return_value={}))
            stack.enter_context(patch.object(flow_module, "dump_files_to_gcs_task", return_value=[]))
            stack.enter_context(patch.object(flow_module, "refresh_metadata_cache_task"))
            stack.enter_context(
                patch.object(
                    flow_module,
                    "refresh_files_pdfs_download_task",
                    side_effect=RuntimeError("BQ update error"),
                )
            )
            with self.assertRaisesRegex(RuntimeError, "BQ update error"):
                flow_module.rj_cvl__osinfo_mongo.fn(mes_inicio="2022-08-01", mes_fim=None)


class SharedLoggingAndContextTests(unittest.TestCase):
    """Verify workspace shared logger and Prefect context propagation across threads."""

    def test_shared_logger_avoids_import_time_side_effect_and_logs_info(self) -> None:
        """Keep fallback logger level untouched on creation and emit INFO when invoked."""
        logger_name = "pipelines.rj_cvl__osinfo_mongo.test_shared_lazy"
        raw_logger = logging.getLogger(logger_name)
        old_level = raw_logger.level
        raw_logger.setLevel(logging.NOTSET)
        try:
            test_logger = get_logger(logger_name)
            self.assertEqual(raw_logger.level, logging.NOTSET)
            with self.assertLogs(logger_name, level="INFO") as captured:
                test_logger.info("fallback info message")
            self.assertTrue(any("fallback info message" in msg for msg in captured.output))
        finally:
            raw_logger.setLevel(old_level)

    def test_shared_logger_delegates_configuration_methods(self) -> None:
        """Forward logger configuration calls such as setLevel to the underlying logger."""
        logger_name = "pipelines.rj_cvl__osinfo_mongo.test_delegate"
        test_logger = get_logger(logger_name)
        raw_logger = logging.getLogger(logger_name)
        old_level = raw_logger.level
        try:
            test_logger.setLevel(logging.WARNING)
            self.assertEqual(raw_logger.level, logging.WARNING)
        finally:
            raw_logger.setLevel(old_level)

    def build_prefect_contexts(self) -> tuple[Any, ...]:
        """Build synthetic FlowRunContext and TaskRunContext objects for logging tests."""
        flow_id = uuid4()
        parent_task_id = uuid4()
        batch_task_id = uuid4()
        mock_client = MagicMock(spec=SyncPrefectClient)
        result_store = ResultStore()

        flow_run = FlowRun(id=flow_id, flow_id=flow_id, name="2022-08-01")
        parent_task_run = TaskRun(
            id=parent_task_id,
            flow_run_id=flow_id,
            task_key="dump_files_to_gcs_task",
            dynamic_key="0",
            name="dump_files_to_gcs_task-abc",
            state=Running(),
        )
        batch_task_run = TaskRun(
            id=batch_task_id,
            flow_run_id=flow_id,
            task_key="process_batch_task",
            dynamic_key="1",
            name="process_batch_task-def",
            state=Running(),
        )
        flow_ctx = FlowRunContext(
            flow=flow_module.rj_cvl__osinfo_mongo,
            flow_run=flow_run,
            client=mock_client,
            task_runner=ThreadPoolTaskRunner(),
            result_store=result_store,
        )
        parent_ctx = TaskRunContext(
            task=tasks_module.dump_files_to_gcs_task,
            task_run=parent_task_run,
            client=mock_client,
            parameters={},
            result_store=result_store,
        )
        batch_ctx = TaskRunContext(
            task=tasks_module.process_batch_task,
            task_run=batch_task_run,
            client=mock_client,
            parameters={},
            result_store=result_store,
        )
        return flow_id, batch_task_id, flow_ctx, parent_ctx, batch_ctx

    def test_threadpool_propagates_prefect_log_context_in_process_batch_and_dump(self) -> None:
        """Preserve Prefect FlowRunContext and TaskRunContext through thread pools."""
        flow_id, batch_task_id, flow_ctx, parent_ctx, batch_ctx = self.build_prefect_contexts()
        captured_records: list[SimpleNamespace] = []
        handler = APILogHandler()

        class CapturingHandler(logging.Handler):
            """Capture formatted records prepared for Prefect API logging."""

            def emit(self, record: logging.LogRecord) -> None:
                """Prepare and store log records emitted during the test."""
                prepared = handler.prepare(record)
                captured_records.append(SimpleNamespace(msg=record.getMessage(), prepared=prepared))

        task_logger = logging.getLogger("prefect.task_runs")
        cap_handler = CapturingHandler()
        old_level = task_logger.level
        task_logger.setLevel(logging.INFO)
        task_logger.addHandler(cap_handler)

        with tempfile.NamedTemporaryFile(prefix="pendentes_", suffix=".parquet", delete=False) as tmp:
            pendentes_path = tmp.name
        pd.DataFrame({"mes_envio": ["2022-08-01"], "filename": ["doc_teste"]}).to_parquet(pendentes_path, index=False)
        chunks_df = pd.DataFrame({"n": [0], "data": [b"%PDF-1.4"], "files_id": ["6182c360f838d6dd399b59f1"]})

        real_process_batch_fn = tasks_module.process_batch_task.fn

        def fake_process_batch_task(**kwargs: Any) -> dict[str, int]:
            """Enter child TaskRunContext and verify FlowRunContext propagation."""
            propagated_flow = FlowRunContext.get()
            self.assertIsNotNone(propagated_flow)
            if propagated_flow is not None:
                self.assertEqual(propagated_flow.flow_run.id, flow_id)
            with batch_ctx:
                return real_process_batch_fn(**kwargs)

        secret_env = {"DB_OSINFO_MONGO__DB_USERNAME": "u", "DB_OSINFO_MONGO__DB_PASSWORD": "p"}
        try:
            with ExitStack() as stack:
                stack.enter_context(flow_ctx)
                stack.enter_context(parent_ctx)
                stack.enter_context(patch.object(APILogWorker, "instance", return_value=MagicMock()))
                stack.enter_context(patch.dict(os.environ, secret_env))
                with (
                    patch.object(
                        batch_utils.mongodb,
                        "fetch_files_info",
                        return_value={
                            "6182c360f838d6dd399b59f1": {
                                "length": 8,
                                "md5": hashlib.md5(b"%PDF-1.4").hexdigest(),
                            }
                        },
                    ),
                    patch.object(tasks_module, "process_batch_task", side_effect=fake_process_batch_task),
                    patch.object(batch_utils.gcs, "list_existing_pdfs_by_month", return_value=set()),
                    patch.object(batch_utils.mongodb, "get_mongo_connection", return_value=MagicMock()),
                    patch.object(batch_utils.mongodb, "close_mongo_connection"),
                    patch.object(batch_utils.mongodb, "fetch_chunks_batch", return_value=chunks_df),
                    patch.object(batch_utils.gcs, "save_chunks_to_gcs", return_value="chunks/path"),
                    patch.object(batch_utils.gcs, "save_pdf_to_gcs", return_value="pdfs/path"),
                ):
                    stats = tasks_module.dump_files_to_gcs_task.fn(
                        pendentes_path=pendentes_path,
                        files_map={"doc_teste": ["6182c360f838d6dd399b59f1"]},
                        db_host="localhost",
                        db_port="27017",
                        db_database="OSINFO_FILES",
                        db_auth_source="OSINFO_FILES",
                        infisical_secret_path="/db-osinfo-mongo",
                        bucket_name="rj-agent-cgm-triagem-nf",
                        batch_workers=1,
                        upload_max_workers=2,
                    )
        finally:
            task_logger.removeHandler(cap_handler)
            task_logger.setLevel(old_level)
            Path(pendentes_path).unlink(missing_ok=True)

        self.assertEqual(stats[0]["processed"], 1)
        processed_logs = [r for r in captured_records if "✓ Processed: doc_teste" in r.msg]
        self.assertEqual(len(processed_logs), 1)
        self.assertEqual(str(processed_logs[0].prepared["flow_run_id"]), str(flow_id))
        self.assertEqual(str(processed_logs[0].prepared["task_run_id"]), str(batch_task_id))

    def test_upload_error_logs_include_error_details_in_message(self) -> None:
        """Include per-file exception details in both file error and batch warning logs."""
        _, _, flow_ctx, _, batch_ctx = self.build_prefect_contexts()
        messages: list[str] = []

        class MsgHandler(logging.Handler):
            """Collect formatted log messages emitted during batch upload error test."""

            def emit(self, record: logging.LogRecord) -> None:
                """Append rendered log message string."""
                messages.append(record.getMessage())

        task_logger = logging.getLogger("prefect.task_runs")
        msg_handler = MsgHandler()
        old_level = task_logger.level
        task_logger.setLevel(logging.INFO)
        task_logger.addHandler(msg_handler)

        batch_items = [{"files_id": "6182c360f838d6dd399b59f1", "filename": "doc_erro", "mes_envio": "2022-08-01"}]
        chunks_df = pd.DataFrame({"n": [0], "data": [b"%PDF-1.4"], "files_id": ["6182c360f838d6dd399b59f1"]})
        secret_env = {"DB_OSINFO_MONGO__DB_USERNAME": "u", "DB_OSINFO_MONGO__DB_PASSWORD": "p"}

        try:
            with ExitStack() as stack:
                stack.enter_context(flow_ctx)
                stack.enter_context(batch_ctx)
                stack.enter_context(patch.object(APILogWorker, "instance", return_value=MagicMock()))
                stack.enter_context(patch.dict(os.environ, secret_env))
                with (
                    patch.object(batch_utils.gcs, "list_existing_pdfs_by_month", return_value=set()),
                    patch.object(batch_utils.mongodb, "get_mongo_connection", return_value=MagicMock()),
                    patch.object(batch_utils.mongodb, "close_mongo_connection"),
                    patch.object(batch_utils.mongodb, "fetch_chunks_batch", return_value=chunks_df),
                    patch.object(batch_utils.gcs, "save_pdf_to_gcs", side_effect=RuntimeError("boom gcs")),
                ):
                    stats = tasks_module.process_batch_task.fn(
                        batch_idx=0,
                        batch_items=batch_items,
                        db_host="localhost",
                        db_port="27017",
                        db_database="OSINFO_FILES",
                        db_auth_source="OSINFO_FILES",
                        infisical_secret_path="/db-osinfo-mongo",
                        bucket_name="rj-agent-cgm-triagem-nf",
                        upload_max_workers=1,
                    )
        finally:
            task_logger.removeHandler(msg_handler)
            task_logger.setLevel(old_level)

        self.assertEqual(stats["failed"], 1)
        self.assertTrue(any("✗ Failed (upload): doc_erro" in m and "boom gcs" in m for m in messages))
        self.assertTrue(any("Batch 1 had 1 error(s): doc_erro: boom gcs" in m for m in messages))


class MongoAndGcsReliabilityTests(unittest.TestCase):
    """Tests for MongoDB pagination/retries/redaction and GCS timeouts/retries."""

    def test_mongo_connection_config_redacts_password_in_repr(self) -> None:
        """Hide MongoDB password when converting MongoConnectionConfig to repr."""
        cfg = MongoConnectionConfig("10.0.0.1", "27017", "user_x", "super_secret_pw", "OSINFO_FILES")
        self.assertNotIn("super_secret_pw", repr(cfg))
        self.assertEqual(cfg.password, "super_secret_pw")

    def test_build_mongo_config_reads_secret_env_and_optional_db_host(self) -> None:
        """Build MongoConnectionConfig from Infisical env vars and override host when present."""
        endpoint = MongoEndpoint("10.0.0.1", "27017", "OSINFO_FILES", "OSINFO_FILES", "/db-osinfo-mongo")
        env = {
            "DB_OSINFO_MONGO__DB_USERNAME": "u",
            "DB_OSINFO_MONGO__DB_PASSWORD": "p",
            "DB_OSINFO_MONGO__DB_HOST": "mongo-secret-host",
        }
        with patch.dict(os.environ, env):
            cfg = mongo_utils.build_mongo_config(endpoint)
        self.assertEqual(cfg.hostname, "mongo-secret-host")
        self.assertEqual(cfg.user, "u")
        self.assertEqual(cfg.password, "p")

    def test_get_mongo_connection_passes_credentials_without_uri_interpolation(self) -> None:
        """Pass username and password as keyword arguments so special characters never break URIs."""
        cfg = MongoConnectionConfig("10.0.0.1", "27017", "user:name", "p@ss:/#word", "OSINFO_FILES")
        mock_client = MagicMock()
        with patch.object(mongo_utils, "MongoClient", return_value=mock_client) as mock_ctor:
            client = mongo_utils.get_mongo_connection(cfg)

        self.assertIs(client, mock_client)
        mock_ctor.assert_called_once_with(
            host="10.0.0.1",
            port=27017,
            username="user:name",
            password="p@ss:/#word",
            authSource="OSINFO_FILES",
            serverSelectionTimeoutMS=5000,
        )
        mock_client.server_info.assert_called_once()

    def test_map_filenames_handles_mixed_naive_and_aware_upload_dates(self) -> None:
        """Sort newest document first even when uploadDate alternates naive, aware, and missing."""
        mock_client = MagicMock()
        collection = mock_client["OSINFO_FILES"]["FILES.files"]
        collection.find.return_value = [
            {"_id": "old_missing", "filename": "doc_1", "uploadDate": None},
            {"_id": "mid_naive", "filename": "doc_1", "uploadDate": datetime(2022, 1, 1)},
            {"_id": "new_aware", "filename": "doc_1", "uploadDate": datetime(2023, 1, 1, tzinfo=timezone.utc)},
        ]
        cfg = MongoConnectionConfig("localhost", "27017", "u", "p", "OSINFO_FILES")

        with (
            patch.object(mongo_utils, "get_mongo_connection", return_value=mock_client),
            patch.object(mongo_utils, "close_mongo_connection"),
        ):
            result = mongo_utils.map_filenames_to_files_ids(["doc_1"], cfg)

        self.assertEqual(result, {"doc_1": ["new_aware", "mid_naive", "old_missing"]})

    def test_fetch_chunks_batch_streams_with_batch_size_and_reraises_error(self) -> None:
        """Stream chunks via a single batch_size cursor without skip/sort and reraise transient errors."""
        mock_client = MagicMock()
        collection = mock_client["OSINFO_FILES"]["FILES.chunks"]
        cursor = MagicMock()
        collection.find.return_value = cursor
        cursor.batch_size.return_value = iter([{"n": 0, "data": b"%PDF-", "files_id": "fid1"}])

        df = mongo_utils.fetch_chunks_batch(mock_client, "OSINFO_FILES", ["fid1"], mongo_batch_size=10)
        self.assertEqual(len(df), 1)
        collection.find.assert_called_with(
            {"files_id": {"$in": ["fid1"]}},
            {"_id": 0, "n": 1, "data": 1, "files_id": 1},
        )
        cursor.batch_size.assert_called_with(10)
        cursor.sort.assert_not_called()
        cursor.skip.assert_not_called()

        failing_cursor = MagicMock()
        collection.find.return_value = failing_cursor
        failing_cursor.batch_size.side_effect = AutoReconnect("dropped")

        original_sleep = mongo_utils.fetch_chunks_batch.retry.sleep
        mongo_utils.fetch_chunks_batch.retry.sleep = lambda _s: None
        try:
            with self.assertRaises(AutoReconnect):
                mongo_utils.fetch_chunks_batch(mock_client, "OSINFO_FILES", ["fid1"])
        finally:
            mongo_utils.fetch_chunks_batch.retry.sleep = original_sleep

    def test_gcs_paths_timeout_retry_and_listing(self) -> None:
        """Configure GCS upload timeout, retry transient timeouts, and list monthly blobs."""
        mock_client = MagicMock()
        mock_bucket = mock_client.bucket.return_value
        mock_blob = mock_bucket.blob.return_value

        with patch.object(gcs_utils, "get_storage_client", return_value=mock_client):
            pdf_blob = gcs_utils.save_pdf_to_gcs(b"%PDF-1.4", "DOC_01", "2022-08-01", "rj-agent-cgm-triagem-nf")
            self.assertEqual(pdf_blob, "staging/brutos_osinfo_mongo/files_pdfs/mes_envio=2022-08-01/DOC_01")
            mock_blob.upload_from_string.assert_called_with(
                b"%PDF-1.4",
                content_type="application/pdf",
                timeout=constants.DEFAULT_GCS_UPLOAD_TIMEOUT,
            )

            chunks_blob = gcs_utils.save_chunks_to_gcs(
                pd.DataFrame({"n": [0], "data": [b"abc"], "files_id": ["fid1"]}),
                "fid1",
                "rj-agent-cgm-triagem-nf",
            )
            self.assertTrue(chunks_blob.startswith("staging/brutos_osinfo_mongo/chunks/files_id=fid1/"))
            self.assertTrue(chunks_blob.endswith(".parquet"))

            # Verify transient TimeoutError triggers retry and succeeds on attempt 2
            mock_blob.upload_from_string.side_effect = [TimeoutError("timed out"), None]
            original_sleep = gcs_utils.upload_blob_bytes.retry.sleep
            gcs_utils.upload_blob_bytes.retry.sleep = lambda _s: None
            try:
                gcs_utils.upload_blob_bytes(mock_blob, b"data", "application/pdf")
            finally:
                gcs_utils.upload_blob_bytes.retry.sleep = original_sleep
            self.assertEqual(mock_blob.upload_from_string.call_count, 4)

            mock_bucket.list_blobs.return_value = [
                SimpleNamespace(name="staging/brutos_osinfo_mongo/files_pdfs/mes_envio=2022-07-01/A"),
                SimpleNamespace(name="staging/brutos_osinfo_mongo/files_pdfs/mes_envio=2022-08-01/B"),
            ]
            existing = gcs_utils.list_existing_pdfs_by_month(
                ["2022-08-01", "2022-07-01", "2022-08-01"],
                "rj-agent-cgm-triagem-nf",
            )
            self.assertIn(("2022-07-01", "A"), existing)
            self.assertIn(("2022-08-01", "B"), existing)
            self.assertEqual(mock_bucket.list_blobs.call_count, 2)


class BatchAndPdfComponentsTests(unittest.TestCase):
    """Tests for PDF reconstruction, batching, memory guard, and sliding-window fault tolerance."""

    def test_chunk_by_size_respects_count_and_bytes(self) -> None:
        """Split pending items respecting max item count and max byte limit."""
        items = [
            {"files_id": "1", "length": 60_000_000},
            {"files_id": "2", "length": 60_000_000},
            {"files_id": "3", "length": 250_000_000},
            {"files_id": "4", "length": 10_000_000},
            {"files_id": "5", "length": 10_000_000},
        ]
        batches = pdf_utils.chunk_by_size(items, max_items=2, max_bytes=100_000_000, default_bytes=2_000_000)
        self.assertEqual([[i["files_id"] for i in b] for b in batches], [["1"], ["2"], ["3"], ["4", "5"]])

    def test_reconstruct_pdf_bytes_validates_chunks_length_and_md5(self) -> None:
        """Reject empty chunks, index gaps, duplicates, length mismatches, and MD5 mismatches."""
        chunks_df = pd.DataFrame({"n": [2, 0, 1], "data": [b"%%EOF", b"%PDF-1.4\n", b"body\n"]})
        expected_bytes = b"%PDF-1.4\nbody\n%%EOF"
        expected_md5 = hashlib.md5(expected_bytes).hexdigest()

        self.assertEqual(
            pdf_utils.reconstruct_pdf_bytes(
                chunks_df,
                expected_length=len(expected_bytes),
                expected_md5=expected_md5.upper(),
            ),
            expected_bytes,
        )

        with self.assertRaises(ValueError):
            pdf_utils.reconstruct_pdf_bytes(pd.DataFrame(columns=["n", "data"]))
        with self.assertRaises(ValueError):
            pdf_utils.reconstruct_pdf_bytes(pd.DataFrame({"n": [0, 2], "data": [b"a", b"c"]}))
        with self.assertRaises(ValueError):
            pdf_utils.reconstruct_pdf_bytes(pd.DataFrame({"n": [0, 0, 1], "data": [b"a", b"a", b"b"]}))
        with self.assertRaises(ValueError):
            pdf_utils.reconstruct_pdf_bytes(chunks_df, expected_length=len(expected_bytes) + 1)
        with self.assertRaises(ValueError):
            pdf_utils.reconstruct_pdf_bytes(chunks_df, expected_md5="0" * 32)

    def test_process_batch_rejects_corrupted_pdf_before_gcs_upload(self) -> None:
        """Abort corrupted PDF before calling GCS upload and count it as failed."""
        mongo_cfg = MongoConnectionConfig("localhost", "27017", "u", "p", "OSINFO_FILES")
        batch_items = [
            {
                "files_id": "fid_bad",
                "filename": "doc_truncado",
                "mes_envio": "2022-08-01",
                "length": 100,
                "md5": "0" * 32,
            }
        ]
        bad_chunks = pd.DataFrame({"n": [0, 2], "data": [b"%PDF-", b"%%EOF"], "files_id": ["fid_bad", "fid_bad"]})
        with (
            patch.object(batch_utils.mongodb, "get_mongo_connection", return_value=MagicMock()),
            patch.object(batch_utils.mongodb, "close_mongo_connection"),
            patch.object(batch_utils.mongodb, "fetch_chunks_batch", return_value=bad_chunks),
            patch.object(batch_utils.gcs, "save_pdf_to_gcs") as mock_save_pdf,
        ):
            stats = batch_utils.process_batch(
                BatchProcessConfig(
                    batch_idx=0,
                    batch_items=batch_items,
                    mongo_config=mongo_cfg,
                    gcs_destination=GcsDestination("rj-agent-cgm-triagem-nf"),
                    upload_max_workers=1,
                    skip_gcs_check=True,
                )
            )

        self.assertEqual(stats["processed"], 0)
        self.assertEqual(stats["failed"], 1)
        mock_save_pdf.assert_not_called()

    def test_byte_budget_and_lazy_singleton(self) -> None:
        """Acquire/release memory budget using public attributes and lazy lru_cache factory."""
        budget = memory_utils.ByteBudget(100)
        budget.acquire(500)
        budget.release(500)
        self.assertEqual(budget.used, 0)
        self.assertIs(memory_utils.get_upload_budget(), memory_utils.get_upload_budget())

    def test_dump_and_process_batch_mixed_outcomes_and_cleanup(self) -> None:
        """Verify end-to-end filtering, mixed outcomes, and temp Parquet cleanup."""
        with tempfile.NamedTemporaryFile(prefix="pendentes_mix_", suffix=".parquet", delete=False) as tmp:
            pendentes_path = tmp.name

        pd.DataFrame(
            {
                "mes_envio": ["2022-08-01", "2022-08-01", "2022-08-01", "2022-08-01", "2022-08-01"],
                "filename": ["missing_id", "too_big", "already_gcs", "no_chunks", "ok_pdf"],
            }
        ).to_parquet(pendentes_path, index=False)

        files_map = {
            "too_big": ["fid_big"],
            "already_gcs": ["fid_skip"],
            "no_chunks": ["fid_no_chunks"],
            "ok_pdf": ["fid_ok_new", "fid_ok_old"],
        }
        files_info = {
            "fid_big": {"length": 150_000_000, "md5": "m1"},
            "fid_skip": {"length": 1_000_000, "md5": "m2"},
            "fid_no_chunks": {"length": 1_000_000, "md5": "m3"},
            "fid_ok_new": {"length": 8, "md5": hashlib.md5(b"%PDF-1.4").hexdigest()},
        }
        chunks_df = pd.DataFrame({"n": [0, 1], "data": [b"%PDF-", b"1.4"], "files_id": ["fid_ok_new", "fid_ok_new"]})
        mongo_cfg = MongoConnectionConfig("localhost", "27017", "u", "p", "OSINFO_FILES")
        uploaded_pdfs: list[tuple[str, bytes, str]] = []

        def fake_save_pdf(pdf_bytes: bytes, filename: str, mes_envio: str, *_args: object) -> str:
            """Record uploaded PDF metadata."""
            uploaded_pdfs.append((filename, pdf_bytes, mes_envio))
            return f"files_pdfs/mes_envio={mes_envio}/{filename}"

        with (
            patch.object(batch_utils.mongodb, "fetch_files_info", return_value=files_info),
            patch.object(batch_utils.gcs, "list_existing_pdfs_by_month", return_value={("2022-08-01", "already_gcs")}),
            patch.object(batch_utils.mongodb, "get_mongo_connection", return_value=MagicMock()),
            patch.object(batch_utils.mongodb, "close_mongo_connection"),
            patch.object(
                batch_utils.mongodb,
                "fetch_chunks_batch",
                side_effect=lambda _c, _db, fids: chunks_df[chunks_df["files_id"].isin(fids)],
            ) as mock_fetch_chunks,
            patch.object(batch_utils.gcs, "save_chunks_to_gcs", return_value="chunks/p.parquet") as mock_save_chunks,
            patch.object(batch_utils.gcs, "save_pdf_to_gcs", side_effect=fake_save_pdf),
        ):
            all_stats = batch_utils.dump_files_to_gcs(
                DumpFilesConfig(
                    pendentes_path=pendentes_path,
                    files_map=files_map,
                    mongo_config=mongo_cfg,
                    gcs_destination=GcsDestination("rj-agent-cgm-triagem-nf"),
                    files_id_batch_size=1,
                    batch_workers=1,
                    upload_max_workers=2,
                    max_file_size_mb=100,
                    max_batch_mb=200,
                    save_chunks=False,
                    cleanup_pendentes=True,
                )
            )

        self.assertFalse(Path(pendentes_path).exists())
        self.assertEqual(len(all_stats), 2)
        self.assertEqual(sum(s["processed"] for s in all_stats), 1)
        self.assertEqual(sum(s["failed"] for s in all_stats), 1)
        self.assertEqual(uploaded_pdfs, [("ok_pdf", b"%PDF-1.4", "2022-08-01")])
        mock_save_chunks.assert_not_called()
        fetched_ids = {call.args[2][0] for call in mock_fetch_chunks.call_args_list}
        self.assertEqual(fetched_ids, {"fid_no_chunks", "fid_ok_new"})

    def test_execute_sliding_window_isolates_unhandled_batch_exception(self) -> None:
        """Convert unhandled worker future exceptions into failed batch stats without halting siblings."""
        batches = [[{"files_id": "1"}, {"files_id": "2"}], [{"files_id": "3"}]]

        def unreliable_runner(batch_idx: int, batch_items: list[dict[str, Any]]) -> dict[str, int]:
            """Raise on batch 0 and succeed on batch 1."""
            if batch_idx == 0:
                raise RuntimeError("unexpected batch crash")
            return {"batch_idx": batch_idx, "total": len(batch_items), "processed": 1, "skipped": 0, "failed": 0}

        stats = batch_utils.execute_sliding_window(batches, batch_workers=2, runner=unreliable_runner)
        by_idx = {s["batch_idx"]: s for s in stats}
        self.assertEqual(by_idx[0], {"batch_idx": 0, "total": 2, "processed": 0, "skipped": 0, "failed": 2})
        self.assertEqual(by_idx[1]["processed"], 1)

    def test_process_batch_logs_filenames_when_all_chunks_empty(self) -> None:
        """Log missing-chunk filenames when MongoDB returns an empty chunk set."""
        mongo_cfg = MongoConnectionConfig("localhost", "27017", "u", "p", "OSINFO_FILES")
        batch_items = [
            {"files_id": "fid_1", "filename": "doc_sem_chunk_1", "mes_envio": "2022-08-01"},
            {"files_id": "fid_2", "filename": "doc_sem_chunk_2", "mes_envio": "2022-08-01"},
        ]
        empty_chunks = pd.DataFrame(columns=["n", "data", "files_id"])
        with (
            patch.object(batch_utils.mongodb, "get_mongo_connection", return_value=MagicMock()),
            patch.object(batch_utils.mongodb, "close_mongo_connection"),
            patch.object(batch_utils.mongodb, "fetch_chunks_batch", return_value=empty_chunks),
            self.assertLogs("pipelines.rj_cvl__osinfo_mongo.utils.batch", level="WARNING") as captured,
        ):
            stats = batch_utils.process_batch(
                BatchProcessConfig(
                    batch_idx=0,
                    batch_items=batch_items,
                    mongo_config=mongo_cfg,
                    gcs_destination=GcsDestination("rj-agent-cgm-triagem-nf"),
                    skip_gcs_check=True,
                )
            )
        self.assertEqual(stats["failed"], 2)
        self.assertTrue(any("doc_sem_chunk_1" in m and "doc_sem_chunk_2" in m for m in captured.output))


if __name__ == "__main__":
    unittest.main()
