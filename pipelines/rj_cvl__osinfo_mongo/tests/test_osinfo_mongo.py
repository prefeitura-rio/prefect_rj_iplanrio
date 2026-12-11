"""Unit tests for rj_cvl__osinfo_mongo month-range filtering and batch logging."""

import hashlib
import logging
import sys
import types
import unittest
from contextlib import ExitStack
from datetime import date, datetime, timezone
from types import SimpleNamespace
from unittest.mock import MagicMock, patch
from uuid import uuid4
from zoneinfo import ZoneInfo

import pandas as pd
from google.api_core.exceptions import GoogleAPIError

try:
    import bson  # noqa: F401
    import pymongo  # noqa: F401
except ModuleNotFoundError:
    # Root .venv omits pymongo==3.13.0 due to workspace conflict with rj_iplanrio__taxirio.
    bson_stub = types.ModuleType("bson")
    bson_stub.ObjectId = lambda x=None: x  # type: ignore[attr-defined]
    pymongo_stub = types.ModuleType("pymongo")
    pymongo_stub.MongoClient = MagicMock()  # type: ignore[attr-defined]
    pymongo_errors_stub = types.ModuleType("pymongo.errors")
    pymongo_errors_stub.AutoReconnect = type("AutoReconnect", (Exception,), {})  # type: ignore[attr-defined]
    pymongo_errors_stub.NetworkTimeout = type("NetworkTimeout", (Exception,), {})  # type: ignore[attr-defined]
    sys.modules["bson"] = bson_stub
    sys.modules["pymongo"] = pymongo_stub
    sys.modules["pymongo.errors"] = pymongo_errors_stub

from prefect.client.orchestration import SyncPrefectClient
from prefect.client.schemas.objects import FlowRun, TaskRun
from prefect.context import FlowRunContext, TaskRunContext
from prefect.logging.handlers import APILogHandler, APILogWorker
from prefect.results import ResultStore
from prefect.states import Running
from prefect.task_runners import ConcurrentTaskRunner

from pipelines.rj_cvl__osinfo_mongo import flow as flow_module
from pipelines.rj_cvl__osinfo_mongo import tasks as tasks_module
from pipelines.rj_cvl__osinfo_mongo.utils import bigquery as bq_utils
from pipelines.rj_cvl__osinfo_mongo.utils import gcs as gcs_utils
from pipelines.rj_cvl__osinfo_mongo.utils import memory as memory_utils
from pipelines.rj_cvl__osinfo_mongo.utils import mongodb as mongo_utils
from pipelines.rj_cvl__osinfo_mongo.utils import pdf as pdf_utils
from pipelines.rj_cvl__osinfo_mongo.utils.log import get_logger
from pipelines.rj_cvl__osinfo_mongo.utils.mongodb import MongoConnectionConfig

SP_TZ = ZoneInfo("America/Sao_Paulo")


class MonthRangeValidationTests(unittest.TestCase):
    """Tests for validate_month_range and get_pendentes."""

    def test_both_none_raises_value_error(self) -> None:
        with self.assertRaises(ValueError):
            bq_utils.validate_month_range(None, None)

    def test_both_empty_raises_value_error(self) -> None:
        with self.assertRaises(ValueError):
            bq_utils.validate_month_range("", "   ")

    def test_only_mes_fim_raises_value_error(self) -> None:
        with self.assertRaises(ValueError):
            bq_utils.validate_month_range(None, "2022-08-01")

    def test_single_month_with_only_mes_inicio(self) -> None:
        self.assertEqual(
            bq_utils.validate_month_range("2022-08-01", None),
            ("2022-08-01", "2022-08-01"),
        )
        self.assertEqual(
            bq_utils.validate_month_range(" 2022-08-01 ", ""),
            ("2022-08-01", "2022-08-01"),
        )

    def test_valid_range(self) -> None:
        self.assertEqual(
            bq_utils.validate_month_range("2022-07-01", "2022-08-01"),
            ("2022-07-01", "2022-08-01"),
        )

    def test_inverted_range_raises_value_error(self) -> None:
        with self.assertRaises(ValueError):
            bq_utils.validate_month_range("2022-09-01", "2022-08-01")

    def test_invalid_formats_raise_value_error(self) -> None:
        for bad_value in ("2022-08", "20220801", "2022-13-01", "2022-08-01'; DROP TABLE x;--"):
            with self.subTest(bad_value=bad_value), self.assertRaises(ValueError):
                bq_utils.validate_month_range(bad_value, None)

    def test_non_string_raises_type_error(self) -> None:
        with self.assertRaises(TypeError):
            bq_utils.validate_month_range(20220801, None)  # type: ignore[arg-type]
        with self.assertRaises(TypeError):
            bq_utils.validate_month_range("2022-08-01", 20220901)  # type: ignore[arg-type]

    def test_get_pendentes_sql_and_month_count(self) -> None:
        captured_queries: list[str] = []
        fake_df = pd.DataFrame({"mes_envio": ["2021-11-01"], "filename": ["doc1"]})

        mock_client = MagicMock()

        def fake_query(sql: str) -> MagicMock:
            captured_queries.append(sql)
            job = MagicMock()
            job.result.return_value.to_dataframe.return_value = fake_df
            return job

        mock_client.query.side_effect = fake_query

        with (
            patch("pipelines.rj_cvl__osinfo_mongo.utils.bigquery.bigquery.Client", return_value=mock_client),
            patch.object(bq_utils.logger, "info") as mock_info,
        ):
            df = bq_utils.get_pendentes("2021-11-01", "2022-02-01", bq_files_limit=100)

        self.assertEqual(len(df), 1)
        sql = captured_queries[0]
        self.assertIn("DATE(d.mes_envio) BETWEEN DATE('2021-11-01') AND DATE('2022-02-01')", sql)
        self.assertIn("LIMIT 100", sql)
        self.assertNotIn("<=", sql)
        self.assertNotIn("=>", sql)
        self.assertNotIn("$", sql)
        mock_info.assert_called_once()
        self.assertEqual(mock_info.call_args.kwargs["extra"]["meses_count"], 4)

    def test_get_pendentes_invalid_limit_raises(self) -> None:
        with self.assertRaises(ValueError):
            bq_utils.get_pendentes("2022-08-01", None, bq_files_limit=0)
        with self.assertRaises(TypeError):
            bq_utils.get_pendentes("2022-08-01", None, bq_files_limit=True)

    def test_resolve_despesas_date_range_defaults_to_today(self) -> None:
        today_str = datetime.now(SP_TZ).date().isoformat()
        self.assertEqual(
            bq_utils.resolve_despesas_date_range(),
            ("2021-11-01", today_str),
        )
        self.assertEqual(
            bq_utils.resolve_despesas_date_range(
                data_inicio="2022-01-15",
                data_fim="2022-09-10",
            ),
            ("2022-01-15", "2022-09-10"),
        )

    def test_resolve_despesas_date_range_inverted_raises(self) -> None:
        with self.assertRaises(ValueError):
            bq_utils.resolve_despesas_date_range(data_inicio="2022-09-01", data_fim="2022-08-31")

    def test_refresh_files_pdfs_download_uses_write_truncate_and_single_timestamp(self) -> None:
        captured: dict = {}
        mock_client = MagicMock()

        def fake_query(sql: str, job_config: object = None) -> MagicMock:
            captured["sql"] = sql
            captured["job_config"] = job_config
            job = MagicMock()
            job.result.return_value = SimpleNamespace(total_rows=42)
            return job

        mock_client.query.side_effect = fake_query
        fixed_ts = datetime(2026, 12, 7, 21, 0, 0, tzinfo=timezone.utc)

        with patch("pipelines.rj_cvl__osinfo_mongo.utils.bigquery.bigquery.Client", return_value=mock_client):
            summary = bq_utils.refresh_files_pdfs_download(
                data_inicio="2021-11-01",
                data_fim="2026-08-31",
                updated_at=fixed_ts,
            )

        sql = captured["sql"]
        job_config = captured["job_config"]
        self.assertIn("data_envio BETWEEN @data_inicio AND @data_fim", sql)
        self.assertIn("@updated_at AS updated_at", sql)
        self.assertIn("`rj-agent-cgm-triagem-nf.brutos_osinfo_mongo.files_pdfs_metadata`", sql)
        self.assertEqual(
            str(job_config.destination),
            "rj-agent-cgm-triagem-nf.brutos_osinfo_mongo.files_pdfs_download",
        )
        self.assertEqual(job_config.write_disposition, "WRITE_TRUNCATE")
        params_by_name = {p.name: p for p in job_config.query_parameters}
        self.assertEqual(params_by_name["data_inicio"].value, date(2021, 11, 1))
        self.assertEqual(params_by_name["data_fim"].value, date(2026, 8, 31))
        self.assertEqual(params_by_name["updated_at"].value, fixed_ts)
        self.assertEqual(summary["total_rows"], 42)
        self.assertEqual(summary["updated_at"], fixed_ts.isoformat())

    def test_refresh_files_pdfs_download_propagates_bigquery_error(self) -> None:
        mock_client = MagicMock()
        mock_client.query.side_effect = GoogleAPIError("bq failure")

        with (
            patch("pipelines.rj_cvl__osinfo_mongo.utils.bigquery.bigquery.Client", return_value=mock_client),
            patch.object(bq_utils.logger, "error") as mock_error,
            self.assertRaises(GoogleAPIError),
        ):
            bq_utils.refresh_files_pdfs_download("2021-11-01", "2026-08-31")

        mock_error.assert_called_once()


class FlowOrchestrationTests(unittest.TestCase):
    """Tests for rj_cvl__osinfo_mongo flow argument validation and orchestration."""

    def test_flow_raises_when_both_months_none(self) -> None:
        with (
            patch.object(flow_module, "inject_bd_credentials_task") as mock_inject,
            self.assertRaises(ValueError),
        ):
            flow_module.rj_cvl__osinfo_mongo.fn(mes_inicio=None, mes_fim=None)
        mock_inject.assert_not_called()

    def test_flow_allows_none_months_when_check_indexes_only(self) -> None:
        with (
            patch.object(flow_module, "inject_bd_credentials_task"),
            patch.object(
                flow_module,
                "get_database_username_and_password_from_secret_task",
                return_value={"DB_USERNAME": "u", "DB_PASSWORD": "p"},
            ),
            patch.object(flow_module, "rename_current_flow_run_task") as mock_rename,
            patch.object(flow_module, "check_mongo_indexes_task") as mock_check,
            patch.object(flow_module, "get_pendentes_task") as mock_pend,
        ):
            flow_module.rj_cvl__osinfo_mongo.fn(mes_inicio=None, mes_fim=None, check_indexes_only=True)

        mock_rename.assert_called_once_with(new_name="check_mongo_indexes")
        mock_check.assert_called_once()
        mock_pend.assert_not_called()

    def test_flow_single_month_and_range_naming(self) -> None:
        empty_df = pd.DataFrame(columns=["mes_envio", "filename"])
        with (
            patch.object(flow_module, "inject_bd_credentials_task"),
            patch.object(
                flow_module,
                "get_database_username_and_password_from_secret_task",
                return_value={"DB_USERNAME": "u", "DB_PASSWORD": "p"},
            ),
            patch.object(flow_module, "rename_current_flow_run_task") as mock_rename,
            patch.object(flow_module, "get_pendentes_task", return_value=empty_df) as mock_pend,
            patch.object(flow_module, "map_filenames_to_files_ids_task", return_value={}),
            patch.object(flow_module, "dump_files_to_gcs_task", return_value=[]),
            patch.object(flow_module, "refresh_metadata_cache_task"),
            patch.object(flow_module, "refresh_files_pdfs_download_task") as mock_dl_refresh,
        ):
            today_str = datetime.now(SP_TZ).date().isoformat()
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
        empty_df = pd.DataFrame(columns=["mes_envio", "filename"])
        call_order: list[str] = []

        with (
            patch.object(flow_module, "inject_bd_credentials_task"),
            patch.object(
                flow_module,
                "get_database_username_and_password_from_secret_task",
                return_value={"DB_USERNAME": "u", "DB_PASSWORD": "p"},
            ),
            patch.object(flow_module, "rename_current_flow_run_task"),
            patch.object(flow_module, "get_pendentes_task", return_value=empty_df),
            patch.object(flow_module, "map_filenames_to_files_ids_task", return_value={}),
            patch.object(
                flow_module,
                "dump_files_to_gcs_task",
                return_value=[{"processed": 0, "skipped": 2, "failed": 0}],
            ),
            patch.object(
                flow_module,
                "refresh_metadata_cache_task",
                side_effect=lambda **kwargs: call_order.append("metadata"),
            ) as mock_refresh,
            patch.object(
                flow_module,
                "refresh_files_pdfs_download_task",
                side_effect=lambda **kwargs: call_order.append("download_table"),
            ) as mock_dl_refresh,
        ):
            flow_module.rj_cvl__osinfo_mongo.fn(mes_inicio="2022-08-01", mes_fim=None)

        today_str = datetime.now(SP_TZ).date().isoformat()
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
        empty_df = pd.DataFrame(columns=["mes_envio", "filename"])
        call_order: list[str] = []

        with (
            patch.object(flow_module, "inject_bd_credentials_task"),
            patch.object(
                flow_module,
                "get_database_username_and_password_from_secret_task",
                return_value={"DB_USERNAME": "u", "DB_PASSWORD": "p"},
            ),
            patch.object(flow_module, "rename_current_flow_run_task"),
            patch.object(flow_module, "get_pendentes_task", return_value=empty_df),
            patch.object(flow_module, "map_filenames_to_files_ids_task", return_value={}),
            patch.object(
                flow_module,
                "dump_files_to_gcs_task",
                return_value=[{"processed": 2, "skipped": 0, "failed": 1}],
            ),
            patch.object(
                flow_module,
                "refresh_metadata_cache_task",
                side_effect=lambda **kwargs: call_order.append("metadata"),
            ),
            patch.object(
                flow_module,
                "refresh_files_pdfs_download_task",
                side_effect=lambda **kwargs: call_order.append("download_table"),
            ),
            self.assertRaises(RuntimeError),
        ):
            flow_module.rj_cvl__osinfo_mongo.fn(mes_inicio="2022-08-01", mes_fim=None)

        self.assertEqual(call_order, ["metadata", "download_table"])

    def test_flow_propagates_download_table_update_failure(self) -> None:
        empty_df = pd.DataFrame(columns=["mes_envio", "filename"])
        with (
            patch.object(flow_module, "inject_bd_credentials_task"),
            patch.object(
                flow_module,
                "get_database_username_and_password_from_secret_task",
                return_value={"DB_USERNAME": "u", "DB_PASSWORD": "p"},
            ),
            patch.object(flow_module, "rename_current_flow_run_task"),
            patch.object(flow_module, "get_pendentes_task", return_value=empty_df),
            patch.object(flow_module, "map_filenames_to_files_ids_task", return_value={}),
            patch.object(flow_module, "dump_files_to_gcs_task", return_value=[]),
            patch.object(flow_module, "refresh_metadata_cache_task"),
            patch.object(
                flow_module,
                "refresh_files_pdfs_download_task",
                side_effect=RuntimeError("BQ update error"),
            ),
            self.assertRaises(RuntimeError),
        ):
            flow_module.rj_cvl__osinfo_mongo.fn(mes_inicio="2022-08-01", mes_fim=None)


class BatchLoggingContextTests(unittest.TestCase):
    """Verify Prefect context and INFO logs survive ThreadPoolExecutor pools."""

    def test_fallback_logger_keeps_info_level(self) -> None:
        test_logger = get_logger("pipelines.rj_cvl__osinfo_mongo.test_fallback")
        with self.assertLogs("pipelines.rj_cvl__osinfo_mongo.test_fallback", level="INFO") as captured:
            test_logger.info("fallback info message")
        self.assertTrue(any("fallback info message" in msg for msg in captured.output))

    def build_prefect_contexts(self) -> tuple:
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
            task_runner=ConcurrentTaskRunner(),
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
        flow_id, batch_task_id, flow_ctx, parent_ctx, batch_ctx = self.build_prefect_contexts()
        captured_records: list[SimpleNamespace] = []
        handler = APILogHandler()

        class CapturingHandler(logging.Handler):
            def emit(self, record: logging.LogRecord) -> None:
                # Verify APILogHandler.prepare accepts the record with non-null flow_run_id/task_run_id.
                prepared = handler.prepare(record)
                captured_records.append(SimpleNamespace(msg=record.getMessage(), prepared=prepared))

        task_logger = logging.getLogger("prefect.task_runs")
        cap_handler = CapturingHandler()
        old_level = task_logger.level
        task_logger.setLevel(logging.INFO)
        task_logger.addHandler(cap_handler)

        mongo_cfg = MongoConnectionConfig(
            hostname="localhost",
            port="27017",
            user="u",
            password="p",
            database="OSINFO_FILES",
        )
        pendentes_df = pd.DataFrame({"mes_envio": ["2022-08-01"], "filename": ["doc_teste"]})
        chunks_df = pd.DataFrame({"n": [0], "data": [b"%PDF-1.4"], "files_id": ["6182c360f838d6dd399b59f1"]})

        real_process_batch_fn = tasks_module.process_batch_task.fn

        def fake_process_batch_fn(
            batch_idx: int,
            batch_items: list[dict],
            mongo_config: MongoConnectionConfig,
            bucket_name: str,
            base_path: str = "staging/brutos_osinfo_mongo",
            upload_max_workers: int = 50,
            save_chunks: bool = False,
            skip_gcs_check: bool = False,
        ) -> dict[str, int]:
            # Enter a child TaskRunContext while verifying FlowRunContext was propagated from ThreadPoolExecutor.
            propagated_flow = FlowRunContext.get()
            self.assertIsNotNone(propagated_flow)
            self.assertEqual(propagated_flow.flow_run.id, flow_id)
            with batch_ctx:
                return real_process_batch_fn(
                    batch_idx,
                    batch_items,
                    mongo_config,
                    bucket_name,
                    base_path,
                    upload_max_workers,
                    save_chunks,
                    skip_gcs_check,
                )

        try:
            with ExitStack() as stack:
                stack.enter_context(flow_ctx)
                stack.enter_context(parent_ctx)
                stack.enter_context(patch.object(APILogWorker, "instance", return_value=MagicMock()))
                with (
                    patch.object(
                        tasks_module.mongodb,
                        "fetch_files_info",
                        return_value={
                            "6182c360f838d6dd399b59f1": {
                                "length": 8,
                                "md5": hashlib.md5(b"%PDF-1.4").hexdigest(),
                            }
                        },
                    ),
                    patch.object(tasks_module, "process_batch_task", side_effect=fake_process_batch_fn),
                    patch.object(tasks_module.gcs, "list_existing_pdfs_by_month", return_value=set()),
                    patch.object(tasks_module.mongodb, "get_mongo_connection", return_value=MagicMock()),
                    patch.object(tasks_module.mongodb, "close_mongo_connection"),
                    patch.object(tasks_module.mongodb, "fetch_chunks_batch", return_value=chunks_df),
                    patch.object(tasks_module.gcs, "save_chunks_to_gcs", return_value="chunks/path"),
                    patch.object(tasks_module.gcs, "save_pdf_to_gcs", return_value="pdfs/path"),
                ):
                    stats = tasks_module.dump_files_to_gcs_task.fn(
                        pendentes=pendentes_df,
                        files_map={"doc_teste": ["6182c360f838d6dd399b59f1"]},
                        mongo_config=mongo_cfg,
                        bucket_name="rj-agent-cgm-triagem-nf",
                        batch_workers=1,
                        upload_max_workers=2,
                    )
        finally:
            task_logger.removeHandler(cap_handler)
            task_logger.setLevel(old_level)

        self.assertEqual(stats[0]["processed"], 1)
        processed_logs = [r for r in captured_records if "✓ Processed: doc_teste" in r.msg]
        self.assertEqual(len(processed_logs), 1)
        self.assertEqual(str(processed_logs[0].prepared["flow_run_id"]), str(flow_id))
        self.assertEqual(str(processed_logs[0].prepared["task_run_id"]), str(batch_task_id))

    def test_upload_error_logs_include_error_details_in_message(self) -> None:
        _, _, flow_ctx, _, batch_ctx = self.build_prefect_contexts()
        messages: list[str] = []

        class MsgHandler(logging.Handler):
            def emit(self, record: logging.LogRecord) -> None:
                messages.append(record.getMessage())

        task_logger = logging.getLogger("prefect.task_runs")
        msg_handler = MsgHandler()
        old_level = task_logger.level
        task_logger.setLevel(logging.INFO)
        task_logger.addHandler(msg_handler)

        mongo_cfg = MongoConnectionConfig(
            hostname="localhost",
            port="27017",
            user="u",
            password="p",
            database="OSINFO_FILES",
        )
        batch_items = [{"files_id": "6182c360f838d6dd399b59f1", "filename": "doc_erro", "mes_envio": "2022-08-01"}]
        chunks_df = pd.DataFrame({"n": [0], "data": [b"%PDF-1.4"], "files_id": ["6182c360f838d6dd399b59f1"]})

        try:
            with ExitStack() as stack:
                stack.enter_context(flow_ctx)
                stack.enter_context(batch_ctx)
                stack.enter_context(patch.object(APILogWorker, "instance", return_value=MagicMock()))
                with (
                    patch.object(tasks_module.gcs, "list_existing_pdfs_by_month", return_value=set()),
                    patch.object(tasks_module.mongodb, "get_mongo_connection", return_value=MagicMock()),
                    patch.object(tasks_module.mongodb, "close_mongo_connection"),
                    patch.object(tasks_module.mongodb, "fetch_chunks_batch", return_value=chunks_df),
                    patch.object(tasks_module.gcs, "save_pdf_to_gcs", side_effect=RuntimeError("boom gcs")),
                ):
                    stats = tasks_module.process_batch_task.fn(
                        0,
                        batch_items,
                        mongo_cfg,
                        "rj-agent-cgm-triagem-nf",
                        upload_max_workers=1,
                    )
        finally:
            task_logger.removeHandler(msg_handler)
            task_logger.setLevel(old_level)

        self.assertEqual(stats["failed"], 1)
        self.assertTrue(any("✗ Failed (upload): doc_erro" in m and "boom gcs" in m for m in messages))
        self.assertTrue(any("Batch 1 had 1 error(s): doc_erro: boom gcs" in m for m in messages))


class DownloadPipelineComponentsTests(unittest.TestCase):
    """Tests for PDF reconstruction, batching, GCS paths, memory guard, and download flow."""

    def test_chunk_by_size_respects_count_and_bytes(self) -> None:
        items = [
            {"files_id": "1", "length": 60_000_000},
            {"files_id": "2", "length": 60_000_000},
            {"files_id": "3", "length": 250_000_000},  # bigger than max_bytes: gets own batch
            {"files_id": "4", "length": 10_000_000},
            {"files_id": "5", "length": 10_000_000},
        ]
        batches = pdf_utils.chunk_by_size(items, max_items=2, max_bytes=100_000_000, default_bytes=2_000_000)
        self.assertEqual([[i["files_id"] for i in b] for b in batches], [["1"], ["2"], ["3"], ["4", "5"]])

    def test_reconstruct_pdf_bytes_validates_chunks_length_and_md5(self) -> None:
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

        # Missing chunk index (gap)
        with self.assertRaises(ValueError):
            pdf_utils.reconstruct_pdf_bytes(pd.DataFrame({"n": [0, 2], "data": [b"a", b"c"]}))

        # Duplicate chunk index
        with self.assertRaises(ValueError):
            pdf_utils.reconstruct_pdf_bytes(pd.DataFrame({"n": [0, 0, 1], "data": [b"a", b"a", b"b"]}))

        # Length mismatch
        with self.assertRaises(ValueError):
            pdf_utils.reconstruct_pdf_bytes(chunks_df, expected_length=len(expected_bytes) + 1)

        # MD5 mismatch
        with self.assertRaises(ValueError):
            pdf_utils.reconstruct_pdf_bytes(chunks_df, expected_md5="0" * 32)

    def test_process_batch_rejects_corrupted_pdf_before_gcs_upload(self) -> None:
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
            patch.object(tasks_module.mongodb, "get_mongo_connection", return_value=MagicMock()),
            patch.object(tasks_module.mongodb, "close_mongo_connection"),
            patch.object(tasks_module.mongodb, "fetch_chunks_batch", return_value=bad_chunks),
            patch.object(tasks_module.gcs, "save_pdf_to_gcs") as mock_save_pdf,
        ):
            stats = tasks_module.process_batch_task.fn(
                0,
                batch_items,
                mongo_cfg,
                "rj-agent-cgm-triagem-nf",
                upload_max_workers=1,
                skip_gcs_check=True,
            )

        self.assertEqual(stats["processed"], 0)
        self.assertEqual(stats["failed"], 1)
        mock_save_pdf.assert_not_called()

    def test_get_mongo_connection_passes_credentials_without_uri_interpolation(self) -> None:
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

    def test_gcs_paths_and_listing(self) -> None:
        mock_client = MagicMock()
        mock_bucket = mock_client.bucket.return_value
        mock_blob = mock_bucket.blob.return_value

        with patch.object(gcs_utils, "get_storage_client", return_value=mock_client):
            pdf_blob = gcs_utils.save_pdf_to_gcs(
                b"%PDF-1.4", "DOC_01", "2022-08-01", "rj-agent-cgm-triagem-nf"
            )
            self.assertEqual(pdf_blob, "staging/brutos_osinfo_mongo/files_pdfs/mes_envio=2022-08-01/DOC_01")
            mock_blob.upload_from_string.assert_called_with(b"%PDF-1.4", content_type="application/pdf")

            chunks_blob = gcs_utils.save_chunks_to_gcs(
                pd.DataFrame({"n": [0], "data": [b"abc"], "files_id": ["fid1"]}),
                "fid1",
                "rj-agent-cgm-triagem-nf",
            )
            self.assertTrue(chunks_blob.startswith("staging/brutos_osinfo_mongo/chunks/files_id=fid1/"))
            self.assertTrue(chunks_blob.endswith(".parquet"))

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

    def test_byte_budget_allows_oversized_item_alone(self) -> None:
        budget = memory_utils.ByteBudget(100)
        budget.acquire(500)
        budget.release(500)
        self.assertEqual(budget._used, 0)

    def test_dump_and_process_batch_mixed_outcomes(self) -> None:
        pendentes_df = pd.DataFrame(
            {
                "mes_envio": ["2022-08-01", "2022-08-01", "2022-08-01", "2022-08-01", "2022-08-01"],
                "filename": ["missing_id", "too_big", "already_gcs", "no_chunks", "ok_pdf"],
            }
        )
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
            uploaded_pdfs.append((filename, pdf_bytes, mes_envio))
            return f"files_pdfs/mes_envio={mes_envio}/{filename}"

        with (
            patch.object(tasks_module.mongodb, "fetch_files_info", return_value=files_info),
            patch.object(tasks_module, "process_batch_task", side_effect=tasks_module.process_batch_task.fn),
            patch.object(
                tasks_module.gcs,
                "list_existing_pdfs_by_month",
                return_value={("2022-08-01", "already_gcs")},
            ),
            patch.object(tasks_module.mongodb, "get_mongo_connection", return_value=MagicMock()),
            patch.object(tasks_module.mongodb, "close_mongo_connection"),
            patch.object(
                tasks_module.mongodb,
                "fetch_chunks_batch",
                side_effect=lambda _c, _db, fids: chunks_df[chunks_df["files_id"].isin(fids)],
            ) as mock_fetch_chunks,
            patch.object(tasks_module.gcs, "save_chunks_to_gcs", return_value="chunks/p.parquet") as mock_save_chunks,
            patch.object(tasks_module.gcs, "save_pdf_to_gcs", side_effect=fake_save_pdf),
        ):
            all_stats = tasks_module.dump_files_to_gcs_task.fn(
                pendentes=pendentes_df,
                files_map=files_map,
                mongo_config=mongo_cfg,
                bucket_name="rj-agent-cgm-triagem-nf",
                files_id_batch_size=1,
                batch_workers=1,
                upload_max_workers=2,
                max_file_size_mb=100,
                max_batch_mb=200,
                save_chunks=False,
            )

        # Sliding-window processed 2 batches (fid_no_chunks, fid_ok_new) with save_chunks=False
        self.assertEqual(len(all_stats), 2)
        self.assertEqual(sum(s["processed"] for s in all_stats), 1)
        self.assertEqual(sum(s["failed"] for s in all_stats), 1)
        self.assertEqual(uploaded_pdfs, [("ok_pdf", b"%PDF-1.4", "2022-08-01")])
        mock_save_chunks.assert_not_called()
        # already_gcs was pre-filtered in dump_files_to_gcs_task and never queried in Mongo chunks
        fetched_ids = {call.args[2][0] for call in mock_fetch_chunks.call_args_list}
        self.assertEqual(fetched_ids, {"fid_no_chunks", "fid_ok_new"})

    def test_process_batch_logs_filenames_when_all_chunks_empty(self) -> None:
        mongo_cfg = MongoConnectionConfig("localhost", "27017", "u", "p", "OSINFO_FILES")
        batch_items = [
            {"files_id": "fid_1", "filename": "doc_sem_chunk_1", "mes_envio": "2022-08-01"},
            {"files_id": "fid_2", "filename": "doc_sem_chunk_2", "mes_envio": "2022-08-01"},
        ]
        empty_chunks = pd.DataFrame(columns=["n", "data", "files_id"])
        with (
            patch.object(tasks_module.mongodb, "get_mongo_connection", return_value=MagicMock()),
            patch.object(tasks_module.mongodb, "close_mongo_connection"),
            patch.object(tasks_module.mongodb, "fetch_chunks_batch", return_value=empty_chunks),
            self.assertLogs("pipelines.rj_cvl__osinfo_mongo.tasks", level="WARNING") as captured,
        ):
            stats = tasks_module.process_batch_task.fn(
                0,
                batch_items,
                mongo_cfg,
                "rj-agent-cgm-triagem-nf",
                skip_gcs_check=True,
            )
        self.assertEqual(stats["failed"], 2)
        self.assertTrue(any("doc_sem_chunk_1" in m and "doc_sem_chunk_2" in m for m in captured.output))


if __name__ == "__main__":
    unittest.main()
