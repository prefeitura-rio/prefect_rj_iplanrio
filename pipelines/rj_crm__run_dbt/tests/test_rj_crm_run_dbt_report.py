"""Exercise dbt report states without calling external services."""

from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import pytest
from dbt.artifacts.resources import FileHash, FreshnessThreshold, Time
from dbt.artifacts.resources.types import TimePeriod
from dbt.cli.main import dbtRunnerResult
from dbt.contracts.graph.nodes import ModelNode, SourceDefinition
from dbt.contracts.results import (
    FreshnessResult,
    FreshnessStatus,
    PartialSourceFreshnessResult,
    RunExecutionResult,
    RunResult,
    RunStatus,
    SourceFreshnessResult,
)
from dbt.node_types import NodeType
from prefect import runtime
from prefect.logging import disable_run_logger
from prefect.states import State

from pipelines.rj_crm__run_dbt import flow as flow_module


@pytest.fixture
def source() -> SourceDefinition:
    """Build a synthetic dbt source with an hourly freshness warning."""
    return SourceDefinition(
        database="demo",
        schema="raw",
        name="events",
        resource_type=NodeType.Source,
        package_name="demo",
        path="sources.yml",
        original_file_path="models/sources.yml",
        unique_id="source.demo.raw.events",
        fqn=["demo", "raw", "events"],
        source_name="raw",
        source_description="Synthetic source",
        loader="",
        identifier="events",
        relation_name="demo.raw.events",
        freshness=FreshnessThreshold(warn_after=Time(count=1, period=TimePeriod.hour)),
    )


def run_report(result: dbtRunnerResult, path: Path, *, notify: bool) -> State | None:
    """Call the report body and intercept only delivery of the notification."""
    with disable_run_logger(), patch.object(flow_module, "send_message", autospec=True) as send_message:
        state = flow_module.create_dbt_report.fn(
            running_results=result,
            repository_path=str(path),
            bigquery_project="demo",
            flow_info={},
            github_issue_repository="https://example.invalid/demo.git",
            send_discord_report=notify,
        )
    assert send_message.call_count == int(notify)
    return state


@pytest.mark.parametrize("notify", [False, True], ids=["without-notification", "with-notification"])
@pytest.mark.parametrize("status", [FreshnessStatus.RuntimeErr, FreshnessStatus.Warn, FreshnessStatus.Pass])
def test_freshness_report_preserves_dbt_outcome(
    source: SourceDefinition,
    status: FreshnessStatus,
    notify: bool,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Report runtime errors as failed and let warnings and passes succeed."""
    monkeypatch.setattr(
        runtime,
        "flow_run",
        SimpleNamespace(parameters={"command": "source freshness", "github_repo": "https://example.invalid/demo.git"}),
    )
    checked_at = datetime(2026, 1, 1, tzinfo=UTC)
    success = status != FreshnessStatus.RuntimeErr
    if success:
        age = timedelta(hours=2 if status == FreshnessStatus.Warn else 0)
        node_result = SourceFreshnessResult(
            status=status,
            timing=[],
            thread_id="main",
            execution_time=0,
            adapter_response={},
            message=None,
            failures=None,
            node=source,
            max_loaded_at=checked_at - age,
            snapshotted_at=checked_at,
            age=age.total_seconds(),
        )
    else:
        node_result = PartialSourceFreshnessResult(
            status=status,
            timing=[],
            thread_id="main",
            execution_time=0,
            adapter_response={},
            message="Synthetic source query error",
            failures=None,
            node=source,
        )
    freshness = FreshnessResult.from_node_results([node_result], elapsed_time=0, generated_at=checked_at)
    runner_result = dbtRunnerResult(success=success, result=freshness)

    state = run_report(runner_result, tmp_path, notify=notify)

    if success:
        assert state is None
    else:
        assert state is not None
        assert state.is_failed()


def test_report_still_fails_for_model_errors(tmp_path: Path) -> None:
    """Keep the existing failure behavior for an ordinary dbt run error."""
    model = ModelNode(
        database="demo",
        schema="analytics",
        name="events",
        resource_type=NodeType.Model,
        package_name="demo",
        path="events.sql",
        original_file_path="models/events.sql",
        unique_id="model.demo.events",
        fqn=["demo", "events"],
        alias="events",
        checksum=FileHash.empty(),
    )
    node_result = RunResult.from_node(model, RunStatus.Error, "Synthetic model error")
    result = dbtRunnerResult(success=False, result=RunExecutionResult(results=[node_result], elapsed_time=0))

    state = run_report(result, tmp_path, notify=False)

    assert state is not None
    assert state.is_failed()
