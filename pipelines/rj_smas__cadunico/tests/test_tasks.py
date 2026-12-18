from errno import ENOSPC
from pathlib import Path
from types import SimpleNamespace

import pytest

from pipelines.rj_smas__cadunico import tasks
from pipelines.rj_smas__cadunico.constants import DEFAULT_CLOUD, DEFAULT_RAW, DEFAULT_TABLES
from pipelines.rj_smas__cadunico.types import Partition

NAMES = ["dir/base_20240131.zip", "dir/base_20240201.zip", "dir/base_20240202.zip"]


@pytest.fixture
def attempts(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """Return the names that were loaded, and publish nothing."""
    tried: list[str] = []

    async def publish(*_: object) -> None:
        """Do not touch BigQuery."""

    monkeypatch.setattr(tasks, "publish_table_in_bq", SimpleNamespace(fn=publish))

    return tried


def fail_with(monkeypatch: pytest.MonkeyPatch, tried: list[str], error: Exception) -> None:
    """Make the load of the first ZIP raise the error, and the others work."""

    async def ingest(name: str, *_: object) -> Partition:
        """Record the name, and raise for the first one."""
        tried.append(name)

        if name == NAMES[0]:
            raise error

        return Partition(Path(), "2024-02-01", "701", "2024-02-01", 1, 1, 1, 1)

    monkeypatch.setattr(tasks, "ingest_archive", ingest)


async def test_a_full_disk_stops_the_zips_that_have_not_started(
    monkeypatch: pytest.MonkeyPatch, attempts: list[str]
) -> None:
    """Skip the other ZIPs, since they would fail the same way."""
    fail_with(monkeypatch, attempts, OSError(ENOSPC, "No space left on device"))

    with pytest.raises(RuntimeError, match="2 skipped, the disk is full"):
        await tasks.ingest_archives_task.fn(NAMES, DEFAULT_RAW, DEFAULT_TABLES, DEFAULT_CLOUD)

    assert attempts == NAMES[:1]


async def test_another_error_does_not_stop_the_other_zips(monkeypatch: pytest.MonkeyPatch, attempts: list[str]) -> None:
    """Load the other ZIPs, and raise for the failed one at the end."""
    fail_with(monkeypatch, attempts, ValueError("bad zip"))

    with pytest.raises(RuntimeError, match="1 of 3 ZIPs failed") as raised:
        await tasks.ingest_archives_task.fn(NAMES, DEFAULT_RAW, DEFAULT_TABLES, DEFAULT_CLOUD)

    assert "skipped" not in str(raised.value)
    assert attempts == NAMES


@pytest.mark.parametrize(
    ("error", "full"),
    [
        (OSError(ENOSPC, "No space left on device"), True),
        (OSError("Error writing bytes. Detail: [errno 28] No space left on device"), True),
        (OSError(2, "No such file"), False),
        (ValueError("bad zip"), False),
    ],
)
def test_the_full_disk_is_told_from_the_other_errors(error: Exception, full: bool) -> None:
    """Match the error number, or the message when the library drops the number."""
    assert tasks.is_disk_full(error) is full
