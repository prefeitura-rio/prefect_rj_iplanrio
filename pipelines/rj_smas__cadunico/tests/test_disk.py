from pathlib import Path
from types import SimpleNamespace

import pytest

from pipelines.rj_smas__cadunico.helpers import disk

THREE_MEBIBYTES = 3 << 20


@pytest.fixture
def logged(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """Return the lines that the work folder logs."""
    lines: list[str] = []

    def info(message: str, *args: object) -> None:
        """Keep the line, as the logger would write it."""
        lines.append(message % args)

    monkeypatch.setattr(disk, "logger", SimpleNamespace(info=info))

    return lines


def test_the_folder_is_gone_and_the_log_says_what_it_held(logged: list[str]) -> None:
    """Count the files of the folders inside it, and say nothing about an error."""
    with disk.work_folder("ZIP") as folder:
        (folder / "inside").mkdir()
        (folder / "inside" / "a.txt").write_bytes(b"x" * THREE_MEBIBYTES)
        path = folder

    assert not path.exists()
    assert len(logged) == 1
    assert "ZIP: pasta de trabalho apagada (3.0 MB)" in logged[0]
    assert "erro" not in logged[0]


def test_the_folder_is_gone_and_logged_after_an_error(logged: list[str]) -> None:
    """Delete the folder, say that it was an error, and let the error through."""
    paths: list[Path] = []

    def fail() -> None:
        """Fill the folder and raise."""
        with disk.work_folder("ZIP") as folder:
            (folder / "a.txt").write_bytes(b"x" * THREE_MEBIBYTES)
            paths.append(folder)
            raise ValueError("bad zip")

    with pytest.raises(ValueError, match="bad zip"):
        fail()

    assert not paths[0].exists()
    assert len(logged) == 1
    assert "pasta de trabalho apagada após o erro (3.0 MB)" in logged[0]
