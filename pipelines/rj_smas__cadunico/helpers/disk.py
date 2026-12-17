"""The disk of the pod: its free space, and the folders that the steps work in."""

from collections.abc import Generator
from contextlib import contextmanager, suppress
from pathlib import Path
from shutil import disk_usage
from tempfile import TemporaryDirectory, gettempdir

from toolkit.telemetry import logger

from pipelines.rj_smas__cadunico.constants import WORK_FOLDER
from pipelines.rj_smas__cadunico.helpers.report import format_size


def free_space() -> str:
    """Return the free space of the temporary folder, as text."""
    return format_size(disk_usage(gettempdir()).free)


def folder_size(folder: Path) -> int:
    """Return the bytes of the files in a folder, and in the folders inside it."""
    return sum(path.stat().st_size for path in folder.rglob("*") if path.is_file())


@contextmanager
def work_folder(label: str, prefix: str = WORK_FOLDER) -> Generator[Path]:
    """Give a temporary folder, and log what it held and the free space once it is gone.

    The folder goes away with an error too, and then the log says so. A failure to
    measure the folder does not hide the error of the step.
    """
    removed = 0
    failed = False

    try:
        with TemporaryDirectory(prefix=prefix) as directory:
            folder = Path(directory)

            try:
                yield folder
            except BaseException:
                failed = True
                raise
            finally:
                with suppress(OSError):
                    removed = folder_size(folder)
    finally:
        logger.info(
            "🧹 %s: pasta de trabalho apagada%s (%s) | livre em /tmp: %s",
            label,
            " após o erro" if failed else "",
            format_size(removed),
            free_space(),
        )
