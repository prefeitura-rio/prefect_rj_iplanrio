"""Preconfigured logging with Prefect run routing and OpenTelemetry support.

Every pipeline must obtain its logger through :func:`get_logger` rather than
calling :func:`logging.getLogger` directly. Records automatically forward to
Prefect's run logger during active flow or task runs (so ``INFO+`` messages reach
the Prefect UI without ``PREFECT_LOGGING_EXTRA_LOGGERS``) and fall back to
:func:`logging.getLogger` outside runs (tests, scripts, module imports).

Usage::

    from prefect_rj_iplanrio.logging import get_logger

    logger = get_logger(__name__)

    logger.info("Processing %d records", count)
    logger.warning("Retrying after transient error")
    logger.error("Upload failed: %s", error)
"""

import logging
from typing import Any, Protocol

from prefect.exceptions import MissingContextError
from prefect.logging import get_run_logger


class LoggerProtocol(Protocol):
    """Define the structural interface for workspace loggers."""

    def debug(self, msg: object, *args: object, **kwargs: Any) -> None:
        """Log a debug message."""

    def info(self, msg: object, *args: object, **kwargs: Any) -> None:
        """Log an info message."""

    def warning(self, msg: object, *args: object, **kwargs: Any) -> None:
        """Log a warning message."""

    def error(self, msg: object, *args: object, **kwargs: Any) -> None:
        """Log an error message."""

    def exception(self, msg: object, *args: object, **kwargs: Any) -> None:
        """Log an error message with exception traceback."""

    def critical(self, msg: object, *args: object, **kwargs: Any) -> None:
        """Log a critical message."""

    def log(self, level: int, msg: object, *args: object, **kwargs: Any) -> None:
        """Log a message at the specified severity level."""


class PrefectRunLogger:
    """Route log emissions to Prefect's active run logger or a fallback logger."""

    def __init__(self, name: str) -> None:
        """Initialize the logger wrapper without side effects at import time.

        :param name: Module name — pass ``__name__`` from the calling module.
        """
        self.name = name

    def resolve(self) -> LoggerProtocol:
        """Resolve the destination logger at emission time.

        :returns: Prefect's run logger inside an active flow or task run, or the
            standard library logger configured at ``INFO`` level outside a run.
        """
        try:
            return get_run_logger()
        except MissingContextError:
            fallback = logging.getLogger(self.name)
            if fallback.level == logging.NOTSET:
                fallback.setLevel(logging.INFO)
            return fallback

    def debug(self, msg: object, *args: object, **kwargs: Any) -> None:
        """Forward a ``DEBUG`` message to the resolved logger."""
        self.resolve().debug(msg, *args, **kwargs)

    def info(self, msg: object, *args: object, **kwargs: Any) -> None:
        """Forward an ``INFO`` message to the resolved logger."""
        self.resolve().info(msg, *args, **kwargs)

    def warning(self, msg: object, *args: object, **kwargs: Any) -> None:
        """Forward a ``WARNING`` message to the resolved logger."""
        self.resolve().warning(msg, *args, **kwargs)

    def error(self, msg: object, *args: object, **kwargs: Any) -> None:
        """Forward an ``ERROR`` message to the resolved logger."""
        self.resolve().error(msg, *args, **kwargs)

    def exception(self, msg: object, *args: object, **kwargs: Any) -> None:
        """Forward an error message with exception traceback to the resolved logger."""
        self.resolve().exception(msg, *args, **kwargs)

    def critical(self, msg: object, *args: object, **kwargs: Any) -> None:
        """Forward a ``CRITICAL`` message to the resolved logger."""
        self.resolve().critical(msg, *args, **kwargs)

    def log(self, level: int, msg: object, *args: object, **kwargs: Any) -> None:
        """Forward a message at ``level`` to the resolved logger."""
        self.resolve().log(level, msg, *args, **kwargs)

    def __getattr__(self, item: str) -> Any:
        """Delegate standard logger configuration attributes to the fallback logger."""
        return getattr(logging.getLogger(self.name), item)


def get_logger(name: str) -> LoggerProtocol:
    """Return a pre-configured logger for the given module.

    :param name: Module name — pass ``__name__`` from the calling module.
    :returns: Logger implementing :class:`LoggerProtocol` with Prefect UI
        routing inside runs and fallback logging outside runs.
    """
    return PrefectRunLogger(name)
