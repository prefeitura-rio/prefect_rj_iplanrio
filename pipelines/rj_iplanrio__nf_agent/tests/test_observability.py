"""Tests for the shared run-aware logger."""

import logging
from unittest.mock import MagicMock, patch

from prefect_rj_iplanrio import logging as shared_logging


def test_get_logger_falls_back_outside_run_context() -> None:
    """Fall back to standard library logger when outside a Prefect run context."""
    logger = shared_logging.get_logger("some.module")
    fallback = MagicMock()
    fallback.level = logging.INFO
    with (
        patch.object(shared_logging, "get_run_logger", side_effect=shared_logging.MissingContextError()),
        patch.object(shared_logging.logging, "getLogger", return_value=fallback),
    ):
        logger.warning("oi %s", "mundo")
    fallback.warning.assert_called_once_with("oi %s", "mundo")


def test_get_logger_routes_to_run_logger_inside_a_run() -> None:
    """Forward logs to Prefect run logger when inside an active run context."""
    run_logger = MagicMock()
    logger = shared_logging.get_logger("some.module")
    with patch.object(shared_logging, "get_run_logger", return_value=run_logger):
        logger.info("processando %d", 3)
    run_logger.info.assert_called_once_with("processando %d", 3)


def test_get_logger_reresolves_on_every_call() -> None:
    """Resolve destination logger dynamically on every log call."""
    logger = shared_logging.get_logger("some.module")
    first_run_logger = MagicMock()
    fallback = MagicMock()
    fallback.level = logging.INFO
    with patch.object(shared_logging, "get_run_logger", return_value=first_run_logger):
        logger.info("dentro de um run")
    with (
        patch.object(shared_logging, "get_run_logger", side_effect=shared_logging.MissingContextError()),
        patch.object(shared_logging.logging, "getLogger", return_value=fallback),
    ):
        logger.info("fora de um run")
    first_run_logger.info.assert_called_once_with("dentro de um run")
    fallback.info.assert_called_once_with("fora de um run")
