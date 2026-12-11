"""Logger visível na UI do Prefect, escopado a este pipeline.

``prefect_rj_iplanrio.logging.get_logger`` (o ponto de entrada mandado pelo
STYLEGUIDE §5.5) hoje só devolve ``logging.getLogger(name)``, sem handler —
registros feitos por ele nunca chegam na UI do Prefect. É um problema do
módulo compartilhado, confirmado pelo responsável por ``prefect_rj_iplanrio``
e fora do escopo deste pipeline corrigir.

Este wrapper mantém ``get_logger`` do styleguide como base/fallback (fora de
um run: testes, scripts, import do módulo) e, quando a chamada acontece
dentro de um flow/task em execução, encaminha para o run logger nativo do
Prefect (``get_run_logger()``) — o único canal comprovado a aparecer na UI.

``get_run_logger()`` só funciona *dentro* de um run; como cada módulo monta
seu logger uma vez, no import (antes de qualquer run existir), a escolha
entre os dois é adiada para cada chamada (``.info``, ``.warning`` etc.), não
para a criação do logger — do contrário sempre cairia no fallback.
"""

from logging import INFO, Logger
from typing import Protocol

from prefect.exceptions import MissingContextError
from prefect.logging import get_run_logger

from prefect_rj_iplanrio.logging import get_logger as shared_get_logger


class LoggerProtocol(Protocol):
    """Structural interface for loggers used across the pipeline."""

    def debug(self, msg: object, *args: object, **kwargs: object) -> None:
        """Log a debug message."""

    def info(self, msg: object, *args: object, **kwargs: object) -> None:
        """Log an info message."""

    def warning(self, msg: object, *args: object, **kwargs: object) -> None:
        """Log a warning message."""

    def error(self, msg: object, *args: object, **kwargs: object) -> None:
        """Log an error message."""

    def exception(self, msg: object, *args: object, **kwargs: object) -> None:
        """Log an error message with exception traceback."""


class VisibleLogger:
    """Repassa cada chamada para o run logger do Prefect quando disponível."""

    def __init__(self, name: str) -> None:
        """Inicializa o logger com fallback compartilhado do workspace.

        :param name: Nome do módulo para registro no logger de fallback.
        """
        self.fallback = shared_get_logger(name)
        # Garante INFO no fallback (PREFECT_LOGGING_EXTRA_LOGGERS copia handlers, não o nível).
        if self.fallback.level == 0:
            self.fallback.setLevel(INFO)

    def resolve(self) -> Logger:
        """Escolhe o logger de destino no momento da chamada.

        :returns: O run logger do Prefect dentro de um flow/task; o logger
            compartilhado (``prefect_rj_iplanrio.logging``) fora disso.
        """
        try:
            return get_run_logger()
        except MissingContextError:
            return self.fallback

    def debug(self, msg: object, *args: object, **kwargs: object) -> None:
        """Encaminha log de nível ``DEBUG`` para o logger resolvido."""
        self.resolve().debug(msg, *args, **kwargs)

    def info(self, msg: object, *args: object, **kwargs: object) -> None:
        """Encaminha log de nível ``INFO`` para o logger resolvido."""
        self.resolve().info(msg, *args, **kwargs)

    def warning(self, msg: object, *args: object, **kwargs: object) -> None:
        """Encaminha log de nível ``WARNING`` para o logger resolvido."""
        self.resolve().warning(msg, *args, **kwargs)

    def error(self, msg: object, *args: object, **kwargs: object) -> None:
        """Encaminha log de nível ``ERROR`` para o logger resolvido."""
        self.resolve().error(msg, *args, **kwargs)

    def exception(self, msg: object, *args: object, **kwargs: object) -> None:
        """Encaminha log de exceção para o logger resolvido."""
        self.resolve().exception(msg, *args, **kwargs)


def get_logger(name: str) -> LoggerProtocol:
    """Retorna um logger visível na UI do Prefect quando chamado dentro de um run.

    :param name: Nome do módulo — passe ``__name__`` do módulo chamador.
    :returns: Logger cujas chamadas aparecem na UI do Prefect durante um run,
        e caem no logger padrão do workspace fora de um run.
    """
    return VisibleLogger(name)
