"""BigQuery, attached to DuckDB through the community `bigquery` extension (ADC)."""

from asyncio import to_thread
from collections.abc import Callable
from dataclasses import field
from typing import ClassVar, override

from psycopg.sql import Identifier, Literal
from pydantic.dataclasses import dataclass

from ....settings import BigQuerySettings
from ...constants import ALIAS, DRIVE_SCOPES, SECRET, SOURCE_CONFIG
from ...engines.base import Engine
from ...render import render_template
from ..duckdb import DuckDBSource, Extension
from .gsheets import read_token


def read_drive_token() -> str:
    """Return a fresh access token of the workload identity for the Drive scopes."""
    return read_token(DRIVE_SCOPES)


@dataclass(frozen=True, slots=True, config=SOURCE_CONFIG)
class BigQuerySource(DuckDBSource):
    """Read BigQuery with workload identity and no password.

    The project is attached read-only as `src`. The `BIGQUERY_PROJECT` setting is the
    project without one.

    A query over an external table on a Google Sheet needs the Drive scope, which the
    default credentials lack. With `drive`, the source reads with an access token of
    that scope. The token lives one hour, so leave `drive` off for a long read.
    """

    name: ClassVar[str] = "bigquery"
    extensions: ClassVar[tuple[Extension, ...]] = (
        Extension("bigquery", community=True),
    )

    project: str = field(default_factory=lambda: BigQuerySettings().BIGQUERY_PROJECT)
    drive: bool = False
    token: Callable[[], str] = field(default=read_drive_token)

    @override
    async def setup(self, engine: Engine) -> None:
        """Create the secret if `drive` is on, and attach the project.

        Raise `ValueError` if there is no project.
        """
        if not self.project:
            raise ValueError(
                "BigQuerySource needs a project: pass it or set BIGQUERY_PROJECT"
            )

        if self.drive:
            sql = render_template(
                "duckdb/create_bigquery_secret",
                {
                    "secret": Identifier(SECRET),
                    "scope": Literal(f"bq://{self.project}"),
                },
            )
            await engine.execute(sql, params=[await to_thread(self.token)])

        sql = render_template(
            "duckdb/attach_bigquery",
            {
                "alias": Identifier(ALIAS),
                "project": Literal(f"project={self.project}"),
            },
        )
        await engine.execute(sql)
