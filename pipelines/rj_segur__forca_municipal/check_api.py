r"""Check that the Forca Municipal API answers on every endpoint.

Run it from the root of the repository, with the variables of the pipeline:

```shell
uv run --env-file pipelines/rj_segur__forca_municipal/.env \
    python -m pipelines.rj_segur__forca_municipal.check_api
```

Each endpoint gets one request and no retry, so a failure shows as it is. The exit code
is 1 if the login or any endpoint fails.
"""

from asyncio import run
from datetime import datetime
from time import monotonic
from typing import Final

from httpx2 import HTTPError, Response
from prefect.logging.configuration import setup_logging
from toolkit.telemetry import logger

from pipelines.rj_segur__forca_municipal.constants import SP_TZ
from pipelines.rj_segur__forca_municipal.helpers.api import JSON, FMApi

PAGED: Final = (
    "/api/unidades/ativas",
    "/api/unidades/historico",
    "/api/ocorrencias/ativas",
    "/api/ocorrencias/historico",
    "/api/qmd",
    "/api/qmd/ativos",
    "/api/qmd/servicos",
    "/api/qmd/missoes",
    "/api/qmd/plano",
)
ERROR_TEXT_LENGTH: Final = 150
"""The characters of the body of a failed response that the log shows."""


def describe(response: Response) -> str:
    """Summarize a response that worked: its items, and the totals of the page."""
    if "json" not in response.headers.get("content-type", ""):
        return f"{len(response.content)} bytes ({response.headers.get('content-type')})"

    body = JSON.validate_json(response.content)

    if not isinstance(body, dict):
        return type(body).__name__

    data = body.get("data")
    items = len(data) if isinstance(data, list | dict) else "-"

    return f"items={items} totalItems={body.get('totalItems', '-')} totalPages={body.get('totalPages', '-')}"


def first(response: Response | None, key: str) -> str | None:
    """Return a field of the first item of `data`, or nothing if there is none."""
    if response is None:
        return None

    body = JSON.validate_json(response.content)
    data = body.get("data") if isinstance(body, dict) else None
    item = data[0] if isinstance(data, list) and data else None
    value = item.get(key) if isinstance(item, dict) else None

    return None if value is None else str(value)


async def call(api: FMApi, path: str, params: dict[str, str | int] | None = None) -> Response | None:
    """Send one GET with no retry, and log the result in one line.

    Return the response if it worked.
    """
    started = monotonic()

    try:
        response = await api.send(path, params or {})
    except HTTPError as error:
        logger.error("❌ %-32s %s: %s", path, type(error).__name__, error)

        return None

    elapsed = monotonic() - started

    if not response.is_success:
        logger.error("❌ %-32s %d %.1fs %s", path, response.status_code, elapsed, response.text[:ERROR_TEXT_LENGTH])

        return None

    logger.info("✅ %-32s %d %.1fs %s", path, response.status_code, elapsed, describe(response))

    return response


async def check_endpoints(api: FMApi) -> dict[str, Response | None]:
    """Call every endpoint once, and return its response, or nothing if it failed.

    The endpoints that need an id take it from the first item of a list.
    """
    results = {path: await call(api, path, {"page": 1, "pageSize": 1}) for path in PAGED}
    results["/api/ocorrencias/ativas/v2"] = await call(api, "/api/ocorrencias/ativas/v2")

    qmd_id = first(results["/api/qmd/ativos"], "Id") or first(results["/api/qmd"], "Id")

    if qmd_id:
        results["/api/qmd/{id}"] = await call(api, f"/api/qmd/{qmd_id}")
        results["/api/qmd/{id}/kml"] = await call(api, f"/api/qmd/{qmd_id}/kml")

    unit_id = first(results["/api/unidades/ativas"], "UnitId")

    if unit_id:
        today = datetime.now(SP_TZ).date().isoformat()
        results["/api/unit/positions"] = await call(
            api,
            "/api/unit/positions",
            {
                "unitId": unit_id,
                "dataInicio": today,
                "dataFim": today,
                "horaInicio": "00:00:00",
                "horaFim": "23:59:59",
                "page": 1,
                "pageSize": 1,
            },
        )

    return results


async def check() -> int:
    """Log in, check the endpoints and return the exit code."""
    api = FMApi.connect(concurrency=1)
    logger.info("API: %s", api.client.base_url)

    try:
        started = monotonic()

        try:
            await api.log_in()
        except HTTPError as error:
            logger.error("❌ /api/login: %s: %s", type(error).__name__, error)

            return 1

        logger.info("✅ %-32s %.1fs", "/api/login", monotonic() - started)
        results = await check_endpoints(api)
    finally:
        await api.client.aclose()

    failed = [path for path, response in results.items() if response is None]
    logger.info("Login ok, %d/%d endpoints ok", len(results) - len(failed), len(results))

    if failed:
        logger.error("Failed: %s", ", ".join(failed))

    return 1 if failed else 0


def main() -> int:
    """Run the check and return the exit code.

    Outside a flow the logger has no handler, so this sets up the one of Prefect.
    """
    setup_logging()

    return run(check())


if __name__ == "__main__":
    raise SystemExit(main())
