# -*- coding: utf-8 -*-
"""Testa rapidamente se a API da Força Municipal responde em cada endpoint.

Uso, na raiz do repositório:

    uv run python pipelines/rj_segur__forca_municipal/check_api.py
"""

import os
import sys
import time
from datetime import datetime
from zoneinfo import ZoneInfo

import dotenv
import httpx

dotenv.load_dotenv("pipelines/rj_segur__forca_municipal/.env", override=True)

BASE_URL = (os.getenv("API_FORCA_MUNICIPAL__API_URL") or "").rstrip("/")
USE_PROXY = (os.getenv("API_FORCA_MUNICIPAL__USE_PROXY_URL") or "").strip().lower() in ("true", "1", "yes")
PROXY_URL = os.getenv("API_FORCA_MUNICIPAL__PROXY_URL") if USE_PROXY else None

PAGED = [
    "/api/unidades/ativas",
    "/api/unidades/historico",
    "/api/ocorrencias/ativas",
    "/api/ocorrencias/historico",
    "/api/qmd",
    "/api/qmd/ativos",
    "/api/qmd/servicos",
    "/api/qmd/missoes",
    "/api/qmd/plano",
]


def call(client: httpx.Client, path: str, params: dict | None = None) -> httpx.Response | None:
    """Chama um GET, imprime o resultado numa linha e devolve a resposta."""
    started = time.monotonic()

    try:
        response = client.get(path, params=params)
    except httpx.HTTPError as error:
        print(f"❌ {path:32} {type(error).__name__}: {error}")
        return None

    elapsed = time.monotonic() - started
    ok = response.is_success
    detail = ""

    if ok and "json" in response.headers.get("content-type", ""):
        body = response.json()
        if isinstance(body, dict):
            items = len(body.get("data") or []) if "data" in body else "-"
            detail = f"itens={items} totalItems={body.get('totalItems', '-')} totalPages={body.get('totalPages', '-')}"
    elif ok:
        detail = f"{len(response.content)} bytes ({response.headers.get('content-type')})"
    else:
        detail = response.text[:150]

    print(f"{'✅' if ok else '❌'} {path:32} {response.status_code} {elapsed:5.1f}s {detail}")
    return response if ok else None


def first(response: httpx.Response | None, key: str) -> str | None:
    """Devolve o campo do primeiro item de `data`, se houver."""
    data = response.json().get("data") if response is not None else None
    return str(data[0][key]) if data else None


def main() -> int:
    if not BASE_URL:
        print("❌ API_FORCA_MUNICIPAL__API_URL vazio no .env")
        return 1

    print(f"API: {BASE_URL} | proxy: {PROXY_URL or 'não'}")

    with httpx.Client(base_url=BASE_URL, proxy=PROXY_URL, timeout=httpx.Timeout(60, connect=10)) as client:
        started = time.monotonic()
        try:
            login = client.post(
                "/api/login",
                json={
                    "userName": os.getenv("API_FORCA_MUNICIPAL__API_LOGIN"),
                    "password": os.getenv("API_FORCA_MUNICIPAL__API_PASSWORD"),
                },
            )
        except httpx.HTTPError as error:
            print(f"❌ /api/login sem conexão: {type(error).__name__}: {error}")
            return 1

        if not login.is_success:
            print(f"❌ /api/login {login.status_code}: {login.text[:200]}")
            return 1

        token = login.json()
        elapsed = time.monotonic() - started
        print(f"✅ {'/api/login':32} {login.status_code} {elapsed:5.1f}s expira={token.get('expirationTime')}")
        client.headers["Authorization"] = f"Bearer {token['accessToken']}"

        results = {path: call(client, path, {"page": 1, "pageSize": 1}) for path in PAGED}
        results["/api/ocorrencias/ativas/v2"] = call(client, "/api/ocorrencias/ativas/v2")

        qmd_id = first(results["/api/qmd/ativos"], "Id") or first(results["/api/qmd"], "Id")
        if qmd_id:
            results["/api/qmd/{id}"] = call(client, f"/api/qmd/{qmd_id}")
            results["/api/qmd/{id}/kml"] = call(client, f"/api/qmd/{qmd_id}/kml")

        unit_id = first(results["/api/unidades/ativas"], "UnitId")
        if unit_id:
            today = datetime.now(ZoneInfo("America/Sao_Paulo")).date().isoformat()
            results["/api/unit/positions"] = call(
                client,
                "/api/unit/positions",
                {
                    "unitId": unit_id,
                    "dataInicio": today,
                    "dataFim": today,
                    "horaInicio": "00:00",
                    "horaFim": "23:59",
                    "page": 1,
                    "pageSize": 1,
                },
            )

    failed = [path for path, response in results.items() if response is None]
    print(f"\nlogin ok, {len(results) - len(failed)}/{len(results)} endpoints ok")
    if failed:
        print(f"falharam: {', '.join(failed)}")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
