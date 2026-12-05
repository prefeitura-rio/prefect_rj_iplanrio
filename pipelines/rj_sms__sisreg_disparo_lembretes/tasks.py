# -*- coding: utf-8 -*-
"""
Tasks for SISREG SMS dispatch pipeline
Adapted from disparo template for Prefect 3.x
"""

import json
import re
from datetime import datetime
from typing import Any, Dict, Iterable, List, Union

import pandas as pd
from iplanrio.pipelines_utils.logging import log
from numpy import ceil
from prefect import task
from pytz import timezone

from .utils.tasks import download_data_from_bigquery

MAX_ERROR_SUMMARY_LENGTH = 200
_ERROR_FIELDS = ("status", "code", "errorCode", "error", "title", "message", "detail")
_REDACTED = "[omitido]"
_MIN_REDACTED_VALUE_LENGTH = 3
_EMAIL_PATTERN = re.compile(r"[^\s@]+@[^\s@]+")
_LONG_DIGITS_PATTERN = re.compile(r"\d[\d.\-/() ]{4,}\d")


def _payload_values(value: Any) -> Iterable[str]:
    """Percorre um destino (ou lista de destinos) e devolve cada valor escalar como texto.

    :param value: Destino do lote, lista de destinos ou um valor dentro deles.
    :returns: Valores com pelo menos ``_MIN_REDACTED_VALUE_LENGTH`` caracteres, a mascarar no resumo.
    """
    if isinstance(value, dict):
        for item in value.values():
            yield from _payload_values(item)
    elif isinstance(value, (list, tuple)):
        for item in value:
            yield from _payload_values(item)
    elif value is not None and not isinstance(value, bool):
        text = str(value).strip()
        if len(text) >= _MIN_REDACTED_VALUE_LENGTH:
            yield text


def summarize_dispatch_error(response: Any, batch: List[Dict]) -> str:
    """Resume uma resposta de erro do WeTalkie sem nenhum dado dos destinos.

    O corpo da resposta pode repetir os destinos do lote (telefone, CPF, nome e dados do
    agendamento de saúde), então ele nunca vai inteiro ao log: o resumo traz o status HTTP e
    só os campos escalares de erro conhecidos (``code``, ``error``, ``message``…) de um corpo
    JSON objeto, com os valores do lote, e-mails e sequências longas de dígitos trocados por
    ``[omitido]``, e no máximo ``MAX_ERROR_SUMMARY_LENGTH`` caracteres.

    :param response: Resposta HTTP da API (``requests.Response``).
    :param batch: Destinos enviados no lote que falhou.
    :returns: Texto como ``"status=400 code=INVALID message=Destino [omitido] invalido"``.
    """
    parts = [f"status={getattr(response, 'status_code', '?')}"]

    content = getattr(response, "content", b"") or b""
    try:
        body = response.json() if content else None
    except ValueError:
        body = None
        parts.append(f"corpo não JSON com {len(content)} bytes")

    if isinstance(body, dict):
        for field in _ERROR_FIELDS:
            value = body.get(field)
            if isinstance(value, (str, int, float)) and not isinstance(value, bool):
                parts.append(f"{field}={' '.join(str(value).split())}")
    elif body is not None:
        parts.append(f"corpo JSON {type(body).__name__} omitido")

    summary = " ".join(parts)
    for value in sorted(set(_payload_values(batch)), key=len, reverse=True):
        # Sem diferenciar maiúsculas e com qualquer espaço entre as palavras: a API pode reformatar o valor.
        pattern = r"\s+".join(re.escape(word) for word in value.split())
        summary = re.sub(pattern, _REDACTED, summary, flags=re.IGNORECASE)
    summary = _EMAIL_PATTERN.sub(_REDACTED, summary)
    summary = _LONG_DIGITS_PATTERN.sub(_REDACTED, summary)

    if len(summary) > MAX_ERROR_SUMMARY_LENGTH:
        summary = summary[: MAX_ERROR_SUMMARY_LENGTH - 3] + "..."
    return summary


@task
def create_dispatch_payload(campaign_name: str, cost_center_id: int, destinations: Union[List, pd.DataFrame]) -> Dict:
    """
    Create payload for dispatch
    """
    return {
        "campaignName": campaign_name,
        "costCenterId": cost_center_id,
        "destinations": destinations,
    }


@task
def dispatch(api: object, id_hsm: int, dispatch_payload: dict, chunk: int) -> str:
    """
    Dispatch messages in chunks via Wetalkie API
    """
    destinations = dispatch_payload["destinations"]
    total = len(destinations)
    campaign_name = dispatch_payload["campaignName"]

    dispatch_date = datetime.now(timezone("America/Sao_Paulo")).strftime("%Y-%m-%d %H:%M:%S")

    for i, start in enumerate(range(0, total, chunk), 1):
        end = start + chunk
        batch = destinations[start:end]
        dispatch_payload["destinations"] = batch
        dispatch_payload["campaignName"] = f"{campaign_name}-{dispatch_date[:10]}-lote{i}"

        log(f"Disparando lote {i} de {int(ceil(total / chunk))} com {len(batch)} destinos")

        response = api.post(path=f"/callcenter/hsm/send/{id_hsm}", json=dispatch_payload)

        if response.status_code != 201:
            # O corpo pode repetir os destinos do lote (dados de pacientes): só o resumo seguro sai.
            error_summary = summarize_dispatch_error(response, batch)
            log(f"Falha no disparo do lote {i}: {error_summary}")
            raise Exception(f"Dispatch failed for batch {i}: {error_summary}")

        log(f"Disparo do lote {i} realizado com sucesso!")

    log("Disparo realizado com sucesso!")
    return dispatch_date


@task
def create_dispatch_dfr(id_hsm: int, dispatch_payload: dict, dispatch_date: str) -> pd.DataFrame:
    """
    Create DataFrame with dispatch information for storage
    """
    data = []
    for destination in dispatch_payload["destinations"]:
        row = {
            "id_hsm": id_hsm,
            "dispatch_date": dispatch_date,
            "campaignName": dispatch_payload["campaignName"],
            "costCenterId": dispatch_payload["costCenterId"],
            "to": destination["to"],
            "externalId": destination.get("externalId", None),
            "vars": destination.get("vars", None),
        }
        data.append(row)

    dfr = pd.DataFrame(data)
    dfr = dfr[
        [
            "id_hsm",
            "dispatch_date",
            "campaignName",
            "costCenterId",
            "to",
            "externalId",
            "vars",
        ]
    ]
    log(f"Created dispatch DataFrame with {len(dfr)} rows")
    return dfr


@task
def check_api_status(api: object) -> bool:
    """
    Check if the Wetalkie API is working by returning status 200
    """
    try:
        response = api.get("/")
        if response.status_code == 200:
            log("API está funcionando corretamente.")
            return True

        log(f"API retornou status {response.status_code}.")
        return False
    except Exception as error:
        log(f"Erro ao acessar a API: {error}")
        return False


@task
def get_destinations(
    destinations: Union[None, List[str]], query: str, billing_project_id: str = "rj-crm-registry"
) -> List[Dict]:
    """
    Get destinations from BigQuery query or from parameter
    """
    if query:
        log("Query was found")
        destinations_df = download_data_from_bigquery(
            query=query,
            billing_project_id=billing_project_id,
            bucket_name=billing_project_id,
        )
        log(f"Response from query: {len(destinations_df)} rows")
        destinations = destinations_df.iloc[:, 0].tolist()
        log(f"First 3 destinations: {destinations[:3] if destinations else 'None'}")
        destinations = [json.loads(str(item).replace("celular_disparo", "to")) for item in destinations]
    elif isinstance(destinations, str):
        destinations = json.loads(destinations)

    return destinations if destinations else []


@task
def remove_duplicate_phones(destinations: List[Dict]) -> List[Dict]:
    """
    Remove duplicate phone numbers from destinations list.
    Keeps only the first occurrence of each phone number.
    """
    if not destinations:
        log("No destinations to process")
        return destinations

    seen_phones = set()
    unique_destinations = []
    duplicates_count = 0

    for destination in destinations:
        phone = destination.get("to")
        if phone and phone not in seen_phones:
            seen_phones.add(phone)
            unique_destinations.append(destination)
        elif phone in seen_phones:
            duplicates_count += 1

    log(f"Removed {duplicates_count} duplicate phone numbers")
    log(f"Total unique destinations: {len(unique_destinations)}")

    return unique_destinations


@task
def create_date_partitions(
    dataframe: pd.DataFrame, partition_column: str, file_format: str = "csv", root_folder: str = "./data_dispatch/"
) -> str:
    """
    Create date partitions for data storage
    """
    import os
    import uuid

    os.makedirs(root_folder, exist_ok=True)
    filename = f"{uuid.uuid4()}.{file_format}"
    file_path = os.path.join(root_folder, filename)

    if file_format == "csv":
        dataframe.to_csv(file_path, index=False)
    else:
        raise ValueError(f"Unsupported file format: {file_format}")

    log(f"Created partition file: {file_path}")
    return file_path
