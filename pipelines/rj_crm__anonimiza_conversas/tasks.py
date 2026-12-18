"""Tasks da pipeline: wrappers finos de utils.py e do anonimizador."""

import time

from prefect import task

from pipelines.rj_crm__anonimiza_conversas import utils
from pipelines.rj_crm__anonimiza_conversas.anonimizador import carregar_detector


@task
def cria_tabelas_task(projeto: str, destino: str, tmp: str) -> None:
    utils.cria_tabelas(utils.cliente_bq(projeto), destino, tmp)


@task(retries=2, retry_delay_seconds=60)
def extrai_mensagens_task(  # noqa: PLR0913
    *,
    projeto: str,
    origem: str,
    destino: str,
    versao: str,
    limite: int,
    horas: int,
    data_inicio: str | None,
    data_fim: str | None,
) -> list[dict]:
    mensagens = utils.extrai_mensagens(
        utils.cliente_bq(projeto),
        origem=origem,
        destino=destino,
        versao=versao,
        limite=limite,
        horas=horas,
        data_inicio=data_inicio,
        data_fim=data_fim,
    )
    print(f"{len(mensagens)} mensagens para anonimizar (limite {limite})")
    return mensagens


@task
def anonimiza_task(mensagens: list[dict], modelo: str, revisao: str, versao: str) -> list[dict]:
    detector = carregar_detector(modelo, revisao)
    inicio = time.perf_counter()
    linhas = utils.anonimiza_lote(detector, mensagens, versao)
    segundos = time.perf_counter() - inicio
    print(f"{len(linhas)} anonimizadas em {segundos:.0f} s ({1000 * segundos / max(len(linhas), 1):.0f} ms/msg)")
    return linhas


@task(retries=2, retry_delay_seconds=60)
def grava_task(projeto: str, linhas: list[dict], destino: str, tmp: str) -> None:
    utils.grava(utils.cliente_bq(projeto), linhas, destino, tmp)
    print(f"{len(linhas)} gravadas em {destino}")
