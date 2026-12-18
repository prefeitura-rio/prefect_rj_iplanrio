"""BigQuery e lote da pipeline: extrai da chatbot, anonimiza e grava via tmp + MERGE."""

import os
import time
from datetime import UTC, datetime

from google.cloud import bigquery
from iplanrio.pipelines_utils.env import get_bd_credentials_from_env

from pipelines.rj_crm__anonimiza_conversas.anonimizador import Detector, anonimizar
from prefect_rj_iplanrio.sql import load_query

PROGRESSO_A_CADA = 1000

SCHEMA = [
    bigquery.SchemaField("id_mensagem", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("data_particao", "DATE", mode="REQUIRED"),
    bigquery.SchemaField("mensagem_texto_anonimizado", "STRING"),
    bigquery.SchemaField("versao_anonimizador", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("processamento_datahora", "TIMESTAMP", mode="REQUIRED"),
]


def cliente_bq(projeto: str) -> bigquery.Client:
    """No cluster, com a credencial do secret do work pool: sem ela, o pod cai numa conta
    sem acesso (mesmo padrão de rj_crm__agentforce_classificacao_llm/utils/bigquery.py).
    Fora dele (carga do histórico no Raspberry Pi), sem a variável, com a credencial do
    gcloud da máquina (gcloud auth application-default login)."""
    if not os.getenv("BASEDOSDADOS_CREDENTIALS_PROD"):
        return bigquery.Client(project=projeto)
    return bigquery.Client(credentials=get_bd_credentials_from_env(mode="prod"), project=projeto)


def _parametros(**valores: tuple[str, object]) -> bigquery.QueryJobConfig:
    """Cada valor como (tipo do BigQuery, valor); None vira NULL."""
    return bigquery.QueryJobConfig(
        query_parameters=[bigquery.ScalarQueryParameter(nome, tipo, v) for nome, (tipo, v) in valores.items()]
    )


def cria_tabelas(cliente: bigquery.Client, destino: str, tmp: str) -> None:
    cliente.query(load_query(__file__, "cria_tabelas", destino=destino, tmp=tmp)).result()


def extrai_mensagens(  # noqa: PLR0913
    cliente: bigquery.Client,
    *,
    origem: str,
    destino: str,
    versao: str,
    limite: int,
    horas: int,
    data_inicio: str | None = None,
    data_fim: str | None = None,
) -> list[dict]:
    """Últimas `horas` horas, ou de `data_inicio` a `data_fim` (AAAA-MM-DD) se vierem."""
    sql = load_query(__file__, "extrai_mensagens", origem=origem, destino=destino)
    parametros = _parametros(
        versao=("STRING", versao),
        limite=("INT64", limite),
        horas=("INT64", horas),
        data_inicio=("DATE", data_inicio),
        data_fim=("DATE", data_fim),
    )
    return [dict(linha) for linha in cliente.query(sql, job_config=parametros).result()]


def anonimiza_lote(
    detector: Detector, mensagens: list[dict], versao: str, *, progresso_a_cada: int = PROGRESSO_A_CADA
) -> list[dict]:
    """Uma linha por mensagem; texto repetido com o mesmo contato (disparo igual, "Sim")
    passa pelo modelo uma vez só. Imprime o andamento a cada progresso_a_cada mensagens."""
    agora = datetime.now(UTC).isoformat()
    inicio = time.perf_counter()
    feitos: dict[tuple[str, str | None], str] = {}
    linhas = []
    for n, m in enumerate(mensagens, start=1):
        if n % progresso_a_cada == 0:
            segundos = time.perf_counter() - inicio
            faltam = segundos / n * (len(mensagens) - n)
            print(f"{n}/{len(mensagens)} mensagens ({len(feitos)} textos), {segundos:.0f} s, faltam ~{faltam:.0f} s")
        chave = (m["texto"], m["contato_nome"])
        if chave not in feitos:
            feitos[chave] = anonimizar(detector, m["texto"], m["contato_nome"])
        linhas.append(
            {
                "id_mensagem": m["id_mensagem"],
                "data_particao": str(m["data_particao"]),
                "mensagem_texto_anonimizado": feitos[chave],
                "versao_anonimizador": versao,
                "processamento_datahora": agora,
            }
        )
    return linhas


def grava(cliente: bigquery.Client, linhas: list[dict], destino: str, tmp: str) -> None:
    """Lote na tmp (substitui o anterior) e MERGE na final. Uma execução por vez
    (concurrency_limit no prefect.yaml), porque a tmp é compartilhada."""
    config = bigquery.LoadJobConfig(schema=SCHEMA, write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE)
    cliente.load_table_from_json(linhas, tmp, job_config=config).result()
    sql = load_query(__file__, "merge_mensagens", destino=destino, tmp=tmp)
    data_minima = min(linha["data_particao"] for linha in linhas)
    cliente.query(sql, job_config=_parametros(data_minima=("DATE", data_minima))).result()
