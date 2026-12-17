"""Etapas depois da extração: load, validação, marca de validação e limpeza."""

from dataclasses import dataclass

from pipelines.rj_smfp__nota_carioca_oracle_to_bq.constants import TEMP_TABLE_SUFFIX
from pipelines.rj_smfp__nota_carioca_oracle_to_bq.utils import bigquery, gcs
from pipelines.rj_smfp__nota_carioca_oracle_to_bq.utils.checksum import assert_checksums_match
from pipelines.rj_smfp__nota_carioca_oracle_to_bq.utils.extract import ExtractResult
from pipelines.rj_smfp__nota_carioca_oracle_to_bq.utils.oracle import Snapshot
from pipelines.rj_smfp__nota_carioca_oracle_to_bq.utils.parallel import encode_proof
from pipelines.rj_smfp__nota_carioca_oracle_to_bq.utils.plan import TablePlan, assert_counts_match


@dataclass(frozen=True)
class Destination:
    """Onde as tabelas são carregadas.

    :param project: Projeto do BigQuery e do GCS.
    :param dataset_id: Dataset das tabelas finais e temporárias.
    :param bucket: Bucket dos arquivos Parquet.
    """

    project: str
    dataset_id: str
    bucket: str


def load_table(destination: Destination, plan: TablePlan, extracted: ExtractResult) -> int:
    """Cria a tabela temporária e carrega nela os Parquet da extração.

    :param destination: Projeto, dataset e bucket.
    :param plan: Plano da tabela.
    :param extracted: Resultado da extração.
    :returns: Linhas carregadas.
    """
    bigquery.recreate_temp_table(destination.project, destination.dataset_id, plan.temp_id, plan.fields, plan.layout)
    if extracted.files == 0:
        return 0
    uri = f"gs://{destination.bucket}/{extracted.prefix}/*.parquet"
    rows = bigquery.load_parquet(destination.project, destination.dataset_id, plan.temp_id, uri)
    bigquery.drop_meta_default(destination.project, destination.dataset_id, plan.temp_id)
    return rows


def validate_table(destination: Destination, plan: TablePlan, extracted: ExtractResult) -> int:
    """Confere a contagem e o checksum de conteúdo da tabela temporária contra o Oracle e a extração.

    A contagem do Oracle (``COUNT(*) AS OF SCN`` no SCN da foto) já foi feita, durante a extração, por
    :func:`extract_table` e vem em ``extracted.oracle_rows``; aqui o Oracle não é consultado de novo. A conferência
    segue a três vias: Oracle, arquivos extraídos e BigQuery.

    :param destination: Projeto, dataset e bucket.
    :param plan: Plano da tabela.
    :param extracted: Resultado da extração, com a contagem do Oracle e os checksums.
    :returns: Linhas validadas.
    :raises CountMismatchError: Se as contagens divergirem.
    :raises ChecksumMismatchError: Se a contagem de não nulos ou a soma de uma coluna de checksum divergir.
    """
    bigquery_rows = bigquery.count_rows(destination.project, destination.dataset_id, plan.temp_id)
    assert_counts_match(plan.table_id, extracted.oracle_rows, bigquery_rows, extracted.rows)
    loaded = bigquery.read_checksums(destination.project, destination.dataset_id, plan.temp_id, plan.checksum_columns)
    assert_checksums_match(plan.table_id, extracted.checksums, loaded)
    return bigquery_rows


def stamp_validated(destination: Destination, plan: TablePlan, run_id: str, snapshot: Snapshot, rows: int) -> None:
    """Marca a tabela temporária validada com o run id do pai, o SCN e a contagem, para o pai conferir.

    :param destination: Projeto, dataset e bucket.
    :param plan: Plano da tabela.
    :param run_id: Flow run do pai.
    :param snapshot: Foto da carga.
    :param rows: Linhas validadas.
    """
    description = f"Validada para a execução {run_id} no SCN {snapshot.scn}: {rows} linhas."
    bigquery.stamp_table(
        destination.project, destination.dataset_id, plan.temp_id, encode_proof(run_id, snapshot.scn, rows), description
    )


def cleanup(destination: Destination, plans: list[TablePlan], prefixes: list[str], drop_temp: bool = True) -> list[str]:
    """Apaga os arquivos desta execução e, se pedido, as tabelas temporárias; nunca toca nas tabelas finais.

    A limpeza é de melhor esforço: uma falha de rede ou de API ao apagar não derruba uma carga já validada (falha de
    16/12, timeout do GCS na limpeza de NOTAS_NACIONAIS). O que sobrar não atrapalha: o bucket apaga os objetos com
    mais de 1 dia, a próxima carga recria a temporária antes do load, e a marca de validação amarra a temporária ao
    pai que a validou.

    :param destination: Projeto, dataset e bucket.
    :param plans: Planos das tabelas.
    :param prefixes: Prefixos dos arquivos desta execução no bucket.
    :param drop_temp: Se ``False``, mantém as temporárias (um filho bem-sucedido as deixa para o pai publicar).
    :returns: Descrição de cada remoção que falhou; vazia se tudo foi apagado.
    :raises ValueError: Se uma temporária ou um prefixo não passar nas travas de segurança (erro de programação).
    """
    failures: list[str] = []
    if drop_temp:
        for plan in plans:
            try:
                bigquery.delete_temp_table(destination.project, destination.dataset_id, plan.temp_id, TEMP_TABLE_SUFFIX)
            except ValueError:
                raise
            except Exception as error:
                failures.append(f"tabela temporária {plan.temp_id}: {type(error).__name__}: {error}")
    for prefix in prefixes:
        try:
            gcs.delete_prefix(destination.project, destination.bucket, prefix)
        except ValueError:
            raise
        except Exception as error:
            failures.append(f"gs://{destination.bucket}/{prefix}: {type(error).__name__}: {error}")
    return failures
