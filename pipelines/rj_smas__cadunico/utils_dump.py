# -*- coding: utf-8 -*-
# ruff: noqa

import asyncio
import errno
import os
import shutil
from datetime import datetime
from pathlib import Path
from subprocess import run
from typing import List
from uuid import uuid4
from zipfile import ZipFile
import json

import basedosdados as bd
import pandas as pd
from prefect.utilities.asyncutils import run_sync_in_worker_thread

from iplanrio.pipelines_utils.logging import log
from pipelines.rj_smas__cadunico.utils_logging import (
    FileProcessingLogger,
    log_partition_comparison,
    log_ingestion_summary,
)
from iplanrio.pipelines_utils.bd import (
    create_table_and_upload_to_gcs,
    get_base64_bd_config,
    get_project_id,
)
from iplanrio.pipelines_utils.gcs import get_gcs_client
from iplanrio.pipelines_utils.logging import log
from iplanrio.pipelines_utils.gcs import (
    list_blobs_with_prefix,
    parse_blobs_to_partition_list,
)


def parse_partition_from_filename(blob_name: str) -> str:
    if "_" in blob_name:
        name_parts = blob_name.split("_")[-1].split(".")
    else:
        name_parts = blob_name.split(".")
    partition_info = None

    for name_part in name_parts:
        if name_part.startswith("A") and len(name_part) == 7:
            partition_info = name_part.replace("A", "")
            parsed_date = datetime.strptime(partition_info, "%y%m%d").strftime(
                "%Y-%m-%d"
            )
            return str(parsed_date)
        elif len(name_part) == 8 and name_part.isdigit():
            parsed_date = datetime.strptime(name_part, "%Y%m%d").strftime("%Y-%m-%d")
            return str(parsed_date)
        elif len(name_part) == 6 and name_part.isdigit():
            parsed_date = datetime.strptime(name_part + "01", "%Y%m%d").strftime(
                "%Y-%m-%d"
            )
            return str(parsed_date)
    raise ValueError(f"No partition info found in blob name: {blob_name}")


def parse_txt_first_line(filepath):
    with open(filepath) as f:  # noqa
        first_line = f.readline()
    txt_layout_version = first_line[69:74].strip().replace(".", "")
    dta_extracao_dados_hdr = first_line[82:90].strip()
    txt_date = datetime.strptime(dta_extracao_dados_hdr, "%d%m%Y").strftime("%Y-%m-%d")
    return txt_layout_version, txt_date


def create_table_if_not_exists(
    dataset_id: str,
    table_id: str,
    bucket_name: str,
    biglake_table: bool = True,
) -> bool:
    """
    Create table using BD+ .

    Args:
        dataset_id (str): The dataset ID.
        table_id (str): The table ID.
        bucket_name (str): GCS bucket where the staging data is stored.
        biglake_table (bool): Whether to create a BigLake table.
    """
    os.environ["BASEDOSDADOS_CONFIG"] = get_base64_bd_config(
        project_id=get_project_id(mode="prod"),
        project_id_staging=get_project_id(mode="staging"),
        bucket_name=bucket_name,
    )

    tb = bd.Table(dataset_id=dataset_id, table_id=table_id)
    st = bd.Storage(dataset_id=dataset_id, table_id=table_id)

    table_exists = tb.table_exists(mode="staging")

    if not table_exists:
        mock_data_path = Path("/tmp/mock_data/")
        partition_data_path_file = Path(
            "versao_layout_particao=XXXX/ano_particao=1970/mes_particao=1/data_particao=1970-01-01/delete_this_data.csv"
        )
        mock_data_path_partition_file = mock_data_path / partition_data_path_file
        mock_data_path_partition_file.parent.mkdir(parents=True, exist_ok=True)

        # create mock data csv
        data = {"text": ["delete_this_data"]}
        pd.DataFrame(data).to_csv(mock_data_path_partition_file, index=False)

        # create table
        tb.create(
            path=mock_data_path,
            csv_delimiter="Æ",
            csv_skip_leading_rows=0,
            csv_allow_jagged_rows=False,
            if_storage_data_exists="replace",
            biglake_table=biglake_table,
        )
        log(f"SUCESSFULLY CREATED TABLE: {dataset_id}.{table_id}")
        # delete data from storage
        st.delete_file(
            filename=str(partition_data_path_file),
            mode="staging",
        )
        log(
            f"SUCESSFULLY DELETED DATA FROM STORAGE: staging/{dataset_id}/{table_id}/{str(partition_data_path_file)}"  # noqa
        )
    else:
        log(f"TABLE ALREADY EXISTS: {dataset_id}.{table_id}")

    return table_exists


def append_data_to_storage(
    data_path: str | Path,
    dataset_id: str,
    table_id: str,
    dump_mode: str,
    bucket_name: str,
    biglake_table: bool = True,
) -> str:
    """
    Upload to GCS.

    Args:
        data_path (str | Path): The path to the data.
        dataset_id (str): The dataset ID.
        table_id (str): The table ID.
        dump_mode (str): The dump mode.
        bucket_name (str): GCS bucket where the staging data is stored.
        biglake_table (bool): Whether to create a BigLake table.
    """
    create_table_and_upload_to_gcs(
        data_path=data_path,
        dataset_id=dataset_id,
        table_id=table_id,
        dump_mode=dump_mode,
        biglake_table=biglake_table,
        bucket_name=bucket_name,
    )

    return dataset_id


def free_tmp_gb() -> float:
    """Espaço livre em /tmp, em GB."""
    return shutil.disk_usage("/tmp").free / (1024**3)


def folder_size_gb(folder: Path) -> float:
    """Tamanho dos arquivos de uma pasta, em GB."""
    return sum(f.stat().st_size for f in folder.rglob("*") if f.is_file()) / (1024**3)


def ingest_file_sync(
    blob_name: str,
    bucket_name: str,
    dataset_id: str,
    table_id: str,
    staging_bucket: str,
) -> None:
    """
    Processa um arquivo ZIP: baixa, extrai, divide em chunks, converte para CSV e faz upload.

    Os arquivos locais são apagados ao final, com ou sem erro. Nada é apagado no GCS.

    Args:
        blob_name (str): Nome do blob para ingerir.
        bucket_name (str): Nome do bucket GCS.
        dataset_id (str): ID do dataset de destino.
        table_id (str): ID da tabela de destino.
        staging_bucket (str): Bucket GCS onde os dados de staging são gravados.
    """
    # Inicializar logger estruturado para este arquivo
    partition = parse_partition_from_filename(blob_name)
    file_id = partition
    file_short_name = blob_name.split("/")[-1]

    # Criar diretórios temporários
    output_directory_path: Path = Path("/tmp") / f"ingestion_{uuid4()}"
    output_directory_path.mkdir(parents=True, exist_ok=True)
    temp_directory: Path = Path("/tmp") / str(uuid4())
    temp_directory.mkdir(parents=True, exist_ok=True)

    # Inicializar logger especializado
    file_logger = FileProcessingLogger(file_id, file_short_name)
    staging_partition_prefix = None

    try:
        # ETAPA 1: Download
        file_logger.start_step("Download do arquivo", 1, 8)
        gcs_client = get_gcs_client()
        bucket = gcs_client.bucket(bucket_name)
        blob = bucket.blob(blob_name)
        fname = str(temp_directory / blob_name.rpartition("/")[-1])
        blob.download_to_filename(fname, client=gcs_client)

        file_size_mb = Path(fname).stat().st_size / (1024 * 1024)
        file_logger.start_processing(file_size_mb)
        file_logger.complete_step(True, {"tamanho_mb": file_size_mb})

        # ETAPA 2: Extração
        file_logger.start_step("Extração do ZIP", 2, 8)
        unzip_output_directory = temp_directory / "output"
        unzip_output_directory.mkdir(parents=True, exist_ok=True)
        with ZipFile(fname, "r") as zip_file:
            zip_file.extractall(unzip_output_directory)
        zip_size_gb = Path(fname).stat().st_size / (1024**3)
        Path(fname).unlink()
        log(
            f"🧹 [{partition}] ZIP apagado: {file_short_name} ({zip_size_gb:.1f} GB) | "
            f"extraído: {folder_size_gb(unzip_output_directory):.1f} GB | "
            f"livre em /tmp: {free_tmp_gb():.1f} GB"
        )

        extracted_files = list(unzip_output_directory.glob("*"))
        file_logger.complete_step(True, {"arquivos_extraidos": len(extracted_files)})

        # ETAPA 3: Análise de arquivos TXT
        file_logger.start_step("Análise e divisão de arquivos TXT", 3, 8)
        txt_files = list(unzip_output_directory.glob("*.txt")) + list(
            unzip_output_directory.glob("*.TXT")
        )
        if not txt_files:
            raise ValueError(f"O ZIP {file_short_name} não tem arquivo TXT")

        # Processar arquivos TXT e coletar informações
        txt_files_info = []
        txt_layout_version = None
        txt_date = None
        txt_files_after_split: List[Path] = []
        total_size_gb = 0
        large_files_count = 0

        for txt_file in txt_files:
            txt_layout_version, txt_date = parse_txt_first_line(filepath=txt_file)
            txt_file_size = txt_file.stat().st_size
            txt_file_size_gb = txt_file_size / (1024**3)
            total_size_gb += txt_file_size_gb

            # Coletar info para log consolidado
            txt_files_info.append(
                {
                    "name": txt_file.name,
                    "size_gb": txt_file_size_gb,
                    "layout_version": txt_layout_version,
                    "date": txt_date,
                }
            )

            if txt_file_size > 1e9:
                large_files_count += 1
                # -C mantém as linhas inteiras em cada parte; -b cortaria registros
                result = run(
                    ["split", "-C", "1G", str(txt_file), f"{txt_file}.PART_"],
                    capture_output=True,
                    text=True,
                )
                if result.returncode != 0:
                    raise RuntimeError(
                        f"split falhou em {txt_file.name} (código {result.returncode}): "
                        f"{result.stderr.strip()}"
                    )
                parts = sorted(unzip_output_directory.glob(f"{txt_file.name}.PART_*"))
                free_at_peak_gb = free_tmp_gb()
                txt_file.unlink()
                log(
                    f"🧹 [{partition}] TXT apagado após split: {txt_file.name} "
                    f"({txt_file_size_gb:.1f} GB) → {len(parts)} partes | livre em /tmp: "
                    f"{free_at_peak_gb:.1f} GB no pico → {free_tmp_gb():.1f} GB agora"
                )
                txt_files_after_split.extend(parts)
            else:
                txt_files_after_split.append(txt_file)

        # Log consolidado da análise
        file_logger.log_file_analysis(len(txt_files), txt_files_info)
        txt_files = txt_files_after_split
        file_logger.complete_step(
            True,
            {
                "arquivos_finais": len(txt_files),
                "tamanho_total_gb": total_size_gb,
                "arquivos_grandes": large_files_count,
            },
        )

        # ETAPA 4: Conversão TXT para CSV
        file_logger.start_step("Conversão TXT para CSV", 4, 8)
        csv_files: List[Path] = []
        for txt_file in txt_files:
            csv_file = Path(str(txt_file) + ".csv")
            txt_file.rename(csv_file)
            csv_files.append(csv_file)
        file_logger.complete_step(True, {"csv_files": len(csv_files)})

        # ETAPA 5: Criação de estrutura de partições
        file_logger.start_step("Criação de estrutura de partições", 5, 8)
        partition_warning = partition != txt_date
        year, month, _ = partition.split("-")
        partition_directory = (
            output_directory_path
            / f"versao_layout_particao={txt_layout_version}"
            / f"ano_particao={int(year)}"
            / f"mes_particao={int(month)}"
            / f"data_particao={partition}"
        )
        partition_directory.mkdir(parents=True, exist_ok=True)
        file_logger.complete_step(
            True,
            {
                "partição": partition,
                "data_consistente": not partition_warning,
                "layout_version": txt_layout_version,
            },
        )

        # ETAPA 6: Movimentação de arquivos
        file_logger.start_step("Movimentação de arquivos para estrutura final", 6, 8)
        total_csv_size = 0
        for csv_file in csv_files:
            csv_size_mb = csv_file.stat().st_size / (1024 * 1024)
            total_csv_size += csv_size_mb
            csv_file.rename(partition_directory / csv_file.name)
        file_logger.complete_step(True, {"csv_files_mb": total_csv_size})

        # ETAPA 7: Criação de tabela
        file_logger.start_step("Criação de tabela se necessário", 7, 8)
        create_table_if_not_exists(
            dataset_id=dataset_id,
            table_id=table_id,
            bucket_name=staging_bucket,
        )
        file_logger.complete_step(True)

        # ETAPA 8: Upload para BigQuery/GCS
        file_logger.start_step("Upload para BigQuery/GCS", 8, 8)
        staging_partition_prefix = (
            f"staging/{dataset_id}/{table_id}/"
            f"{partition_directory.relative_to(output_directory_path).as_posix()}/"
        )
        append_data_to_storage(
            data_path=output_directory_path,
            dataset_id=dataset_id,
            table_id=table_id,
            dump_mode="append",
            bucket_name=staging_bucket,
        )
        uploaded = list(gcs_client.list_blobs(staging_bucket, prefix=staging_partition_prefix))
        if len(uploaded) < len(csv_files):
            raise RuntimeError(
                f"Upload incompleto: {len(uploaded)} de {len(csv_files)} arquivo(s) em "
                f"gs://{staging_bucket}/{staging_partition_prefix}"
            )
        file_logger.complete_step(True)

        # Finalização bem-sucedida
        file_logger.complete_processing(
            True,
            {
                "partição": partition,
                "dataset": f"{dataset_id}.{table_id}",
                "csv_files": len(csv_files),
                "size_total_mb": total_csv_size,
            },
        )

    except Exception as e:
        file_logger.complete_processing(False, {"erro": str(e)[:100]})
        if staging_partition_prefix:
            log(
                f"⚠️ O upload falhou e pode ter deixado a partição incompleta em "
                f"gs://{staging_bucket}/{staging_partition_prefix}. Enquanto houver "
                "blobs nela, a data é tratada como ingerida.",
                level="error",
            )
        if isinstance(e, OSError) and e.errno == errno.ENOSPC:
            raise RuntimeError(
                f"Sem espaço no disco do pod ao processar {file_short_name}: {e}"
            ) from e
        raise

    finally:
        # Limpar diretórios temporários
        # Um erro no log não pode esconder o erro original do processamento
        try:
            removed_gb = folder_size_gb(temp_directory) + folder_size_gb(output_directory_path)
        except Exception:
            removed_gb = 0.0
        shutil.rmtree(temp_directory, ignore_errors=True)
        shutil.rmtree(output_directory_path, ignore_errors=True)
        try:
            leftovers = [str(p) for p in (temp_directory, output_directory_path) if p.exists()]
            if leftovers:
                log(
                    f"⚠️ [{partition}] não foi possível apagar: {leftovers} | "
                    f"livre em /tmp: {free_tmp_gb():.1f} GB",
                    level="warning",
                )
            else:
                log(
                    f"🧹 [{partition}] arquivos locais apagados ({removed_gb:.1f} GB) | "
                    f"livre em /tmp: {free_tmp_gb():.1f} GB"
                )
        except Exception:
            pass


def get_existing_partitions(
    prefix: str, bucket_name: str, dataset_id: str, table_id: str
) -> List[str]:
    """
    Lista as partições já processadas na área de staging.

    Args:
        prefix (str): Prefixo do caminho para listar partições.
        bucket_name (str): Nome do bucket GCS.

    Returns:
        List[str]: Lista de partições no formato `YYYY-MM-DD`.
    """
    # Log consolidado da verificação de staging
    log(f"🔍 VERIFICANDO STAGING: {bucket_name}/{prefix}", level="info")
    log(
        f"   🔗 Console: https://console.cloud.google.com/storage/browser/{bucket_name}/staging/{dataset_id}/{table_id}",
        level="info",
    )

    staging_blobs = list_blobs_with_prefix(bucket_name=bucket_name, prefix=prefix)
    staging_partitions = parse_blobs_to_partition_list(staging_blobs)
    staging_partitions = list(set(staging_partitions))

    log(
        f"   📊 Resultado: {len(staging_blobs)} blobs → {len(staging_partitions)} partições únicas",
        level="info",
    )
    return staging_partitions


def get_files_to_ingest(
    prefix: str, partitions: List[str], bucket_name: str
) -> List[str]:
    """
    Identifica arquivos ZIP novos na área raw que ainda não foram processados.

    Args:
        prefix (str): Prefixo do caminho na área raw.
        partitions (List[str]): Lista de partições já processadas.
        bucket_name (str): Nome do bucket GCS.

    Returns:
        List[str]: Lista de nomes de blobs para ingerir.
    """
    # Log consolidado da verificação de raw
    log(f"🔍 VERIFICANDO RAW: {bucket_name}/{prefix}", level="info")
    log(
        f"   🔗 Console: https://console.cloud.google.com/storage/browser/{bucket_name}/{prefix}",
        level="info",
    )

    raw_blobs = list_blobs_with_prefix(bucket_name=bucket_name, prefix=prefix)
    raw_blobs = [
        blob for blob in raw_blobs if blob.name and blob.name.lower().endswith(".zip")
    ]

    # Extract partition information from blobs
    raw_partitions = []
    raw_partitions_blobs = []
    parsing_errors = []

    for blob in raw_blobs:
        if not blob.name:
            continue
        try:
            raw_partitions.append(parse_partition_from_filename(blob.name))
            raw_partitions_blobs.append(blob)
        except Exception as e:
            parsing_errors.append(f"{blob.name}: {str(e)[:50]}")

    # Filter files that are not in the staging area
    files_to_ingest = []
    for blob, partition in zip(raw_partitions_blobs, raw_partitions, strict=False):
        if partition not in partitions:
            files_to_ingest.append(blob.name)

    # Log consolidado dos resultados
    log(
        f"   📊 Resultado: {len(raw_blobs)} ZIPs → {len(raw_partitions)} partições válidas → {len(files_to_ingest)} para ingerir",
        level="info",
    )

    if parsing_errors:
        log(
            f"   ⚠️  Erros de parsing ({len(parsing_errors)}): {parsing_errors[:3]}",
            level="warning",
        )

    # Usar função de comparação consolidada se há arquivos para ingerir
    if files_to_ingest:
        staging_partitions = partitions
        log_partition_comparison(staging_partitions, raw_partitions, files_to_ingest)

    return files_to_ingest


def need_to_ingest(files_to_ingest: list) -> bool:
    """Verifica se existem arquivos para ingerir com log consolidado"""
    need_ingest = len(files_to_ingest) > 0
    status = "✅ SIM" if need_ingest else "❌ NÃO"
    log(
        f"{status} - Necessário ingerir: {len(files_to_ingest)} arquivo(s)",
        level="info",
    )
    return need_ingest


def ingest_files(
    files_to_ingest: List[str],
    bucket_name: str,
    dataset_id: str,
    table_id: str,
    staging_bucket: str,
    max_concurrent: int = 1,
) -> None:
    """
    Processa os arquivos ZIP, `max_concurrent` por vez. Cada ZIP é baixado, extraído,
    enviado para staging e tem seus arquivos locais apagados antes do próximo começar.

    O primeiro erro (download, extração, falta de espaço no disco do pod ou upload)
    para a ingestão: os ZIPs que ainda não começaram são pulados, os que já estão
    rodando terminam, e a função lança `RuntimeError`.

    Args:
        files_to_ingest (List[str]): Lista de nomes de blobs para ingerir.
        bucket_name (str): Nome do bucket GCS.
        dataset_id (str): ID do dataset de destino.
        table_id (str): ID da tabela de destino.
        staging_bucket (str): Bucket GCS onde os dados de staging são gravados.
        max_concurrent (int): Número máximo de ZIPs processados ao mesmo tempo.
    """
    if not files_to_ingest:
        log("❌ Nenhum arquivo para ingerir", level="info")
        return

    total = len(files_to_ingest)
    processing_results = []
    failures = []

    async def _run_async():
        log(
            f"🚀 INICIANDO INGESTÃO: {total} arquivo(s) | Concorrência: {max_concurrent}",
            level="info",
        )

        semaphore = asyncio.Semaphore(max_concurrent)
        stop = asyncio.Event()

        async def _run_with_semaphore(index: int, blob_name: str):
            file_name = blob_name.split("/")[-1]

            async with semaphore:
                if stop.is_set():
                    return

                log(
                    f"📦 [{index}/{total}] {file_name} | livre em /tmp: {free_tmp_gb():.1f} GB",
                    level="info",
                )
                file_start_time = datetime.now()

                try:
                    await run_sync_in_worker_thread(
                        ingest_file_sync,
                        blob_name,
                        bucket_name,
                        dataset_id,
                        table_id,
                        staging_bucket,
                    )
                except Exception as e:
                    stop.set()
                    failures.append((index, file_name, e))
                    processing_results.append(
                        {
                            "file_name": file_name,
                            "success": False,
                            "duration_seconds": (datetime.now() - file_start_time).total_seconds(),
                            "error": f"{type(e).__name__}: {e}",
                            "partition": None,
                            "size_mb": 0,
                        }
                    )
                    return

                processing_results.append(
                    {
                        "file_name": file_name,
                        "success": True,
                        "duration_seconds": (datetime.now() - file_start_time).total_seconds(),
                        "error": None,
                        "partition": parse_partition_from_filename(blob_name),
                        "size_mb": 0,  # Placeholder - seria ideal capturar do processo
                    }
                )

        await asyncio.gather(
            *(
                _run_with_semaphore(index, blob_name)
                for index, blob_name in enumerate(files_to_ingest, start=1)
            )
        )

    asyncio.run(_run_async())

    # Log consolidado final
    log_ingestion_summary(files_to_ingest, max_concurrent, processing_results)

    if failures:
        index, file_name, error = failures[0]
        skipped = total - len(processing_results)
        raise RuntimeError(
            f"Ingestão interrompida: {len(failures)} ZIP(s) falharam, {skipped} não "
            f"processado(s). Primeira falha no ZIP {index}/{total} ({file_name}): "
            f"{type(error).__name__}: {error}"
        ) from error
