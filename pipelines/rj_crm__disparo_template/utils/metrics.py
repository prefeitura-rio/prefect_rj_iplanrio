# -*- coding: utf-8 -*-
# pylint: disable='line-too-long'
"""
Métricas de cada execução do flow de disparo.

Guarda, em memória, tudo o que o flow filtra ou descarta (linhas iniciais da query,
duplicados, bloqueios, enricher, filtros de "já recebeu", falhas) e grava uma linha
por execução na tabela `disparos_efetuados_metricas`:

    nome_hsm | data_hora | parametros (JSON) | resumo_execucao (JSON) | partições

Só entram contagens. Nenhum CPF, telefone ou dado pessoal vai para as métricas.
A gravação nunca derruba o disparo: qualquer erro ao salvar é apenas logado.
"""

import json
import math
from datetime import datetime
from typing import Any, Dict, List, Optional

import pandas as pd
from iplanrio.pipelines_utils.bd import create_table_and_upload_to_gcs_task  # pylint: disable=E0611, E0401
from iplanrio.pipelines_utils.logging import log  # pylint: disable=E0611, E0401
from prefect.runtime import flow_run  # pylint: disable=E0611, E0401
from prefect_rj_iplanrio.prefect_ui import flow_run_url  # pylint: disable=E0611, E0401
from pytz import timezone

from pipelines.rj_crm__disparo_template.utils.tasks import create_date_partitions  # pylint: disable=E0611, E0401

FUSO = timezone("America/Sao_Paulo")
MAX_TEXTO_PARAMETRO = 2000
PASTA_METRICAS = "./data_dispatch_metricas/"
COLUNAS_METRICAS = ["nome_hsm", "data_hora", "parametros", "resumo_execucao"]

STATUS_INICIADO = "iniciado"

def _limpar(valor: Any) -> Any:
    """Converte para tipos aceitos pelo JSON: numpy/pandas viram escalares, NaN vira None."""
    if isinstance(valor, dict):
        return {str(k): _limpar(v) for k, v in valor.items()}
    if isinstance(valor, (list, tuple, set)):
        return [_limpar(v) for v in valor]
    if hasattr(valor, "item") and not isinstance(valor, (str, bytes)):
        try:
            valor = valor.item()
        except (ValueError, AttributeError):
            return str(valor)
    if isinstance(valor, float) and (math.isnan(valor) or math.isinf(valor)):
        return None
    if isinstance(valor, (str, int, float, bool)) or valor is None:
        return valor
    return str(valor)


def capturar_parametros(parametros: Dict[str, Any]) -> Dict[str, Any]:
    """Parâmetros do flow em JSON, com textos longos (ex.: a query) truncados."""
    saida: Dict[str, Any] = {}
    for chave, bruto in parametros.items():
        valor = _limpar(bruto)
        if isinstance(valor, str) and len(valor) > MAX_TEXTO_PARAMETRO:
            valor = valor[:MAX_TEXTO_PARAMETRO] + f"... [truncado, {len(valor)} caracteres]"
        saida[chave] = valor
    return saida


def registrar_filtro(tentativa: Dict[str, Any], nome: str, antes: int, depois: int, /, **dados: Any) -> Dict[str, Any]:
    """Registra, dentro de uma tentativa, um filtro que reduz linhas (antes, depois e removidos)."""
    registro = {"antes": int(antes), "depois": int(depois), "removidos": int(antes) - int(depois), **_limpar(dados)}
    tentativa[nome] = registro
    return registro


def contar(df: Optional[pd.DataFrame]) -> int:
    """Número de linhas de um DataFrame, 0 para None."""
    return 0 if df is None else len(df)


def resumo_query(df: pd.DataFrame) -> Dict[str, Any]:
    """Contagens do resultado da query: linhas, colunas, CPFs e telefones únicos e nulos."""
    resumo: Dict[str, Any] = {"linhas": contar(df), "colunas": list(df.columns) if df is not None else []}
    if df is None or df.empty:
        return resumo
    if "cpf" in df.columns:
        resumo["cpfs_unicos"] = int(df["cpf"].nunique())
        resumo["cpfs_nulos"] = int(df["cpf"].isna().sum())
    if "telefone" in df.columns:
        resumo["telefones_unicos"] = int(df["telefone"].nunique())
        resumo["telefones_nulos"] = int(df["telefone"].isna().sum())
    return resumo


def resumo_bloqueio(retirados: Optional[pd.DataFrame]) -> Dict[str, Any]:
    """Resumo dos telefones retirados pelo bloqueio de contatos (ver utils/bloqueio.py)."""
    if retirados is None or retirados.empty:
        return {"telefones_retirados": 0, "por_motivo": {}, "pessoas_sem_numero": 0, "pessoas_trocaram_numero": 0}
    sem_numero = retirados.loc[retirados["cpf_sem_disparo"], "cpf"].nunique()
    trocaram = retirados.loc[retirados["telefone_principal_indicador"] & ~retirados["cpf_sem_disparo"], "cpf"].nunique()
    return {
        "telefones_retirados": len(retirados),
        "por_motivo": {str(k): int(v) for k, v in retirados["motivo"].value_counts().items()},
        "pessoas_sem_numero": int(sem_numero),
        "pessoas_trocaram_numero": int(trocaram),
    }


class DispatchMetrics:
    """Acumula as métricas de uma execução do flow. Python puro, não é uma task."""

    def __init__(self, nome_hsm: str, parametros: Optional[Dict[str, Any]] = None):
        self.nome_hsm = nome_hsm
        self.parametros = capturar_parametros(parametros or {})
        self.inicio = datetime.now(FUSO)
        self.status = STATUS_INICIADO
        self.erro: Optional[str] = None
        self.linhas_query: Optional[int] = None
        self.etapas: List[Dict[str, Any]] = []
        self.attempts: List[Dict[str, Any]] = []
        self.extra: Dict[str, Any] = {}

    # --- coleta ---------------------------------------------------------------
    def etapa(self, nome: str, /, **dados: Any) -> Dict[str, Any]:
        """Registra uma etapa/filtro global (fora do loop de tentativas)."""
        registro = {"etapa": nome, **_limpar(dados)}
        self.etapas.append(registro)
        return registro

    def filtro(self, nome: str, antes: int, depois: int, /, **dados: Any) -> Dict[str, Any]:
        """Registra um filtro que reduz linhas: antes, depois e removidos."""
        return self.etapa(nome, antes=int(antes), depois=int(depois), removidos=int(antes) - int(depois), **dados)

    def nova_tentativa(self, indice: int) -> Dict[str, Any]:
        """Abre o registro de uma tentativa (0 = primeiro envio, 1+ = retentativas)."""
        tentativa: Dict[str, Any] = {"attempt": indice}
        self.attempts.append(tentativa)
        return tentativa

    def etapa_global(self, nome: str) -> Optional[Dict[str, Any]]:
        """Último registro global com esse nome (None se não existir)."""
        for registro in reversed(self.etapas):
            if registro["etapa"] == nome:
                return registro
        return None

    # --- estado final ---------------------------------------------------------
    def finalizar(self, status: str, **dados: Any) -> None:
        """Define o status final. Só o primeiro vale, para um `return` antecipado não ser sobrescrito."""
        if self.status == STATUS_INICIADO:
            self.status = status
            self.extra.update(_limpar(dados))

    def falha(self, exc: BaseException) -> None:
        """Marca a execução como erro, com a mensagem (truncada) da exceção."""
        self.status = "erro"
        self.erro = f"{type(exc).__name__}: {exc}"[:500]

    # --- saída ----------------------------------------------------------------
    def filtrados(self, tentativa: Optional[Dict[str, Any]] = None) -> Dict[str, int]:
        """Quantidades filtradas, por tipo, para a notificação de sucesso (só as maiores que zero)."""
        saida = {
            "cpfs_duplicados": self._removidos("dedup_cpf"),
            "bloqueados": self._removidos("bloqueio"),
            "enricher": self._removidos("enricher"),
        }
        if tentativa:
            saida["sem_telefone"] = tentativa.get("sem_telefone", 0)
            saida["mesma_campanha"] = tentativa.get("mesma_campanha", {}).get("removidos", 0)
            saida["ja_recebeu_hoje"] = tentativa.get("ja_recebeu_hoje", {}).get("removidos", 0)
            saida["telefones_duplicados"] = tentativa.get("dedup_telefone", {}).get("removidos", 0)
        return {k: int(v) for k, v in saida.items() if v and v > 0}

    def _removidos(self, nome: str) -> int:
        registro = self.etapa_global(nome)
        return int(registro.get("removidos", 0)) if registro else 0

    def resumo(self) -> Dict[str, Any]:
        """O JSON de `resumo_execucao`."""
        fim = datetime.now(FUSO)
        try:
            flow_run_id = flow_run.id
            link_flow_run = flow_run_url(flow_run_id)
        except Exception:  # pylint: disable=broad-except
            flow_run_id, link_flow_run = None, None
        resumo = {
            "status": self.status,
            "erro": self.erro,
            "inicio": self.inicio.strftime("%Y-%m-%d %H:%M:%S"),
            "fim": fim.strftime("%Y-%m-%d %H:%M:%S"),
            "duracao_minutos": round((fim - self.inicio).total_seconds() / 60, 1),
            "flow_run_id": flow_run_id,
            "flow_run_url": link_flow_run,
            "linhas_iniciais": self.linhas_query,
            "etapas": self.etapas,
            "attempts": self.attempts,
            **self.extra,
        }
        return _limpar(resumo)

    def to_row(self) -> pd.DataFrame:
        """Uma linha por execução, no schema da tabela."""
        return pd.DataFrame(
            [
                {
                    "nome_hsm": self.nome_hsm,
                    "data_hora": datetime.now(FUSO).strftime("%Y-%m-%d %H:%M:%S"),
                    "parametros": json.dumps(self.parametros, ensure_ascii=False, default=str),
                    "resumo_execucao": json.dumps(self.resumo(), ensure_ascii=False, default=str),
                }
            ],
            columns=COLUNAS_METRICAS,
        )


def salvar_metricas(
    metrics: DispatchMetrics,
    dataset_id: str,
    table_id: str,
    dump_mode: str = "append",
    root_folder: str = PASTA_METRICAS,
) -> bool:
    """
    Grava a linha de métricas no BigQuery (CSV particionado no GCS + tabela externa).

    Usa uma pasta própria (`./data_dispatch_metricas/`), separada de `./data_dispatch/`,
    para o upload do log de disparos não levar junto os arquivos das métricas.
    Nunca levanta exceção: se falhar, só loga, e o disparo não é afetado.

    :returns: True se gravou, False se falhou.
    """
    try:
        partitions_path = create_date_partitions(
            dataframe=metrics.to_row(),
            partition_column="data_hora",
            file_format="csv",
            root_folder=root_folder,
        )
        create_table_and_upload_to_gcs_task(
            data_path=partitions_path,
            dataset_id=dataset_id,
            table_id=table_id,
            dump_mode=dump_mode,
            biglake_table=False,
        )
        log(f"📊 Métricas da execução gravadas em {dataset_id}.{table_id} (status={metrics.status}).")
        return True
    except Exception as erro:  # pylint: disable=broad-except
        log(f"⚠️  Não foi possível gravar as métricas da execução: {erro}", level="warning")
        return False
