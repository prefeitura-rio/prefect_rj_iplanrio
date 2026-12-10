"""Repositório transacional e camada de persistência para o banco PostgreSQL / Cloud SQL da SMTR.

Descrição Técnica & Arquitetura:
Centraliza todas as operações de banco de dados do sistema de triagem. Implementa
o isolamento transacional, a integridade referencial e o controle de idempotência
para evitar duplicidade no reprocessamento de lotes. Responsável por:
1. Buscar e bloquear processos na fila com status PENDENTE_IA.
2. Sincronizar processos recém-ingeridos da caixa JARI no SEI-Rio com a tabela
   `processos_administrativos` e criar as respectivas entradas em `fila_trabalho`.
3. Filtrar processos já triados (status CONCLUIDO_IA) garantindo execução idempotente.
4. Recuperar a calibração tabular ativa (LightGBM e quantis conformais CCCP).
5. Persistir em lote (batch insert) as predições de IA, os 8 sinais epistêmicos,
   a telemetria de tokens/custos e a transição de status da fila.

Fluxo de Dependências:
- Consumidores Diretos:
  * `tasks.py`: invoca `buscar_processos_para_triagem_ou_fallback` na busca de processos
    e `persistir_lote_resultados_ia` ao término da triagem concorrente.
  * `helpers/artifacts.py`: consome `buscar_configuracao_calibracao_ativa` para instanciar
    o calibrador a partir dos parâmetros persistidos em banco.
- Dependências Diretas:
  * `constants.py`: importa os nomes canônicos de tabelas (`TABELA_PROCESSOS`, `TABELA_FILA`,
    `TABELA_PREDICOES`, `TABELA_CALIBRACAO`) e os valores de `StatusProcessamento`.
  * `queries/*.sql`: templates SQL carregados via `load_query`.
  * `prefect.logging`: logger pré-configurado do workspace.
"""

import json
import re
import string
import threading
import unicodedata
from dataclasses import dataclass, field
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

import numpy as np
import psycopg2
import psycopg2.errors
from psycopg2.extras import RealDictCursor, execute_values

from pipelines.rj_smtr__triagem_recursos.constants import (
    CLASSES_HITL_VERDE_PADRAO,
    ESTADOS_EXECUCAO_PIPELINE_VALIDOS,
    LOCAL_PDFS_DIR,
    ORIGENS_ESPELHO_VALIDAS,
    PIPELINE_DIR,
    TABELA_CAIXA_ESPELHO,
    TABELA_CAIXA_RESUMO,
    TABELA_CALIBRACAO,
    TABELA_EVENTOS,
    TABELA_EXECUCOES_PIPELINE,
    TABELA_EXECUCOES_PIPELINE_ERROS,
    TABELA_FILA,
    TABELA_PAPEIS,
    TABELA_PREDICOES,
    TABELA_PROCESSOS,
    TABELA_REVISOES,
    TIPOS_EVENTO_VALIDOS,
    VIEW_CAIXA_STATUS,
    VIEW_PREDICAO_ATUAL,
    StatusProcessamento,
)
from prefect_rj_iplanrio.logging import get_logger

logger = get_logger(__name__)
MIN_PAGINAS_VAZIAS_SALTO = 2


def load_query(anchor: str, name: str, **kwargs: Any) -> str:
    """Load and render an external SQL template from `queries/`.

    :param anchor: Reference module file path.
    :param name: SQL filename without `.sql` extension.
    :returns: Rendered SQL query string.
    """
    sql_path = Path(anchor).parent / "queries" / f"{name}.sql"
    if not sql_path.exists():
        sql_path = PIPELINE_DIR / "queries" / f"{name}.sql"
    with sql_path.open(encoding="utf-8") as sql_file:
        raw_sql = sql_file.read()
    raw_sql = re.sub(r"\{#.*?#\}", "", raw_sql, flags=re.DOTALL)
    template = string.Template(raw_sql)
    return template.safe_substitute(**kwargs)


def converter_valor_para_sql_null(valor: Any) -> float | None:
    """Converte np.nan ou None para None (SQL NULL), senão float.

    :param valor: Valor de entrada numérico ou nulo.
    :returns: Float válido ou None.
    """
    if valor is None:
        return None
    try:
        val = float(valor)
        return None if np.isnan(val) else val
    except (ValueError, TypeError):
        return None


def buscar_configuracao_calibracao_ativa(db_url: str) -> dict[str, Any]:
    """Recupera a configuração ativa de calibração persistida no PostgreSQL.

    :param db_url: URL de conexão do PostgreSQL (local ou Cloud SQL).
    :returns: Dicionário com parâmetros puros, quantis e modelo textual do LightGBM.
    :raises RuntimeError: Caso nenhuma configuração ativa seja encontrada.
    """
    query = load_query(
        str(PIPELINE_DIR / "flow.py"),
        "buscar_configuracao_calibracao_ativa",
        tabela_calibracao=TABELA_CALIBRACAO,
    )
    conn = psycopg2.connect(db_url)
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cursor:
            cursor.execute(query)
            row = cursor.fetchone()
            if not row:
                raise RuntimeError(
                    "Nenhuma configuração de calibração ativa (ativo = TRUE) encontrada no banco. "
                    "Execute o script de seed para inicializar os parâmetros."
                )

            res = dict(row)
            for campo_json in [
                "medianas_imputacao",
                "medias_scaler",
                "desvios_scaler",
                "quantis_conformais_cccp",
                "estatisticas_classes",
            ]:
                if isinstance(res.get(campo_json), str):
                    res[campo_json] = json.loads(res[campo_json])
            return res
    finally:
        conn.close()


def _parse_data_autuacao(valor: Any) -> date | None:
    """Converte data textual vinda do SEI (ex.: DD/MM/AAAA ou YYYY-MM-DD) para `date`."""
    if isinstance(valor, datetime):
        return valor.date()
    if isinstance(valor, date):
        return valor
    if not valor:
        return None
    bruto = str(valor).strip()
    if not bruto:
        return None
    for fmt in ("%d/%m/%Y", "%Y-%m-%d", "%d/%m/%Y %H:%M:%S", "%Y-%m-%dT%H:%M:%S", "%Y-%m-%d %H:%M:%S"):
        try:
            return datetime.strptime(bruto[:19], fmt).date()  # noqa: DTZ007
        except ValueError:
            continue
    return None


def _possui_coluna_protocolo_documento(cursor: Any) -> bool:
    """Verifica se `processos_administrativos.protocolo_documento_sei` ja existe no schema atual."""
    cursor.execute(
        "SELECT 1 FROM information_schema.columns "
        "WHERE table_schema = current_schema() "
        "  AND table_name = %s "
        "  AND column_name = %s",
        (TABELA_PROCESSOS, "protocolo_documento_sei"),
    )
    return cursor.fetchone() is not None


STATUSES_JA_TRATADOS: tuple[str, ...] = (
    StatusProcessamento.CONCLUIDO_IA.value,
    StatusProcessamento.PROCESSANDO_IA.value,
    StatusProcessamento.ERRO_PROCESSAMENTO.value,
)


def _filtrar_ja_triados_cursor(cursor: Any, query: str, numeros_processos_sei: list[str]) -> set[str]:
    """Consulta no cursor atual quais numeros SEI ja constam concluidos, ativos ou com erro."""
    if not numeros_processos_sei:
        return set()
    cursor.execute(query, (numeros_processos_sei, list(STATUSES_JA_TRATADOS)))
    return {str(row[0]) for row in cursor.fetchall()}


def filtrar_processos_ja_triados(db_url: str, numeros_processos_sei: list[str]) -> list[str]:
    """Retorna a lista de números SEI que já foram triados (status CONCLUIDO_IA).

    :param db_url: URL de conexão do PostgreSQL.
    :param numeros_processos_sei: Lista de identificadores SEI para conferência.
    :returns: Lista de identificadores que já constam concluídos no banco.
    """
    if not numeros_processos_sei:
        return []

    query = load_query(
        str(PIPELINE_DIR / "flow.py"),
        "filtrar_processos_ja_triados",
        tabela_processos=TABELA_PROCESSOS,
        tabela_fila=TABELA_FILA,
    )
    conn = psycopg2.connect(db_url)
    try:
        with conn.cursor() as cursor:
            return list(_filtrar_ja_triados_cursor(cursor, query, numeros_processos_sei))
    finally:
        conn.close()


def recuperar_processos_travados(cursor: Any, timeout_minutos: int = 30) -> int:
    """Recupera itens que ficaram presos em PROCESSANDO_IA alem do tempo limite."""
    query = load_query(
        str(PIPELINE_DIR / "flow.py"),
        "recuperar_processos_travados",
        tabela_fila=TABELA_FILA,
    )
    cursor.execute(query, (timeout_minutos,))
    return int(cursor.rowcount)


def buscar_processos_para_triagem(
    db_url: str,
    modo: str = "INCREMENTAL",
    limite: int = 300,
    data_inicio: str | None = None,
    data_fim: str | None = None,
) -> list[dict[str, Any]]:
    """Busca e reserva atomicamente processos na fila de trabalho com status PENDENTE_IA."""
    origem_alvo = "MENSAL" if modo.upper() == "INCREMENTAL" else "PASSIVO"

    query = load_query(
        str(PIPELINE_DIR / "flow.py"),
        "buscar_processos_para_triagem",
        tabela_processos=TABELA_PROCESSOS,
        tabela_fila=TABELA_FILA,
    )

    conn = psycopg2.connect(db_url)
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cursor:
            # 1. Recupera processos presos em PROCESSANDO_IA por mais de 30 minutos
            recuperados = recuperar_processos_travados(cursor, timeout_minutos=30)
            if recuperados > 0:
                logger.warning("Fila: %d processo(s) travado(s) recuperado(s) para PENDENTE_IA.", recuperados)

            # 2. Reserva atomica com SKIP LOCKED e atualizacao imediata para PROCESSANDO_IA
            cursor.execute(
                query,
                (
                    StatusProcessamento.PENDENTE_IA.value,
                    origem_alvo,
                    data_inicio,
                    data_inicio,
                    data_fim,
                    data_fim,
                    limite,
                ),
            )
            processos = [dict(r) for r in cursor.fetchall()]
        conn.commit()
        return processos
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def _montar_tupla_predicao(r: dict[str, Any]) -> tuple[Any, ...]:
    """Extrai a tupla ordenada de inserção em `predicoes_pipeline` para um resultado válido."""
    sinais = r.get("sinais_epistemicos", {})
    auditoria = r.get("auditoria_sistema", {})
    return (
        r["processo_id"],
        r.get("calibracao_id"),
        r.get("modelo_llm", "vertex/gemini-3.7-flash"),
        r.get("versao_prompt", "v4_baseline"),
        r.get("id_documento_sei"),
        r["n1_classe_predita"],
        r["n1_encaminhamento"],
        r["n1_cot_justificativa"],
        r["n1_lauda_evidencia"],
        r.get("n1_frase_citada", ""),
        r.get("n1_tipo_citacao", "FATO_DECLARADO"),
        float(sinais.get("fuzz_ratio", 0.0)),
        float(sinais.get("token_containment", 0.0)),
        float(sinais.get("exact_match", 0.0)),
        float(sinais.get("adversarial_density", 0.0)),
        float(sinais.get("sim_centroid_pred", 0.0)),
        converter_valor_para_sql_null(sinais.get("mahalanobis_dist")),
        float(sinais.get("is_manuscrito", 0.0)),
        float(sinais.get("tesseract_mean_conf", 0.0)),
        auditoria.get("prefixo_auto"),
        auditoria.get("codigo_status"),
        auditoria.get("fase_descricao"),
        bool(auditoria.get("possui_espelho_nada_consta", True)),
        float(r["probabilidade_calibrada"]),
        r["conjunto_conformal"],
        int(r["tamanho_conjunto_conformal"]),
        bool(r["estagio2_executado"]),
        r.get("n2_classe_predita"),
        r.get("n2_cot_justificativa"),
        converter_valor_para_sql_null(r.get("n2_delta_cot_dispersao")),
        converter_valor_para_sql_null(r.get("n2_log_odds_atualizado")),
        float(r["probabilidade_final"]),
        r["rota_execucao"],
        r["faixa_operacional"],
        int(r.get("tokens_prompt_total", 0)),
        int(r.get("tokens_completion", 0)),
        int(r.get("tokens_cached", 0)),
        float(r.get("custo_real_usd", r.get("custo_estimado_usd", 0.0))),
        float(r.get("custo_sem_cache_usd", 0.0)),
        float(r.get("economia_cache_usd", 0.0)),
        float(r.get("custo_real_usd", r.get("custo_estimado_usd", 0.0))),
        float(r.get("tempo_execucao_s", 0.0)),
    )


def _extrair_mensagem_erro(resultado: dict[str, Any]) -> str:
    """Obtém mensagem resumida de erro para gravação em `fila_trabalho.ultima_mensagem_erro`."""
    auditoria = resultado.get("auditoria_sistema") or {}
    bruto = str(auditoria.get("erro_detalhado") or resultado.get("n1_cot_justificativa") or "").strip()
    return bruto[:1000]


def persistir_lote_resultados_ia(db_url: str, resultados: list[dict[str, Any]]) -> None:  # noqa: PLR0912, PLR0915
    """Persiste predições válidas e atualiza documentos/fila (sem predição falsa em ERRO_PROCESSAMENTO).

    :param db_url: URL de conexão do PostgreSQL.
    :param resultados: Lista de predições e erros consolidados pelo pipeline.
    :raises Exception: Propaga exceções de persistência com rollback atômico.
    """
    if not resultados:
        return

    resultados_sucesso = [
        r for r in resultados if r.get("status_fila") != StatusProcessamento.ERRO_PROCESSAMENTO.value
    ]
    resultados_erro = [
        r for r in resultados if r.get("status_fila") == StatusProcessamento.ERRO_PROCESSAMENTO.value
    ]

    valores_predicoes = [_montar_tupla_predicao(r) for r in resultados_sucesso]

    query_predicoes = load_query(
        str(PIPELINE_DIR / "flow.py"),
        "insert_predicoes",
        tabela_predicoes=TABELA_PREDICOES,
    )
    query_update_fila = load_query(
        str(PIPELINE_DIR / "flow.py"),
        "update_status_fila",
        tabela_fila=TABELA_FILA,
    )
    query_update_erro_fila = load_query(
        str(PIPELINE_DIR / "flow.py"),
        "update_erro_fila",
        tabela_fila=TABELA_FILA,
    )
    query_update_doc = load_query(
        str(PIPELINE_DIR / "flow.py"),
        "update_processo_documento",
        tabela_processos=TABELA_PROCESSOS,
    )
    query_update_proto = load_query(
        str(PIPELINE_DIR / "flow.py"),
        "update_processo_protocolo_documento",
        tabela_processos=TABELA_PROCESSOS,
    )
    query_update_data_aut = load_query(
        str(PIPELINE_DIR / "flow.py"),
        "update_processo_data_autuacao",
        tabela_processos=TABELA_PROCESSOS,
    )

    docs_por_proc: dict[str, str] = {}
    protos_por_proc: dict[str, str] = {}
    datas_por_proc: dict[str, date] = {}
    for r in resultados:
        proc_id = r.get("processo_id")
        if not proc_id:
            continue
        pid_str = str(proc_id)
        doc_raw = str(r.get("id_documento_sei") or "").strip()
        if doc_raw:
            primeiro_doc = doc_raw.split(",")[0].strip()[:64]
            if primeiro_doc:
                docs_por_proc.setdefault(pid_str, primeiro_doc)
        proto_raw = str(r.get("protocolo_documento_sei") or "").strip()[:64]
        if proto_raw:
            protos_por_proc.setdefault(pid_str, proto_raw)
        dt_aut = _parse_data_autuacao(r.get("data_autuacao"))
        if dt_aut is not None:
            datas_por_proc.setdefault(pid_str, dt_aut)

    docs_para_atualizar = list(docs_por_proc.items())
    protos_para_atualizar = list(protos_por_proc.items())
    datas_para_atualizar = list(datas_por_proc.items())

    ids_sucesso = list({str(r["processo_id"]) for r in resultados_sucesso if r.get("processo_id")})
    erros_por_proc: dict[str, str] = {}
    for r in resultados_erro:
        if r.get("processo_id"):
            erros_por_proc[str(r["processo_id"])] = _extrair_mensagem_erro(r)
    erros_fila = [
        (pid, StatusProcessamento.ERRO_PROCESSAMENTO.value, msg) for pid, msg in erros_por_proc.items()
    ]

    conn = psycopg2.connect(db_url)
    try:
        with conn.cursor() as cursor:
            if valores_predicoes:
                execute_values(cursor, query_predicoes, valores_predicoes)

            if docs_para_atualizar:
                execute_values(cursor, query_update_doc, docs_para_atualizar)

            if protos_para_atualizar and _possui_coluna_protocolo_documento(cursor):
                execute_values(cursor, query_update_proto, protos_para_atualizar)

            if datas_para_atualizar:
                execute_values(cursor, query_update_data_aut, datas_para_atualizar)

            if ids_sucesso:
                cursor.execute(
                    query_update_fila,
                    (StatusProcessamento.CONCLUIDO_IA.value, ids_sucesso),
                )
            if erros_fila:
                execute_values(cursor, query_update_erro_fila, erros_fila)
        conn.commit()
        logger.info(
            "Lote persistido no banco: %d sucesso(s), %d erro(s) de processamento.",
            len(resultados_sucesso),
            len(resultados_erro),
        )
    except Exception as exc:
        conn.rollback()
        logger.error("Erro ao persistir lote no banco de dados: %s", exc)
        raise
    finally:
        conn.close()


def registrar_processo_e_enfileirar(  # noqa: PLR0913, PLR0917
    cursor: Any,
    query_upsert_proc: str,
    query_enfileirar: str,
    numero_sei: str,
    id_procedimento_sei: str | None,
    id_documento_sei: str | None,
    numero_auto_infracao: str,
    origem_lote: str,
    data_autuacao: date | None = None,
) -> str:
    """Insere ou atualiza processo em `processos_administrativos` e garante entrada na fila."""
    doc_principal = id_documento_sei.split(",")[0].strip() if id_documento_sei else None
    cursor.execute(
        query_upsert_proc,
        (
            numero_sei[:32],
            str(id_procedimento_sei)[:32] if id_procedimento_sei else None,
            str(doc_principal)[:64] if doc_principal else None,
            str(numero_auto_infracao or "AUTO_SEI")[:20],
            origem_lote,
            data_autuacao,
        ),
    )
    row = cursor.fetchone()
    if not row:
        raise RuntimeError(f"Upsert de {numero_sei} não retornou processo_id.")
    proc_id = str(row[0])
    cursor.execute(
        query_enfileirar,
        (proc_id, StatusProcessamento.PENDENTE_IA.value, proc_id),
    )
    return proc_id


def _resolver_data_item_sei(
    item: dict[str, Any],
    cliente_sei: Any | None,
    datas_cache: dict[str, date | None],
) -> date | None:
    """Obtém a data de autuação de um processo SEI com cache e fallback via ``/atividade/listar``."""
    dt_direta = _parse_data_autuacao(item.get("data_autuacao"))
    if dt_direta is not None:
        return dt_direta
    id_proc = str(item.get("id_procedimento_sei") or "").strip()
    if not id_proc:
        return None
    if id_proc in datas_cache:
        return datas_cache[id_proc]
    if cliente_sei is not None and hasattr(cliente_sei, "consultar_data_autuacao_processo"):
        num_sei = str(item.get("numero_processo_sei") or item.get("numero_processo") or "").strip() or None
        dt_str = cliente_sei.consultar_data_autuacao_processo(id_proc, numero_processo_sei=num_sei)
        dt_resolvida = _parse_data_autuacao(dt_str)
    else:
        dt_resolvida = None
    datas_cache[id_proc] = dt_resolvida
    return dt_resolvida


def _avaliar_pagina_sei(  # noqa: PLR0912, PLR0913, PLR0915
    cursor: Any,
    query_ja_triados: str,
    pagina_processos: list[dict[str, Any]],
    *,
    apenas_nao_atribuidos: bool,
    ignorar_com_marcador: bool,
    ordem_mais_antigos: bool,
    cliente_sei: Any | None = None,
    dt_inicio: date | None = None,
    dt_fim: date | None = None,
    datas_cache: dict[str, date | None] | None = None,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Filtra processos de uma página do SEI contra o banco, marcador/atribuição e janela de datas."""
    cache = datas_cache if datas_cache is not None else {}
    filtrar_data = dt_inicio is not None or dt_fim is not None

    min_dt_pg: date | None = None
    max_dt_pg: date | None = None
    pagina_toda_dentro = not filtrar_data
    antes_data_inicio = False
    apos_data_fim = False

    if filtrar_data and pagina_processos:
        dt_primeiro = _resolver_data_item_sei(pagina_processos[0], cliente_sei, cache)
        dt_ultimo = (
            _resolver_data_item_sei(pagina_processos[-1], cliente_sei, cache)
            if len(pagina_processos) > 1
            else dt_primeiro
        )
        datas_borda = [d for d in (dt_primeiro, dt_ultimo) if d is not None]
        if datas_borda:
            min_dt_pg = min(datas_borda)
            max_dt_pg = max(datas_borda)
            if dt_inicio is not None and max_dt_pg < dt_inicio:
                antes_data_inicio = True
            elif dt_fim is not None and min_dt_pg > dt_fim:
                apos_data_fim = True
            elif (dt_inicio is None or min_dt_pg >= dt_inicio) and (dt_fim is None or max_dt_pg <= dt_fim):
                pagina_toda_dentro = True

    if antes_data_inicio or apos_data_fim:
        return [], {
            "lidos": len(pagina_processos),
            "ja_no_banco": 0,
            "pulados_sei": 0,
            "fora_data": len(pagina_processos),
            "antes_data_inicio": antes_data_inicio,
            "apos_data_fim": apos_data_fim,
            "min_data": min_dt_pg.isoformat() if min_dt_pg else None,
            "max_data": max_dt_pg.isoformat() if max_dt_pg else None,
        }

    numeros_pagina = [
        str(p.get("numero_processo_sei") or p.get("numero_processo") or "").strip()
        for p in pagina_processos
    ]
    numeros_validos = [n for n in dict.fromkeys(numeros_pagina) if n]
    ja_triados = _filtrar_ja_triados_cursor(cursor, query_ja_triados, numeros_validos)

    itens_ordenados = reversed(pagina_processos) if ordem_mais_antigos else pagina_processos
    elegiveis: list[dict[str, Any]] = []
    pulados_sei = 0
    fora_data = 0

    for p in itens_ordenados:
        num_sei = str(p.get("numero_processo_sei") or p.get("numero_processo") or "").strip()
        if not num_sei or num_sei in ja_triados:
            continue
        if ignorar_com_marcador and p.get("marcador"):
            pulados_sei += 1
            continue
        if apenas_nao_atribuidos and p.get("usuario_atribuido_sigla"):
            pulados_sei += 1
            continue
        if filtrar_data and not pagina_toda_dentro:
            dt_item = _resolver_data_item_sei(p, cliente_sei, cache)
            if dt_item is None:
                fora_data += 1
                continue
            if (dt_inicio is not None and dt_item < dt_inicio) or (dt_fim is not None and dt_item > dt_fim):
                fora_data += 1
                continue
            item_enriquecido = {**p, "data_autuacao": dt_item.isoformat()}
        elif filtrar_data and not p.get("data_autuacao"):
            id_proc = str(p.get("id_procedimento_sei") or "").strip()
            dt_cached = cache.get(id_proc)
            item_enriquecido = {**p, "data_autuacao": dt_cached.isoformat()} if dt_cached is not None else p
        else:
            item_enriquecido = p
        elegiveis.append(item_enriquecido)

    stats: dict[str, Any] = {
        "lidos": len(pagina_processos),
        "ja_no_banco": len(ja_triados),
        "pulados_sei": pulados_sei,
        "fora_data": fora_data,
        "antes_data_inicio": False,
        "apos_data_fim": False,
        "min_data": min_dt_pg.isoformat() if min_dt_pg else None,
        "max_data": max_dt_pg.isoformat() if max_dt_pg else None,
    }
    return elegiveis, stats


def _iterar_candidatos_sei_inteligente(  # noqa: PLR0912, PLR0913, PLR0915
    cliente_sei: Any,
    cursor: Any,
    query_ja_triados: str,
    *,
    tam_pagina: int,
    apenas_nao_atribuidos: bool,
    ignorar_com_marcador: bool,
    ordem_mais_antigos: bool,
    pagina_inicial_sei: int | None,
    dt_inicio: date | None = None,
    dt_fim: date | None = None,
) -> Any:
    """Itera páginas do SEI começando pelos mais antigos (fim da caixa) com salto exponencial e filtro de data."""
    pag_0, total_itens = cliente_sei.listar_pagina_caixa_com_total(limit=tam_pagina, start=0)
    if not pag_0:
        return

    cache: dict[int, tuple[list[dict[str, Any]], dict[str, Any]]] = {}
    datas_cache: dict[str, date | None] = {}

    def obter_ou_avaliar(
        pag_idx: int,
        raw_preloaded: list[dict[str, Any]] | None = None,
    ) -> tuple[list[dict[str, Any]], dict[str, Any]]:
        if pag_idx in cache:
            return cache[pag_idx]
        itens_raw = (
            raw_preloaded
            if raw_preloaded is not None
            else cliente_sei.listar_pagina_caixa_com_total(limit=tam_pagina, start=pag_idx)[0]
        )
        res = _avaliar_pagina_sei(
            cursor,
            query_ja_triados,
            itens_raw,
            apenas_nao_atribuidos=apenas_nao_atribuidos,
            ignorar_com_marcador=ignorar_com_marcador,
            ordem_mais_antigos=ordem_mais_antigos,
            cliente_sei=cliente_sei,
            dt_inicio=dt_inicio,
            dt_fim=dt_fim,
            datas_cache=datas_cache,
        )
        cache[pag_idx] = res
        return res

    ultima_pagina = max(0, (total_itens - 1) // tam_pagina) if total_itens > 0 else 0
    if not ordem_mais_antigos or ultima_pagina == 0:
        el_0, st_0 = obter_ou_avaliar(0, pag_0)
        yield (0, ultima_pagina, el_0, st_0)
        if ultima_pagina > 0 and not ordem_mais_antigos:
            for pag_idx in range(1, ultima_pagina + 1):
                el_p, st_p = obter_ou_avaliar(pag_idx)
                if not st_p["lidos"]:
                    break
                yield (pag_idx, ultima_pagina, el_p, st_p)
                if dt_inicio is not None and st_p.get("antes_data_inicio"):
                    break
        return

    cursor_pag = ultima_pagina if pagina_inicial_sei is None else max(0, min(ultima_pagina, pagina_inicial_sei))
    vazias_consecutivas = 0

    while cursor_pag >= 0:
        el_pg, st_pg = obter_ou_avaliar(cursor_pag, pag_0 if cursor_pag == 0 else None)
        yield (cursor_pag, ultima_pagina, el_pg, st_pg)

        # Em varredura reversa (antigos -> recentes), ao ultrapassar dt_fim não há mais itens na janela.
        if dt_fim is not None and st_pg.get("apos_data_fim"):
            logger.info(
                "SEI filtro de data: página %d/%d ultrapassou data_fim (%s > %s). Encerrando varredura.",
                cursor_pag,
                ultima_pagina,
                st_pg.get("min_data"),
                dt_fim.isoformat(),
            )
            break

        if el_pg:
            vazias_consecutivas = 0
            cursor_pag -= 1
            continue

        vazias_consecutivas += 1
        if vazias_consecutivas < MIN_PAGINAS_VAZIAS_SALTO or cursor_pag == 0:
            cursor_pag -= 1
            continue

        passo = 1
        high_vazia = cursor_pag
        low_nao_vazia: int | None = None
        overshoot_pos_fim: int | None = None
        while high_vazia - passo >= 0:
            probe = high_vazia - passo
            el_probe, st_probe = obter_ou_avaliar(probe, pag_0 if probe == 0 else None)
            if el_probe:
                low_nao_vazia = probe
                break
            if dt_fim is not None and st_probe.get("apos_data_fim"):
                overshoot_pos_fim = probe
                break
            high_vazia = probe
            passo *= 2

        if low_nao_vazia is None and overshoot_pos_fim is not None:
            # O salto ultrapassou data_fim: reduz binariamente até voltar para dentro da janela [dt_inicio, dt_fim].
            lo_b, hi_b = overshoot_pos_fim + 1, high_vazia - 1
            while lo_b <= hi_b:
                mid = (lo_b + hi_b) // 2
                el_m, st_m = obter_ou_avaliar(mid, pag_0 if mid == 0 else None)
                if el_m:
                    low_nao_vazia = mid
                    break
                if st_m.get("apos_data_fim"):
                    lo_b = mid + 1
                else:
                    hi_b = mid - 1

        if low_nao_vazia is None:
            if overshoot_pos_fim is None and high_vazia > 0 and obter_ou_avaliar(0, pag_0)[0]:
                low_nao_vazia = 0
            else:
                break

        lo, hi = low_nao_vazia, high_vazia - 1
        fronteira = low_nao_vazia
        while lo <= hi:
            mid = (lo + hi) // 2
            if obter_ou_avaliar(mid, pag_0 if mid == 0 else None)[0]:
                fronteira = mid
                lo = mid + 1
            else:
                hi = mid - 1

        logger.info(
            "SEI salto inteligente: pulando páginas já processadas/fora da janela até a fronteira %d/%d.",
            fronteira,
            ultima_pagina,
        )
        vazias_consecutivas = 0
        cursor_pag = fronteira


def buscar_processos_para_triagem_ou_fallback(  # noqa: PLR0912, PLR0913, PLR0915, PLR0917
    db_url: str,
    is_local: bool = False,
    fonte_pdf: str = "sei",
    cliente_sei: Any | None = None,
    modo: str = "INCREMENTAL",
    limite: int = 300,
    data_inicio: str | None = None,
    data_fim: str | None = None,
    arquivos_especificos: list[Any] | None = None,
    apenas_nao_atribuidos: bool = True,
    ignorar_com_marcador: bool = True,
    ordem_mais_antigos: bool = True,
    pagina_inicial_sei: int | None = None,
) -> list[dict[str, Any]]:
    """Consulta ou filtra os processos elegíveis para triagem (fail-fast em cloud/staging).

    :param db_url: URL de conexão do PostgreSQL.
    :param is_local: Permite fallback em memória apenas quando True e fonte_pdf == 'local'.
    :param fonte_pdf: "local" para PDFs em disco ou "sei" para integração direta.
    :param cliente_sei: Cliente do SEI com listar_processos_caixa().
    :param modo: Modo de processamento (INCREMENTAL ou PASSIVO).
    :param limite: Quantidade máxima de processos a processar.
    :param data_inicio: Filtro temporal inicial opcional.
    :param data_fim: Filtro temporal final opcional.
    :param arquivos_especificos: Lista opcional pré-selecionada de arquivos ou dicionários.
    :returns: Lista de processos estruturados para a triagem.
    """
    origem_lote_val = "PASSIVO" if modo.upper() == "PASSIVO" else "MENSAL"

    if arquivos_especificos:
        logger.info(
            "Processando lista específica de %d arquivos fornecidos.",
            len(arquivos_especificos),
        )
        lista_proc: list[dict[str, Any]] = []
        conn = None
        cursor = None
        query_upsert_proc = ""
        query_enfileirar = ""
        try:
            conn = psycopg2.connect(db_url)
            cursor = conn.cursor()
            query_upsert_proc = load_query(
                str(PIPELINE_DIR / "flow.py"),
                "upsert_processo_sei",
                tabela_processos=TABELA_PROCESSOS,
            )
            query_enfileirar = load_query(
                str(PIPELINE_DIR / "flow.py"),
                "enfileirar_processo",
                tabela_fila=TABELA_FILA,
            )
        except Exception as exc:
            if not is_local or fonte_pdf != "local":
                raise RuntimeError(f"Banco inacessível para registrar arquivos_especificos: {exc}") from exc
            logger.warning("Banco local inacessível (%s). Usando IDs em memória.", exc)
            conn = None
            cursor = None

        try:
            for i, item in enumerate(arquivos_especificos[:limite], 1):
                if isinstance(item, dict):
                    nome = item.get("nome_arquivo_origem") or item.get("arquivo") or ""
                    num_sei = str(
                        item.get("numero_processo_sei") or (f"SEI-{Path(nome).stem[:28]}" if nome else f"SEI-{i}")
                    )
                    id_proc = item.get("id_procedimento_sei") or item.get("id_procedimento")
                    id_doc = item.get("id_documento_sei") or item.get("id_documento")
                    auto = str(item.get("numero_auto_infracao") or item.get("descricao_auto") or "AUTO_SEI")[:20]
                    p_id = item.get("processo_id")
                    extra = {
                        "data_autuacao": item.get("data_autuacao"),
                        "ouro_hipotese": item.get("ouro_hipotese"),
                        "ouro_encaminhamento": item.get("ouro_encaminhamento"),
                    }
                else:
                    nome = item if isinstance(item, str) else item.name
                    num_sei = f"SEI-{Path(nome).stem[:28]}"
                    id_proc = None
                    id_doc = None
                    auto = "AUTO_LOCAL"
                    p_id = None
                    extra = {"data_autuacao": None, "ouro_hipotese": None, "ouro_encaminhamento": None}

                if not p_id and cursor:
                    p_id = registrar_processo_e_enfileirar(
                        cursor=cursor,
                        query_upsert_proc=query_upsert_proc,
                        query_enfileirar=query_enfileirar,
                        numero_sei=num_sei,
                        id_procedimento_sei=str(id_proc) if id_proc else None,
                        id_documento_sei=str(id_doc) if id_doc else None,
                        numero_auto_infracao=auto,
                        origem_lote=origem_lote_val,
                        data_autuacao=_parse_data_autuacao(extra.get("data_autuacao")),
                    )

                if not p_id:
                    if not is_local or fonte_pdf != "local":
                        raise RuntimeError(f"Falha ao obter processo_id real no banco para {num_sei}.")
                    p_id = f"00000000-0000-0000-0000-{i:012d}"

                lista_proc.append(
                    {
                        "processo_id": str(p_id),
                        "numero_processo_sei": num_sei,
                        "id_documento_sei": str(id_doc) if id_doc else None,
                        "id_procedimento_sei": str(id_proc) if id_proc else None,
                        "numero_auto_infracao": auto,
                        "nome_arquivo_origem": nome,
                        **extra,
                    }
                )
            if conn:
                conn.commit()
        except Exception:
            if conn:
                conn.rollback()
            raise
        finally:
            if conn:
                conn.close()
        return lista_proc

    if fonte_pdf == "sei":
        if cliente_sei is None:
            raise RuntimeError("cliente_sei obrigatório quando fonte_pdf='sei'.")
        dt_inicio_filtro = _parse_data_autuacao(data_inicio)
        dt_fim_filtro = _parse_data_autuacao(data_fim)
        logger.info(
            "Listando processos da caixa da JARI no SEI (limite=%d | mais_antigos=%s | sem_marcador=%s | "
            "nao_atribuidos=%s | data_inicio=%s | data_fim=%s)...",
            limite,
            ordem_mais_antigos,
            ignorar_com_marcador,
            apenas_nao_atribuidos,
            dt_inicio_filtro.isoformat() if dt_inicio_filtro else "—",
            dt_fim_filtro.isoformat() if dt_fim_filtro else "—",
        )

        query_ja_triados = load_query(
            str(PIPELINE_DIR / "flow.py"),
            "filtrar_processos_ja_triados",
            tabela_processos=TABELA_PROCESSOS,
            tabela_fila=TABELA_FILA,
        )
        query_upsert_proc = load_query(
            str(PIPELINE_DIR / "flow.py"),
            "upsert_processo_sei",
            tabela_processos=TABELA_PROCESSOS,
        )
        query_enfileirar = load_query(
            str(PIPELINE_DIR / "flow.py"),
            "enfileirar_processo",
            tabela_fila=TABELA_FILA,
        )

        total_lidos = 0
        total_ja_triados = 0
        total_pulados_sei = 0
        total_fora_data = 0
        vistos_sei: set[str] = set()
        processos_sincronizados: list[dict[str, Any]] = []

        conn = psycopg2.connect(db_url)
        try:
            with conn.cursor() as cursor:
                if hasattr(cliente_sei, "listar_pagina_caixa_com_total"):
                    fluxo_paginas = _iterar_candidatos_sei_inteligente(
                        cliente_sei,
                        cursor,
                        query_ja_triados,
                        tam_pagina=100,
                        apenas_nao_atribuidos=apenas_nao_atribuidos,
                        ignorar_com_marcador=ignorar_com_marcador,
                        ordem_mais_antigos=ordem_mais_antigos,
                        pagina_inicial_sei=pagina_inicial_sei,
                        dt_inicio=dt_inicio_filtro,
                        dt_fim=dt_fim_filtro,
                    )
                else:
                    raw_iter = (
                        cliente_sei.iterar_paginas_caixa(limit=100)
                        if hasattr(cliente_sei, "iterar_paginas_caixa")
                        else iter([cliente_sei.listar_processos_caixa()])
                    )
                    datas_cache_fallback: dict[str, date | None] = {}

                    def _adaptar_iterador() -> Any:
                        for idx_pg, pg_bruta in enumerate(raw_iter):
                            if not pg_bruta:
                                break
                            el_pg, st_pg = _avaliar_pagina_sei(
                                cursor,
                                query_ja_triados,
                                pg_bruta,
                                apenas_nao_atribuidos=apenas_nao_atribuidos,
                                ignorar_com_marcador=ignorar_com_marcador,
                                ordem_mais_antigos=False,
                                cliente_sei=cliente_sei,
                                dt_inicio=dt_inicio_filtro,
                                dt_fim=dt_fim_filtro,
                                datas_cache=datas_cache_fallback,
                            )
                            yield (idx_pg, idx_pg, el_pg, st_pg)

                    fluxo_paginas = _adaptar_iterador()

                for pag_idx, ultima_pag, elegiveis_pg, st_pg in fluxo_paginas:
                    total_lidos += st_pg["lidos"]
                    total_ja_triados += st_pg["ja_no_banco"]
                    total_pulados_sei += st_pg["pulados_sei"]
                    total_fora_data += int(st_pg.get("fora_data", 0))

                    for p in elegiveis_pg:
                        num_sei = str(p.get("numero_processo_sei") or p.get("numero_processo") or "").strip()
                        if not num_sei or num_sei in vistos_sei:
                            continue
                        vistos_sei.add(num_sei)

                        id_proc = str(p.get("id_procedimento_sei") or "")
                        id_doc = str(p.get("id_documento_sei") or "")
                        data_aut = _parse_data_autuacao(p.get("data_autuacao"))
                        auto_sei = str(p.get("numero_auto_infracao") or "AUTO_SEI").strip()[:20] or "AUTO_SEI"

                        proc_id = registrar_processo_e_enfileirar(
                            cursor=cursor,
                            query_upsert_proc=query_upsert_proc,
                            query_enfileirar=query_enfileirar,
                            numero_sei=num_sei,
                            id_procedimento_sei=id_proc or None,
                            id_documento_sei=id_doc or None,
                            numero_auto_infracao=auto_sei,
                            origem_lote=origem_lote_val,
                            data_autuacao=data_aut,
                        )

                        p_item = dict(p)
                        p_item["processo_id"] = proc_id
                        p_item["id_documento_sei"] = id_doc or None
                        p_item["numero_auto_infracao"] = auto_sei
                        p_item["nome_arquivo_origem"] = f"{num_sei.replace('/', '_')}.pdf"
                        processos_sincronizados.append(p_item)

                        if len(processos_sincronizados) >= limite:
                            break

                    logger.info(
                        "SEI pág %d/%d (datas=%s..%s): %d lido(s) | %d já no banco | %d marcador/atribuído | "
                        "%d fora data | %d selecionado(s) (%d/%d).",
                        pag_idx,
                        ultima_pag,
                        st_pg.get("min_data") or "—",
                        st_pg.get("max_data") or "—",
                        st_pg["lidos"],
                        st_pg["ja_no_banco"],
                        st_pg["pulados_sei"],
                        int(st_pg.get("fora_data", 0)),
                        len(elegiveis_pg),
                        len(processos_sincronizados),
                        limite,
                    )
                    if len(processos_sincronizados) >= limite:
                        break
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

        if not processos_sincronizados:
            logger.info(
                "SEI: %d inspecionado(s) (%d já no banco | %d marcador/atribuído | %d fora data); "
                "nenhum novo elegível.",
                total_lidos,
                total_ja_triados,
                total_pulados_sei,
                total_fora_data,
            )
            return []

        return processos_sincronizados

    logger.info(
        "Buscando processos na fila do banco | Modo: %s | Limite: %d",
        modo,
        limite,
    )
    try:
        processos = buscar_processos_para_triagem(
            db_url=db_url,
            modo=modo,
            limite=limite,
            data_inicio=data_inicio,
            data_fim=data_fim,
        )
        logger.info("%d processo(s) elegível(is) encontrado(s) no banco.", len(processos))
        return processos
    except Exception as exc:
        if not is_local or fonte_pdf != "local":
            logger.error("Falha crítica ao consultar fila no banco: %s", exc)
            raise
        logger.warning(
            "Falha ao consultar fila local (%s). Verificando PDFs em %s...",
            exc,
            LOCAL_PDFS_DIR,
        )

        def chave_ordenacao(p: Path) -> int:
            try:
                return int(p.stem.split("(")[1].split(")")[0])
            except Exception:
                return 0

        arquivos_req = sorted(
            LOCAL_PDFS_DIR.glob("REQUERIMENTOS INTEMPESTIVOS*.pdf"),
            key=chave_ordenacao,
        )
        arquivos_locais = arquivos_req if arquivos_req else sorted(LOCAL_PDFS_DIR.glob("*.pdf"))
        return [
            {
                "processo_id": f"00000000-0000-0000-0000-{i:012d}",
                "numero_processo_sei": f"SEI-{arq.stem[:28]}",
                "id_documento_sei": None,
                "id_procedimento_sei": None,
                "numero_auto_infracao": "AUTO_LOCAL",
                "nome_arquivo_origem": arq.name,
                "data_autuacao": None,
            }
            for i, arq in enumerate(arquivos_locais[:limite], 1)
        ]


# ==============================================================================
# ESPELHO DA CAIXA, CARGA POR JARISTA E EVENTOS DE AÇÕES NO SEI (SCHEMA CAIXA/MCP)
# ==============================================================================

_PGCODES_COMPAT_014: frozenset[str] = frozenset({"42703", "42P01", "42501"})
_SCHEMA_014_LOCK = threading.Lock()
_SCHEMA_014_COMPAT_CACHE: dict[tuple[str, str], bool] = {}

_SUFIXOS_MARCADOR_CONCLUSIVOS: frozenset[str] = frozenset(
    {
        "julgados",
        "git",
        "git - prescricao",
        "git - prescricao - devolvido",
        "abrir processo radar",
        "abrir processo citran",
        "devolver ao protocolo",
        "devolvidos da git",
        "devolvido",
    }
)


def limpar_cache_compat_014() -> None:
    """Limpa cache em memória de detecção de recursos da Migração 014 (útil em testes)."""
    with _SCHEMA_014_LOCK:
        _SCHEMA_014_COMPAT_CACHE.clear()


def _chave_compat_banco(db_url: str) -> str:
    """Extrai chave estável ``host:port/db`` sem credenciais para cachear compatibilidade 013/014."""
    try:
        parsed = urlparse(db_url)
        host = (parsed.hostname or "local").lower()
        port = parsed.port or 5432
        db_name = (parsed.path or "/").lstrip("/") or "default"
        return f"{host}:{port}/{db_name}"
    except Exception:
        return "default"


def _eh_erro_compat_014(exc: Exception) -> bool:
    """Detecta erro de coluna/tabela ausente ou falta de GRANT em banco ainda na Migração 013."""
    pgcode = getattr(exc, "pgcode", None)
    if pgcode in _PGCODES_COMPAT_014:
        return True
    msg = str(exc).lower()
    return any(
        termo in msg
        for termo in (
            "id_documento_parecer",
            "protocolo_parecer",
            "parecer_criado_em",
            "id_bloco_assinatura",
            "parecer_assinado_em",
            "execucoes_pipeline",
            "execucoes_pipeline_erros",
        )
    ) and any(
        sinal in msg
        for sinal in ("does not exist", "não existe", "nao existe", "permission denied", "permissão negada")
    )


def _suporta_recurso_014(db_url: str, recurso: str) -> bool:
    chave = (_chave_compat_banco(db_url), recurso)
    with _SCHEMA_014_LOCK:
        return _SCHEMA_014_COMPAT_CACHE.get(chave, True)


def _registrar_fallback_014(db_url: str, recurso: str, exc: Exception) -> None:
    """Marca recurso 014 como indisponível neste banco e emite um único WARNING."""
    chave = (_chave_compat_banco(db_url), recurso)
    emitir = False
    with _SCHEMA_014_LOCK:
        if _SCHEMA_014_COMPAT_CACHE.get(chave, True):
            _SCHEMA_014_COMPAT_CACHE[chave] = False
            emitir = True
    if emitir:
        detalhe = str(exc).splitlines()[0][:180]
        logger.warning(
            "Recurso da Migração 014 indisponível no banco conectado (%s | banco=%s): %s. "
            "Ativando degradação graciosa compatível com a Migração 013.",
            recurso,
            chave[0],
            detalhe,
        )


def _normalizar_marcador_espelho(texto: str | None) -> str:
    sem_acento = "".join(c for c in unicodedata.normalize("NFD", texto or "") if unicodedata.category(c) != "Mn")
    return " ".join(sem_acento.casefold().split())


def _classificar_marcador_espelho(marcador_nome: str | None) -> str | None:
    """Classifica o sufixo do marcador no espelho como ``'HITL'``, ``'VERDE_AUTO'`` ou ``None``."""
    norm = _normalizar_marcador_espelho(marcador_nome)
    if not norm or " - " not in norm:
        return None
    _, sufixo = norm.split(" - ", 1)
    sufixo = sufixo.strip()
    if sufixo == "julgar":
        return "HITL"
    if sufixo in _SUFIXOS_MARCADOR_CONCLUSIVOS:
        return "VERDE_AUTO"
    return None


@dataclass(frozen=True)
class ObservacaoEspelho:
    """Retrato observado ou gravado no SEI de um processo conhecido pela pipeline."""

    processo_id: str
    id_procedimento_sei: str
    observado_em: datetime
    origem: str = "ESCRITA_PIPELINE"
    na_caixa: bool = True
    saiu_da_caixa_em: datetime | None = None
    responsavel_id: str | None = None
    responsavel_login: str | None = None
    responsavel_nome: str | None = None
    marcador_id: str | None = None
    marcador_nome: str | None = None
    parecer_assinado: bool | None = None
    id_documento_parecer: str | None = None
    protocolo_parecer: str | None = None
    parecer_criado_em: datetime | None = None
    id_bloco_assinatura: str | None = None
    parecer_assinado_em: datetime | None = None

    def __post_init__(self) -> None:
        if self.origem not in ORIGENS_ESPELHO_VALIDAS:
            raise ValueError(f"Origem de espelho inválida: {self.origem!r}")
        if not self.na_caixa and self.saiu_da_caixa_em is None:
            raise ValueError("saiu_da_caixa_em é obrigatório quando na_caixa=False.")
        if self.responsavel_login is not None:
            normalizado = self.responsavel_login.strip().lower() or None
            object.__setattr__(self, "responsavel_login", normalizado)
        for campo in ("id_documento_parecer", "protocolo_parecer", "id_bloco_assinatura"):
            valor = getattr(self, campo)
            if valor is not None:
                limpo = str(valor).strip() or None
                object.__setattr__(self, campo, limpo)
        if self.id_documento_parecer is None and (
            self.id_bloco_assinatura is not None or self.parecer_criado_em is not None
        ):
            raise ValueError(
                "id_bloco_assinatura e parecer_criado_em exigem id_documento_parecer preenchido "
                "(constraint caixa_espelho_parecer_coerente)."
            )


@dataclass(frozen=True)
class CargaJarista:
    """Resumo da carga aberta de um jarista no espelho da caixa."""

    login: str
    por_faixa: dict[str, int] = field(default_factory=dict)
    total_aberto: int = 0
    hitl_pendente: int = 0
    pendente_revisao_total: int = 0
    verde_auto_aberto: int = 0


def listar_jaristas_ativos(db_url: str) -> list[str]:
    """Lista os logins SEI dos jaristas ativos cadastrados em ``public.papeis``.

    :param db_url: URL de conexão do PostgreSQL.
    :returns: Lista ordenada de logins SEI em minúsculas com papel ``JARISTA`` ativo.
    """
    query = load_query(
        str(PIPELINE_DIR / "flow.py"),
        "listar_jaristas_ativos",
        tabela_papeis=TABELA_PAPEIS,
    )
    conn = psycopg2.connect(db_url)
    try:
        with conn.cursor() as cursor:
            cursor.execute(query)
            return [str(row[0]).strip().lower() for row in cursor.fetchall() if row[0]]
    finally:
        conn.close()


def consultar_carga_jaristas(  # noqa: PLR0912, PLR0915
    db_url: str,
    logins: list[str] | None = None,
    classes_hitl_verde: frozenset[str] = CLASSES_HITL_VERDE_PADRAO,
) -> dict[str, CargaJarista]:
    """Consulta a carga aberta por jarista no espelho da caixa, separando ``HITL`` e ``VERDE_AUTO``.

    Compatível com a Migração 014 (``id_documento_parecer``) e degrada graciosamente para a
    Migração 013 quando a coluna nova ainda não existir no banco conectado.

    :param db_url: URL de conexão do PostgreSQL.
    :param logins: Lista opcional de logins SEI para filtrar e garantir retorno mesmo com carga zero.
    :param classes_hitl_verde: Classes que contam como carga HITL mesmo quando na faixa VERDE.
    :returns: Dicionário ``{login: CargaJarista}`` ordenado por login.
    """
    filtro_logins: list[str] | None = None
    acumulado: dict[str, dict[str, Any]] = {}
    if logins is not None:
        filtro_logins = sorted({login.strip().lower() for login in logins if login and login.strip()})
        for login in filtro_logins:
            acumulado[login] = {
                "por_faixa": {},
                "total_aberto": 0,
                "hitl_pendente": 0,
                "pendente_revisao_total": 0,
                "verde_auto_aberto": 0,
            }
        if not filtro_logins:
            return {}

    recurso = "caixa_espelho_014"
    usar_014 = _suporta_recurso_014(db_url, recurso)
    nome_query = "consultar_carga_jaristas" if usar_014 else "consultar_carga_jaristas_v013"
    query_kwargs = {
        "tabela_caixa_espelho": TABELA_CAIXA_ESPELHO,
        "view_predicao_atual": VIEW_PREDICAO_ATUAL,
        "tabela_revisoes": TABELA_REVISOES,
        "tabela_eventos": TABELA_EVENTOS,
    }
    query = load_query(str(PIPELINE_DIR / "flow.py"), nome_query, **query_kwargs)
    conn = psycopg2.connect(db_url)
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cursor:
            try:
                cursor.execute(query, (filtro_logins, filtro_logins))
            except psycopg2.Error as exc:
                if usar_014 and _eh_erro_compat_014(exc):
                    conn.rollback()
                    _registrar_fallback_014(db_url, recurso, exc)
                    query_v013 = load_query(
                        str(PIPELINE_DIR / "flow.py"),
                        "consultar_carga_jaristas_v013",
                        **query_kwargs,
                    )
                    cursor.execute(query_v013, (filtro_logins, filtro_logins))
                else:
                    raise

            for row in cursor.fetchall():
                login = str(row["responsavel_login"]).strip().lower()
                faixa = str(row["faixa_operacional"] or "SEM_FAIXA")
                classe = str(row["classe_predita"]).strip().lower() if row["classe_predita"] else ""
                marcador_nome = row.get("marcador_nome")
                tem_parecer_espelho = bool(row.get("tem_parecer_espelho"))
                pendente = bool(row["pendente_revisao"])
                qtd = int(row["quantidade"])
                tipo_marcador = _classificar_marcador_espelho(marcador_nome)

                slot = acumulado.setdefault(
                    login,
                    {
                        "por_faixa": {},
                        "total_aberto": 0,
                        "hitl_pendente": 0,
                        "pendente_revisao_total": 0,
                        "verde_auto_aberto": 0,
                    },
                )
                slot["por_faixa"][faixa] = slot["por_faixa"].get(faixa, 0) + qtd
                slot["total_aberto"] += qtd

                eh_verde_auto_predicao = faixa == "VERDE" and classe not in classes_hitl_verde
                if tipo_marcador == "VERDE_AUTO" or tem_parecer_espelho:
                    slot["verde_auto_aberto"] += qtd
                elif tipo_marcador == "HITL":
                    if pendente:
                        slot["pendente_revisao_total"] += qtd
                        slot["hitl_pendente"] += qtd
                elif pendente:
                    slot["pendente_revisao_total"] += qtd
                    if eh_verde_auto_predicao:
                        slot["verde_auto_aberto"] += qtd
                    else:
                        slot["hitl_pendente"] += qtd
                elif eh_verde_auto_predicao:
                    slot["verde_auto_aberto"] += qtd
    finally:
        conn.close()

    return {
        login: CargaJarista(
            login=login,
            por_faixa=dict(dados["por_faixa"]),
            total_aberto=dados["total_aberto"],
            hitl_pendente=dados["hitl_pendente"],
            pendente_revisao_total=dados["pendente_revisao_total"],
            verde_auto_aberto=dados["verde_auto_aberto"],
        )
        for login, dados in sorted(acumulado.items())
    }


def _params_upsert_espelho(obs: ObservacaoEspelho, *, incluir_014: bool) -> tuple[Any, ...]:
    if incluir_014:
        return (
            obs.processo_id,
            obs.id_procedimento_sei,
            obs.na_caixa,
            obs.saiu_da_caixa_em,
            obs.responsavel_id,
            obs.responsavel_login,
            obs.responsavel_nome,
            obs.marcador_id,
            obs.marcador_nome,
            obs.parecer_assinado,
            obs.id_documento_parecer,
            obs.protocolo_parecer,
            obs.parecer_criado_em,
            obs.id_bloco_assinatura,
            obs.parecer_assinado_em,
            obs.observado_em,
            obs.origem,
        )
    return (
        obs.processo_id,
        obs.id_procedimento_sei,
        obs.na_caixa,
        obs.saiu_da_caixa_em,
        obs.responsavel_id,
        obs.responsavel_login,
        obs.responsavel_nome,
        obs.marcador_id,
        obs.marcador_nome,
        obs.parecer_assinado,
        obs.observado_em,
        obs.origem,
    )


def upsert_caixa_espelho(  # noqa: PLR0912, PLR0915
    db_url: str,
    observacoes: list[ObservacaoEspelho],
    *,
    conn: Any | None = None,
) -> int:
    """Atualiza ``caixa.caixa_espelho`` de forma idempotente, ignorando leituras mais antigas.

    Grava as colunas da Migração 014 (``id_documento_parecer``, ``protocolo_parecer``,
    ``parecer_criado_em``, ``id_bloco_assinatura``, ``parecer_assinado_em``) com ``COALESCE``
    preservando valores prévios, e degrada graciosamente para o esquema 013 caso essas colunas
    ainda não existam no banco conectado.

    :param db_url: URL de conexão do PostgreSQL.
    :param observacoes: Lista de observações do estado do processo no SEI.
    :param conn: Conexão ``psycopg2`` opcional para reúso dentro de um lote.
    :returns: Quantidade de linhas efetivamente inseridas ou atualizadas.
    """
    if not observacoes:
        return 0

    por_processo: dict[str, ObservacaoEspelho] = {}
    for obs in observacoes:
        atual = por_processo.get(obs.processo_id)
        if atual is None or obs.observado_em >= atual.observado_em:
            por_processo[obs.processo_id] = obs

    recurso = "caixa_espelho_014"
    usar_014 = _suporta_recurso_014(db_url, recurso)
    nome_query = "upsert_caixa_espelho" if usar_014 else "upsert_caixa_espelho_v013"
    query = load_query(
        str(PIPELINE_DIR / "flow.py"),
        nome_query,
        tabela_caixa_espelho=TABELA_CAIXA_ESPELHO,
    )

    def _executar_lote(cursor: Any, sql_ativo: str, *, incluir_014: bool) -> int:
        count = 0
        for obs in por_processo.values():
            cursor.execute(sql_ativo, _params_upsert_espelho(obs, incluir_014=incluir_014))
            if cursor.fetchone() is not None:
                count += 1
        return count

    gravadas = 0
    conexao_propria = conn is None
    active_conn = psycopg2.connect(db_url) if conexao_propria else conn
    try:
        with active_conn.cursor() as cursor:
            try:
                if usar_014 and not conexao_propria:
                    cursor.execute("SAVEPOINT sp_upsert_espelho_014;")
                gravadas = _executar_lote(cursor, query, incluir_014=usar_014)
                if usar_014 and not conexao_propria:
                    cursor.execute("RELEASE SAVEPOINT sp_upsert_espelho_014;")
            except psycopg2.Error as exc:
                if usar_014 and _eh_erro_compat_014(exc):
                    if conexao_propria:
                        active_conn.rollback()
                    else:
                        cursor.execute("ROLLBACK TO SAVEPOINT sp_upsert_espelho_014;")
                        cursor.execute("RELEASE SAVEPOINT sp_upsert_espelho_014;")
                    _registrar_fallback_014(db_url, recurso, exc)
                    query_v013 = load_query(
                        str(PIPELINE_DIR / "flow.py"),
                        "upsert_caixa_espelho_v013",
                        tabela_caixa_espelho=TABELA_CAIXA_ESPELHO,
                    )
                    gravadas = _executar_lote(cursor, query_v013, incluir_014=False)
                else:
                    raise
        active_conn.commit()
    except Exception:
        active_conn.rollback()
        raise
    finally:
        if conexao_propria:
            active_conn.close()

    log_msg = "Espelho da caixa sincronizado: %d de %d processo(s) atualizado(s)."
    if len(por_processo) > 1:
        logger.info(log_msg, gravadas, len(por_processo))
    else:
        logger.debug(log_msg, gravadas, len(por_processo))
    return gravadas


def registrar_evento_pipeline(  # noqa: PLR0913
    db_url: str,
    *,
    processo_id: str | None,
    usuario_sei: str,
    tipo: str,
    detalhes: dict[str, Any] | None = None,
    conn: Any | None = None,
) -> dict[str, Any]:
    """Insere um evento append-only em ``public.eventos`` compatível com o contrato do MCP.

    :param db_url: URL de conexão do PostgreSQL.
    :param processo_id: UUID do processo administrativo associado (ou ``None`` para evento global).
    :param usuario_sei: Login/identificador do ator (normalizado em minúsculas).
    :param tipo: Tipo do evento, pertencente a ``TIPOS_EVENTO_VALIDOS``.
    :param detalhes: Metadados JSONB sem conteúdo textual sensível de documentos.
    :param conn: Conexão ``psycopg2`` opcional para reúso dentro de um lote.
    :returns: Dicionário contendo ``evento_id`` e ``criado_em``.
    :raises ValueError: Se ``tipo`` não for válido ou ``usuario_sei`` estiver vazio.
    """
    if tipo not in TIPOS_EVENTO_VALIDOS:
        raise ValueError(f"Tipo de evento inválido: {tipo!r}")
    ator = usuario_sei.strip().lower()
    if not ator:
        raise ValueError("usuario_sei é obrigatório para registrar evento.")

    query = load_query(
        str(PIPELINE_DIR / "flow.py"),
        "registrar_evento_pipeline",
        tabela_eventos=TABELA_EVENTOS,
    )
    conexao_propria = conn is None
    active_conn = psycopg2.connect(db_url) if conexao_propria else conn
    try:
        with active_conn.cursor() as cursor:
            cursor.execute(
                query,
                (
                    processo_id,
                    ator,
                    tipo,
                    json.dumps(detalhes or {}, ensure_ascii=False),
                ),
            )
            evento_id, criado_em = cursor.fetchone()
        active_conn.commit()
        return {"evento_id": str(evento_id), "criado_em": criado_em}
    except Exception:
        active_conn.rollback()
        raise
    finally:
        if conexao_propria:
            active_conn.close()


# Migração 014 ainda não aplicada (coluna/tabela ausente) ou sem GRANT: a rodada segue, só não registra.
_ERROS_SCHEMA_014 = (
    psycopg2.errors.UndefinedColumn,
    psycopg2.errors.UndefinedTable,
    psycopg2.errors.InsufficientPrivilege,
)


def registrar_parecer_espelho(  # noqa: PLR0913
    db_url: str,
    *,
    processo_id: str,
    id_procedimento_sei: str,
    id_documento_parecer: str,
    protocolo_parecer: str | None,
    criado_em: datetime,
    conn: Any | None = None,
) -> bool:
    """Grava em ``caixa.caixa_espelho`` o parecer criado pela pipeline (colunas da migração 014).

    Não altera responsável, marcador nem ``observado_em``. ``parecer_criado_em`` guarda a primeira gravação
    do mesmo documento (um retry não "rejuvenesce" o parecer).

    :returns: ``True`` se gravou; ``False`` se o banco ainda não tem a migração 014 (só registra aviso).
    """
    query = load_query(
        str(PIPELINE_DIR / "flow.py"),
        "registrar_parecer_espelho",
        tabela_caixa_espelho=TABELA_CAIXA_ESPELHO,
    )
    conexao_propria = conn is None
    active_conn = psycopg2.connect(db_url) if conexao_propria else conn
    try:
        with active_conn.cursor() as cursor:
            cursor.execute(
                query,
                (
                    processo_id,
                    id_procedimento_sei,
                    criado_em,
                    id_documento_parecer,
                    (protocolo_parecer or "").strip() or None,
                    criado_em,
                ),
            )
        active_conn.commit()
        return True
    except _ERROS_SCHEMA_014 as exc:
        active_conn.rollback()
        logger.warning("Parecer não gravado no espelho (migração 014 ausente?): %s", type(exc).__name__)
        return False
    except Exception:
        active_conn.rollback()
        raise
    finally:
        if conexao_propria:
            active_conn.close()



def registrar_bloco_espelho(
    db_url: str,
    *,
    processo_id: str,
    id_documento_parecer: str,
    id_bloco_assinatura: str,
    conn: Any | None = None,
) -> bool:
    """Grava em ``caixa.caixa_espelho`` o bloco de assinatura do parecer (coluna da migração 014).

    :returns: ``True`` se gravou; ``False`` se o banco ainda não tem a migração 014 (só registra aviso).
    """
    query = load_query(
        str(PIPELINE_DIR / "flow.py"),
        "registrar_bloco_espelho",
        tabela_caixa_espelho=TABELA_CAIXA_ESPELHO,
    )
    conexao_propria = conn is None
    active_conn = psycopg2.connect(db_url) if conexao_propria else conn
    try:
        with active_conn.cursor() as cursor:
            cursor.execute(query, (str(id_bloco_assinatura), processo_id, str(id_documento_parecer)))
        active_conn.commit()
        return True
    except _ERROS_SCHEMA_014 as exc:
        active_conn.rollback()
        logger.warning("Bloco não gravado no espelho (migração 014 ausente?): %s", type(exc).__name__)
        return False
    except Exception:
        active_conn.rollback()
        raise
    finally:
        if conexao_propria:
            active_conn.close()


def concluir_execucao_pipeline(  # noqa: PLR0913
    db_url: str,
    execucao_id: str | None,
    *,
    estado: str,
    processados: int,
    erros: int,
    tempos_por_etapa: dict[str, float],
    erro: str | None = None,
) -> bool:
    """Fecha a rodada com contagens e o tempo somado por etapa. Nunca levanta exceção.

    :param erro: Só tipo/código do erro; nunca dado de processo.
    """
    if not execucao_id:
        return False
    query = load_query(
        str(PIPELINE_DIR / "flow.py"),
        "concluir_execucao_pipeline",
        tabela_execucoes=TABELA_EXECUCOES_PIPELINE,
    )
    tempos = {k: round(float(v), 3) for k, v in tempos_por_etapa.items() if v is not None}
    try:
        conn = psycopg2.connect(db_url)
    except Exception as exc:
        logger.warning("Rodada %s não fechada (sem conexão): %s", execucao_id, type(exc).__name__)
        return False
    try:
        with conn.cursor() as cursor:
            cursor.execute(
                query,
                (estado, max(0, int(processados)), max(0, int(erros)), json.dumps(tempos), erro, execucao_id),
            )
        conn.commit()
        return True
    except Exception as exc:
        conn.rollback()
        logger.warning("Rodada %s não fechada: %s", execucao_id, type(exc).__name__)
        return False
    finally:
        conn.close()


def consultar_eventos_acoes_sei(
    db_url: str,
    processo_ids: list[str],
    *,
    conn: Any | None = None,
) -> dict[str, dict[str, Any]]:
    """Consulta eventos de distribuição, revisão e homologação para garantir idempotência no SEI.

    :param db_url: URL de conexão do PostgreSQL.
    :param processo_ids: Lista de UUIDs de processos administrativos.
    :param conn: Conexão ``psycopg2`` opcional para reúso dentro de um lote.
    :returns: Mapa ``{processo_id: estado_eventos}`` com flags de idempotência e último detalhe gravado.
    """
    ids_limpos = list(dict.fromkeys(str(pid).strip() for pid in processo_ids if pid and str(pid).strip()))
    if not ids_limpos:
        return {}

    resultado: dict[str, dict[str, Any]] = {
        pid: {
            "ja_homologado_completo": False,
            "ja_distribuido": False,
            "ja_revisado": False,
            "ultimo_homologado": None,
            "ultimo_distribuido": None,
            "eventos": [],
        }
        for pid in ids_limpos
    }

    query = load_query(
        str(PIPELINE_DIR / "flow.py"),
        "consultar_eventos_acoes_sei",
        tabela_eventos=TABELA_EVENTOS,
    )
    conexao_propria = conn is None
    active_conn = psycopg2.connect(db_url) if conexao_propria else conn
    try:
        with active_conn.cursor(cursor_factory=RealDictCursor) as cursor:
            cursor.execute(query, (ids_limpos,))
            for row in cursor.fetchall():
                pid = str(row["processo_id"])
                slot = resultado.get(pid)
                if slot is None:
                    continue
                tipo = str(row["tipo"])
                detalhes = dict(row["detalhes"]) if isinstance(row["detalhes"], dict) else {}
                slot["eventos"].append(
                    {
                        "tipo": tipo,
                        "usuario_sei": str(row["usuario_sei"]),
                        "detalhes": detalhes,
                        "criado_em": row["criado_em"],
                    }
                )
                if tipo == "HOMOLOGADO":
                    if slot["ultimo_homologado"] is None:
                        slot["ultimo_homologado"] = detalhes
                    if detalhes.get("estado") == "completo":
                        slot["ja_homologado_completo"] = True
                elif tipo in ("DISTRIBUIDO", "REDISTRIBUIDO"):
                    slot["ja_distribuido"] = True
                    if slot["ultimo_distribuido"] is None:
                        slot["ultimo_distribuido"] = detalhes
                elif tipo == "REVISOU":
                    slot["ja_revisado"] = True
    finally:
        if conexao_propria:
            active_conn.close()

    return resultado


def atualizar_protocolos_documento_sei(
    db_url: str,
    pares: list[tuple[str, str]],
) -> int:
    """Persiste ``protocolo_documento_sei`` em lote por ``processo_id`` sem tocar predições.

    :param db_url: URL de conexão do PostgreSQL.
    :param pares: Lista de tuplas ``(processo_id_uuid, protocolo_documento_sei)``.
    :returns: Quantidade de linhas efetivamente atualizadas.
    """
    limpos = [
        (str(pid).strip(), str(proto).strip()[:32])
        for pid, proto in pares
        if pid and str(pid).strip() and proto and str(proto).strip()
    ]
    if not limpos:
        return 0

    query = load_query(
        str(PIPELINE_DIR / "flow.py"),
        "update_processo_protocolo_documento",
        tabela_processos=TABELA_PROCESSOS,
    )
    conn = psycopg2.connect(db_url)
    try:
        with conn.cursor() as cursor:
            execute_values(cursor, query, limpos, page_size=200)
            atualizadas = int(cursor.rowcount)
        conn.commit()
        return atualizadas
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def atualizar_protocolo_documento_por_sei(
    db_url: str,
    *,
    protocolo_documento_sei: str,
    processo_id: str | None = None,
    id_procedimento_sei: str | None = None,
    numero_processo_sei: str | None = None,
) -> int:
    """Persiste ``protocolo_documento_sei`` localizando o processo por UUID, ID ou protocolo SEI.

    Nunca sobrescreve um valor já preenchido e não altera registros de ``predicoes_pipeline``.

    :param db_url: URL de conexão do PostgreSQL.
    :param protocolo_documento_sei: Número formatado do documento no SEI (ex.: ``"2114608"``).
    :param processo_id: UUID opcional em ``public.processos_administrativos``.
    :param id_procedimento_sei: ID numérico opcional do procedimento no SEI.
    :param numero_processo_sei: Protocolo formatado opcional do processo no SEI.
    :returns: Quantidade de linhas atualizadas (``0`` ou ``1``).
    """
    proto = str(protocolo_documento_sei or "").strip()[:32]
    pid = str(processo_id).strip() if processo_id and str(processo_id).strip() else None
    id_proc = str(id_procedimento_sei).strip() if id_procedimento_sei and str(id_procedimento_sei).strip() else None
    num_proc = str(numero_processo_sei).strip() if numero_processo_sei and str(numero_processo_sei).strip() else None
    if not proto or not (pid or id_proc or num_proc):
        return 0

    query = load_query(
        str(PIPELINE_DIR / "flow.py"),
        "update_processo_protocolo_por_sei",
        tabela_processos=TABELA_PROCESSOS,
    )
    conn = psycopg2.connect(db_url)
    try:
        with conn.cursor() as cursor:
            cursor.execute(query, (proto, pid, pid, id_proc, id_proc, num_proc, num_proc))
            atualizadas = int(cursor.rowcount)
        conn.commit()
        return atualizadas
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def listar_processos_prontos_para_distribuir(
    db_url: str,
    *,
    limite: int = 300,
    processo_ids: list[str] | None = None,
    excluir_ids: list[str] | None = None,
) -> list[dict[str, Any]]:
    """Lista processos já triados em ``PRONTO_PARA_DISTRIBUIR`` sem disparar nova inferência LLM.

    :param db_url: URL de conexão do PostgreSQL.
    :param limite: Limite máximo de processos retornados (ordenados pelos mais antigos).
    :param processo_ids: Lista opcional de UUIDs para restringir aos processos recém-triados.
    :param excluir_ids: Lista opcional de UUIDs já inspecionados nesta rodada (para reposição de pool).
    :returns: Lista de dicionários com metadados SEI e predição atual de cada processo.
    """
    filtro_ids: list[str] | None = None
    if processo_ids is not None:
        filtro_ids = list(dict.fromkeys(str(pid).strip() for pid in processo_ids if pid and str(pid).strip()))
        if not filtro_ids:
            return []

    filtro_excl: list[str] | None = None
    if excluir_ids:
        filtro_excl = list(dict.fromkeys(str(pid).strip() for pid in excluir_ids if pid and str(pid).strip())) or None

    query = load_query(
        str(PIPELINE_DIR / "flow.py"),
        "listar_prontos_para_distribuir",
        tabela_processos=TABELA_PROCESSOS,
        view_predicao_atual=VIEW_PREDICAO_ATUAL,
        view_caixa_status=VIEW_CAIXA_STATUS,
    )
    conn = psycopg2.connect(db_url)
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cursor:
            cursor.execute(query, (filtro_ids, filtro_ids, filtro_excl, filtro_excl, max(1, int(limite))))
            return [dict(row) for row in cursor.fetchall()]
    finally:
        conn.close()


def listar_falhas_parciais_pipeline(
    db_url: str,
    *,
    limite: int = 300,
    processo_ids: list[str] | None = None,
    conn: Any | None = None,
) -> list[dict[str, Any]]:
    """Lista processos em ``FALHA_PARCIAL`` da pipeline preservando o jarista originalmente atribuído.

    Ignora automaticamente jaristas marcados como inativos (``ativo = FALSE``) em ``public.papeis``.

    :param db_url: URL de conexão do PostgreSQL.
    :param limite: Quantidade máxima de processos parciais retornados para retomada.
    :param processo_ids: Lista opcional de UUIDs para restringir a busca.
    :param conn: Conexão ``psycopg2`` opcional para reúso.
    :returns: Lista de dicionários contendo metadados do processo, predição e ``jarista_login``.
    """
    filtro_ids: list[str] | None = None
    if processo_ids is not None:
        filtro_ids = list(dict.fromkeys(str(pid).strip() for pid in processo_ids if pid and str(pid).strip()))
        if not filtro_ids:
            return []

    query = load_query(
        str(PIPELINE_DIR / "flow.py"),
        "listar_falhas_parciais_pipeline",
        tabela_caixa_espelho=TABELA_CAIXA_ESPELHO,
        tabela_processos=TABELA_PROCESSOS,
        view_predicao_atual=VIEW_PREDICAO_ATUAL,
        tabela_eventos=TABELA_EVENTOS,
        tabela_papeis=TABELA_PAPEIS,
    )
    conexao_propria = conn is None
    active_conn = psycopg2.connect(db_url) if conexao_propria else conn
    try:
        with active_conn.cursor(cursor_factory=RealDictCursor) as cursor:
            cursor.execute(query, (filtro_ids, filtro_ids, max(1, int(limite))))
            return [dict(row) for row in cursor.fetchall()]
    finally:
        if conexao_propria:
            active_conn.close()


def _sanitizar_tempos_por_etapa(tempos_por_etapa: dict[str, Any] | None) -> dict[str, float]:
    """Filtra e arredonda o dicionário ``tempos_por_etapa`` para o JSONB de ``caixa.execucoes_pipeline``."""
    limpo: dict[str, float] = {}
    for chave, valor in (tempos_por_etapa or {}).items():
        nome = str(chave).strip().lower()
        if not nome or valor is None:
            continue
        try:
            num = float(valor)
        except (TypeError, ValueError):
            continue
        if np.isnan(num) or num < 0:
            continue
        limpo[nome] = round(num, 3)
    return limpo


def iniciar_execucao_pipeline(
    db_url: str,
    *,
    flow_run_id: str | None = None,
    limite: int | None = None,
) -> str | None:
    """Abre um registro ``EM_ANDAMENTO`` em ``caixa.execucoes_pipeline`` (Migração 014).

    Degrada graciosamente retornando ``None`` (com um único ``WARNING``) quando a tabela
    ou privilégios da Migração 014 ainda não estiverem presentes no banco conectado.

    :param db_url: URL de conexão do PostgreSQL.
    :param flow_run_id: ID da execução no Prefect (truncado a 64 caracteres), ou ``None``.
    :param limite: Teto de processos configurados para a rodada (``>= 0`` ou ``None``).
    :returns: ``execucao_id`` (UUID em string) ou ``None`` em modo de degradação graciosa.
    """
    recurso = "execucoes_pipeline_014"
    if not _suporta_recurso_014(db_url, recurso):
        return None

    flow_id_limpo = str(flow_run_id).strip()[:64] if flow_run_id else None
    limite_limpo = max(0, int(limite)) if limite is not None else None
    query = load_query(
        str(PIPELINE_DIR / "flow.py"),
        "iniciar_execucao_pipeline",
        tabela_execucoes_pipeline=TABELA_EXECUCOES_PIPELINE,
    )
    conn = psycopg2.connect(db_url)
    try:
        with conn.cursor() as cursor:
            try:
                cursor.execute(query, (flow_id_limpo, limite_limpo))
                row = cursor.fetchone()
                conn.commit()
                return str(row[0]) if row else None
            except psycopg2.Error as exc:
                conn.rollback()
                if _eh_erro_compat_014(exc):
                    _registrar_fallback_014(db_url, recurso, exc)
                    return None
                raise
    finally:
        conn.close()


def finalizar_execucao_pipeline(  # noqa: PLR0913
    db_url: str,
    execucao_id: str | None,
    *,
    estado: str,
    processados: int = 0,
    erros: int = 0,
    tempos_por_etapa: dict[str, Any] | None = None,
    erro: str | None = None,
) -> bool:
    """Encerra um registro em ``caixa.execucoes_pipeline`` com métricas e tempos por etapa.

    :param db_url: URL de conexão do PostgreSQL.
    :param execucao_id: UUID retornado por ``iniciar_execucao_pipeline`` (``None`` faz no-op).
    :param estado: Estado final (``CONCLUIDA``, ``ERRO`` ou ``INTERROMPIDA``).
    :param processados: Total de processos efetivamente processados na rodada.
    :param erros: Total de erros contabilizados na rodada.
    :param tempos_por_etapa: Soma dos segundos por etapa
        (ex.: ``download``, ``ia``, ``atribuicao``, ``parecer``, ``marcador``).
    :param erro: Código/resumo curto de erro sem dados de processo ou PII.
    :returns: ``True`` se a linha foi atualizada; ``False`` em no-op/degradação graciosa.
    """
    estado_norm = (estado or "").strip().upper()
    if estado_norm not in ESTADOS_EXECUCAO_PIPELINE_VALIDOS or estado_norm == "EM_ANDAMENTO":
        raise ValueError(f"Estado final inválido para execucoes_pipeline: {estado!r}")
    if not execucao_id:
        return False

    recurso = "execucoes_pipeline_014"
    if not _suporta_recurso_014(db_url, recurso):
        return False

    tempos_limpos = _sanitizar_tempos_por_etapa(tempos_por_etapa)
    erro_limpo = str(erro).strip()[:240] if erro else None
    query = load_query(
        str(PIPELINE_DIR / "flow.py"),
        "finalizar_execucao_pipeline",
        tabela_execucoes_pipeline=TABELA_EXECUCOES_PIPELINE,
    )
    conn = psycopg2.connect(db_url)
    try:
        with conn.cursor() as cursor:
            try:
                cursor.execute(
                    query,
                    (
                        estado_norm,
                        max(0, int(processados)),
                        max(0, int(erros)),
                        json.dumps(tempos_limpos, ensure_ascii=False),
                        erro_limpo,
                        str(execucao_id).strip(),
                    ),
                )
                atualizado = cursor.fetchone() is not None
                conn.commit()
                return atualizado
            except psycopg2.Error as exc:
                conn.rollback()
                if _eh_erro_compat_014(exc):
                    _registrar_fallback_014(db_url, recurso, exc)
                    return False
                raise
    finally:
        conn.close()


_STATUS_ERRO_EXECUCAO_VALIDOS: frozenset[str] = frozenset(
    {"ERRO_EXECUCAO", "FALHA_PARCIAL", "ERRO_CONFIGURACAO"}
)
_RE_CODIGO_HTTP_ERRO = re.compile(r"(?:\bhttp\s+|\bstatus\s*=\s*|\()([45]\d{2})\b", re.IGNORECASE)
_HTTP_STATUS_MIN = 100
_HTTP_STATUS_MAX = 599


def extrair_codigo_http_erro(mensagem: str | None) -> int | None:
    """Extrai o primeiro código HTTP 4xx/5xx presente numa mensagem técnica de erro."""
    if not mensagem:
        return None
    match = _RE_CODIGO_HTTP_ERRO.search(mensagem)
    if not match:
        return None
    codigo = int(match.group(1))
    return codigo if _HTTP_STATUS_MIN <= codigo <= _HTTP_STATUS_MAX else None


@dataclass(frozen=True)
class ErroExecucaoPipeline:
    """Registro individual de falha técnica por processo/etapa (Migração 015)."""

    processo_id: str | None
    status: str
    etapa_falha: str
    motivo: str
    jarista_login: str | None = None
    codigo_http: int | None = None
    tentativas: int = 1
    erro_resumo: str | None = None
    ocorrido_em: datetime | None = None

    def __post_init__(self) -> None:
        st = (self.status or "").strip().upper()
        if st not in _STATUS_ERRO_EXECUCAO_VALIDOS:
            raise ValueError(f"Status inválido para ErroExecucaoPipeline: {self.status!r}")
        object.__setattr__(self, "status", st)
        object.__setattr__(self, "etapa_falha", (self.etapa_falha or "desconhecida").strip().lower()[:32])
        object.__setattr__(self, "motivo", (self.motivo or "erro_desconhecido").strip().lower()[:64])
        if self.jarista_login is not None:
            object.__setattr__(self, "jarista_login", self.jarista_login.strip().lower()[:64] or None)
        object.__setattr__(self, "tentativas", max(1, int(self.tentativas)))
        if self.erro_resumo is not None:
            limpo = " ".join(str(self.erro_resumo).split())[:400] or None
            object.__setattr__(self, "erro_resumo", limpo)
        cod = self.codigo_http
        if cod is None and self.erro_resumo:
            cod = extrair_codigo_http_erro(self.erro_resumo)
        if cod is not None and not (_HTTP_STATUS_MIN <= int(cod) <= _HTTP_STATUS_MAX):
            cod = None
        object.__setattr__(self, "codigo_http", int(cod) if cod is not None else None)


def resumir_erros_execucao_texto(erros: list[ErroExecucaoPipeline], *, limite_chars: int = 240) -> str | None:
    """Gera resumo compacto ``etapa:motivo=qtd`` sem PII para ``caixa.execucoes_pipeline.erro``."""
    if not erros:
        return None
    contagem: dict[tuple[str, str], int] = {}
    for err in erros:
        chave = (err.etapa_falha, err.motivo)
        contagem[chave] = contagem.get(chave, 0) + 1
    partes = [
        f"{etapa}:{motivo}={qtd}"
        for (etapa, motivo), qtd in sorted(contagem.items(), key=lambda kv: (-kv[1], kv[0]))
    ]
    return "; ".join(partes)[:limite_chars]


def registrar_erros_execucao_pipeline(
    db_url: str,
    execucao_id: str | None,
    erros: list[ErroExecucaoPipeline],
    *,
    conn: Any | None = None,
) -> int:
    """Persiste erros individuais em ``caixa.execucoes_pipeline_erros`` (Migração 015).

    Degrada graciosamente retornando ``0`` (com um único ``WARNING``) quando a tabela ou privilégios
    da Migração 015 ainda não estiverem aplicados no banco conectado.

    :param db_url: URL de conexão do PostgreSQL.
    :param execucao_id: UUID da execução em ``caixa.execucoes_pipeline`` (ou ``None``).
    :param erros: Lista de ``ErroExecucaoPipeline`` a registrar em lote.
    :param conn: Conexão ``psycopg2`` opcional para reúso.
    :returns: Quantidade de linhas gravadas (ou ``0`` em degradação graciosa).
    """
    if not erros:
        return 0
    recurso = "execucoes_pipeline_erros_015"
    if not _suporta_recurso_014(db_url, recurso):
        return 0

    exec_id_limpo = str(execucao_id).strip() if execucao_id else None
    agora = datetime.now(timezone.utc)
    valores = [
        (
            exec_id_limpo,
            str(err.processo_id).strip() if err.processo_id else None,
            err.jarista_login,
            err.status,
            err.etapa_falha,
            err.motivo,
            err.codigo_http,
            err.tentativas,
            err.erro_resumo,
            err.ocorrido_em or agora,
        )
        for err in erros
    ]
    query = load_query(
        str(PIPELINE_DIR / "flow.py"),
        "registrar_erros_execucao_pipeline",
        tabela_execucoes_pipeline_erros=TABELA_EXECUCOES_PIPELINE_ERROS,
    )

    conexao_propria = conn is None
    active_conn = psycopg2.connect(db_url) if conexao_propria else conn
    try:
        with active_conn.cursor() as cursor:
            try:
                if not conexao_propria:
                    cursor.execute("SAVEPOINT sp_erros_pipeline_015;")
                execute_values(cursor, query, valores, page_size=200)
                if not conexao_propria:
                    cursor.execute("RELEASE SAVEPOINT sp_erros_pipeline_015;")
            except psycopg2.Error as exc:
                if _eh_erro_compat_014(exc):
                    if conexao_propria:
                        active_conn.rollback()
                    else:
                        cursor.execute("ROLLBACK TO SAVEPOINT sp_erros_pipeline_015;")
                        cursor.execute("RELEASE SAVEPOINT sp_erros_pipeline_015;")
                    _registrar_fallback_014(db_url, recurso, exc)
                    return 0
                raise
        active_conn.commit()
        return len(valores)
    except Exception:
        active_conn.rollback()
        raise
    finally:
        if conexao_propria:
            active_conn.close()


# ==============================================================================
# SINCRONIZAÇÃO DIÁRIA DA CAIXA (ASSINATURAS E SAÍDAS) — MIGRAÇÃO 014+
# ==============================================================================


@dataclass(frozen=True)
class ItemPendenteAssinatura:
    """Processo na caixa com parecer criado e assinatura ainda não confirmada."""

    processo_id: str
    numero_processo_sei: str
    id_procedimento_sei: str
    id_documento_parecer: str
    protocolo_parecer: str | None
    parecer_assinado: bool | None


@dataclass(frozen=True)
class ItemNaCaixaEspelho:
    """Processo registrado como ``na_caixa = TRUE`` em ``caixa.caixa_espelho``."""

    processo_id: str
    numero_processo_sei: str
    id_procedimento_sei: str
    id_documento_parecer: str | None
    parecer_assinado: bool | None
    observado_em: datetime


@dataclass(frozen=True)
class AtualizacaoAssinaturaEspelho:
    """Resultado confirmado de conferência de assinatura no SEI para gravar no espelho."""

    processo_id: str
    assinado: bool
    observado_em: datetime


def listar_pendentes_assinatura_espelho(
    db_url: str,
    *,
    limite: int = 5000,
    conn: Any | None = None,
) -> list[ItemPendenteAssinatura]:
    """Lista processos com parecer criado e assinatura ainda não confirmada (``caixa_espelho_pend_assinatura_idx``).

    Degrada graciosamente retornando lista vazia quando a Migração 014 ainda não estiver aplicada.
    """
    recurso = "sync_assinaturas_014"
    if not _suporta_recurso_014(db_url, recurso):
        return []
    limite_efetivo = max(1, int(limite))
    query = load_query(
        str(PIPELINE_DIR / "flow.py"),
        "listar_pendentes_assinatura_espelho",
        tabela_caixa_espelho=TABELA_CAIXA_ESPELHO,
        tabela_processos=TABELA_PROCESSOS,
    )
    conexao_propria = conn is None
    active_conn = psycopg2.connect(db_url) if conexao_propria else conn
    try:
        with active_conn.cursor() as cursor:
            try:
                if not conexao_propria:
                    cursor.execute("SAVEPOINT sp_listar_pend_ass_014;")
                cursor.execute(query, (limite_efetivo,))
                rows = cursor.fetchall()
                if not conexao_propria:
                    cursor.execute("RELEASE SAVEPOINT sp_listar_pend_ass_014;")
            except psycopg2.Error as exc:
                if _eh_erro_compat_014(exc):
                    if conexao_propria:
                        active_conn.rollback()
                    else:
                        cursor.execute("ROLLBACK TO SAVEPOINT sp_listar_pend_ass_014;")
                        cursor.execute("RELEASE SAVEPOINT sp_listar_pend_ass_014;")
                    _registrar_fallback_014(db_url, recurso, exc)
                    return []
                raise
        return [
            ItemPendenteAssinatura(
                processo_id=str(row[0]),
                numero_processo_sei=str(row[1]),
                id_procedimento_sei=str(row[2] or "").strip(),
                id_documento_parecer=str(row[3]).strip(),
                protocolo_parecer=str(row[4]).strip() if row[4] is not None and str(row[4]).strip() else None,
                parecer_assinado=row[5] if isinstance(row[5], bool) else None,
            )
            for row in rows
        ]
    finally:
        if conexao_propria:
            active_conn.close()


def atualizar_assinaturas_espelho(  # noqa: PLR0912
    db_url: str,
    atualizacoes: list[AtualizacaoAssinaturaEspelho],
    *,
    conn: Any | None = None,
) -> int:
    """Atualiza ``parecer_assinado`` e ``parecer_assinado_em`` de forma cirúrgica e monotônica.

    Nunca sobrescreve colunas de responsável, marcador, parecer/bloco ou origem, nem rebaixa ``TRUE`` para ``FALSE``.
    """
    if not atualizacoes:
        return 0
    recurso = "sync_assinaturas_014"
    if not _suporta_recurso_014(db_url, recurso):
        return 0

    query = load_query(
        str(PIPELINE_DIR / "flow.py"),
        "atualizar_assinatura_espelho",
        tabela_caixa_espelho=TABELA_CAIXA_ESPELHO,
    )
    conexao_propria = conn is None
    active_conn = psycopg2.connect(db_url) if conexao_propria else conn
    atualizados = 0
    try:
        with active_conn.cursor() as cursor:
            try:
                if not conexao_propria:
                    cursor.execute("SAVEPOINT sp_atualizar_ass_014;")
                for item in atualizacoes:
                    obs_em = item.observado_em
                    if obs_em.tzinfo is None:
                        obs_em = obs_em.replace(tzinfo=timezone.utc)
                    cursor.execute(
                        query,
                        (
                            bool(item.assinado),
                            bool(item.assinado),
                            obs_em,
                            obs_em,
                            str(item.processo_id).strip(),
                        ),
                    )
                    if cursor.fetchone() is not None:
                        atualizados += 1
                if not conexao_propria:
                    cursor.execute("RELEASE SAVEPOINT sp_atualizar_ass_014;")
            except psycopg2.Error as exc:
                if _eh_erro_compat_014(exc):
                    if conexao_propria:
                        active_conn.rollback()
                    else:
                        cursor.execute("ROLLBACK TO SAVEPOINT sp_atualizar_ass_014;")
                        cursor.execute("RELEASE SAVEPOINT sp_atualizar_ass_014;")
                    _registrar_fallback_014(db_url, recurso, exc)
                    return 0
                raise
        active_conn.commit()
        return atualizados
    except Exception:
        active_conn.rollback()
        raise
    finally:
        if conexao_propria:
            active_conn.close()


def listar_na_caixa_espelho(
    db_url: str,
    *,
    limite: int = 10000,
    conn: Any | None = None,
) -> list[ItemNaCaixaEspelho]:
    """Lista processos em ``caixa.caixa_espelho`` com ``na_caixa IS TRUE`` ordenados por prioridade de saída."""
    limite_efetivo = max(1, int(limite))
    query = load_query(
        str(PIPELINE_DIR / "flow.py"),
        "listar_na_caixa_espelho",
        tabela_caixa_espelho=TABELA_CAIXA_ESPELHO,
        tabela_processos=TABELA_PROCESSOS,
    )
    conexao_propria = conn is None
    active_conn = psycopg2.connect(db_url) if conexao_propria else conn
    try:
        with active_conn.cursor() as cursor:
            try:
                if not conexao_propria:
                    cursor.execute("SAVEPOINT sp_listar_na_caixa;")
                cursor.execute(query, (limite_efetivo,))
                rows = cursor.fetchall()
                if not conexao_propria:
                    cursor.execute("RELEASE SAVEPOINT sp_listar_na_caixa;")
            except psycopg2.Error as exc:
                if _eh_erro_compat_014(exc):
                    if conexao_propria:
                        active_conn.rollback()
                    else:
                        cursor.execute("ROLLBACK TO SAVEPOINT sp_listar_na_caixa;")
                        cursor.execute("RELEASE SAVEPOINT sp_listar_na_caixa;")
                    # Fallback v013 sem coluna id_documento_parecer
                    cursor.execute(
                        f"SELECT e.processo_id::text, p.numero_processo_sei, e.id_procedimento_sei, "
                        f"NULL::varchar, e.parecer_assinado, e.observado_em "
                        f"FROM {TABELA_CAIXA_ESPELHO} e "
                        f"JOIN {TABELA_PROCESSOS} p ON p.processo_id = e.processo_id "
                        f"WHERE e.na_caixa IS TRUE "
                        f"ORDER BY (e.parecer_assinado IS TRUE) DESC, e.observado_em ASC, e.processo_id ASC "
                        f"LIMIT %s;",
                        (limite_efetivo,),
                    )
                    rows = cursor.fetchall()
                else:
                    raise
        return [
            ItemNaCaixaEspelho(
                processo_id=str(row[0]),
                numero_processo_sei=str(row[1]),
                id_procedimento_sei=str(row[2] or "").strip(),
                id_documento_parecer=str(row[3]).strip() if row[3] is not None and str(row[3]).strip() else None,
                parecer_assinado=row[4] if isinstance(row[4], bool) else None,
                observado_em=row[5],
            )
            for row in rows
        ]
    finally:
        if conexao_propria:
            active_conn.close()


def marcar_saidas_caixa_espelho(
    db_url: str,
    processo_ids: list[str],
    *,
    observado_em: datetime,
    conn: Any | None = None,
) -> int:
    """Marca ``na_caixa = FALSE`` e ``saiu_da_caixa_em`` apenas para processos cuja saída foi confirmada no SEI."""
    ids_limpos = [str(pid).strip() for pid in processo_ids if pid and str(pid).strip()]
    if not ids_limpos:
        return 0
    obs_em = observado_em
    if obs_em.tzinfo is None:
        obs_em = obs_em.replace(tzinfo=timezone.utc)
    query = load_query(
        str(PIPELINE_DIR / "flow.py"),
        "marcar_saida_caixa_espelho",
        tabela_caixa_espelho=TABELA_CAIXA_ESPELHO,
    )
    conexao_propria = conn is None
    active_conn = psycopg2.connect(db_url) if conexao_propria else conn
    marcados = 0
    try:
        with active_conn.cursor() as cursor:
            for pid in ids_limpos:
                cursor.execute(query, (obs_em, obs_em, pid))
                if cursor.fetchone() is not None:
                    marcados += 1
        active_conn.commit()
        return marcados
    except Exception:
        active_conn.rollback()
        raise
    finally:
        if conexao_propria:
            active_conn.close()


def registrar_resumo_caixa(
    db_url: str,
    *,
    observado_em: datetime,
    total_caixa: int,
    sem_responsavel: int | None = None,
    lidos: int | None = None,
    conn: Any | None = None,
) -> str:
    """Grava um ponto da série diária do passivo em ``caixa.caixa_resumo`` e devolve o ``resumo_id``.

    Só ``INSERT``: nunca altera leituras anteriores. ``total_caixa`` é o total da caixa da unidade no SEI,
    inclusive processos que a IA não triou.
    """
    if total_caixa < 0:
        raise ValueError("total_caixa não pode ser negativo")
    obs_em = observado_em if observado_em.tzinfo is not None else observado_em.replace(tzinfo=timezone.utc)
    query = load_query(
        str(PIPELINE_DIR / "flow.py"),
        "registrar_resumo_caixa",
        tabela_caixa_resumo=TABELA_CAIXA_RESUMO,
    )
    conexao_propria = conn is None
    active_conn = psycopg2.connect(db_url) if conexao_propria else conn
    try:
        with active_conn.cursor() as cursor:
            cursor.execute(query, (obs_em, int(total_caixa), sem_responsavel, lidos))
            resumo_id = cursor.fetchone()[0]
        active_conn.commit()
        return str(resumo_id)
    except Exception:
        active_conn.rollback()
        raise
    finally:
        if conexao_propria:
            active_conn.close()


@dataclass(frozen=True)
class AtualizacaoAtribuicaoEspelho:
    """Atribuição atual de um processo ainda na caixa, lida do SEI (``consultarProcedimento``)."""

    processo_id: str
    responsavel_id: str | None
    responsavel_login: str | None
    responsavel_nome: str | None
    observado_em: datetime


def atualizar_atribuicoes_espelho(
    db_url: str,
    atualizacoes: list[AtualizacaoAtribuicaoEspelho],
    *,
    conn: Any | None = None,
) -> int:
    """Grava a atribuição atual só onde mudou e o processo ainda está na caixa; devolve quantas linhas mudaram.

    Nunca apaga o responsável: itens sem ``responsavel_id`` e sem ``responsavel_login`` são ignorados.
    """
    itens = [a for a in atualizacoes if a.processo_id and (a.responsavel_id or a.responsavel_login)]
    if not itens:
        return 0
    query = load_query(
        str(PIPELINE_DIR / "flow.py"),
        "atualizar_atribuicao_espelho",
        tabela_caixa_espelho=TABELA_CAIXA_ESPELHO,
    )
    conexao_propria = conn is None
    active_conn = psycopg2.connect(db_url) if conexao_propria else conn
    gravadas = 0
    try:
        with active_conn.cursor() as cursor:
            for a in itens:
                login = (a.responsavel_login or "").strip().lower() or None
                rid = (a.responsavel_id or "").strip() or None
                obs = a.observado_em if a.observado_em.tzinfo else a.observado_em.replace(tzinfo=timezone.utc)
                cursor.execute(query, (rid, login, a.responsavel_nome, obs, a.processo_id, rid, login))
                if cursor.fetchone() is not None:
                    gravadas += 1
        active_conn.commit()
        return gravadas
    except Exception:
        active_conn.rollback()
        raise
    finally:
        if conexao_propria:
            active_conn.close()

