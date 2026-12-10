"""Sincronização diária somente leitura da caixa do SEI (assinaturas de parecer e saídas da unidade).

Fecha o ciclo operacional entre a interface do jarista (``mcp-triagem-smtr``) e o SEI:
1. **Assinaturas:** consulta via SOAP ``consultarDocumento(SinRetornarAssinaturas='S')`` apenas os
   processos com ``na_caixa IS TRUE AND id_documento_parecer IS NOT NULL AND parecer_assinado IS NOT TRUE``
   (índice ``caixa_espelho_pend_assinatura_idx``), gravando ``parecer_assinado`` e ``parecer_assinado_em``.
2. **Saídas da caixa:** seleciona automaticamente a estratégia de menor latência entre consulta SOAP
   direta (``consultarProcedimento`` com ``SinRetornarUnidadesProcedimentoAberto='S'``) e varredura
   REST completa (``listar_pagina_caixa_com_total``) seguida de conferência individual obrigatória via SOAP.

Guardrails invioláveis:
- 100% leitura no SEI (jamais invoca operações de escrita).
- Em ``dry_run=True``, executa apenas leituras e retorna métricas sem nenhum ``UPDATE`` no PostgreSQL.
- ``UPDATE``s cirúrgicos e monotônicos: nunca sobrescreve colunas do MCP/distribuição, nunca grava
  ``parecer_assinado = FALSE`` em caso de erro de rede/SOAP, nunca rebaixa ``TRUE`` para ``FALSE`` e
  jamais marca ``na_caixa = FALSE`` sem resposta SOAP positiva com ``aberto_na_unidade is False``.
- Zero PII nos logs: registra estritamente contagens, durações, estratégia e tipos de erro agregados.
"""

from __future__ import annotations

import math
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

from pipelines.rj_smtr__triagem_recursos.constants import (
    MAX_RPS_SOAP_PADRAO,
    MAX_WORKERS_PRECHECAGEM_SOAP,
)
from pipelines.rj_smtr__triagem_recursos.helpers.db_repository import (
    AtualizacaoAssinaturaEspelho,
    AtualizacaoAtribuicaoEspelho,
    ItemNaCaixaEspelho,
    ItemPendenteAssinatura,
    atualizar_assinaturas_espelho,
    atualizar_atribuicoes_espelho,
    listar_na_caixa_espelho,
    listar_pendentes_assinatura_espelho,
    marcar_saidas_caixa_espelho,
    registrar_resumo_caixa,
)
from prefect_rj_iplanrio.logging import get_logger

logger = get_logger(__name__)

ESTRATEGIAS_SAIDA_VALIDAS: frozenset[str] = frozenset({"auto", "soap_direto", "rest_mais_soap"})
CUSTO_ESTIMADO_PAGINA_REST_S: float = 10.0
TAMANHO_PAGINA_REST: int = 100


@dataclass(frozen=True)
class ConfigSincronizacaoCaixa:
    """Parâmetros operacionais da sincronização diária da caixa do SEI."""

    dry_run: bool = False
    estrategia_saidas: str = "auto"
    max_rps_soap: float = MAX_RPS_SOAP_PADRAO
    max_workers_soap: int = MAX_WORKERS_PRECHECAGEM_SOAP
    limite_pendentes_assinatura: int = 5000
    limite_itens_na_caixa: int = 10000
    max_candidatos_saida: int = 500
    max_paginas_rest: int = 500
    tentativas_pagina_rest: int = 3
    pausa_retry_pagina_s: float = 1.0
    conferir_assinaturas: bool = True
    conferir_saidas: bool = True
    registrar_resumo: bool = True

    def __post_init__(self) -> None:
        estrategia = (self.estrategia_saidas or "auto").strip().lower()
        if estrategia not in ESTRATEGIAS_SAIDA_VALIDAS:
            raise ValueError(
                f"estrategia_saidas inválida: {self.estrategia_saidas!r} "
                f"(esperado uma de {sorted(ESTRATEGIAS_SAIDA_VALIDAS)})"
            )
        object.__setattr__(self, "estrategia_saidas", estrategia)


@dataclass
class ResultadoSincronizacaoCaixa:
    """Telemetria agregada (sem PII) de uma rodada de sincronização da caixa."""

    dry_run: bool = False
    estrategia_saidas: str = "nao_executada"
    total_caixa_sei: int | None = None
    espelho_na_caixa_total: int = 0
    # Assinaturas
    pendentes_assinatura: int = 0
    assinaturas_conferidas: int = 0
    assinados_detectados: int = 0
    nao_assinados_detectados: int = 0
    assinaturas_gravadas: int = 0
    sem_protocolo_parecer: int = 0
    erros_assinatura: int = 0
    # Saídas da caixa
    paginas_rest_lidas: int = 0
    varredura_rest_completa: bool | None = None
    candidatos_saida: int = 0
    candidatos_saida_adiados: int = 0
    saidas_conferidas: int = 0
    ainda_na_caixa: int = 0
    saidas_detectadas: int = 0
    saidas_gravadas: int = 0
    atribuicoes_gravadas: int = 0
    erros_saida: int = 0
    # Série do passivo
    resumo_gravado: bool = False
    erros_resumo: int = 0
    # Agregados
    duracao_s: float = 0.0
    erros_por_tipo: dict[str, int] = field(default_factory=dict)

    @property
    def total_conferidos(self) -> int:
        """Total de consultas individuais concluídas com sucesso no SEI (assinaturas + saídas)."""
        return self.assinaturas_conferidas + self.saidas_conferidas

    @property
    def total_erros(self) -> int:
        """Total de falhas de consulta/varredura durante a sincronização."""
        return self.erros_assinatura + self.erros_saida + self.erros_resumo

    def como_dict(self) -> dict[str, Any]:
        """Serializa métricas agregadas sem PII para o sumário da pipeline."""
        return {
            "dry_run": self.dry_run,
            "estrategia_saidas": self.estrategia_saidas,
            "total_caixa_sei": self.total_caixa_sei,
            "espelho_na_caixa_total": self.espelho_na_caixa_total,
            "pendentes_assinatura": self.pendentes_assinatura,
            "assinaturas_conferidas": self.assinaturas_conferidas,
            "assinados_detectados": self.assinados_detectados,
            "nao_assinados_detectados": self.nao_assinados_detectados,
            "assinaturas_gravadas": self.assinaturas_gravadas,
            "sem_protocolo_parecer": self.sem_protocolo_parecer,
            "erros_assinatura": self.erros_assinatura,
            "paginas_rest_lidas": self.paginas_rest_lidas,
            "varredura_rest_completa": self.varredura_rest_completa,
            "candidatos_saida": self.candidatos_saida,
            "candidatos_saida_adiados": self.candidatos_saida_adiados,
            "saidas_conferidas": self.saidas_conferidas,
            "ainda_na_caixa": self.ainda_na_caixa,
            "saidas_detectadas": self.saidas_detectadas,
            "saidas_gravadas": self.saidas_gravadas,
            "atribuicoes_gravadas": self.atribuicoes_gravadas,
            "erros_saida": self.erros_saida,
            "resumo_gravado": self.resumo_gravado,
            "erros_resumo": self.erros_resumo,
            "total_conferidos": self.total_conferidos,
            "total_erros": self.total_erros,
            "duracao_s": round(self.duracao_s, 3),
            "erros_por_tipo": dict(self.erros_por_tipo),
        }


def escolher_estrategia_saidas(
    *,
    estrategia_solicitada: str,
    total_espelho_na_caixa: int,
    total_caixa_sei: int | None,
    max_rps_soap: float,
) -> str:
    """Escolhe entre ``soap_direto`` e ``rest_mais_soap`` comparando custo estimado de latência.

    Compara ``E / rps`` (consulta SOAP direta nos ``E`` itens do espelho) com
    ``ceil(B / 100) * 10s`` (varredura REST completa dos ``B`` itens da caixa da unidade).
    """
    modo = (estrategia_solicitada or "auto").strip().lower()
    if modo != "auto":
        return modo
    if total_espelho_na_caixa <= 0:
        return "sem_itens"
    if total_caixa_sei is None or total_caixa_sei <= 0:
        return "soap_direto"

    rps_efetivo = max(0.5, float(max_rps_soap))
    custo_soap_direto_s = total_espelho_na_caixa / rps_efetivo
    paginas_rest = math.ceil(total_caixa_sei / TAMANHO_PAGINA_REST)
    custo_rest_s = paginas_rest * CUSTO_ESTIMADO_PAGINA_REST_S
    return "soap_direto" if custo_soap_direto_s <= custo_rest_s else "rest_mais_soap"


def _normalizar_protocolo(valor: Any) -> str:
    return "".join(ch for ch in str(valor or "") if ch.isdigit())


def _extrair_identificadores_item_rest(item: dict[str, Any]) -> tuple[str, str]:
    """Extrai ``(id_procedimento, protocolo_digitos)`` de um item retornado por ``listar_pagina_caixa_com_total``."""
    id_proc = str(
        item.get("id_procedimento")
        or item.get("idProcedimento")
        or item.get("id")
        or ""
    ).strip()
    proto = _normalizar_protocolo(
        item.get("numero_processo")
        or item.get("protocolo_formatado")
        or item.get("protocoloFormatado")
        or item.get("numero")
        or ""
    )
    return id_proc, proto


def _varrer_caixa_rest_completa(
    cliente_sei: Any,
    *,
    max_paginas: int,
    tentativas: int,
    pausa_s: float,
    erros_counter: Counter[str],
) -> tuple[bool, set[str], set[str], int, int | None]:
    """Varre todas as páginas da caixa via REST com retry por página.

    Retorna ``(completa, ids_vistos, protocolos_digitos_vistos, paginas_lidas, total_caixa)``.
    Se qualquer página falhar após retentativas ou estourar ``max_paginas``, retorna ``completa=False``
    para garantir que NENHUMA saída seja gravada a partir de leitura parcial.
    """
    ids_vistos: set[str] = set()
    protos_vistos: set[str] = set()
    paginas_lidas = 0
    total_caixa: int | None = None
    start = 0

    for _ in range(max(1, int(max_paginas))):
        pagina_itens: list[dict[str, Any]] | None = None
        total_pagina: int = 0
        ultima_exc: Exception | None = None

        for tentativa in range(max(1, int(tentativas))):
            try:
                pagina_itens, total_pagina = cliente_sei.listar_pagina_caixa_com_total(
                    limit=TAMANHO_PAGINA_REST,
                    start=start,
                )
                ultima_exc = None
                break
            except Exception as exc:
                ultima_exc = exc
                if tentativa + 1 < tentativas and pausa_s > 0:
                    time.sleep(pausa_s * (tentativa + 1))

        if ultima_exc is not None or pagina_itens is None:
            nome_err = type(ultima_exc).__name__ if ultima_exc is not None else "ErroDesconhecido"
            erros_counter[f"rest_listar:{nome_err}"] += 1
            logger.warning(
                "Sincronização REST interrompida na página %d (%s); nenhuma saída será marcada nesta rodada.",
                paginas_lidas + 1,
                nome_err,
            )
            return False, ids_vistos, protos_vistos, paginas_lidas, total_caixa

        paginas_lidas += 1
        if total_pagina > 0:
            total_caixa = max(total_caixa or 0, int(total_pagina))

        for item in pagina_itens:
            if not isinstance(item, dict):
                continue
            id_proc, proto_dig = _extrair_identificadores_item_rest(item)
            if id_proc:
                ids_vistos.add(id_proc)
            if proto_dig:
                protos_vistos.add(proto_dig)

        if len(pagina_itens) < TAMANHO_PAGINA_REST:
            return True, ids_vistos, protos_vistos, paginas_lidas, total_caixa
        start += len(pagina_itens)
        if total_caixa is not None and start >= total_caixa:
            return True, ids_vistos, protos_vistos, paginas_lidas, total_caixa

    erros_counter["rest_listar:LimitePaginasAtingido"] += 1
    logger.warning(
        "Sincronização REST atingiu limite de %d páginas sem concluir; nenhuma saída será marcada.",
        max_paginas,
    )
    return False, ids_vistos, protos_vistos, paginas_lidas, total_caixa


def _sincronizar_assinaturas(  # noqa: PLR0913
    *,
    db_url: str,
    cliente_sei: Any,
    config: ConfigSincronizacaoCaixa,
    resultado: ResultadoSincronizacaoCaixa,
    erros_counter: Counter[str],
    agora_fn: Any,
) -> None:
    """Confere assinaturas de pareceres pendentes via SOAP ``consultarDocumento``."""
    pendentes: list[ItemPendenteAssinatura] = listar_pendentes_assinatura_espelho(
        db_url,
        limite=config.limite_pendentes_assinatura,
    )
    resultado.pendentes_assinatura = len(pendentes)
    if not pendentes:
        return

    consultaveis: list[ItemPendenteAssinatura] = []
    for item in pendentes:
        if not item.protocolo_parecer:
            resultado.sem_protocolo_parecer += 1
            continue
        consultaveis.append(item)

    if not consultaveis:
        return

    atualizacoes: list[AtualizacaoAssinaturaEspelho] = []

    def _conferir_um(item: ItemPendenteAssinatura) -> tuple[str, bool | None, str | None]:
        try:
            doc = cliente_sei.consultar_documento_soap(
                item.protocolo_parecer,
                retornar_assinaturas=True,
            )
            return item.processo_id, bool(doc.assinado), None
        except Exception as exc:
            return item.processo_id, None, type(exc).__name__

    max_workers = max(1, min(int(config.max_workers_soap), len(consultaveis)))
    with ThreadPoolExecutor(max_workers=max_workers) as pool:
        futuros = [pool.submit(_conferir_um, item) for item in consultaveis]
        for fut in as_completed(futuros):
            processo_id, assinado, erro_tipo = fut.result()
            if erro_tipo is not None or assinado is None:
                resultado.erros_assinatura += 1
                erros_counter[f"soap_doc:{erro_tipo or 'Desconhecido'}"] += 1
                continue
            resultado.assinaturas_conferidas += 1
            if assinado:
                resultado.assinados_detectados += 1
            else:
                resultado.nao_assinados_detectados += 1
            atualizacoes.append(
                AtualizacaoAssinaturaEspelho(
                    processo_id=processo_id,
                    assinado=assinado,
                    observado_em=agora_fn(),
                )
            )

    if atualizacoes and not config.dry_run:
        resultado.assinaturas_gravadas = atualizar_assinaturas_espelho(db_url, atualizacoes)


def _sincronizar_saidas(  # noqa: PLR0912, PLR0913, PLR0915
    *,
    db_url: str,
    cliente_sei: Any,
    config: ConfigSincronizacaoCaixa,
    resultado: ResultadoSincronizacaoCaixa,
    erros_counter: Counter[str],
    agora_fn: Any,
) -> None:
    """Detecta processos que saíram da caixa da unidade e confirma individualmente via SOAP."""
    itens_na_caixa: list[ItemNaCaixaEspelho] = listar_na_caixa_espelho(
        db_url,
        limite=config.limite_itens_na_caixa,
    )
    resultado.espelho_na_caixa_total = len(itens_na_caixa)
    if not itens_na_caixa:
        resultado.estrategia_saidas = "sem_itens"
        return

    total_caixa_sei: int | None = None
    if config.estrategia_saidas == "auto" and hasattr(cliente_sei, "listar_pagina_caixa_com_total"):
        try:
            _, total_lido = cliente_sei.listar_pagina_caixa_com_total(limit=1, start=0)
            if total_lido and int(total_lido) > 0:
                total_caixa_sei = int(total_lido)
        except Exception as exc:
            erros_counter[f"rest_total:{type(exc).__name__}"] += 1
    resultado.total_caixa_sei = total_caixa_sei

    estrategia = escolher_estrategia_saidas(
        estrategia_solicitada=config.estrategia_saidas,
        total_espelho_na_caixa=len(itens_na_caixa),
        total_caixa_sei=total_caixa_sei,
        max_rps_soap=config.max_rps_soap,
    )
    resultado.estrategia_saidas = estrategia

    candidatos: list[ItemNaCaixaEspelho] = []
    if estrategia == "rest_mais_soap":
        completa, ids_vistos, protos_vistos, paginas_lidas, total_varredura = _varrer_caixa_rest_completa(
            cliente_sei,
            max_paginas=config.max_paginas_rest,
            tentativas=config.tentativas_pagina_rest,
            pausa_s=config.pausa_retry_pagina_s,
            erros_counter=erros_counter,
        )
        resultado.paginas_rest_lidas = paginas_lidas
        resultado.varredura_rest_completa = completa
        if total_varredura is not None:
            resultado.total_caixa_sei = total_varredura
        if not completa:
            resultado.erros_saida += 1
            return

        ausentes: list[ItemNaCaixaEspelho] = []
        for item in itens_na_caixa:
            proto_dig = _normalizar_protocolo(item.numero_processo_sei)
            presente_por_id = bool(item.id_procedimento_sei and item.id_procedimento_sei in ids_vistos)
            presente_por_proto = bool(proto_dig and proto_dig in protos_vistos)
            if not presente_por_id and not presente_por_proto:
                ausentes.append(item)
            else:
                resultado.ainda_na_caixa += 1

        teto = max(1, int(config.max_candidatos_saida))
        resultado.candidatos_saida_adiados = max(0, len(ausentes) - teto)
        candidatos = ausentes[:teto]
    elif estrategia == "soap_direto":
        candidatos = itens_na_caixa
    else:
        return

    resultado.candidatos_saida = len(candidatos)
    if not candidatos:
        return

    saidas_confirmadas: list[str] = []

    atribuicoes: list[AtualizacaoAtribuicaoEspelho] = []

    def _conferir_um_proc(item: ItemNaCaixaEspelho) -> tuple[str, bool | None, str | None, Any]:
        try:
            proc = cliente_sei.consultar_procedimento_soap(
                item.numero_processo_sei,
                id_procedimento=item.id_procedimento_sei or None,
            )
            aberto_na_unidade = bool(proc.aberto_na_unidade)
            atrib = None
            # A atribuição vem de graça na mesma consulta; só vale com o processo ainda na caixa e um atribuído informado.
            if aberto_na_unidade and (getattr(proc, "atribuido_id", None) or getattr(proc, "atribuido_sigla", None)):
                atrib = AtualizacaoAtribuicaoEspelho(
                    processo_id=item.processo_id,
                    responsavel_id=getattr(proc, "atribuido_id", None),
                    responsavel_login=getattr(proc, "atribuido_sigla", None),
                    responsavel_nome=getattr(proc, "atribuido_nome", None),
                    observado_em=agora_fn(),
                )
            return item.processo_id, aberto_na_unidade, None, atrib
        except Exception as exc:
            return item.processo_id, None, type(exc).__name__, None

    max_workers = max(1, min(int(config.max_workers_soap), len(candidatos)))
    with ThreadPoolExecutor(max_workers=max_workers) as pool:
        futuros = [pool.submit(_conferir_um_proc, item) for item in candidatos]
        for fut in as_completed(futuros):
            processo_id, aberto, erro_tipo, atrib = fut.result()
            if erro_tipo is not None or aberto is None:
                resultado.erros_saida += 1
                erros_counter[f"soap_proc:{erro_tipo or 'Desconhecido'}"] += 1
                continue
            resultado.saidas_conferidas += 1
            if atrib is not None:
                atribuicoes.append(atrib)
            if aberto:
                resultado.ainda_na_caixa += 1
            else:
                resultado.saidas_detectadas += 1
                saidas_confirmadas.append(processo_id)

    if atribuicoes and not config.dry_run:
        resultado.atribuicoes_gravadas = atualizar_atribuicoes_espelho(db_url, atribuicoes)

    if saidas_confirmadas and not config.dry_run:
        resultado.saidas_gravadas = marcar_saidas_caixa_espelho(
            db_url,
            saidas_confirmadas,
            observado_em=agora_fn(),
        )


def _registrar_resumo(
    *,
    db_url: str,
    cliente_sei: Any,
    config: ConfigSincronizacaoCaixa,
    resultado: ResultadoSincronizacaoCaixa,
    erros_counter: Counter[str],
    agora_fn: Any,
) -> None:
    """Grava o total da caixa inteira (inclusive não triados) como um ponto diário em ``caixa.caixa_resumo``.

    Usa o total já lido na conferência de saídas; senão faz uma única chamada REST de 1 item. Sem total
    confiável, não grava nada (jamais grava zero no lugar de "desconhecido"). Em ``dry_run`` só lê.
    """
    total = resultado.total_caixa_sei
    if total is None and hasattr(cliente_sei, "listar_pagina_caixa_com_total"):
        try:
            _, total_lido = cliente_sei.listar_pagina_caixa_com_total(limit=1, start=0)
            if total_lido and int(total_lido) > 0:
                total = int(total_lido)
        except Exception as exc:
            resultado.erros_resumo += 1
            erros_counter[f"rest_total_resumo:{type(exc).__name__}"] += 1
            return
    if total is None:
        return
    resultado.total_caixa_sei = total
    if config.dry_run:
        return
    try:
        registrar_resumo_caixa(db_url, observado_em=agora_fn(), total_caixa=total)
        resultado.resumo_gravado = True
    except Exception as exc:
        resultado.erros_resumo += 1
        erros_counter[f"resumo_gravar:{type(exc).__name__}"] += 1


def executar_sincronizacao_diaria_caixa(
    *,
    db_url: str,
    cliente_sei: Any,
    config: ConfigSincronizacaoCaixa | None = None,
    agora_fn: Any = None,
) -> ResultadoSincronizacaoCaixa:
    """Executa a sincronização diária somente leitura de assinaturas e saídas da caixa no SEI.

    :param db_url: URL de conexão do PostgreSQL.
    :param cliente_sei: Cliente híbrido SEI com suporte a leitura SOAP (e REST para contagem/varredura).
    :param config: Configurações de execução (``dry_run``, estratégia, limites e paralelismo SOAP).
    :param agora_fn: Provedor opcional de ``datetime`` UTC (injetável em testes).
    :returns: ``ResultadoSincronizacaoCaixa`` contendo apenas contagens, duração e erros agregados.
    """
    cfg = config or ConfigSincronizacaoCaixa()
    relogio = agora_fn or (lambda: datetime.now(timezone.utc))
    t0 = time.perf_counter()
    resultado = ResultadoSincronizacaoCaixa(dry_run=cfg.dry_run)
    erros_counter: Counter[str] = Counter()

    if cfg.conferir_assinaturas:
        _sincronizar_assinaturas(
            db_url=db_url,
            cliente_sei=cliente_sei,
            config=cfg,
            resultado=resultado,
            erros_counter=erros_counter,
            agora_fn=relogio,
        )

    if cfg.conferir_saidas:
        _sincronizar_saidas(
            db_url=db_url,
            cliente_sei=cliente_sei,
            config=cfg,
            resultado=resultado,
            erros_counter=erros_counter,
            agora_fn=relogio,
        )

    if cfg.registrar_resumo:
        _registrar_resumo(
            db_url=db_url,
            cliente_sei=cliente_sei,
            config=cfg,
            resultado=resultado,
            erros_counter=erros_counter,
            agora_fn=relogio,
        )

    resultado.duracao_s = max(0.0, time.perf_counter() - t0)
    resultado.erros_por_tipo = dict(sorted(erros_counter.items()))

    logger.info(
        "Sincronização diária da caixa concluída | dry_run=%s | estrategia=%s | duracao_s=%.2f | "
        "assinaturas(pendentes=%d, conferidas=%d, assinados=%d, nao_assinados=%d, gravadas=%d, "
        "sem_protocolo=%d, erros=%d) | saidas(espelho=%d, total_sei=%s, candidatos=%d, adiados=%d, "
        "conferidas=%d, ainda_na_caixa=%d, saidas=%d, gravadas=%d, erros=%d)",
        resultado.dry_run,
        resultado.estrategia_saidas,
        resultado.duracao_s,
        resultado.pendentes_assinatura,
        resultado.assinaturas_conferidas,
        resultado.assinados_detectados,
        resultado.nao_assinados_detectados,
        resultado.assinaturas_gravadas,
        resultado.sem_protocolo_parecer,
        resultado.erros_assinatura,
        resultado.espelho_na_caixa_total,
        resultado.total_caixa_sei if resultado.total_caixa_sei is not None else "—",
        resultado.candidatos_saida,
        resultado.candidatos_saida_adiados,
        resultado.saidas_conferidas,
        resultado.ainda_na_caixa,
        resultado.saidas_detectadas,
        resultado.saidas_gravadas,
        resultado.erros_saida,
    )
    if resultado.erros_por_tipo:
        logger.warning(
            "Sincronização diária registrou falhas transitórias/agregadas (sem PII): %s",
            resultado.erros_por_tipo,
        )
    return resultado
