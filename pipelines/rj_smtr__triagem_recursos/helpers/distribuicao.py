"""Motor puro de distribuição equilibrada de recursos entre jaristas ativos da JARI.

Módulo 100% determinístico e sem efeitos colaterais (sem imports do Prefect, banco ou SEI).
Segrega os processos elegíveis (``PRONTO_PARA_DISTRIBUIR``) em buckets de carga operacional
(``VERDE_AUTO``, ``HITL_VERDE``, ``AMARELA``, ``VERMELHA``), prioriza os processos mais antigos
e balanceia as atribuições partindo da carga aberta atual de cada jarista de forma a minimizar
primeiro a disparidade de carga ``HITL`` e depois o volume total e por faixa/bucket.
"""

from __future__ import annotations

import threading
from dataclasses import dataclass, field
from datetime import date, datetime, timezone
from typing import Any

from pipelines.rj_smtr__triagem_recursos.constants import CLASSES_AUTO_PARECER_PADRAO

BUCKET_VERDE_AUTO = "VERDE_AUTO"
BUCKET_HITL_VERDE = "HITL_VERDE"
BUCKET_AMARELA = "AMARELA"
BUCKET_VERMELHA = "VERMELHA"
BUCKET_SEM_FAIXA = "SEM_FAIXA"

BUCKETS_CARGA: tuple[str, ...] = (
    BUCKET_VERDE_AUTO,
    BUCKET_HITL_VERDE,
    BUCKET_AMARELA,
    BUCKET_VERMELHA,
)
BUCKETS_HITL: frozenset[str] = frozenset(
    {
        BUCKET_HITL_VERDE,
        BUCKET_AMARELA,
        BUCKET_VERMELHA,
        BUCKET_SEM_FAIXA,
    }
)
FAIXAS_DISTRIBUICAO: tuple[str, ...] = ("VERDE", "AMARELA", "VERMELHA")


def classificar_bucket_carga(
    faixa_operacional: str | None,
    classe_predita: str | None,
    classes_auto_parecer: frozenset[str] = CLASSES_AUTO_PARECER_PADRAO,
) -> str:
    """Classifica um processo triado em seu bucket operacional de carga.

    :param faixa_operacional: Faixa da predição (``VERDE``, ``AMARELA`` ou ``VERMELHA``).
    :param classe_predita: Classe/hipótese legal predita pela IA.
    :param classes_auto_parecer: Conjunto de classes habilitadas para parecer automático na faixa VERDE.
    :returns: Um entre ``VERDE_AUTO``, ``HITL_VERDE``, ``AMARELA``, ``VERMELHA`` ou ``SEM_FAIXA``.
    """
    faixa = (faixa_operacional or "").strip().upper()
    classe = (classe_predita or "").strip().lower()
    classes_norm = frozenset(c.strip().lower() for c in classes_auto_parecer if c and c.strip())

    if faixa == "VERDE":
        return BUCKET_VERDE_AUTO if classe in classes_norm else BUCKET_HITL_VERDE
    if faixa == "AMARELA":
        return BUCKET_AMARELA
    if faixa == "VERMELHA":
        return BUCKET_VERMELHA
    return BUCKET_SEM_FAIXA


def eh_bucket_hitl(bucket: str) -> bool:
    """Indica se um bucket demanda análise humana (HITL) pelo jarista.

    :param bucket: Identificador do bucket de carga.
    :returns: ``True`` para ``HITL_VERDE``, ``AMARELA``, ``VERMELHA`` ou ``SEM_FAIXA``.
    """
    return bucket in BUCKETS_HITL


@dataclass(frozen=True)
class CandidatoDistribuicao:
    """Processo elegível (``PRONTO_PARA_DISTRIBUIR``) candidato à distribuição."""

    processo_id: str
    numero_processo_sei: str
    id_procedimento_sei: str
    faixa_operacional: str
    classe_predita: str
    encaminhamento: str
    data_autuacao: date | None = None
    criado_em: datetime | None = None
    id_documento_sei: str | None = None
    protocolo_documento_sei: str | None = None
    bucket_carga: str = ""

    def com_bucket(self, classes_auto_parecer: frozenset[str] = CLASSES_AUTO_PARECER_PADRAO) -> "CandidatoDistribuicao":
        """Retorna cópia com ``bucket_carga``, faixa e classe normalizados."""
        faixa_norm = (self.faixa_operacional or "").strip().upper() or BUCKET_SEM_FAIXA
        classe_norm = (self.classe_predita or "").strip().lower()
        enc_norm = (self.encaminhamento or "").strip().lower()
        bucket = classificar_bucket_carga(faixa_norm, classe_norm, classes_auto_parecer)
        return CandidatoDistribuicao(
            processo_id=str(self.processo_id).strip(),
            numero_processo_sei=str(self.numero_processo_sei).strip(),
            id_procedimento_sei=str(self.id_procedimento_sei).strip(),
            faixa_operacional=faixa_norm,
            classe_predita=classe_norm,
            encaminhamento=enc_norm,
            data_autuacao=self.data_autuacao,
            criado_em=self.criado_em,
            id_documento_sei=self.id_documento_sei,
            protocolo_documento_sei=self.protocolo_documento_sei,
            bucket_carga=bucket,
        )


@dataclass(frozen=True)
class EstadoCargaJarista:
    """Retrato da carga aberta atual de um jarista ativo antes do lote."""

    login: str
    id_usuario: str = ""
    nome: str = ""
    por_faixa: dict[str, int] = field(default_factory=dict)
    por_bucket: dict[str, int] = field(default_factory=dict)
    total_aberto: int = 0
    hitl_pendente: int = 0
    verde_auto_aberto: int = 0

    def __post_init__(self) -> None:  # noqa: PLR0912, PLR0915
        login_norm = (self.login or "").strip().lower()
        if not login_norm:
            raise ValueError("login do jarista é obrigatório.")
        object.__setattr__(self, "login", login_norm)

        faixas_norm = {
            str(k).strip().upper(): max(0, int(v)) for k, v in (self.por_faixa or {}).items() if int(v) > 0
        }
        buckets_norm = {
            str(k).strip().upper(): max(0, int(v)) for k, v in (self.por_bucket or {}).items() if int(v) > 0
        }
        verde_auto_informado = max(0, int(self.verde_auto_aberto))
        if verde_auto_informado > 0 and BUCKET_VERDE_AUTO not in buckets_norm:
            buckets_norm[BUCKET_VERDE_AUTO] = verde_auto_informado

        if buckets_norm and not faixas_norm:
            verde = buckets_norm.get(BUCKET_VERDE_AUTO, 0) + buckets_norm.get(BUCKET_HITL_VERDE, 0)
            if verde:
                faixas_norm["VERDE"] = verde
            if buckets_norm.get(BUCKET_AMARELA, 0):
                faixas_norm["AMARELA"] = buckets_norm[BUCKET_AMARELA]
            if buckets_norm.get(BUCKET_VERMELHA, 0):
                faixas_norm["VERMELHA"] = buckets_norm[BUCKET_VERMELHA]
            if buckets_norm.get(BUCKET_SEM_FAIXA, 0):
                faixas_norm[BUCKET_SEM_FAIXA] = buckets_norm[BUCKET_SEM_FAIXA]

        if not buckets_norm and (faixas_norm or self.hitl_pendente > 0 or self.total_aberto > 0):
            amarela = faixas_norm.get("AMARELA", 0)
            vermelha = faixas_norm.get("VERMELHA", 0)
            verde = faixas_norm.get("VERDE", 0)
            sem_faixa = faixas_norm.get(BUCKET_SEM_FAIXA, 0)
            hitl_verde = max(0, int(self.hitl_pendente) - amarela - vermelha - sem_faixa)
            if verde > 0:
                hitl_verde = min(hitl_verde, verde)
            verde_auto = max(0, verde - hitl_verde)
            if verde_auto:
                buckets_norm[BUCKET_VERDE_AUTO] = verde_auto
            if hitl_verde:
                buckets_norm[BUCKET_HITL_VERDE] = hitl_verde
            if amarela:
                buckets_norm[BUCKET_AMARELA] = amarela
            if vermelha:
                buckets_norm[BUCKET_VERMELHA] = vermelha
            if sem_faixa:
                buckets_norm[BUCKET_SEM_FAIXA] = sem_faixa

        soma_faixas = sum(faixas_norm.values())
        soma_buckets = sum(buckets_norm.values())
        total_efetivo = max(int(self.total_aberto), soma_faixas, soma_buckets)
        hitl_buckets = sum(v for k, v in buckets_norm.items() if eh_bucket_hitl(k))
        hitl_efetivo = max(int(self.hitl_pendente), hitl_buckets)
        hitl_efetivo = min(hitl_efetivo, total_efetivo) if total_efetivo > 0 else hitl_efetivo

        if verde_auto_informado > 0:
            verde_auto_efetivo = max(verde_auto_informado, buckets_norm.get(BUCKET_VERDE_AUTO, 0))
        elif BUCKET_VERDE_AUTO in buckets_norm:
            verde_auto_efetivo = buckets_norm[BUCKET_VERDE_AUTO]
        elif not faixas_norm and total_efetivo > hitl_efetivo:
            verde_auto_efetivo = total_efetivo - hitl_efetivo
        else:
            verde_auto_efetivo = 0

        if verde_auto_efetivo > 0:
            buckets_norm[BUCKET_VERDE_AUTO] = verde_auto_efetivo
        total_efetivo = max(total_efetivo, hitl_efetivo + verde_auto_efetivo)

        object.__setattr__(self, "por_faixa", faixas_norm)
        object.__setattr__(self, "por_bucket", buckets_norm)
        object.__setattr__(self, "total_aberto", total_efetivo)
        object.__setattr__(self, "hitl_pendente", hitl_efetivo)
        object.__setattr__(self, "verde_auto_aberto", verde_auto_efetivo)

    @classmethod
    def de_carga_db(
        cls,
        carga: Any,
        *,
        id_usuario: str = "",
        nome: str = "",
    ) -> "EstadoCargaJarista":
        """Constrói ``EstadoCargaJarista`` a partir de ``helpers.db_repository.CargaJarista``."""
        return cls(
            login=str(carga.login),
            id_usuario=str(id_usuario).strip(),
            nome=str(nome).strip(),
            por_faixa=dict(getattr(carga, "por_faixa", {}) or {}),
            total_aberto=int(getattr(carga, "total_aberto", 0)),
            hitl_pendente=int(getattr(carga, "hitl_pendente", 0)),
            verde_auto_aberto=int(getattr(carga, "verde_auto_aberto", 0)),
        )


@dataclass(frozen=True)
class MetricaEquilibrio:
    """Dispersão de uma dimensão de carga entre jaristas (``diferenca = maximo - minimo``)."""

    minimo: int
    maximo: int
    diferenca: int
    por_jarista: dict[str, int]


@dataclass(frozen=True)
class ResumoEquilibrio:
    """Retrato completo de equilíbrio (HITL, total, por bucket e por faixa)."""

    hitl: MetricaEquilibrio
    total: MetricaEquilibrio
    por_bucket: dict[str, MetricaEquilibrio]
    por_faixa: dict[str, MetricaEquilibrio]


@dataclass(frozen=True)
class AtribuicaoJarista:
    """Lote de processos alocados a um jarista específico e sua carga resultante."""

    jarista: EstadoCargaJarista
    processos: tuple[CandidatoDistribuicao, ...]
    novos_por_bucket: dict[str, int]
    novos_por_faixa: dict[str, int]
    novos_hitl: int
    novos_total: int
    final_hitl: int
    final_total: int


@dataclass(frozen=True)
class PlanoDistribuicao:
    """Plano determinístico completo de distribuição justa para o lote."""

    atribuicoes: tuple[AtribuicaoJarista, ...]
    total_elegiveis: int
    total_alocados: int
    nao_alocados: int
    equilibrio_antes: ResumoEquilibrio
    equilibrio_depois: ResumoEquilibrio
    classes_auto_parecer: frozenset[str]


def _timestamp_ordenacao(dt: datetime | None) -> float:
    if dt is None:
        return float("inf")
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc).timestamp()
    return dt.astimezone(timezone.utc).timestamp()


def _chave_idade(candidato: CandidatoDistribuicao) -> tuple[bool, date, bool, float, str, str]:
    """Chave determinística mais-antigo-primeiro compatível com o MCP."""
    return (
        candidato.data_autuacao is None,
        candidato.data_autuacao or date.max,
        candidato.criado_em is None,
        _timestamp_ordenacao(candidato.criado_em),
        candidato.numero_processo_sei,
        candidato.processo_id,
    )


@dataclass
class _SlotTrabalho:
    """Estado mutável interno usado durante a alocação e refinamento por troca."""

    jarista: EstadoCargaJarista
    vagas: int | None
    processos: list[CandidatoDistribuicao] = field(default_factory=list)
    total_atual: int = 0
    hitl_atual: int = 0
    verde_auto_atual: int = 0
    por_bucket: dict[str, int] = field(default_factory=dict)
    por_faixa: dict[str, int] = field(default_factory=dict)

    def adicionar(self, proc: CandidatoDistribuicao) -> None:
        self.processos.append(proc)
        self.total_atual += 1
        if eh_bucket_hitl(proc.bucket_carga):
            self.hitl_atual += 1
        elif proc.bucket_carga == BUCKET_VERDE_AUTO:
            self.verde_auto_atual += 1
        self.por_bucket[proc.bucket_carga] = self.por_bucket.get(proc.bucket_carga, 0) + 1
        self.por_faixa[proc.faixa_operacional] = self.por_faixa.get(proc.faixa_operacional, 0) + 1
        if self.vagas is not None:
            self.vagas -= 1

    def remover_indice(self, idx: int) -> CandidatoDistribuicao:
        proc = self.processos.pop(idx)
        self.total_atual -= 1
        if eh_bucket_hitl(proc.bucket_carga):
            self.hitl_atual -= 1
        elif proc.bucket_carga == BUCKET_VERDE_AUTO:
            self.verde_auto_atual -= 1
        self.por_bucket[proc.bucket_carga] = self.por_bucket.get(proc.bucket_carga, 0) - 1
        self.por_faixa[proc.faixa_operacional] = self.por_faixa.get(proc.faixa_operacional, 0) - 1
        if self.vagas is not None:
            self.vagas += 1
        return proc

    def tem_vaga(self) -> bool:
        return self.vagas is None or self.vagas > 0

    def indice_novo_por_bucket(self, bucket: str) -> int | None:
        for i in range(len(self.processos) - 1, -1, -1):
            if self.processos[i].bucket_carga == bucket:
                return i
        return None

    def indice_novo_hitl(self) -> int | None:
        for i in range(len(self.processos) - 1, -1, -1):
            if eh_bucket_hitl(self.processos[i].bucket_carga):
                return i
        return None


def _metrica(valores_por_jarista: dict[str, int]) -> MetricaEquilibrio:
    if not valores_por_jarista:
        return MetricaEquilibrio(minimo=0, maximo=0, diferenca=0, por_jarista={})
    vals = list(valores_por_jarista.values())
    minimo = min(vals)
    maximo = max(vals)
    return MetricaEquilibrio(
        minimo=minimo,
        maximo=maximo,
        diferenca=maximo - minimo,
        por_jarista=dict(sorted(valores_por_jarista.items())),
    )


def _resumo_equilibrio(slots: list[_SlotTrabalho]) -> ResumoEquilibrio:
    hitl = _metrica({s.jarista.login: s.hitl_atual for s in slots})
    total = _metrica({s.jarista.login: s.total_atual for s in slots})
    por_bucket = {
        bucket: _metrica({s.jarista.login: s.por_bucket.get(bucket, 0) for s in slots})
        for bucket in BUCKETS_CARGA
    }
    por_faixa = {
        faixa: _metrica({s.jarista.login: s.por_faixa.get(faixa, 0) for s in slots})
        for faixa in FAIXAS_DISTRIBUICAO
    }
    return ResumoEquilibrio(hitl=hitl, total=total, por_bucket=por_bucket, por_faixa=por_faixa)


MIN_JARISTAS_EQUILIBRIO = 2
MIN_DIF_EQUILIBRIO = 2
MIN_GANHO_TROCA_INTERNA = 3


def _equilibrar(slots: list[_SlotTrabalho]) -> None:  # noqa: PLR0912, PLR0915
    """Refinamento por troca e transferência preservando o conjunto exato de processos selecionados.

    Atua em três camadas:
    1. Troca 1x1 entre ``HITL`` e ``VERDE_AUTO`` quando ``hitl(A) - hitl(B) >= 2`` (mantém totais iguais).
    2. Troca 1x1 entre buckets internos de ``HITL`` (``VERMELHA``, ``AMARELA``, ``HITL_VERDE``) quando
       reduz a soma dos quadrados por bucket (mesma lógica do ``_equilibrar`` do MCP).
    3. Transferência de ``VERDE_AUTO`` quando ``total(A) - total(B) >= 2`` e ``B`` ainda possui vaga.
    """
    if len(slots) < MIN_JARISTAS_EQUILIBRIO:
        return

    max_iteracoes = 100 * len(slots) * (len(BUCKETS_CARGA) ** 2)
    buckets_hitl_ativos = (BUCKET_VERMELHA, BUCKET_AMARELA, BUCKET_HITL_VERDE)

    for _ in range(max_iteracoes):
        melhorou = False

        # 1. Troca HITL <-> VERDE_AUTO para fechar diferença >= 2 em HITL sem piorar a fila VERDE_AUTO
        candidato_a = max(
            (s for s in slots if s.indice_novo_hitl() is not None),
            key=lambda s: (s.hitl_atual, s.jarista.login),
            default=None,
        )
        candidato_b = min(
            (s for s in slots if s.indice_novo_por_bucket(BUCKET_VERDE_AUTO) is not None),
            key=lambda s: (s.hitl_atual, -s.verde_auto_atual, s.jarista.login),
            default=None,
        )
        if (
            candidato_a is not None
            and candidato_b is not None
            and candidato_a is not candidato_b
            and (candidato_a.hitl_atual - candidato_b.hitl_atual) >= MIN_DIF_EQUILIBRIO
            and candidato_b.verde_auto_atual >= candidato_a.verde_auto_atual
        ):
            idx_a = candidato_a.indice_novo_hitl()
            idx_b = candidato_b.indice_novo_por_bucket(BUCKET_VERDE_AUTO)
            if idx_a is not None and idx_b is not None:
                proc_hitl = candidato_a.remover_indice(idx_a)
                proc_auto = candidato_b.remover_indice(idx_b)
                candidato_b.adicionar(proc_hitl)
                candidato_a.adicionar(proc_auto)
                melhorou = True

        # 2. Troca fina entre buckets HITL (VERMELHA / AMARELA / HITL_VERDE) preservando total e HITL
        for f in buckets_hitl_ativos:
            slot_a = max(
                (s for s in slots if s.indice_novo_por_bucket(f) is not None),
                key=lambda s: (s.por_bucket.get(f, 0), s.jarista.login),
                default=None,
            )
            slot_b = min(slots, key=lambda s: (s.por_bucket.get(f, 0), s.jarista.login))
            if slot_a is None or slot_a is slot_b:
                continue
            d_f = slot_a.por_bucket.get(f, 0) - slot_b.por_bucket.get(f, 0)
            if d_f < MIN_DIF_EQUILIBRIO:
                continue
            melhor_g: str | None = None
            melhor_dg: int | None = None
            for g in buckets_hitl_ativos:
                if g == f or slot_b.indice_novo_por_bucket(g) is None:
                    continue
                d_g = slot_b.por_bucket.get(g, 0) - slot_a.por_bucket.get(g, 0)
                if d_f + d_g >= MIN_GANHO_TROCA_INTERNA and (melhor_dg is None or d_g > melhor_dg):
                    melhor_g = g
                    melhor_dg = d_g
            if melhor_g is None:
                continue
            idx_f = slot_a.indice_novo_por_bucket(f)
            idx_g = slot_b.indice_novo_por_bucket(melhor_g)
            if idx_f is not None and idx_g is not None:
                proc_f = slot_a.remover_indice(idx_f)
                proc_g = slot_b.remover_indice(idx_g)
                slot_b.adicionar(proc_f)
                slot_a.adicionar(proc_g)
                melhorou = True

        # 3. Transferência de VERDE_AUTO respeitando o water-filling da fila VERDE_AUTO (e total como desempate)
        slot_max_auto = max(
            (s for s in slots if s.indice_novo_por_bucket(BUCKET_VERDE_AUTO) is not None),
            key=lambda s: (s.verde_auto_atual, s.total_atual, s.jarista.login),
            default=None,
        )
        slot_min_auto = min(
            (s for s in slots if s.tem_vaga()),
            key=lambda s: (s.verde_auto_atual, s.total_atual, s.jarista.login),
            default=None,
        )
        if (
            slot_max_auto is not None
            and slot_min_auto is not None
            and slot_max_auto is not slot_min_auto
            and (
                (slot_max_auto.verde_auto_atual - slot_min_auto.verde_auto_atual) >= MIN_DIF_EQUILIBRIO
                or (
                    slot_max_auto.verde_auto_atual > slot_min_auto.verde_auto_atual
                    and (slot_max_auto.total_atual - slot_min_auto.total_atual) >= MIN_DIF_EQUILIBRIO
                )
            )
        ):
            idx_auto = slot_max_auto.indice_novo_por_bucket(BUCKET_VERDE_AUTO)
            if idx_auto is not None:
                proc_auto = slot_max_auto.remover_indice(idx_auto)
                slot_min_auto.adicionar(proc_auto)
                melhorou = True

        if not melhorou:
            break

    for slot in slots:
        slot.processos.sort(key=_chave_idade)


def propor_distribuicao_equitativa(  # noqa: PLR0912, PLR0913, PLR0915
    elegiveis: list[CandidatoDistribuicao],
    jaristas: list[EstadoCargaJarista],
    *,
    cota_por_jarista: int | None = None,
    cota_novos_por_jarista: int | None = None,
    limite_lote: int | None = None,
    classes_auto_parecer: frozenset[str] = CLASSES_AUTO_PARECER_PADRAO,
) -> PlanoDistribuicao:
    """Calcula distribuição justa e determinística minimizando disparidade HITL e total.

    Regras:
    1. Ordena processos elegíveis pelos mais antigos primeiro (``data_autuacao``, ``criado_em``, protocolo).
    2. Aplica ``cota_por_jarista`` (teto de carga total aberta por jarista) e/ou ``limite_lote`` se informados.
    3. Aloca primeiro os processos ``HITL`` (``HITL_VERDE``, ``AMARELA``, ``VERMELHA``) para igualar a carga
       de esforço humano entre os jaristas, minimizando ``(hitl_atual, bucket_atual, faixa_atual, total_atual, login)``.
    4. Aloca em seguida os processos ``VERDE_AUTO`` minimizando ``(total_atual, bucket_atual, hitl_atual, login)``.
    5. Executa fase de refinamento ``_equilibrar`` para garantir diferença máxima ``<= 1`` sempre que o lote
       comportar o fechamento da assimetria prévia.

    :param elegiveis: Lista de processos ``PRONTO_PARA_DISTRIBUIR`` elegíveis.
    :param jaristas: Lista de jaristas ativos com suas cargas abertas atuais.
    :param cota_por_jarista: Teto opcional de carga total aberta (atual + novos) por jarista.
    :param limite_lote: Teto opcional de processos totais a distribuir nesta rodada.
    :param classes_auto_parecer: Conjunto de classes Verdes que geram parecer automático (bucket ``VERDE_AUTO``).
    :returns: ``PlanoDistribuicao`` imutável com atribuições e métricas de equilíbrio antes/depois.
    :raises ValueError: Se ``jaristas`` estiver vazio, houver logins duplicados ou limites inválidos.
    """
    if not jaristas:
        raise ValueError("É necessário informar ao menos um jarista ativo para distribuição.")
    if cota_por_jarista is not None and cota_por_jarista < 0:
        raise ValueError("cota_por_jarista não pode ser negativo.")
    if cota_novos_por_jarista is not None and cota_novos_por_jarista < 0:
        raise ValueError("cota_novos_por_jarista não pode ser negativo.")
    if limite_lote is not None and limite_lote < 0:
        raise ValueError("limite_lote não pode ser negativo.")

    classes_norm = frozenset(c.strip().lower() for c in classes_auto_parecer if c and c.strip())
    por_login: dict[str, EstadoCargaJarista] = {}
    for jarista in jaristas:
        if jarista.login in por_login:
            raise ValueError(f"Jarista duplicado na lista de distribuição: {jarista.login!r}.")
        por_login[jarista.login] = jarista

    jaristas_ordenados = [por_login[login] for login in sorted(por_login)]
    slots = []
    for j in jaristas_ordenados:
        vagas_total = max(0, cota_por_jarista - j.total_aberto) if cota_por_jarista is not None else None
        if cota_novos_por_jarista is not None:
            vagas = min(vagas_total, cota_novos_por_jarista) if vagas_total is not None else cota_novos_por_jarista
        else:
            vagas = vagas_total
        slots.append(
            _SlotTrabalho(
                jarista=j,
                vagas=vagas,
                total_atual=j.total_aberto,
                hitl_atual=j.hitl_pendente,
                verde_auto_atual=j.verde_auto_aberto,
                por_bucket=dict(j.por_bucket),
                por_faixa=dict(j.por_faixa),
            )
        )
    equilibrio_antes = _resumo_equilibrio(slots)

    # Deduplica por processo_id preservando determinismo e classifica buckets
    vistos: set[str] = set()
    normalizados: list[CandidatoDistribuicao] = []
    for cand in elegiveis:
        norm = cand.com_bucket(classes_norm)
        if norm.processo_id in vistos:
            continue
        vistos.add(norm.processo_id)
        normalizados.append(norm)

    normalizados.sort(key=_chave_idade)
    total_elegiveis = len(normalizados)

    teto_selecao = total_elegiveis
    if cota_por_jarista is not None or cota_novos_por_jarista is not None:
        teto_selecao = min(teto_selecao, sum(s.vagas or 0 for s in slots))
    if limite_lote is not None:
        teto_selecao = min(teto_selecao, limite_lote)

    escolhidos = normalizados[:teto_selecao]
    hitl_procs = [p for p in escolhidos if eh_bucket_hitl(p.bucket_carga)]
    auto_procs = [p for p in escolhidos if not eh_bucket_hitl(p.bucket_carga)]

    # Fase 1: Alocação gulosa de carga HITL priorizando equidade de esforço humano
    for proc in hitl_procs:
        disponiveis = [s for s in slots if s.tem_vaga()]
        if not disponiveis:
            break
        destino = min(
            disponiveis,
            key=lambda s: (
                s.hitl_atual,
                s.por_bucket.get(proc.bucket_carga, 0),
                s.por_faixa.get(proc.faixa_operacional, 0),
                s.total_atual,
                s.jarista.login,
            ),
        )
        destino.adicionar(proc)

    # Fase 2: Water-filling da fila VERDE_AUTO por menor estoque VERDE_AUTO acumulado (total apenas no desempate)
    for proc in auto_procs:
        disponiveis = [s for s in slots if s.tem_vaga()]
        if not disponiveis:
            break
        destino = min(
            disponiveis,
            key=lambda s: (
                s.verde_auto_atual,
                s.total_atual,
                s.por_bucket.get(proc.bucket_carga, 0),
                s.hitl_atual,
                s.jarista.login,
            ),
        )
        destino.adicionar(proc)

    # Fase 3: Refinamento fino por troca e ordenação final por antiguidade
    _equilibrar(slots)
    equilibrio_depois = _resumo_equilibrio(slots)

    atribuicoes: list[AtribuicaoJarista] = []
    for slot in slots:
        novos_bucket: dict[str, int] = {}
        novos_faixa: dict[str, int] = {}
        novos_hitl = 0
        for p in slot.processos:
            novos_bucket[p.bucket_carga] = novos_bucket.get(p.bucket_carga, 0) + 1
            novos_faixa[p.faixa_operacional] = novos_faixa.get(p.faixa_operacional, 0) + 1
            if eh_bucket_hitl(p.bucket_carga):
                novos_hitl += 1
        atribuicoes.append(
            AtribuicaoJarista(
                jarista=slot.jarista,
                processos=tuple(slot.processos),
                novos_por_bucket=novos_bucket,
                novos_por_faixa=novos_faixa,
                novos_hitl=novos_hitl,
                novos_total=len(slot.processos),
                final_hitl=slot.hitl_atual,
                final_total=slot.total_atual,
            )
        )

    total_alocados = sum(a.novos_total for a in atribuicoes)
    return PlanoDistribuicao(
        atribuicoes=tuple(atribuicoes),
        total_elegiveis=total_elegiveis,
        total_alocados=total_alocados,
        nao_alocados=total_elegiveis - total_alocados,
        equilibrio_antes=equilibrio_antes,
        equilibrio_depois=equilibrio_depois,
        classes_auto_parecer=classes_norm,
    )


def anexar_retomadas_parciais_ao_plano(
    plano: PlanoDistribuicao,
    retomadas: list[tuple[EstadoCargaJarista, CandidatoDistribuicao]],
) -> PlanoDistribuicao:
    """Anexa processos em ``FALHA_PARCIAL`` ao plano preservando o relator originalmente atribuído.

    Processos retomados não passam por redistribuição entre jaristas; entram no início da fila
    do mesmo relator para conclusão idempotente das etapas pendentes (Parecer e/ou Marcador).

    :param plano: ``PlanoDistribuicao`` base calculado para os novos processos elegíveis.
    :param retomadas: Pares ``(jarista_original, candidato_parcial)`` recuperados do banco.
    :returns: Novo ``PlanoDistribuicao`` contendo as retomadas preservadas e os novos alocados.
    """
    if not retomadas:
        return plano

    classes_norm = plano.classes_auto_parecer
    por_login: dict[str, tuple[EstadoCargaJarista, list[CandidatoDistribuicao]]] = {}
    vistos: set[str] = set()
    for jar_orig, cand in retomadas:
        cand_norm = cand.com_bucket(classes_norm)
        if cand_norm.processo_id in vistos:
            continue
        vistos.add(cand_norm.processo_id)
        login = jar_orig.login.strip().lower()
        if login not in por_login:
            por_login[login] = (jar_orig, [])
        por_login[login][1].append(cand_norm)

    novas_atribuicoes: list[AtribuicaoJarista] = []
    logins_tratados: set[str] = set()
    for atrib in plano.atribuicoes:
        login = atrib.jarista.login.strip().lower()
        logins_tratados.add(login)
        parciais = por_login.get(login, (atrib.jarista, []))[1]
        if not parciais:
            novas_atribuicoes.append(atrib)
            continue
        ids_parciais = {p.processo_id for p in parciais}
        procs_finais = tuple(parciais) + tuple(p for p in atrib.processos if p.processo_id not in ids_parciais)
        novas_atribuicoes.append(
            AtribuicaoJarista(
                jarista=atrib.jarista,
                processos=procs_finais,
                novos_por_bucket=dict(atrib.novos_por_bucket),
                novos_por_faixa=dict(atrib.novos_por_faixa),
                novos_hitl=atrib.novos_hitl,
                novos_total=len(procs_finais),
                final_hitl=atrib.final_hitl,
                final_total=atrib.final_total,
            )
        )

    for login, (jar_orig, parciais) in sorted(por_login.items()):
        if login in logins_tratados:
            continue
        novas_atribuicoes.append(
            AtribuicaoJarista(
                jarista=jar_orig,
                processos=tuple(parciais),
                novos_por_bucket={},
                novos_por_faixa={},
                novos_hitl=0,
                novos_total=len(parciais),
                final_hitl=jar_orig.hitl_pendente,
                final_total=jar_orig.total_aberto,
            )
        )

    qtd_retomadas = len(vistos)
    total_alocados = sum(len(a.processos) for a in novas_atribuicoes)
    return PlanoDistribuicao(
        atribuicoes=tuple(novas_atribuicoes),
        total_elegiveis=plano.total_elegiveis + qtd_retomadas,
        total_alocados=total_alocados,
        nao_alocados=plano.nao_alocados,
        equilibrio_antes=plano.equilibrio_antes,
        equilibrio_depois=plano.equilibrio_depois,
        classes_auto_parecer=classes_norm,
    )


def intercalar_atribuicoes_round_robin(
    plano: PlanoDistribuicao,
) -> list[tuple[str, str, CandidatoDistribuicao]]:
    """Intercala processos de um ``PlanoDistribuicao`` estático em round-robin entre jaristas."""
    filas = [
        (atrib.jarista.login, atrib.jarista.id_usuario, list(atrib.processos))
        for atrib in plano.atribuicoes
        if atrib.processos
    ]
    intercalados: list[tuple[str, str, CandidatoDistribuicao]] = []
    idx = 0
    while filas:
        proximas: list[tuple[str, str, list[CandidatoDistribuicao]]] = []
        for login, id_usuario, procs in filas:
            if idx < len(procs):
                intercalados.append((login, id_usuario, procs[idx]))
                if idx + 1 < len(procs):
                    proximas.append((login, id_usuario, procs))
        filas = proximas
        idx += 1
    return intercalados


@dataclass
class _SlotDinamico:
    """Estado mutável por jarista com separação entre saldo confirmado e reservas em voo."""

    jarista: EstadoCargaJarista
    vagas: int | None
    total_confirmado: int = 0
    hitl_confirmado: int = 0
    verde_auto_confirmado: int = 0
    por_bucket_confirmado: dict[str, int] = field(default_factory=dict)
    por_faixa_confirmado: dict[str, int] = field(default_factory=dict)
    total_em_voo: int = 0
    hitl_em_voo: int = 0
    verde_auto_em_voo: int = 0
    por_bucket_em_voo: dict[str, int] = field(default_factory=dict)
    por_faixa_em_voo: dict[str, int] = field(default_factory=dict)
    processos_confirmados: list[CandidatoDistribuicao] = field(default_factory=list)

    def tem_vaga(self) -> bool:
        return self.vagas is None or self.vagas > 0

    @property
    def total_efetivo(self) -> int:
        return self.total_confirmado + self.total_em_voo

    @property
    def hitl_efetivo(self) -> int:
        return self.hitl_confirmado + self.hitl_em_voo

    @property
    def verde_auto_efetivo(self) -> int:
        return self.verde_auto_confirmado + self.verde_auto_em_voo

    def bucket_efetivo(self, bucket: str) -> int:
        return self.por_bucket_confirmado.get(bucket, 0) + self.por_bucket_em_voo.get(bucket, 0)

    def faixa_efetiva(self, faixa: str) -> int:
        return self.por_faixa_confirmado.get(faixa, 0) + self.por_faixa_em_voo.get(faixa, 0)

    def reservar(self, proc: CandidatoDistribuicao) -> None:
        self.total_em_voo += 1
        if eh_bucket_hitl(proc.bucket_carga):
            self.hitl_em_voo += 1
        elif proc.bucket_carga == BUCKET_VERDE_AUTO:
            self.verde_auto_em_voo += 1
        self.por_bucket_em_voo[proc.bucket_carga] = self.por_bucket_em_voo.get(proc.bucket_carga, 0) + 1
        self.por_faixa_em_voo[proc.faixa_operacional] = self.por_faixa_em_voo.get(proc.faixa_operacional, 0) + 1
        if self.vagas is not None:
            self.vagas -= 1

    def liberar(self, proc: CandidatoDistribuicao) -> None:
        self.total_em_voo = max(0, self.total_em_voo - 1)
        if eh_bucket_hitl(proc.bucket_carga):
            self.hitl_em_voo = max(0, self.hitl_em_voo - 1)
        elif proc.bucket_carga == BUCKET_VERDE_AUTO:
            self.verde_auto_em_voo = max(0, self.verde_auto_em_voo - 1)
        self.por_bucket_em_voo[proc.bucket_carga] = max(0, self.por_bucket_em_voo.get(proc.bucket_carga, 0) - 1)
        self.por_faixa_em_voo[proc.faixa_operacional] = max(
            0, self.por_faixa_em_voo.get(proc.faixa_operacional, 0) - 1
        )
        if self.vagas is not None:
            self.vagas += 1

    def confirmar(self, proc: CandidatoDistribuicao) -> None:
        self.total_em_voo = max(0, self.total_em_voo - 1)
        if eh_bucket_hitl(proc.bucket_carga):
            self.hitl_em_voo = max(0, self.hitl_em_voo - 1)
            self.hitl_confirmado += 1
        elif proc.bucket_carga == BUCKET_VERDE_AUTO:
            self.verde_auto_em_voo = max(0, self.verde_auto_em_voo - 1)
            self.verde_auto_confirmado += 1
        self.por_bucket_em_voo[proc.bucket_carga] = max(0, self.por_bucket_em_voo.get(proc.bucket_carga, 0) - 1)
        self.por_faixa_em_voo[proc.faixa_operacional] = max(
            0, self.por_faixa_em_voo.get(proc.faixa_operacional, 0) - 1
        )
        self.total_confirmado += 1
        self.por_bucket_confirmado[proc.bucket_carga] = self.por_bucket_confirmado.get(proc.bucket_carga, 0) + 1
        self.por_faixa_confirmado[proc.faixa_operacional] = (
            self.por_faixa_confirmado.get(proc.faixa_operacional, 0) + 1
        )
        self.processos_confirmados.append(proc)

    def registrar_externo(self, proc: CandidatoDistribuicao, *, tem_cota_total: bool) -> None:
        self.total_confirmado += 1
        if eh_bucket_hitl(proc.bucket_carga):
            self.hitl_confirmado += 1
        elif proc.bucket_carga == BUCKET_VERDE_AUTO:
            self.verde_auto_confirmado += 1
        self.por_bucket_confirmado[proc.bucket_carga] = self.por_bucket_confirmado.get(proc.bucket_carga, 0) + 1
        self.por_faixa_confirmado[proc.faixa_operacional] = (
            self.por_faixa_confirmado.get(proc.faixa_operacional, 0) + 1
        )
        if tem_cota_total and self.vagas is not None:
            self.vagas = max(0, self.vagas - 1)

    def como_slot_resumo(self) -> _SlotTrabalho:
        return _SlotTrabalho(
            jarista=self.jarista,
            vagas=self.vagas,
            processos=list(self.processos_confirmados),
            total_atual=self.total_confirmado,
            hitl_atual=self.hitl_confirmado,
            verde_auto_atual=self.verde_auto_confirmado,
            por_bucket=dict(self.por_bucket_confirmado),
            por_faixa=dict(self.por_faixa_confirmado),
        )


class AlocadorDinamicoJaristas:
    """Alocador thread-safe *Just-in-Time* com reservas *in-flight* e reposição automática em falhas.

    Mantém o estoque real de cada jarista em memória (inicializado pós-Fase A SOAP) e decide o
    relator de cada processo somente no instante do despacho, evitando perda de vagas quando um
    item falha antes da Etapa 1 ou cai em guardrail tardio.
    """

    def __init__(
        self,
        jaristas: list[EstadoCargaJarista],
        *,
        cota_por_jarista: int | None = None,
        cota_novos_por_jarista: int | None = None,
        classes_auto_parecer: frozenset[str] = CLASSES_AUTO_PARECER_PADRAO,
    ) -> None:
        if not jaristas:
            raise ValueError("É necessário informar ao menos um jarista ativo para alocação dinâmica.")
        if cota_por_jarista is not None and cota_por_jarista < 0:
            raise ValueError("cota_por_jarista não pode ser negativo.")
        if cota_novos_por_jarista is not None and cota_novos_por_jarista < 0:
            raise ValueError("cota_novos_por_jarista não pode ser negativo.")

        self._lock = threading.Lock()
        self._classes_auto_parecer = frozenset(c.strip().lower() for c in classes_auto_parecer if c and c.strip())
        self._tem_cota_total = cota_por_jarista is not None

        por_login: dict[str, EstadoCargaJarista] = {}
        for j in jaristas:
            if j.login in por_login:
                raise ValueError(f"Jarista duplicado no alocador dinâmico: {j.login!r}.")
            por_login[j.login] = j

        self._slots: list[_SlotDinamico] = []
        self._por_login: dict[str, _SlotDinamico] = {}
        for login in sorted(por_login):
            j = por_login[login]
            vagas_total = max(0, cota_por_jarista - j.total_aberto) if cota_por_jarista is not None else None
            if cota_novos_por_jarista is not None:
                vagas = min(vagas_total, cota_novos_por_jarista) if vagas_total is not None else cota_novos_por_jarista
            else:
                vagas = vagas_total
            slot = _SlotDinamico(
                jarista=j,
                vagas=vagas,
                total_confirmado=j.total_aberto,
                hitl_confirmado=j.hitl_pendente,
                verde_auto_confirmado=j.verde_auto_aberto,
                por_bucket_confirmado=dict(j.por_bucket),
                por_faixa_confirmado=dict(j.por_faixa),
            )
            self._slots.append(slot)
            self._por_login[login] = slot

        self.equilibrio_antes: ResumoEquilibrio = _resumo_equilibrio([s.como_slot_resumo() for s in self._slots])

    @property
    def classes_auto_parecer(self) -> frozenset[str]:
        """Conjunto imutável de classes Verdes habilitadas para auto-parecer."""
        return self._classes_auto_parecer

    def ordenar_pool_jit(self, candidatos: list[CandidatoDistribuicao]) -> list[CandidatoDistribuicao]:
        """Deduplica, normaliza buckets e ordena o pool: ``HITL`` mais antigos primeiro, depois ``VERDE_AUTO``."""
        vistos: set[str] = set()
        normalizados: list[CandidatoDistribuicao] = []
        for cand in candidatos:
            norm = cand.com_bucket(self._classes_auto_parecer)
            if norm.processo_id in vistos:
                continue
            vistos.add(norm.processo_id)
            normalizados.append(norm)
        normalizados.sort(key=_chave_idade)
        hitl = [p for p in normalizados if eh_bucket_hitl(p.bucket_carga)]
        auto = [p for p in normalizados if not eh_bucket_hitl(p.bucket_carga)]
        return hitl + auto

    def reservar_jarista(self, proc: CandidatoDistribuicao) -> EstadoCargaJarista | None:
        """Escolhe e reserva atomicamente o jarista elegível com menor saldo efetivo na fila do processo."""
        proc_norm = proc if proc.bucket_carga else proc.com_bucket(self._classes_auto_parecer)
        with self._lock:
            disponiveis = [s for s in self._slots if s.tem_vaga()]
            if not disponiveis:
                return None
            if eh_bucket_hitl(proc_norm.bucket_carga):
                destino = min(
                    disponiveis,
                    key=lambda s: (
                        s.hitl_efetivo,
                        s.bucket_efetivo(proc_norm.bucket_carga),
                        s.faixa_efetiva(proc_norm.faixa_operacional),
                        s.total_efetivo,
                        s.jarista.login,
                    ),
                )
            else:
                destino = min(
                    disponiveis,
                    key=lambda s: (
                        s.verde_auto_efetivo,
                        s.total_efetivo,
                        s.bucket_efetivo(proc_norm.bucket_carga),
                        s.hitl_efetivo,
                        s.jarista.login,
                    ),
                )
            destino.reservar(proc_norm)
            return destino.jarista

    def confirmar_reserva(self, login: str, proc: CandidatoDistribuicao) -> None:
        """Converte uma reserva *in-flight* em carga confirmada após efetivação da Etapa 1 no SEI."""
        proc_norm = proc if proc.bucket_carga else proc.com_bucket(self._classes_auto_parecer)
        chave = (login or "").strip().lower()
        with self._lock:
            slot = self._por_login.get(chave)
            if slot is not None:
                slot.confirmar(proc_norm)

    def liberar_reserva(self, login: str, proc: CandidatoDistribuicao) -> None:
        """Libera reserva *in-flight* quando o processo falha antes/na Etapa 1 ou cai em guardrail tardio."""
        proc_norm = proc if proc.bucket_carga else proc.com_bucket(self._classes_auto_parecer)
        chave = (login or "").strip().lower()
        with self._lock:
            slot = self._por_login.get(chave)
            if slot is not None:
                slot.liberar(proc_norm)

    def registrar_carga_externa(self, login: str, proc: CandidatoDistribuicao) -> None:
        """Incorpora carga descoberta em tempo real (ex.: conflito humano concorrente na Etapa 1)."""
        proc_norm = proc if proc.bucket_carga else proc.com_bucket(self._classes_auto_parecer)
        chave = (login or "").strip().lower()
        with self._lock:
            slot = self._por_login.get(chave)
            if slot is not None:
                slot.registrar_externo(proc_norm, tem_cota_total=self._tem_cota_total)

    def exportar_plano_efetivo(
        self,
        *,
        total_elegiveis: int,
        retomadas: list[tuple[EstadoCargaJarista, CandidatoDistribuicao]] | None = None,
    ) -> PlanoDistribuicao:
        """Constrói ``PlanoDistribuicao`` imutável refletindo as alocações efetivamente confirmadas."""
        with self._lock:
            equilibrio_depois = _resumo_equilibrio([s.como_slot_resumo() for s in self._slots])
            atribuicoes: list[AtribuicaoJarista] = []
            for slot in self._slots:
                novos_bucket: dict[str, int] = {}
                novos_faixa: dict[str, int] = {}
                novos_hitl = 0
                for p in slot.processos_confirmados:
                    novos_bucket[p.bucket_carga] = novos_bucket.get(p.bucket_carga, 0) + 1
                    novos_faixa[p.faixa_operacional] = novos_faixa.get(p.faixa_operacional, 0) + 1
                    if eh_bucket_hitl(p.bucket_carga):
                        novos_hitl += 1
                atribuicoes.append(
                    AtribuicaoJarista(
                        jarista=slot.jarista,
                        processos=tuple(slot.processos_confirmados),
                        novos_por_bucket=novos_bucket,
                        novos_por_faixa=novos_faixa,
                        novos_hitl=novos_hitl,
                        novos_total=len(slot.processos_confirmados),
                        final_hitl=slot.hitl_confirmado,
                        final_total=slot.total_confirmado,
                    )
                )

        total_alocados = sum(a.novos_total for a in atribuicoes)
        plano_base = PlanoDistribuicao(
            atribuicoes=tuple(atribuicoes),
            total_elegiveis=max(total_elegiveis, total_alocados),
            total_alocados=total_alocados,
            nao_alocados=max(0, total_elegiveis - total_alocados),
            equilibrio_antes=self.equilibrio_antes,
            equilibrio_depois=equilibrio_depois,
            classes_auto_parecer=self._classes_auto_parecer,
        )
        if retomadas:
            return anexar_retomadas_parciais_ao_plano(plano_base, retomadas)
        return plano_base
