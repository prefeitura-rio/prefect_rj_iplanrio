"""Executor idempotente de ações no SEI-Rio com guardrails anti-sobrescrita e checkpoint por etapa.

Implementa com paridade ao ``mcp-triagem-smtr``:
- Resolução exata de marcadores por jarista (sem acento/caixa, correspondência única ativa,
  nunca cria marcador nem escolhe por aproximação).
- Mapeamento completo das 7 classes jurídicas com gating explícito por ``CLASSES_AUTO_PARECER``
  (inicialmente ``{"hipotese_esgotada", "prescricao"}``).
- Resolução explícita de ``protocoloDocumentoModelo`` por relator/classe/encaminhamento
  (compatível com ``HOMOLOGAR_MODELOS`` preservando zeros à esquerda).
- Guardrails de leitura prévia via SOAP/REST + ``public.eventos`` contra sigilo e sobrescrita humana.
- Máquina de estados em 3 etapas com checkpoint imediato no PostgreSQL (Atribuição -> Parecer -> Marcador)
  e modo ``dry_run=True`` sem nenhuma mutação no SEI ou no banco.
"""

from __future__ import annotations

import json
import threading
import time
import unicodedata
from collections import Counter
from collections.abc import Callable, Iterable
from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, as_completed, wait
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Protocol
from zoneinfo import ZoneInfo

import psycopg2

from pipelines.rj_smtr__triagem_recursos.constants import (
    CLASSES_AUTO_PARECER_PADRAO,
    CRIAR_BLOCO_ASSINATURA,
    HIPOTESE_LEGAL_PARECER_PADRAO,
    MAX_WORKERS_ACOES_SEI,
    MAX_WORKERS_PRECHECAGEM_SOAP,
    NIVEL_ACESSO_PARECER_PADRAO,
    obter_env,
)
from pipelines.rj_smtr__triagem_recursos.helpers.db_repository import (
    CargaJarista,
    ErroExecucaoPipeline,
    ObservacaoEspelho,
    _classificar_marcador_espelho,
    consultar_eventos_acoes_sei,
    registrar_bloco_espelho,
    registrar_erros_execucao_pipeline,
    registrar_evento_pipeline,
    registrar_parecer_espelho,
    upsert_caixa_espelho,
)
from pipelines.rj_smtr__triagem_recursos.helpers.distribuicao import (
    AlocadorDinamicoJaristas,
    CandidatoDistribuicao,
    EstadoCargaJarista,
    PlanoDistribuicao,
    intercalar_atribuicoes_round_robin,
)
from pipelines.rj_smtr__triagem_recursos.helpers.sei_client import (
    MODO_PARECER_PADRAO,
    ModWsseiClient,
    ParecerInput,
)
from pipelines.rj_smtr__triagem_recursos.helpers.sei_soap import (
    AndamentoMarcadorSEI,
    DefinicaoMarcadorInput,
    MarcadorUnidadeSEI,
    ProcedimentoSoapSEI,
    SeiSoapFaultError,
    SerieDocumentoSEI,
    UsuarioUnidadeSEI,
)
from prefect_rj_iplanrio.logging import get_logger

logger = get_logger(__name__)

MODELO_MARCADOR_JULGAR_PADRAO = "{primeiro_nome} - JULGAR"
SUFIXO_JULGAR = "JULGAR"
SERIE_PARECER_PADRAO = "Parecer"
VARIANTE_MODELO_PADRAO = "padrao"
MAX_CANDIDATOS_MARCADOR = 10

MODO_ACAO_AUTO_PARECER = "AUTO_PARECER"
MODO_ACAO_SOMENTE_JULGAR = "SOMENTE_JULGAR"


@dataclass(frozen=True)
class RegraAcaoClasse:
    """Mapeamento definitivo de marcador, chave de modelo favorito e rótulo para uma classe jurídica."""

    classe: str
    sufixo_marcador: str
    encaminhamento_canonico: str
    chave_modelo_favorito: str | None = None
    rotulo_parecer: str | None = None
    suporta_parecer: bool = True


# Mapeamento completo das 7 classes jurídicas da SMTR (separando explicitamente
# "GIT - PRESCRIÇÃO" para prescricao de "GIT" para roubo_furto_clonagem e veiculo_especial).
MAPA_ACAO_POR_CLASSE: dict[str, RegraAcaoClasse] = {
    "hipotese_esgotada": RegraAcaoClasse(
        classe="hipotese_esgotada",
        sufixo_marcador="JULGADOS",
        encaminhamento_canonico="publicar_intempestivo",
        chave_modelo_favorito="publicar_intempestivo",
        rotulo_parecer="PUBLICAR INTEMPESTIVO",
        suporta_parecer=True,
    ),
    "prescricao": RegraAcaoClasse(
        classe="prescricao",
        sufixo_marcador="GIT - PRESCRIÇÃO",
        encaminhamento_canonico="encaminhar_git",
        chave_modelo_favorito="encaminhar_git.prescricao",
        rotulo_parecer="GIT - PRESCRIÇÃO",
        suporta_parecer=True,
    ),
    "roubo_furto_clonagem": RegraAcaoClasse(
        classe="roubo_furto_clonagem",
        sufixo_marcador="GIT",
        encaminhamento_canonico="encaminhar_git",
        chave_modelo_favorito="encaminhar_git.padrao",
        rotulo_parecer="ENCAMINHAR À GIT",
        suporta_parecer=True,
    ),
    "veiculo_especial": RegraAcaoClasse(
        classe="veiculo_especial",
        sufixo_marcador="GIT",
        encaminhamento_canonico="encaminhar_git",
        chave_modelo_favorito="encaminhar_git.padrao",
        rotulo_parecer="ENCAMINHAR À GIT",
        suporta_parecer=True,
    ),
    "citran": RegraAcaoClasse(
        classe="citran",
        sufixo_marcador="ABRIR PROCESSO CITRAN",
        encaminhamento_canonico="abrir_processo_citran",
        chave_modelo_favorito="abrir_processo_citran",
        rotulo_parecer="ABRIR PROCESSO CITRAN",
        suporta_parecer=True,
    ),
    "erro_captura_imagem": RegraAcaoClasse(
        classe="erro_captura_imagem",
        sufixo_marcador="ABRIR PROCESSO RADAR",
        encaminhamento_canonico="abrir_processo",
        chave_modelo_favorito="abrir_processo",
        rotulo_parecer="ABRIR PROCESSO RADAR (POR UM MOTIVO)",
        suporta_parecer=True,
    ),
    "nao_indicacao_condutor": RegraAcaoClasse(
        classe="nao_indicacao_condutor",
        sufixo_marcador=SUFIXO_JULGAR,
        encaminhamento_canonico="analise_manual",
        chave_modelo_favorito=None,
        rotulo_parecer=None,
        suporta_parecer=False,
    ),
}

# Visão consolidada e auditável: (hipotese_legal, encaminhamento_canonico) -> (sufixo_marcador, chave_modelo_favorito)
MAPA_CLASSE_ENCAMINHAMENTO: dict[tuple[str, str], tuple[str, str | None]] = {
    (regra.classe, regra.encaminhamento_canonico): (regra.sufixo_marcador, regra.chave_modelo_favorito)
    for regra in MAPA_ACAO_POR_CLASSE.values()
}


@dataclass(frozen=True)
class ModeloFavoritoResolvido:
    """Protocolo de documento favorito resolvido em ``HOMOLOGAR_MODELOS`` e série explícita opcional."""

    protocolo: str
    serie_explicita: str | None = None

ENCAMINHAMENTOS_CONHECIDOS: frozenset[str] = frozenset(
    {
        "publicar_intempestivo",
        "encaminhar_git",
        "abrir_processo_citran",
        "abrir_processo",
        "analise_manual",
        "devolver_ao_protocolo",
    }
)
CLASSES_CONHECIDAS: frozenset[str] = frozenset(MAPA_ACAO_POR_CLASSE)


@dataclass(frozen=True)
class DecisaoAcaoClasse:
    """Decisão operacional sobre o que aplicar no SEI para um processo."""

    modo_acao: str
    sufixo_marcador: str
    encaminhamento_canonico: str
    rotulo_parecer: str | None
    gera_parecer: bool


@dataclass(frozen=True)
class ResolucaoMarcador:
    """Resultado exato da resolução de um marcador ativo na unidade SEI."""

    usuario: UsuarioUnidadeSEI
    esperado: str
    marcador: MarcadorUnidadeSEI | None = None
    motivo: str | None = None  # None (ok) | "inexistente" | "ambiguo"
    candidatos: tuple[MarcadorUnidadeSEI, ...] = ()

    @property
    def ok(self) -> bool:
        """Indica se houve correspondência única ativa."""
        return self.marcador is not None

    def mensagem(self) -> str:
        """Formata diagnóstico explícito sem dados sensíveis de processo."""
        quem = f"{self.usuario.nome} ({self.usuario.sigla})"
        cands = "; ".join(
            f"{m.nome} [id {m.id_marcador}{'' if m.ativo else ', inativo'}]"
            for m in self.candidatos[:MAX_CANDIDATOS_MARCADOR]
        )
        if self.motivo == "ambiguo":
            return (
                f"Há mais de um marcador ativo chamado '{self.esperado}' para {quem}: {cands}. "
                "A pipeline não escolhe por aproximação."
            )
        achados = f" Parecidos (não usados): {cands}." if cands else " Nenhum marcador parecido encontrado."
        return (
            f"Não existe marcador ativo '{self.esperado}' para {quem} na unidade. "
            f"A pipeline não cria marcador nem escolhe por aproximação.{achados}"
        )


@dataclass(frozen=True)
class ConfigAcoesSEI:
    """Configuração imutável do executor de ações no SEI."""

    ator_pipeline: str = "pipeline_smtr"
    dry_run: bool = True
    classes_auto_parecer: frozenset[str] = CLASSES_AUTO_PARECER_PADRAO
    mapa_modelos: dict[str, Any] = field(default_factory=dict)
    modelo_marcador_julgar: str = MODELO_MARCADOR_JULGAR_PADRAO
    nome_serie_parecer: str = SERIE_PARECER_PADRAO
    modo_parecer: str | None = None
    nivel_acesso_parecer: str = NIVEL_ACESSO_PARECER_PADRAO
    id_hipotese_legal_parecer: str = HIPOTESE_LEGAL_PARECER_PADRAO
    aceitar_restrito: bool = True
    verificar_parecer_em_todos: bool = False
    gerador_html_parecer: Callable[[CandidatoDistribuicao, UsuarioUnidadeSEI, DecisaoAcaoClasse], str] | None = None
    texto_marcador_auto: str = "Triagem automática SMTR"
    texto_marcador_julgar: str = "Distribuído pela pipeline SMTR"
    processos_recem_triados: frozenset[str] = frozenset()
    max_workers_prechecagem_soap: int = MAX_WORKERS_PRECHECAGEM_SOAP
    max_workers_acoes_sei: int = MAX_WORKERS_ACOES_SEI
    max_falhas_consecutivas_sei: int = 5
    max_tentativas_atribuicao: int = 3
    atrasos_atribuicao: tuple[float, ...] = (3.0, 6.0)
    max_tentativas_pos_atribuicao: int = 3
    atrasos_pos_atribuicao: tuple[float, ...] = (3.0, 6.0)
    # Etapa do bloco de assinatura (um bloco por jarista por rodada); False = parecer sem bloco
    criar_bloco_assinatura: bool = CRIAR_BLOCO_ASSINATURA


@dataclass(frozen=True)
class ResultadoAcaoProcesso:
    """Resultado detalhado e auditável da execução (ou planejamento dry-run) de um processo."""

    processo_id: str
    numero_processo_sei: str
    id_procedimento_sei: str
    jarista_login: str
    jarista_id: str | None
    faixa_operacional: str
    classe_predita: str
    bucket_carga: str
    modo_acao: str
    # PLANEJADO_DRY_RUN | CONCLUIDO | IGNORADO_GUARDRAIL | ERRO_CONFIGURACAO | FALHA_PARCIAL | ERRO_EXECUCAO
    status: str
    motivo: str | None = None
    erro: str | None = None
    etapa_falha: str | None = None
    marcador_alvo_id: str | None = None
    marcador_alvo_nome: str | None = None
    protocolo_modelo: str | None = None
    id_serie_documento: str | None = None
    nome_serie_documento: str | None = None
    id_documento_parecer: str | None = None
    protocolo_parecer: str | None = None
    etapa_atribuicao: str = "NAO_EXECUTADA"
    etapa_parecer: str = "NAO_APLICAVEL"
    etapa_marcador: str = "NAO_EXECUTADA"
    tempo_atribuicao_s: float = 0.0
    tempo_parecer_s: float = 0.0
    tempo_marcador_s: float = 0.0
    tentativas_falha: int = 1
    id_bloco_assinatura: str | None = None
    etapa_bloco: str = "NAO_APLICAVEL"
    # Segundos gastos nas escritas no SEI deste processo: {"atribuicao": s, "parecer": s, "bloco": s, "marcador": s}
    tempos_s: dict[str, float] = field(default_factory=dict)


@dataclass(frozen=True)
class ResultadoExecucaoAcoesSEI:
    """Consolidado da rodada de ações no SEI sobre um ``PlanoDistribuicao``."""

    dry_run: bool
    total_planejados: int
    concluidos: int
    planejados_dry_run: int
    ignorados_guardrail: int
    falhas_parciais: int
    erros: int
    contagem_por_status: dict[str, int]
    contagem_por_motivo: dict[str, int]
    resultados: tuple[ResultadoAcaoProcesso, ...]
    circuit_breaker_acionado: bool = False
    tempos_por_etapa: dict[str, float] = field(default_factory=dict)


class RepositorioAcoesSEI(Protocol):
    """Interface de persistência de eventos e espelho para desacoplar banco em testes."""

    def consultar_eventos(self, processo_ids: list[str]) -> dict[str, dict[str, Any]]:
        """Consulta eventos prévios de ações SEI por ``processo_id``."""

    def registrar_evento(
        self,
        *,
        processo_id: str | None,
        usuario_sei: str,
        tipo: str,
        detalhes: dict[str, Any],
    ) -> dict[str, Any]:
        """Grava evento append-only em ``public.eventos``."""

    def upsert_espelho(self, observacoes: list[ObservacaoEspelho]) -> int:
        """Atualiza ``caixa.caixa_espelho`` de forma monotônica."""

    def registrar_parecer_espelho(
        self,
        *,
        processo_id: str,
        id_procedimento_sei: str,
        id_documento_parecer: str,
        protocolo_parecer: str | None,
        criado_em: datetime,
    ) -> bool:
        """Grava o parecer criado nas colunas da migração 014 de ``caixa.caixa_espelho``."""

    def registrar_bloco_espelho(
        self,
        *,
        processo_id: str,
        id_documento_parecer: str,
        id_bloco_assinatura: str,
    ) -> bool:
        """Grava o bloco de assinatura do parecer em ``caixa.caixa_espelho`` (migração 014)."""


class RepositorioPostgresAcoesSEI:
    """Implementação padrão sobre PostgreSQL com conexão isolada por thread worker."""

    def __init__(self, db_url: str) -> None:
        self._db_url = db_url
        self._local = threading.local()
        self._conns: list[Any] = []
        self._conns_lock = threading.Lock()

    def _obter_conn(self) -> Any:
        conn = getattr(self._local, "conn", None)
        if conn is None or getattr(conn, "closed", 1):
            conn = psycopg2.connect(self._db_url)
            self._local.conn = conn
            with self._conns_lock:
                self._conns.append(conn)
        return conn

    def close(self) -> None:
        """Encerra todas as conexões PostgreSQL abertas pelas threads do lote."""
        with self._conns_lock:
            conns = list(self._conns)
            self._conns.clear()
        for conn in conns:
            if conn is not None and not getattr(conn, "closed", 1):
                conn.close()
        self._local.conn = None

    def __enter__(self) -> RepositorioPostgresAcoesSEI:
        self._obter_conn()
        return self

    def __exit__(self, *_exc: object) -> None:
        self.close()

    def consultar_eventos(self, processo_ids: list[str]) -> dict[str, dict[str, Any]]:
        """Consulta eventos prévios no PostgreSQL reutilizando a conexão do lote."""
        return consultar_eventos_acoes_sei(self._db_url, processo_ids, conn=self._obter_conn())

    def registrar_evento(
        self,
        *,
        processo_id: str | None,
        usuario_sei: str,
        tipo: str,
        detalhes: dict[str, Any],
    ) -> dict[str, Any]:
        """Registra evento no PostgreSQL reutilizando a conexão do lote."""
        return registrar_evento_pipeline(
            self._db_url,
            processo_id=processo_id,
            usuario_sei=usuario_sei,
            tipo=tipo,
            detalhes=detalhes,
            conn=self._obter_conn(),
        )

    def upsert_espelho(self, observacoes: list[ObservacaoEspelho]) -> int:
        """Atualiza espelho da caixa no PostgreSQL reutilizando a conexão do lote."""
        return upsert_caixa_espelho(self._db_url, observacoes, conn=self._obter_conn())

    def registrar_parecer_espelho(
        self,
        *,
        processo_id: str,
        id_procedimento_sei: str,
        id_documento_parecer: str,
        protocolo_parecer: str | None,
        criado_em: datetime,
    ) -> bool:
        """Grava o parecer no espelho reutilizando a conexão do lote."""
        return registrar_parecer_espelho(
            self._db_url,
            processo_id=processo_id,
            id_procedimento_sei=id_procedimento_sei,
            id_documento_parecer=id_documento_parecer,
            protocolo_parecer=protocolo_parecer,
            criado_em=criado_em,
            conn=self._obter_conn(),
        )

    def registrar_bloco_espelho(
        self,
        *,
        processo_id: str,
        id_documento_parecer: str,
        id_bloco_assinatura: str,
    ) -> bool:
        """Grava o bloco no espelho reutilizando a conexão do lote."""
        return registrar_bloco_espelho(
            self._db_url,
            processo_id=processo_id,
            id_documento_parecer=id_documento_parecer,
            id_bloco_assinatura=id_bloco_assinatura,
            conn=self._obter_conn(),
        )


class _RepositorioThreadSafeProxy:
    """Serializa chamadas a repositórios customizados (ex.: mocks em memória) em execução paralela."""

    def __init__(self, inner: RepositorioAcoesSEI) -> None:
        self._inner = inner
        self._lock = threading.Lock()

    def consultar_eventos(self, processo_ids: list[str]) -> dict[str, dict[str, Any]]:
        with self._lock:
            return self._inner.consultar_eventos(processo_ids)

    def registrar_evento(
        self,
        *,
        processo_id: str | None,
        usuario_sei: str,
        tipo: str,
        detalhes: dict[str, Any],
    ) -> dict[str, Any]:
        with self._lock:
            return self._inner.registrar_evento(
                processo_id=processo_id,
                usuario_sei=usuario_sei,
                tipo=tipo,
                detalhes=detalhes,
            )

    def upsert_espelho(self, observacoes: list[ObservacaoEspelho]) -> int:
        with self._lock:
            return self._inner.upsert_espelho(observacoes)

    def registrar_parecer_espelho(self, **kwargs: Any) -> bool:
        fn = getattr(self._inner, "registrar_parecer_espelho", None)
        if fn is None:
            return False
        with self._lock:
            return bool(fn(**kwargs))

    def registrar_bloco_espelho(self, **kwargs: Any) -> bool:
        fn = getattr(self._inner, "registrar_bloco_espelho", None)
        if fn is None:
            return False
        with self._lock:
            return bool(fn(**kwargs))


# ==============================================================================
# FUNÇÕES PURAS: NORMALIZAÇÃO, MARCADORES, SÉRIES, MODELOS E DECISÃO POR CLASSE
# ==============================================================================


def normalizar_texto_sei(texto: str | None) -> str:
    """Normaliza string removendo acentos, convertendo para minúsculas e colapsando espaços.

    Mantém hífen e parênteses intactos, replicando exatamente ``mcp-triagem-smtr/marcadores.py``.

    :param texto: Texto bruto do SEI ou configuração.
    :returns: Texto normalizado para comparação exata.
    """
    sem_acento = "".join(c for c in unicodedata.normalize("NFD", texto or "") if unicodedata.category(c) != "Mn")
    return " ".join(sem_acento.casefold().split())


def primeiro_nome_usuario(nome: str | None) -> str:
    """Extrai a primeira palavra do nome do usuário no SEI.

    :param nome: Nome completo retornado pelo SEI.
    :returns: Primeiro nome ou string vazia.
    """
    partes = (nome or "").split()
    return partes[0] if partes else ""


def prefixos_do_nome(nome: str | None) -> list[str]:
    """Começos do nome, do mais longo ao mais curto (``"Paulo Cesar Silva"`` -> ..., ``"Paulo Cesar"``, ``"Paulo"``).

    Há jarista cujo marcador usa o nome composto (``PAULO CESAR - JULGAR``), não só a primeira palavra.
    """
    partes = (nome or "").split()
    return [" ".join(partes[:n]) for n in range(len(partes), 0, -1)]


def modelo_marcador_para_sufixo(modelo_julgar: str, sufixo: str) -> str:
    """Substitui o sufixo final ``JULGAR`` do modelo padrão pelo sufixo desejado.

    :param modelo_julgar: Modelo base (padrão ``"{primeiro_nome} - JULGAR"``).
    :param sufixo: Sufixo de destino (ex.: ``"JULGADOS"``, ``"GIT - PRESCRIÇÃO"``, ``"JULGAR"``).
    :returns: Modelo formatável para o marcador de destino.
    :raises ValueError: Se ``modelo_julgar`` não terminar em ``JULGAR``.
    """
    base = modelo_julgar.rstrip()
    if not base.upper().endswith("JULGAR"):
        raise ValueError("modelo_marcador_julgar precisa terminar em 'JULGAR'.")
    return base[: -len("JULGAR")] + sufixo.strip()


def resolver_classes_auto_parecer(classes_override: Iterable[str] | None = None) -> frozenset[str]:
    """Resolve ``CLASSES_AUTO_PARECER`` a partir de parâmetro explícito ou variável de ambiente.

    :param classes_override: Iterável opcional sobrescrevendo o ambiente.
    :returns: Conjunto imutável de classes habilitadas para parecer automático na faixa VERDE.
    """
    if classes_override is not None:
        return frozenset(str(c).strip().lower() for c in classes_override if str(c).strip())
    bruto = obter_env("CLASSES_AUTO_PARECER")
    if not bruto:
        return CLASSES_AUTO_PARECER_PADRAO
    if bruto.startswith("["):
        try:
            itens = json.loads(bruto)
            if isinstance(itens, list):
                return frozenset(str(c).strip().lower() for c in itens if str(c).strip())
        except ValueError as exc:
            raise ValueError(f"CLASSES_AUTO_PARECER JSON inválido: {exc}") from exc
    return frozenset(parte.strip().lower() for parte in bruto.split(",") if parte.strip())


def carregar_mapa_modelos(mapa_override: dict[str, Any] | None = None) -> dict[str, Any]:
    """Carrega mapa ``HOMOLOGAR_MODELOS`` a partir de dicionário explícito ou variável de ambiente.

    :param mapa_override: Mapa já carregado em memória.
    :returns: Dicionário ``HOMOLOGAR_MODELOS`` preservando protocolos como strings com zeros à esquerda.
    """
    if mapa_override is not None:
        return dict(mapa_override)
    bruto = obter_env("HOMOLOGAR_MODELOS")
    if not bruto:
        return {}
    dados = json.loads(bruto)
    if not isinstance(dados, dict):
        raise ValueError("HOMOLOGAR_MODELOS deve ser um objeto JSON.")
    return dados


def decidir_acao_processo(
    faixa_operacional: str,
    classe_predita: str,
    classes_auto_parecer: frozenset[str] = CLASSES_AUTO_PARECER_PADRAO,
) -> DecisaoAcaoClasse:
    """Define se o processo recebe parecer + marcador definitivo ou apenas ``<NOME> - JULGAR``.

    :param faixa_operacional: Faixa operacional da predição (``VERDE``, ``AMARELA``, ``VERMELHA``).
    :param classe_predita: Classe/hipótese legal predita pela IA.
    :param classes_auto_parecer: Subconjunto de classes Verdes liberadas para parecer automático.
    :returns: ``DecisaoAcaoClasse`` determinística.
    """
    faixa = (faixa_operacional or "").strip().upper()
    classe = (classe_predita or "").strip().lower()
    classes_norm = frozenset(c.strip().lower() for c in classes_auto_parecer if c and c.strip())

    regra = MAPA_ACAO_POR_CLASSE.get(classe)
    if faixa == "VERDE" and classe in classes_norm and regra is not None and regra.suporta_parecer:
        return DecisaoAcaoClasse(
            modo_acao=MODO_ACAO_AUTO_PARECER,
            sufixo_marcador=regra.sufixo_marcador,
            encaminhamento_canonico=regra.encaminhamento_canonico,
            rotulo_parecer=regra.rotulo_parecer,
            gera_parecer=True,
        )

    return DecisaoAcaoClasse(
        modo_acao=MODO_ACAO_SOMENTE_JULGAR,
        sufixo_marcador=SUFIXO_JULGAR,
        encaminhamento_canonico="analise_manual",
        rotulo_parecer=None,
        gera_parecer=False,
    )


def resolver_marcador_unico(
    marcadores: list[MarcadorUnidadeSEI],
    usuario: UsuarioUnidadeSEI,
    sufixo: str = SUFIXO_JULGAR,
    modelo_julgar: str = MODELO_MARCADOR_JULGAR_PADRAO,
) -> ResolucaoMarcador:
    """Resolve exatamente UM marcador ativo para o jarista e sufixo desejado (sem aproximação).

    :param marcadores: Catálogo de marcadores da unidade retornado via SOAP.
    :param usuario: Usuário destino na unidade SEI.
    :param sufixo: Sufixo do marcador (ex.: ``"JULGAR"``, ``"JULGADOS"``, ``"GIT - PRESCRIÇÃO"``).
    :param modelo_julgar: Template base do marcador (deve terminar em ``JULGAR``).
    :returns: ``ResolucaoMarcador`` indicando sucesso único, ausência ou ambiguidade.
    """
    modelo = modelo_marcador_para_sufixo(modelo_julgar, sufixo)
    def _nome_esperado(primeiro_nome: str) -> str:
        return modelo.format(nome=usuario.nome, primeiro_nome=primeiro_nome, login=usuario.sigla)

    def _com_nome(nome_marcador: str) -> list[MarcadorUnidadeSEI]:
        alvo = normalizar_texto_sei(nome_marcador)
        return [m for m in marcadores if normalizar_texto_sei(m.nome) == alvo]

    # ``{primeiro_nome}`` aceita o começo do nome completo; vale o mais longo que tiver marcador ativo.
    esperado = _nome_esperado(primeiro_nome_usuario(usuario.nome))
    if "{primeiro_nome}" in modelo:
        for prefixo in prefixos_do_nome(usuario.nome):
            if any(m.ativo for m in _com_nome(_nome_esperado(prefixo))):
                esperado = _nome_esperado(prefixo)
                break
    iguais = _com_nome(esperado)
    ativos = [m for m in iguais if m.ativo]
    if len(ativos) == 1:
        return ResolucaoMarcador(usuario=usuario, esperado=esperado, marcador=ativos[0])
    if len(ativos) > 1:
        return ResolucaoMarcador(
            usuario=usuario,
            esperado=esperado,
            motivo="ambiguo",
            candidatos=tuple(ativos),
        )

    chaves = [
        normalizar_texto_sei(usuario.nome),
        normalizar_texto_sei(primeiro_nome_usuario(usuario.nome)),
        normalizar_texto_sei(usuario.sigla),
    ]
    parecidos = iguais + [
        m for m in marcadores if m not in iguais and any(c and c in normalizar_texto_sei(m.nome) for c in chaves)
    ]
    return ResolucaoMarcador(
        usuario=usuario,
        esperado=esperado,
        motivo="inexistente",
        candidatos=tuple(parecidos),
    )


def resolver_serie_parecer(
    series: list[SerieDocumentoSEI],
    nome_serie: str = SERIE_PARECER_PADRAO,
) -> tuple[SerieDocumentoSEI | None, str]:
    """Localiza exatamente uma série documental pelo nome (sem caixa/acento) ou pelo ``id_serie``.

    :param series: Séries retornadas por SOAP ``listarSeries``.
    :param nome_serie: Nome ou ID numérico esperado da série (padrão ``"Parecer"``).
    :returns: Tupla ``(SerieDocumentoSEI, "")`` ou ``(None, mensagem_erro)``.
    """
    bruto = str(nome_serie or "").strip()
    if bruto.isdigit():
        por_id = [s for s in series if str(s.id_serie).strip() == bruto]
        if len(por_id) == 1:
            return por_id[0], ""
    alvo = normalizar_texto_sei(bruto)
    iguais = [s for s in series if normalizar_texto_sei(s.nome) == alvo]
    if len(iguais) == 1:
        return iguais[0], ""
    parecidas = "; ".join(
        f"{s.nome} [id {s.id_serie}]" for s in series if alvo in normalizar_texto_sei(s.nome)
    )[:300]
    extra = f" Parecidas (não usadas): {parecidas}." if parecidas else ""
    return (
        None,
        f"Não há exatamente UM tipo de documento '{nome_serie}' na unidade ({len(iguais)} encontrado(s)).{extra}",
    )


resolver_serie_documento = resolver_serie_parecer


def _extrair_protocolo_e_serie(valor: Any) -> ModeloFavoritoResolvido | None:
    """Interpreta valor de ``HOMOLOGAR_MODELOS`` como string ou ``{"protocolo": "...", "serie": "..."}``."""
    if isinstance(valor, dict):
        d_norm = {str(k).strip().lower(): v for k, v in valor.items()}
        proto_raw = d_norm.get("protocolo") or d_norm.get("protocolo_modelo") or d_norm.get("modelo")
        if proto_raw in (None, ""):
            return None
        serie_raw = d_norm.get("serie") or d_norm.get("id_serie") or d_norm.get("tipo")
        serie_str = str(serie_raw).strip() if serie_raw not in (None, "") else None
        return ModeloFavoritoResolvido(protocolo=str(proto_raw).strip(), serie_explicita=serie_str)
    if valor not in (None, ""):
        proto = str(valor).strip()
        if proto:
            return ModeloFavoritoResolvido(protocolo=proto, serie_explicita=None)
    return None


def resolver_modelo_documento(
    mapa_modelos: dict[str, Any],
    usuario: UsuarioUnidadeSEI,
    *,
    classe_predita: str,
    encaminhamento: str,
) -> tuple[ModeloFavoritoResolvido | None, str]:
    """Resolve ``protocoloDocumentoModelo`` e série explícita opcional em ``HOMOLOGAR_MODELOS``.

    Aceita tanto string simples (``"3037983"``) quanto objeto explícito
    (``{"protocolo": "3037983", "serie": "Despacho"}``), preservando zeros à esquerda.
    """
    chaves_usuario = {
        k
        for k in (
            normalizar_texto_sei(usuario.sigla),
            normalizar_texto_sei(primeiro_nome_usuario(usuario.nome)),
        )
        if k
    }
    chaves_globais = ENCAMINHAMENTOS_CONHECIDOS | CLASSES_CONHECIDAS
    entradas_relator = {
        k: v
        for k, v in (mapa_modelos or {}).items()
        if normalizar_texto_sei(k) not in chaves_globais and normalizar_texto_sei(k) in chaves_usuario
    }
    if len(entradas_relator) > 1:
        nomes = ", ".join(sorted(entradas_relator))
        return (
            None,
            f"HOMOLOGAR_MODELOS possui mais de uma entrada para o relator {usuario.sigla} ({nomes}): ambíguo.",
        )

    classe_norm = (classe_predita or "").strip().lower()
    enc_norm = (encaminhamento or "").strip().lower()

    def _buscar_em_mapa(dicionario: dict[str, Any]) -> Any:
        if not isinstance(dicionario, dict):
            return None
        d_norm = {str(k).strip().lower(): v for k, v in dicionario.items()}
        if classe_norm and classe_norm in d_norm:
            return d_norm[classe_norm]
        if enc_norm and enc_norm in d_norm:
            return d_norm[enc_norm]
        return None

    valor: Any = None
    if entradas_relator:
        entrada = next(iter(entradas_relator.values()))
        if isinstance(entrada, dict):
            valor = _buscar_em_mapa(entrada)
    if valor is None:
        valor = _buscar_em_mapa(mapa_modelos)

    # Desce um nível quando o encaminhamento agrupa variantes por classe (ex.: {"prescricao": ..., "padrao": ...}),
    # mas preserva objeto folha {"protocolo": ..., "serie": ...}.
    if isinstance(valor, dict):
        sub_norm = {str(k).strip().lower(): v for k, v in valor.items()}
        if "protocolo" not in sub_norm and "protocolo_modelo" not in sub_norm and "modelo" not in sub_norm:
            valor = sub_norm.get(classe_norm) or sub_norm.get(VARIANTE_MODELO_PADRAO)

    resolvido = _extrair_protocolo_e_serie(valor)
    if resolvido is None:
        return (
            None,
            f"Sem Documento Modelo configurado em HOMOLOGAR_MODELOS para relator '{usuario.sigla}', "
            f"encaminhamento '{enc_norm}' e classe '{classe_norm}'.",
        )
    return resolvido, ""


def resolver_protocolo_modelo(
    mapa_modelos: dict[str, Any],
    usuario: UsuarioUnidadeSEI,
    *,
    classe_predita: str,
    encaminhamento: str,
) -> tuple[str | None, str]:
    """Resolve o ``protocoloDocumentoModelo`` do relator preservando zeros à esquerda."""
    resolvido, erro = resolver_modelo_documento(
        mapa_modelos,
        usuario,
        classe_predita=classe_predita,
        encaminhamento=encaminhamento,
    )
    if resolvido is None:
        return None, erro
    return resolvido.protocolo, ""


@dataclass(frozen=True)
class JaristaInelegivel:
    """Registro estruturado de um jarista excluído preventivamente antes da distribuição."""

    login: str
    id_usuario: str = ""
    nome: str = ""
    motivos: tuple[str, ...] = ()


@dataclass(frozen=True)
class ResultadoElegibilidadeJaristas:
    """Resultado da validação prévia (fail-fast) de jaristas aptos para o lote."""

    aptos: tuple[str, ...]
    excluidos: tuple[JaristaInelegivel, ...] = ()


def validar_elegibilidade_jaristas(  # noqa: PLR0913
    logins: Iterable[str],
    *,
    usuarios_sei: list[UsuarioUnidadeSEI],
    marcadores_sei: list[MarcadorUnidadeSEI],
    classes_auto_parecer: frozenset[str] = CLASSES_AUTO_PARECER_PADRAO,
    mapa_modelos: dict[str, Any] | None = None,
    incluir_parecer_verdes: bool = True,
    modo_parecer: str | None = None,
    modelo_marcador_julgar: str = MODELO_MARCADOR_JULGAR_PADRAO,
) -> ResultadoElegibilidadeJaristas:
    """Filtra previamente jaristas de ``public.papeis`` que estão completos no SEI e em ``HOMOLOGAR_MODELOS``.

    Evita falhas em cascata quando um jarista sai da unidade ou entra sem marcadores/modelos:
    1. Confere presença do login em ``listarUsuarios`` (SOAP).
    2. Confere marcador único e ativo ``<PRIMEIRO_NOME> - JULGAR`` em ``listarMarcadoresUnidade``.
    3. Quando ``incluir_parecer_verdes=True`` e há classes em ``classes_auto_parecer``:
       - Confere cada marcador definitivo exigido pelas classes ativas (ex.: ``JULGADOS``, ``GIT - PRESCRIÇÃO``).
       - No modo ``rest_modelo``, confere presença do modelo favorito em ``HOMOLOGAR_MODELOS``.

    Jaristas inaptos são excluídos deste lote com alerta ``WARNING`` detalhado.
    """
    usuarios_por_login = {u.sigla.strip().lower(): u for u in usuarios_sei if u.sigla and u.sigla.strip()}
    classes_ativas = (
        sorted({str(c).strip().lower() for c in classes_auto_parecer if str(c).strip()})
        if incluir_parecer_verdes
        else []
    )
    modo_efetivo = (modo_parecer or MODO_PARECER_PADRAO).strip().lower()
    modelos_ativos = mapa_modelos if mapa_modelos is not None else {}

    aptos: list[str] = []
    excluidos: list[JaristaInelegivel] = []

    for bruto in logins:
        login = str(bruto or "").strip().lower()
        if not login:
            continue
        usuario = usuarios_por_login.get(login)
        if usuario is None:
            motivo = "usuário ausente em listarUsuarios da unidade SEI"
            excluidos.append(JaristaInelegivel(login=login, motivos=(motivo,)))
            logger.warning("Jarista '%s' excluído da distribuição automática: %s.", login, motivo)
            continue

        motivos: list[str] = []
        res_julgar = resolver_marcador_unico(
            marcadores_sei,
            usuario,
            sufixo=SUFIXO_JULGAR,
            modelo_julgar=modelo_marcador_julgar,
        )
        if not res_julgar.ok:
            motivos.append(f"marcador '{res_julgar.esperado}' {res_julgar.motivo or 'invalido'}")

        sufixos_checados: set[str] = {SUFIXO_JULGAR}
        for classe in classes_ativas:
            regra = MAPA_ACAO_POR_CLASSE.get(classe)
            if regra is None or not regra.suporta_parecer:
                continue
            if regra.sufixo_marcador not in sufixos_checados:
                sufixos_checados.add(regra.sufixo_marcador)
                res_def = resolver_marcador_unico(
                    marcadores_sei,
                    usuario,
                    sufixo=regra.sufixo_marcador,
                    modelo_julgar=modelo_marcador_julgar,
                )
                if not res_def.ok:
                    motivos.append(f"marcador '{res_def.esperado}' {res_def.motivo or 'invalido'}")
            if modo_efetivo == "rest_modelo":
                modelo_res, _ = resolver_modelo_documento(
                    modelos_ativos,
                    usuario,
                    classe_predita=classe,
                    encaminhamento=regra.encaminhamento_canonico,
                )
                if modelo_res is None:
                    motivos.append(
                        f"sem modelo em HOMOLOGAR_MODELOS para '{classe}' ({regra.encaminhamento_canonico})"
                    )

        if motivos:
            excluidos.append(
                JaristaInelegivel(
                    login=login,
                    id_usuario=usuario.id_usuario,
                    nome=usuario.nome,
                    motivos=tuple(motivos),
                )
            )
            logger.warning(
                "Jarista '%s' (%s) excluído da distribuição automática: %s.",
                login,
                usuario.nome,
                "; ".join(motivos),
            )
        else:
            aptos.append(login)

    return ResultadoElegibilidadeJaristas(aptos=tuple(aptos), excluidos=tuple(excluidos))


# ==============================================================================
# HELPERS DE CHECKPOINT EM public.eventos E ESPELHO
# ==============================================================================


def _etapa1_pipeline_concluida(estado_eventos: dict[str, Any], login_destino: str) -> bool:
    """Verifica se a Etapa 1 (atribuição) já foi gravada pela pipeline para este jarista."""
    alvo = login_destino.strip().lower()
    for ev in estado_eventos.get("eventos") or []:
        if ev.get("tipo") in ("DISTRIBUIDO", "REDISTRIBUIDO"):
            det = ev.get("detalhes") or {}
            if det.get("origem") == "pipeline" and str(det.get("para") or "").strip().lower() == alvo:
                return True
    return False


def _ja_distribuido_completo_somente_julgar(
    estado_eventos: dict[str, Any],
    login_destino: str,
    marcador_id: str,
) -> bool:
    """Verifica se um processo ``SOMENTE_JULGAR`` já concluiu Etapa 1 + Etapa 3 pela pipeline."""
    alvo = login_destino.strip().lower()
    for ev in estado_eventos.get("eventos") or []:
        if ev.get("tipo") in ("DISTRIBUIDO", "REDISTRIBUIDO"):
            det = ev.get("detalhes") or {}
            if (
                det.get("origem") == "pipeline"
                and str(det.get("para") or "").strip().lower() == alvo
                and det.get("marcado") is True
                and str(det.get("marcador_id") or "").strip() == str(marcador_id).strip()
            ):
                return True
    return False


def _extrair_parecer_checkpoint(estado_eventos: dict[str, Any]) -> tuple[str, str] | None:
    """Extrai ``(id_documento_parecer, protocolo_parecer)`` de um checkpoint prévio da Etapa 2."""
    for ev in estado_eventos.get("eventos") or []:
        if ev.get("tipo") == "HOMOLOGADO":
            det = ev.get("detalhes") or {}
            id_doc = str(det.get("id_documento_parecer") or det.get("id_documento") or "").strip()
            if id_doc:
                proto = str(det.get("protocolo_parecer") or det.get("protocolo_documento") or "").strip()
                return id_doc, proto
    return None


def _parecer_criado_em(estado_eventos: dict[str, Any], id_documento: str) -> datetime | None:
    """Data do PRIMEIRO evento ``HOMOLOGADO`` que registrou este documento de parecer (os eventos vêm do mais novo)."""
    datas = [
        ev["criado_em"]
        for ev in estado_eventos.get("eventos") or []
        if ev.get("tipo") == "HOMOLOGADO"
        and isinstance(ev.get("criado_em"), datetime)
        and id_documento
        in {
            str((ev.get("detalhes") or {}).get("id_documento_parecer") or "").strip(),
            str((ev.get("detalhes") or {}).get("id_documento") or "").strip(),
        }
    ]
    return min(datas) if datas else None


def _bloco_checkpoint(estado_eventos: dict[str, Any], id_documento: str) -> str | None:
    """ID do bloco em que uma rodada anterior já incluiu este parecer (evento ``HOMOLOGADO`` com ``id_bloco``)."""
    for ev in estado_eventos.get("eventos") or []:
        if ev.get("tipo") != "HOMOLOGADO":
            continue
        det = ev.get("detalhes") or {}
        doc = str(det.get("id_documento_parecer") or det.get("id_documento") or "").strip()
        id_bloco = str(det.get("id_bloco") or "").strip()
        if id_bloco and doc == str(id_documento).strip():
            return id_bloco
    return None


def descricao_bloco_pipeline(sigla_jarista: str, agora: datetime) -> str:
    """Descrição do bloco de assinatura que a pipeline cria: um por jarista por rodada.

    A SMTR não definiu o agrupamento; esta é a única função a mudar para outra regra (por dia, por destino...).
    """
    return f"Triagem automática {agora:%d/%m/%Y %H:%M} - {sigla_jarista}"


def _marcador_ativo_atual(andamentos: list[AndamentoMarcadorSEI]) -> AndamentoMarcadorSEI | None:
    """Retorna o marcador ativo mais recente no processo (ou ``None`` se sem marcador)."""
    if not andamentos:
        return None
    primeiro = andamentos[0]
    if primeiro.ativo and primeiro.id_marcador:
        return primeiro
    return None


def _sync_espelho_observado(  # noqa: PLR0913
    repositorio: RepositorioAcoesSEI | None,
    *,
    dry_run: bool,
    processo: CandidatoDistribuicao,
    proc_sei: ProcedimentoSoapSEI,
    marcador_atual: AndamentoMarcadorSEI | None,
    parecer_assinado: bool | None = None,
) -> None:
    """Sincroniza apenas ``caixa.caixa_espelho`` (``origem='CONFERENCIA'``) quando um guardrail aborta escrita."""
    if dry_run or repositorio is None:
        return
    agora = datetime.now(timezone.utc)
    obs = ObservacaoEspelho(
        processo_id=processo.processo_id,
        id_procedimento_sei=proc_sei.id_procedimento or processo.id_procedimento_sei,
        observado_em=agora,
        origem="CONFERENCIA",
        na_caixa=proc_sei.aberto_na_unidade,
        saiu_da_caixa_em=None if proc_sei.aberto_na_unidade else agora,
        responsavel_id=proc_sei.atribuido_id,
        responsavel_login=proc_sei.atribuido_sigla,
        responsavel_nome=proc_sei.atribuido_nome,
        marcador_id=marcador_atual.id_marcador if marcador_atual else None,
        marcador_nome=marcador_atual.nome_marcador if marcador_atual else None,
        parecer_assinado=parecer_assinado,
    )
    repositorio.upsert_espelho([obs])


def _sync_espelho_escrita(  # noqa: PLR0913
    repositorio: RepositorioAcoesSEI | None,
    *,
    processo: CandidatoDistribuicao,
    id_procedimento_sei: str,
    usuario: UsuarioUnidadeSEI,
    marcador: MarcadorUnidadeSEI | None,
    parecer_assinado: bool | None,
    id_documento_parecer: str | None = None,
    protocolo_parecer: str | None = None,
    parecer_criado_em: datetime | None = None,
) -> None:
    """Atualiza ``caixa.caixa_espelho`` após mutação bem-sucedida pela pipeline (``origem='ESCRITA_PIPELINE'``)."""
    if repositorio is None:
        return
    id_doc_limpo = str(id_documento_parecer).strip() if id_documento_parecer else None
    obs = ObservacaoEspelho(
        processo_id=processo.processo_id,
        id_procedimento_sei=id_procedimento_sei,
        observado_em=datetime.now(timezone.utc),
        origem="ESCRITA_PIPELINE",
        na_caixa=True,
        responsavel_id=usuario.id_usuario,
        responsavel_login=usuario.sigla,
        responsavel_nome=usuario.nome,
        marcador_id=marcador.id_marcador if marcador else None,
        marcador_nome=marcador.nome if marcador else None,
        parecer_assinado=parecer_assinado,
        id_documento_parecer=id_doc_limpo,
        protocolo_parecer=str(protocolo_parecer).strip() if (id_doc_limpo and protocolo_parecer) else None,
        parecer_criado_em=parecer_criado_em if id_doc_limpo else None,
    )
    repositorio.upsert_espelho([obs])


def _eh_erro_transitorio_pos_atribuicao(exc: Exception) -> bool:
    """Identifica falhas transitórias elegíveis à blindagem pós-atribuição (nunca retenta 4xx/configuração)."""
    if isinstance(exc, SeiSoapFaultError):
        return exc.fault.categoria not in ("configuracao", "acesso", "nao_encontrado")
    if isinstance(exc, ValueError):
        return False
    msg = str(exc).lower()
    if any(cod in msg for cod in ("http 400", "http 401", "http 403", "http 404", "http 422", "400 bad request")):
        return False
    return True


def _atraso_pos_atribuicao(atrasos: tuple[float, ...], tentativa: int) -> float:
    """Retorna o intervalo de backoff (em segundos) antes da ``tentativa`` (2, 3, ...)."""
    if not atrasos:
        return 0.0
    idx = min(max(0, tentativa - 2), len(atrasos) - 1)
    return max(0.0, float(atrasos[idx]))


class _ConflitoEstadoEtapa1Error(Exception):
    """Indica que outro humano assumiu ou tramitou o processo durante o retry da Etapa 1."""

    def __init__(self, proc_sei: ProcedimentoSoapSEI, motivo: str) -> None:
        super().__init__(f"Conflito de estado na Etapa 1 ({motivo}).")
        self.proc_sei = proc_sei
        self.motivo = motivo


class _ErroEtapaProtegidaError(Exception):
    """Encapsula a exceção original junto com a quantidade de tentativas executadas."""

    def __init__(self, original: Exception, tentativas: int) -> None:
        super().__init__(str(original))
        self.original = original
        self.tentativas = max(1, int(tentativas))


def _executar_etapa1_atribuicao_protegida(  # noqa: PLR0912
    ctx: _ContextoExecucao,
    *,
    processo: CandidatoDistribuicao,
    usuario: UsuarioUnidadeSEI,
) -> tuple[str, int]:
    """Executa Etapa 1 (atribuição) com até N tentativas, backoff e conferência SOAP pós-timeout.

    Antes de qualquer retentativa (``tentativa > 1``), consulta ``consultarProcedimento`` via SOAP:
    - Se já estiver atribuído ao mesmo ``usuario``: confirma efetivação pós-timeout e segue às Etapas 2/3.
    - Se estiver atribuído a outro humano ou fora da unidade: aborta via ``_ConflitoEstadoEtapa1Error``.
    - Se a própria conferência SOAP falhar: não reenvia cegamente (evita sobrescrever humano).
    """
    max_tent = max(1, int(ctx.config.max_tentativas_atribuicao))
    ultima_exc: Exception | None = None

    for tentativa in range(1, max_tent + 1):
        if tentativa > 1:
            atraso = _atraso_pos_atribuicao(ctx.config.atrasos_atribuicao, tentativa)
            if atraso > 0:
                time.sleep(atraso)
            try:
                if getattr(ctx.cliente_sei, "soap_habilitado", True):
                    proc_check = ctx.cliente_sei.consultar_procedimento_soap(processo.numero_processo_sei)
                else:
                    proc_check = ctx.cliente_sei.consultar_procedimento_soap(
                        processo.numero_processo_sei,
                        id_procedimento=processo.id_procedimento_sei,
                    )
            except Exception as exc_check:
                ultima_exc = ultima_exc or exc_check
                logger.warning(
                    "Falha ao conferir atribuição via SOAP antes da tentativa %d/%d (%s): %s. "
                    "Abortando reenvio cego nesta tentativa.",
                    tentativa,
                    max_tent,
                    processo.numero_processo_sei,
                    exc_check,
                )
                if tentativa < max_tent:
                    continue
                raise _ErroEtapaProtegidaError(ultima_exc, tentativa) from exc_check

            if not proc_check.aberto_na_unidade:
                raise _ConflitoEstadoEtapa1Error(proc_check, "fora_da_unidade")

            atrib_check = (proc_check.atribuido_sigla or "").strip().lower() or None
            if atrib_check == usuario.sigla.lower():
                logger.info(
                    "Atribuição já confirmada no SEI após erro transitório (%s -> %s); "
                    "prosseguindo para Etapas 2/3 sem reenviar.",
                    processo.numero_processo_sei,
                    usuario.sigla,
                )
                return "reaproveitado_pos_timeout", tentativa
            if atrib_check is not None:
                logger.warning(
                    "Conflito concorrente na Etapa 1 (%s): processo assumido por '%s' durante retry.",
                    processo.numero_processo_sei,
                    atrib_check,
                )
                raise _ConflitoEstadoEtapa1Error(proc_check, "atribuido_humano_outro")

        try:
            ok_atrib = ctx.cliente_sei.atribuir_processo(processo.numero_processo_sei, usuario.id_usuario)
            if not ok_atrib:
                raise RuntimeError("SEI retornou false em atribuirProcesso.")
            return "executada", tentativa
        except Exception as exc:
            ultima_exc = exc
            if tentativa < max_tent and _eh_erro_transitorio_pos_atribuicao(exc):
                logger.warning(
                    "Blindagem Etapa 1 (atribuição) tentativa %d/%d falhou para %s (%s): %s",
                    tentativa,
                    max_tent,
                    processo.numero_processo_sei,
                    usuario.sigla,
                    exc,
                )
                continue
            raise _ErroEtapaProtegidaError(exc, tentativa) from exc

    assert ultima_exc is not None
    raise _ErroEtapaProtegidaError(ultima_exc, max_tent)


def _executar_etapa2_parecer_protegida(
    ctx: _ContextoExecucao,
    *,
    processo: CandidatoDistribuicao,
    id_proc_sei: str,
    parecer_input: ParecerInput,
    alvos_serie_norm: set[str],
) -> tuple[str, str, str, datetime]:
    """Executa Etapa 2 (criação de parecer) com até N tentativas protegidas e checagem anti-duplicação no SEI."""
    max_tent = max(1, int(ctx.config.max_tentativas_pos_atribuicao))
    ultima_exc: Exception | None = None

    for tentativa in range(1, max_tent + 1):
        if tentativa > 1:
            atraso = _atraso_pos_atribuicao(ctx.config.atrasos_pos_atribuicao, tentativa)
            if atraso > 0:
                time.sleep(atraso)
            # Conferência idempotente antes de reenviar: verifica se o parecer já foi gravado na árvore no SEI
            try:
                if isinstance(ctx.cliente_sei, ModWsseiClient):
                    docs_atuais = ctx.cliente_sei.listar_documentos_processo(
                        id_proc_sei,
                        usar_cache_intra_run=False,
                    )
                else:
                    docs_atuais = ctx.cliente_sei.listar_documentos_processo(id_proc_sei)
                for doc in reversed(docs_atuais):
                    tipo_doc = normalizar_texto_sei(str(doc.get("tipo") or ""))
                    id_existente = str(doc.get("id_documento_sei") or "").strip()
                    if tipo_doc in alvos_serie_norm and not doc.get("cancelado") and id_existente:
                        proto_existente = str(doc.get("protocolo_formatado") or "").strip()
                        logger.info(
                            "Parecer já presente na árvore do SEI após erro transitório (%s, id_doc=%s); "
                            "reaproveitando sem duplicar.",
                            processo.numero_processo_sei,
                            id_existente,
                        )
                        return (
                            id_existente,
                            proto_existente,
                            "reaproveitado_pos_timeout",
                            datetime.now(timezone.utc),
                        )
            except Exception as exc_check:
                logger.warning(
                    "Falha ao conferir árvore de documentos antes da tentativa %d/%d de parecer (%s): %s",
                    tentativa,
                    max_tent,
                    processo.numero_processo_sei,
                    exc_check,
                )

        try:
            criado = ctx.cliente_sei.criar_parecer(parecer_input, modo_parecer=ctx.config.modo_parecer)
            return (
                criado.id_documento,
                criado.protocolo_formatado,
                criado.via,
                datetime.now(timezone.utc),
            )
        except Exception as exc:
            ultima_exc = exc
            if tentativa < max_tent and _eh_erro_transitorio_pos_atribuicao(exc):
                logger.warning(
                    "Blindagem pós-atribuição Etapa 2 (parecer) tentativa %d/%d falhou para %s: %s",
                    tentativa,
                    max_tent,
                    processo.numero_processo_sei,
                    exc,
                )
                continue
            raise

    assert ultima_exc is not None
    raise ultima_exc


def _executar_etapa3_marcador_protegida(
    ctx: _ContextoExecucao,
    *,
    processo: CandidatoDistribuicao,
    id_proc_sei: str,
    marcador_alvo: MarcadorUnidadeSEI,
    texto_marc: str,
) -> None:
    """Executa Etapa 3 (marcador) com até N tentativas protegidas e checagem prévia via SOAP."""
    max_tent = max(1, int(ctx.config.max_tentativas_pos_atribuicao))
    definicao = DefinicaoMarcadorInput(
        protocolo_procedimento=processo.numero_processo_sei,
        id_marcador=marcador_alvo.id_marcador,
        texto=texto_marc,
    )
    ultima_exc: Exception | None = None

    for tentativa in range(1, max_tent + 1):
        if tentativa > 1:
            atraso = _atraso_pos_atribuicao(ctx.config.atrasos_pos_atribuicao, tentativa)
            if atraso > 0:
                time.sleep(atraso)
            # Conferência idempotente antes de reenviar: verifica se o marcador já foi aplicado no SEI
            try:
                andamentos = ctx.cliente_sei.listar_andamentos_marcadores(processo.numero_processo_sei)
                atual = _marcador_ativo_atual(andamentos)
                if atual is not None and atual.id_marcador == marcador_alvo.id_marcador:
                    logger.info(
                        "Marcador '%s' já confirmado no SEI após erro transitório (%s); concluindo sem reenviar.",
                        marcador_alvo.nome,
                        processo.numero_processo_sei,
                    )
                    return
            except Exception as exc_check:
                logger.warning(
                    "Falha ao conferir marcadores antes da tentativa %d/%d (%s): %s",
                    tentativa,
                    max_tent,
                    processo.numero_processo_sei,
                    exc_check,
                )

        try:
            if isinstance(ctx.cliente_sei, ModWsseiClient):
                ok_marc = ctx.cliente_sei.definir_marcadores(
                    [definicao],
                    ids_procedimento={processo.numero_processo_sei: id_proc_sei},
                )
            else:
                ok_marc = ctx.cliente_sei.definir_marcadores([definicao])
            if not ok_marc:
                raise RuntimeError("SEI retornou false em definirMarcador.")
            return
        except Exception as exc:
            ultima_exc = exc
            if tentativa < max_tent and _eh_erro_transitorio_pos_atribuicao(exc):
                logger.warning(
                    "Blindagem pós-atribuição Etapa 3 (marcador) tentativa %d/%d falhou para %s: %s",
                    tentativa,
                    max_tent,
                    processo.numero_processo_sei,
                    exc,
                )
                continue
            raise

    assert ultima_exc is not None
    raise ultima_exc


# ==============================================================================
# EXECUTOR PRINCIPAL (MÁQUINA DE ESTADOS 3 ETAPAS + GUARDRAILS + DRY-RUN)
# ==============================================================================


@dataclass(frozen=True)
class _PreChecagemSoap:
    proc_sei: ProcedimentoSoapSEI | None = None
    andamentos: list[AndamentoMarcadorSEI] = field(default_factory=list)
    erro: Exception | None = None


@dataclass(frozen=True)
class _ContextoExecucao:
    cliente_sei: ModWsseiClient
    config: ConfigAcoesSEI
    repositorio: RepositorioAcoesSEI | None
    db_url: str | None
    usuarios_por_login: dict[str, UsuarioUnidadeSEI]
    usuarios_por_id: dict[str, UsuarioUnidadeSEI]
    marcadores: list[MarcadorUnidadeSEI]
    series: list[SerieDocumentoSEI]
    eventos_por_proc: dict[str, dict[str, Any]]
    prechecagem_soap: dict[str, _PreChecagemSoap] = field(default_factory=dict)
    # Bloco de assinatura desta rodada por jarista (sigla minúscula -> id do bloco), criado no primeiro parecer
    blocos_por_jarista: dict[str, str] = field(default_factory=dict)
    trava_blocos: threading.Lock = field(default_factory=threading.Lock)
    inicio_rodada: datetime = field(default_factory=lambda: datetime.now(ZoneInfo("America/Sao_Paulo")))


def _obter_bloco_jarista(ctx: _ContextoExecucao, usuario: UsuarioUnidadeSEI) -> str:
    """Devolve o bloco da rodada do jarista, criando-o no SEI na primeira chamada."""
    chave = usuario.sigla.strip().lower()
    with ctx.trava_blocos:
        id_bloco = ctx.blocos_por_jarista.get(chave)
        if id_bloco is None:
            id_bloco = ctx.cliente_sei.criar_bloco_assinatura(
                descricao_bloco_pipeline(usuario.sigla, ctx.inicio_rodada)
            )
            ctx.blocos_por_jarista[chave] = id_bloco
            logger.info("Bloco de assinatura %s criado para o jarista %s.", id_bloco, usuario.sigla)
        return id_bloco


def _processar_item_plano(  # noqa: PLR0911, PLR0912, PLR0915
    ctx: _ContextoExecucao,
    jarista_login: str,
    jarista_id_hint: str,
    processo: CandidatoDistribuicao,
) -> ResultadoAcaoProcesso:
    """Executa pré-checagens, guardrails e etapas checkpointadas para um único processo."""
    decisao = decidir_acao_processo(
        processo.faixa_operacional,
        processo.classe_predita,
        ctx.config.classes_auto_parecer,
    )
    etapa_parecer_inicial = "NAO_EXECUTADA" if decisao.gera_parecer else "NAO_APLICAVEL"
    usa_bloco = decisao.gera_parecer and ctx.config.criar_bloco_assinatura
    etapa_bloco_inicial = "NAO_EXECUTADA" if usa_bloco else "NAO_APLICAVEL"
    tempos: dict[str, float] = {}

    def _resultado(  # noqa: PLR0913
        status: str,
        *,
        motivo: str | None = None,
        erro: str | None = None,
        etapa_falha: str | None = None,
        usuario: UsuarioUnidadeSEI | None = None,
        marcador: MarcadorUnidadeSEI | None = None,
        protocolo_modelo: str | None = None,
        serie_doc: SerieDocumentoSEI | None = None,
        id_doc_parecer: str | None = None,
        proto_parecer: str | None = None,
        etapa_atrib: str = "NAO_EXECUTADA",
        etapa_par: str = etapa_parecer_inicial,
        etapa_marc: str = "NAO_EXECUTADA",
        t_atrib: float = 0.0,
        t_par: float = 0.0,
        t_marc: float = 0.0,
        tentativas_falha: int = 1,
        id_bloco: str | None = None,
        etapa_blc: str = etapa_bloco_inicial,
    ) -> ResultadoAcaoProcesso:
        return ResultadoAcaoProcesso(
            processo_id=processo.processo_id,
            numero_processo_sei=processo.numero_processo_sei,
            id_procedimento_sei=processo.id_procedimento_sei,
            jarista_login=jarista_login,
            jarista_id=usuario.id_usuario if usuario else (jarista_id_hint or None),
            faixa_operacional=processo.faixa_operacional,
            classe_predita=processo.classe_predita,
            bucket_carga=processo.bucket_carga,
            modo_acao=decisao.modo_acao,
            status=status,
            motivo=motivo,
            erro=erro,
            etapa_falha=etapa_falha,
            marcador_alvo_id=marcador.id_marcador if marcador else None,
            marcador_alvo_nome=marcador.nome if marcador else None,
            protocolo_modelo=protocolo_modelo,
            id_serie_documento=serie_doc.id_serie if serie_doc else None,
            nome_serie_documento=serie_doc.nome if serie_doc else None,
            id_documento_parecer=id_doc_parecer,
            protocolo_parecer=proto_parecer,
            etapa_atribuicao=etapa_atrib,
            etapa_parecer=etapa_par,
            etapa_marcador=etapa_marc,
            tempo_atribuicao_s=round(t_atrib, 3),
            tempo_parecer_s=round(t_par, 3),
            tempo_marcador_s=round(t_marc, 3),
            tentativas_falha=max(1, int(tentativas_falha)),
            id_bloco_assinatura=id_bloco,
            etapa_bloco=etapa_blc,
            tempos_s=dict(tempos),
        )

    # --- 1. Resolução de usuário, marcador, série e modelo (sem mutações) ---
    usuario = ctx.usuarios_por_login.get(jarista_login.lower()) or (
        ctx.usuarios_por_id.get(jarista_id_hint) if jarista_id_hint else None
    )
    if usuario is None:
        return _resultado(
            "ERRO_CONFIGURACAO",
            motivo="usuario_nao_encontrado_sei",
            erro=f"Jarista '{jarista_login}' não encontrado na unidade SEI via listarUsuarios.",
        )

    res_marcador = resolver_marcador_unico(
        ctx.marcadores,
        usuario,
        sufixo=decisao.sufixo_marcador,
        modelo_julgar=ctx.config.modelo_marcador_julgar,
    )
    if not res_marcador.ok or res_marcador.marcador is None:
        return _resultado(
            "ERRO_CONFIGURACAO",
            motivo=f"marcador_{res_marcador.motivo or 'invalido'}",
            erro=res_marcador.mensagem(),
            usuario=usuario,
        )
    marcador_alvo = res_marcador.marcador

    serie_parecer: SerieDocumentoSEI | None = None
    protocolo_modelo: str | None = None
    serie_explicita_modelo: str | None = None
    modo_parecer_efetivo = (ctx.config.modo_parecer or ctx.cliente_sei.modo_parecer).strip().lower()

    if decisao.gera_parecer:
        if modo_parecer_efetivo == "rest_modelo":
            modelo_res, erro_modelo = resolver_modelo_documento(
                ctx.config.mapa_modelos,
                usuario,
                classe_predita=processo.classe_predita,
                encaminhamento=decisao.encaminhamento_canonico,
            )
            if modelo_res is None:
                return _resultado(
                    "ERRO_CONFIGURACAO",
                    motivo="modelo_parecer_invalido",
                    erro=erro_modelo,
                    usuario=usuario,
                    marcador=marcador_alvo,
                )
            protocolo_modelo = modelo_res.protocolo
            serie_explicita_modelo = modelo_res.serie_explicita

        # Resolução de série documental: (1) override explícito em HOMOLOGAR_MODELOS ->
        # (2) descoberta automática via SOAP consultarDocumento(protocolo_modelo) em cache ->
        # (3) fallback padrão (Parecer).
        if serie_explicita_modelo:
            serie_parecer, erro_serie = resolver_serie_documento(ctx.series, serie_explicita_modelo)
            if serie_parecer is None:
                return _resultado(
                    "ERRO_CONFIGURACAO",
                    motivo="serie_parecer_invalida",
                    erro=erro_serie,
                    usuario=usuario,
                    marcador=marcador_alvo,
                    protocolo_modelo=protocolo_modelo,
                )
        else:
            if protocolo_modelo and hasattr(ctx.cliente_sei, "resolver_serie_modelo_favorito"):
                serie_parecer = ctx.cliente_sei.resolver_serie_modelo_favorito(
                    protocolo_modelo,
                    series_catalogo=ctx.series,
                )
            if serie_parecer is None:
                serie_parecer, erro_serie = resolver_serie_parecer(ctx.series, ctx.config.nome_serie_parecer)
                if serie_parecer is None:
                    return _resultado(
                        "ERRO_CONFIGURACAO",
                        motivo="serie_parecer_invalida",
                        erro=erro_serie,
                        usuario=usuario,
                        marcador=marcador_alvo,
                        protocolo_modelo=protocolo_modelo,
                    )

    # --- 2. Guardrails em public.eventos e estado ao vivo no SEI (SOAP + REST) ---
    estado_ev = ctx.eventos_por_proc.get(processo.processo_id, {})
    if estado_ev.get("ja_homologado_completo"):
        return _resultado(
            "IGNORADO_GUARDRAIL",
            motivo="ja_homologado",
            usuario=usuario,
            marcador=marcador_alvo,
            protocolo_modelo=protocolo_modelo,
        )
    if not decisao.gera_parecer and _ja_distribuido_completo_somente_julgar(
        estado_ev,
        usuario.sigla,
        marcador_alvo.id_marcador,
    ):
        return _resultado(
            "IGNORADO_GUARDRAIL",
            motivo="ja_distribuido_completo",
            usuario=usuario,
            marcador=marcador_alvo,
        )

    etapa1_checkpoint = _etapa1_pipeline_concluida(estado_ev, usuario.sigla)
    parecer_checkpoint = _extrair_parecer_checkpoint(estado_ev)

    pre = ctx.prechecagem_soap.get(processo.processo_id)
    try:
        if pre is not None:
            if pre.erro is not None:
                raise pre.erro
            assert pre.proc_sei is not None
            proc_sei = pre.proc_sei
            andamentos = list(pre.andamentos)
        elif getattr(ctx.cliente_sei, "soap_habilitado", True):
            proc_sei = ctx.cliente_sei.consultar_procedimento_soap(processo.numero_processo_sei)
            andamentos = ctx.cliente_sei.listar_andamentos_marcadores(processo.numero_processo_sei)
        else:
            proc_sei = ctx.cliente_sei.consultar_procedimento_soap(
                processo.numero_processo_sei,
                id_procedimento=processo.id_procedimento_sei,
            )
            andamentos = ctx.cliente_sei.listar_andamentos_marcadores(
                processo.numero_processo_sei,
                id_procedimento=processo.id_procedimento_sei,
            )
    except SeiSoapFaultError as exc:
        if exc.categoria == "nao_encontrado":
            logger.warning(
                "Processo inexistente no SEI (nao_encontrado); colocando em quarentena processo_id=%s (%s): %s",
                processo.processo_id,
                processo.numero_processo_sei,
                exc.texto[:180],
            )
            if not ctx.config.dry_run and ctx.repositorio is not None:
                agora = datetime.now(timezone.utc)
                ctx.repositorio.registrar_evento(
                    processo_id=processo.processo_id,
                    usuario_sei=ctx.config.ator_pipeline,
                    tipo="NEGADO",
                    detalhes={
                        "origem": "pipeline",
                        "motivo": "nao_encontrado_sei",
                        "quarentena": True,
                        "numero_processo_sei": processo.numero_processo_sei,
                        "erro": exc.texto[:300],
                    },
                )
                ctx.repositorio.upsert_espelho(
                    [
                        ObservacaoEspelho(
                            processo_id=processo.processo_id,
                            id_procedimento_sei=processo.id_procedimento_sei,
                            observado_em=agora,
                            origem="CONFERENCIA",
                            na_caixa=False,
                            saiu_da_caixa_em=agora,
                        )
                    ]
                )
            return _resultado(
                "IGNORADO_GUARDRAIL",
                motivo="processo_nao_encontrado_quarentena",
                erro=str(exc),
                etapa_falha="pre_checagem",
                usuario=usuario,
                marcador=marcador_alvo,
                protocolo_modelo=protocolo_modelo,
            )
        logger.warning(
            "Falha ao consultar estado prévio no SEI para processo_id=%s: %s",
            processo.processo_id,
            exc,
        )
        return _resultado(
            "ERRO_EXECUCAO",
            motivo="falha_consulta_sei",
            erro=str(exc),
            etapa_falha="pre_checagem",
            usuario=usuario,
            marcador=marcador_alvo,
            protocolo_modelo=protocolo_modelo,
        )
    except Exception as exc:
        logger.warning(
            "Falha ao consultar estado prévio no SEI para processo_id=%s: %s",
            processo.processo_id,
            exc,
        )
        return _resultado(
            "ERRO_EXECUCAO",
            motivo="falha_consulta_sei",
            erro=str(exc),
            etapa_falha="pre_checagem",
            usuario=usuario,
            marcador=marcador_alvo,
            protocolo_modelo=protocolo_modelo,
        )

    marcador_atual = _marcador_ativo_atual(andamentos)
    id_proc_sei = proc_sei.id_procedimento or processo.id_procedimento_sei

    # Guardrail de sigilo, restrição e saída da unidade
    if proc_sei.nivel_acesso == "sigiloso":
        _sync_espelho_observado(
            ctx.repositorio,
            dry_run=ctx.config.dry_run,
            processo=processo,
            proc_sei=proc_sei,
            marcador_atual=marcador_atual,
        )
        return _resultado(
            "IGNORADO_GUARDRAIL",
            motivo="processo_sigiloso",
            usuario=usuario,
            marcador=marcador_alvo,
            protocolo_modelo=protocolo_modelo,
        )

    if proc_sei.nivel_acesso == "restrito" and not ctx.config.aceitar_restrito:
        _sync_espelho_observado(
            ctx.repositorio,
            dry_run=ctx.config.dry_run,
            processo=processo,
            proc_sei=proc_sei,
            marcador_atual=marcador_atual,
        )
        return _resultado(
            "IGNORADO_GUARDRAIL",
            motivo="processo_restrito",
            usuario=usuario,
            marcador=marcador_alvo,
            protocolo_modelo=protocolo_modelo,
        )

    if not proc_sei.aberto_na_unidade:
        _sync_espelho_observado(
            ctx.repositorio,
            dry_run=ctx.config.dry_run,
            processo=processo,
            proc_sei=proc_sei,
            marcador_atual=marcador_atual,
        )
        return _resultado(
            "IGNORADO_GUARDRAIL",
            motivo="fora_da_unidade",
            usuario=usuario,
            marcador=marcador_alvo,
            protocolo_modelo=protocolo_modelo,
        )

    # Guardrail anti-sobrescrita de atribuição humana
    atrib_atual = (proc_sei.atribuido_sigla or "").strip().lower() or None
    if atrib_atual is not None:
        if atrib_atual != usuario.sigla.lower():
            _sync_espelho_observado(
                ctx.repositorio,
                dry_run=ctx.config.dry_run,
                processo=processo,
                proc_sei=proc_sei,
                marcador_atual=marcador_atual,
            )
            return _resultado(
                "IGNORADO_GUARDRAIL",
                motivo="atribuido_humano_outro",
                usuario=usuario,
                marcador=marcador_alvo,
                protocolo_modelo=protocolo_modelo,
            )
        if not etapa1_checkpoint:
            _sync_espelho_observado(
                ctx.repositorio,
                dry_run=ctx.config.dry_run,
                processo=processo,
                proc_sei=proc_sei,
                marcador_atual=marcador_atual,
            )
            return _resultado(
                "IGNORADO_GUARDRAIL",
                motivo="ja_atribuido_no_sei",
                usuario=usuario,
                marcador=marcador_alvo,
                protocolo_modelo=protocolo_modelo,
            )

    # Guardrail anti-sobrescrita de marcador aplicado manualmente
    if marcador_atual is not None:
        if not (etapa1_checkpoint and marcador_atual.id_marcador == marcador_alvo.id_marcador):
            _sync_espelho_observado(
                ctx.repositorio,
                dry_run=ctx.config.dry_run,
                processo=processo,
                proc_sei=proc_sei,
                marcador_atual=marcador_atual,
            )
            return _resultado(
                "IGNORADO_GUARDRAIL",
                motivo="ja_marcado_no_sei",
                usuario=usuario,
                marcador=marcador_alvo,
                protocolo_modelo=protocolo_modelo,
            )

    # Guardrail anti-duplicação / parecer humano já existente na árvore do processo
    pular_etapa2 = False
    id_doc_reaproveitado: str | None = None
    proto_doc_reaproveitado: str | None = None
    if decisao.gera_parecer or ctx.config.verificar_parecer_em_todos:
        try:
            usar_cache_intra = (
                decisao.gera_parecer
                and processo.processo_id in ctx.config.processos_recem_triados
                and isinstance(ctx.cliente_sei, ModWsseiClient)
            )
            if usar_cache_intra:
                docs_proc = ctx.cliente_sei.listar_documentos_processo(
                    id_proc_sei,
                    persistir_db_url=None if ctx.config.dry_run else ctx.db_url,
                    processo_id=processo.processo_id,
                    usar_cache_intra_run=True,
                )
            else:
                docs_proc = ctx.cliente_sei.listar_documentos_processo(
                    id_proc_sei,
                    persistir_db_url=None if ctx.config.dry_run else ctx.db_url,
                    processo_id=processo.processo_id,
                )
        except Exception as exc:
            return _resultado(
                "ERRO_EXECUCAO",
                motivo="falha_listar_documentos_sei",
                erro=str(exc),
                etapa_falha="pre_checagem",
                usuario=usuario,
                marcador=marcador_alvo,
                protocolo_modelo=protocolo_modelo,
            )

        alvos_serie_norm = {normalizar_texto_sei(ctx.config.nome_serie_parecer)}
        if serie_parecer is not None and serie_parecer.nome:
            alvos_serie_norm.add(normalizar_texto_sei(serie_parecer.nome))
        pareceres_ativos = [
            d
            for d in docs_proc
            if normalizar_texto_sei(str(d.get("tipo") or "")) in alvos_serie_norm and not d.get("cancelado")
        ]
        if pareceres_ativos:
            if (
                decisao.gera_parecer
                and parecer_checkpoint is not None
                and any(str(d.get("id_documento_sei") or "").strip() == parecer_checkpoint[0] for d in pareceres_ativos)
            ):
                pular_etapa2 = True
                id_doc_reaproveitado, proto_doc_reaproveitado = parecer_checkpoint
            else:
                _sync_espelho_observado(
                    ctx.repositorio,
                    dry_run=ctx.config.dry_run,
                    processo=processo,
                    proc_sei=proc_sei,
                    marcador_atual=marcador_atual,
                )
                return _resultado(
                    "IGNORADO_GUARDRAIL",
                    motivo="parecer_existente_no_sei",
                    usuario=usuario,
                    marcador=marcador_alvo,
                    protocolo_modelo=protocolo_modelo,
                )
        elif decisao.gera_parecer and parecer_checkpoint is not None:
            pular_etapa2 = True
            id_doc_reaproveitado, proto_doc_reaproveitado = parecer_checkpoint

    # --- 3. Modo dry_run: retorna plano completo sem disparar nenhuma escrita ---
    if ctx.config.dry_run:
        return _resultado(
            "PLANEJADO_DRY_RUN",
            usuario=usuario,
            marcador=marcador_alvo,
            protocolo_modelo=protocolo_modelo,
            serie_doc=serie_parecer,
            id_doc_parecer=id_doc_reaproveitado,
            proto_parecer=proto_doc_reaproveitado,
            etapa_atrib=(
                "REAPROVEITADA" if (etapa1_checkpoint and atrib_atual == usuario.sigla.lower()) else "PLANEJADA"
            ),
            etapa_par=("REAPROVEITADA" if pular_etapa2 else "PLANEJADA") if decisao.gera_parecer else "NAO_APLICAVEL",
            etapa_marc="PLANEJADA",
            etapa_blc="PLANEJADA" if usa_bloco else "NAO_APLICAVEL",
        )

    # --- 4. Máquina de estados com checkpoint por etapa ---
    etapa_atrib = "NAO_EXECUTADA"
    etapa_par = "NAO_EXECUTADA" if decisao.gera_parecer else "NAO_APLICAVEL"
    etapa_marc = "NAO_EXECUTADA"
    id_doc_parecer: str | None = id_doc_reaproveitado
    proto_parecer: str | None = proto_doc_reaproveitado
    parecer_criado_em: datetime | None = None
    t_atrib_s = 0.0
    t_par_s = 0.0
    t_marc_s = 0.0

    # ETAPA 1: Atribuição (blindada com até 3 tentativas + conferência SOAP pós-timeout)
    if etapa1_checkpoint and atrib_atual == usuario.sigla.lower():
        etapa_atrib = "REAPROVEITADA"
    else:
        t0_atrib = time.perf_counter()
        try:
            via_atrib, _tent_atrib = _executar_etapa1_atribuicao_protegida(
                ctx,
                processo=processo,
                usuario=usuario,
            )
        except _ConflitoEstadoEtapa1Error as exc_conf:
            t_atrib_s = time.perf_counter() - t0_atrib
            tempos["atribuicao"] = t_atrib_s
            marc_conflito = marcador_atual
            try:
                ands_conf = ctx.cliente_sei.listar_andamentos_marcadores(processo.numero_processo_sei)
                marc_conflito = _marcador_ativo_atual(ands_conf)
            except Exception:
                pass
            _sync_espelho_observado(
                ctx.repositorio,
                dry_run=ctx.config.dry_run,
                processo=processo,
                proc_sei=exc_conf.proc_sei,
                marcador_atual=marc_conflito,
            )
            return _resultado(
                "IGNORADO_GUARDRAIL",
                motivo=exc_conf.motivo,
                usuario=usuario,
                marcador=marcador_alvo,
                protocolo_modelo=protocolo_modelo,
                t_atrib=t_atrib_s,
            )
        except _ErroEtapaProtegidaError as exc_wrap:
            t_atrib_s = time.perf_counter() - t0_atrib
            tempos["atribuicao"] = t_atrib_s
            logger.warning(
                "Falha na Etapa 1 (atribuição) após %d tentativa(s) para processo_id=%s: %s",
                exc_wrap.tentativas,
                processo.processo_id,
                exc_wrap.original,
            )
            return _resultado(
                "ERRO_EXECUCAO",
                motivo="falha_atribuicao",
                erro=str(exc_wrap.original),
                etapa_falha="atribuicao",
                usuario=usuario,
                marcador=marcador_alvo,
                protocolo_modelo=protocolo_modelo,
                etapa_atrib="FALHOU",
                etapa_par=etapa_par,
                t_atrib=t_atrib_s,
                tentativas_falha=exc_wrap.tentativas,
            )
        except Exception as exc:
            t_atrib_s = time.perf_counter() - t0_atrib
            tempos["atribuicao"] = t_atrib_s
            logger.warning("Falha na Etapa 1 (atribuição) para processo_id=%s: %s", processo.processo_id, exc)
            return _resultado(
                "ERRO_EXECUCAO",
                motivo="falha_atribuicao",
                erro=str(exc),
                etapa_falha="atribuicao",
                usuario=usuario,
                marcador=marcador_alvo,
                protocolo_modelo=protocolo_modelo,
                etapa_atrib="FALHOU",
                etapa_par=etapa_par,
                t_atrib=t_atrib_s,
            )
        t_atrib_s = time.perf_counter() - t0_atrib
        tempos["atribuicao"] = t_atrib_s
        etapa_atrib = "EXECUTADA"
        if ctx.repositorio is not None:
            ctx.repositorio.registrar_evento(
                processo_id=processo.processo_id,
                usuario_sei=ctx.config.ator_pipeline,
                tipo="DISTRIBUIDO",
                detalhes={
                    "origem": "pipeline",
                    "etapa": "atribuicao",
                    "via_atribuicao": via_atrib,
                    "para": usuario.sigla,
                    "para_id": usuario.id_usuario,
                    "para_nome": usuario.nome,
                    "bucket_carga": processo.bucket_carga,
                    "modo_acao": decisao.modo_acao,
                    "marcado": False,
                    "marcador_pendente": True,
                },
            )
        _sync_espelho_escrita(
            ctx.repositorio,
            processo=processo,
            id_procedimento_sei=id_proc_sei,
            usuario=usuario,
            marcador=None,
            parecer_assinado=None,
        )

    # ETAPA 2: Criação de Parecer (apenas VERDE_AUTO — blindada pós-atribuição com checagem anti-duplicação)
    if decisao.gera_parecer:
        if pular_etapa2 and id_doc_parecer:
            etapa_par = "REAPROVEITADA"
        else:
            assert serie_parecer is not None
            conteudo_html: str | None = None
            if modo_parecer_efetivo == "soap_html":
                if ctx.config.gerador_html_parecer is None:
                    return _resultado(
                        "FALHA_PARCIAL",
                        motivo="gerador_html_ausente",
                        erro="gerador_html_parecer é obrigatório quando modo_parecer='soap_html'.",
                        etapa_falha="parecer",
                        usuario=usuario,
                        marcador=marcador_alvo,
                        protocolo_modelo=protocolo_modelo,
                        etapa_atrib=etapa_atrib,
                        etapa_par="FALHOU",
                        t_atrib=t_atrib_s,
                    )
                conteudo_html = ctx.config.gerador_html_parecer(processo, usuario, decisao)
            alvos_serie_etapa2 = {normalizar_texto_sei(ctx.config.nome_serie_parecer)}
            if serie_parecer.nome:
                alvos_serie_etapa2.add(normalizar_texto_sei(serie_parecer.nome))
            parecer_input = ParecerInput(
                id_procedimento=id_proc_sei,
                protocolo_procedimento=processo.numero_processo_sei,
                id_serie=serie_parecer.id_serie,
                protocolo_modelo=protocolo_modelo,
                conteudo_html=conteudo_html,
                nivel_acesso=ctx.config.nivel_acesso_parecer,
                id_hipotese_legal=ctx.config.id_hipotese_legal_parecer,
                descricao=decisao.rotulo_parecer or "",
            )
            t0_par = time.perf_counter()
            try:
                id_doc_parecer, proto_parecer, via_parecer, parecer_criado_em = _executar_etapa2_parecer_protegida(
                    ctx,
                    processo=processo,
                    id_proc_sei=id_proc_sei,
                    parecer_input=parecer_input,
                    alvos_serie_norm=alvos_serie_etapa2,
                )
            except Exception as exc:
                t_par_s = time.perf_counter() - t0_par
                tempos["parecer"] = t_par_s
                logger.warning("Falha na Etapa 2 (parecer) para processo_id=%s: %s", processo.processo_id, exc)
                return _resultado(
                    "FALHA_PARCIAL",
                    motivo="falha_criacao_parecer",
                    erro=str(exc),
                    etapa_falha="parecer",
                    usuario=usuario,
                    marcador=marcador_alvo,
                    protocolo_modelo=protocolo_modelo,
                    serie_doc=serie_parecer,
                    etapa_atrib=etapa_atrib,
                    etapa_par="FALHOU",
                    t_atrib=t_atrib_s,
                    t_par=t_par_s,
                )
            t_par_s = time.perf_counter() - t0_par
            tempos["parecer"] = t_par_s
            etapa_par = "EXECUTADA"

            # Checkpoint imediato da Etapa 2 (evento + colunas 014 no espelho) para nunca perder ou duplicar parecer
            if ctx.repositorio is not None:
                ctx.repositorio.registrar_evento(
                    processo_id=processo.processo_id,
                    usuario_sei=ctx.config.ator_pipeline,
                    tipo="HOMOLOGADO",
                    detalhes={
                        "estado": "parcial",
                        "etapa": "parecer_criado",
                        "origem": "pipeline",
                        "para": usuario.sigla,
                        "para_id": usuario.id_usuario,
                        "classe_predita": processo.classe_predita,
                        "encaminhamento": decisao.encaminhamento_canonico,
                        "id_documento": id_doc_parecer,
                        "id_documento_parecer": id_doc_parecer,
                        "protocolo_parecer": proto_parecer,
                        "protocolo_modelo": protocolo_modelo,
                        "id_serie": serie_parecer.id_serie,
                        "nome_serie": serie_parecer.nome,
                        "via_parecer": via_parecer,
                        "marcador_esperado_id": marcador_alvo.id_marcador,
                        "marcador_esperado": marcador_alvo.nome,
                    },
                )
            _sync_espelho_escrita(
                ctx.repositorio,
                processo=processo,
                id_procedimento_sei=id_proc_sei,
                usuario=usuario,
                marcador=None,
                parecer_assinado=False,
                id_documento_parecer=id_doc_parecer,
                protocolo_parecer=proto_parecer,
                parecer_criado_em=parecer_criado_em,
            )

        # Migração 014: o parecer ganha lugar fixo no espelho (também quando reaproveitado: preenche o que faltar)
        if ctx.repositorio is not None and id_doc_parecer:
            ctx.repositorio.registrar_parecer_espelho(
                processo_id=processo.processo_id,
                id_procedimento_sei=id_proc_sei,
                id_documento_parecer=str(id_doc_parecer),
                protocolo_parecer=proto_parecer,
                criado_em=(
                    _parecer_criado_em(ctx.eventos_por_proc.get(processo.processo_id) or {}, str(id_doc_parecer))
                    if etapa_par == "REAPROVEITADA"
                    else None
                )
                or datetime.now(timezone.utc),
            )

    # ETAPA 2b: Bloco de assinatura (REST). O marcador de destino só entra com o parecer já no bloco.
    etapa_blc = "NAO_EXECUTADA" if usa_bloco else "NAO_APLICAVEL"
    id_bloco: str | None = None
    if usa_bloco and id_doc_parecer:
        id_bloco = _bloco_checkpoint(estado_ev, str(id_doc_parecer))
        if id_bloco:
            etapa_blc = "REAPROVEITADA"
        else:
            t0 = time.perf_counter()
            try:
                id_bloco = _obter_bloco_jarista(ctx, usuario)
                ctx.cliente_sei.incluir_documento_bloco_assinatura(id_bloco, str(id_doc_parecer))
            except Exception as exc:
                tempos["bloco"] = time.perf_counter() - t0
                logger.warning("Falha na etapa do bloco para processo_id=%s: %s", processo.processo_id, exc)
                return _resultado(
                    "FALHA_PARCIAL",
                    motivo="falha_bloco_assinatura",
                    erro=str(exc),
                    etapa_falha="bloco",
                    usuario=usuario,
                    marcador=marcador_alvo,
                    protocolo_modelo=protocolo_modelo,
                    serie_doc=serie_parecer,
                    id_doc_parecer=id_doc_parecer,
                    proto_parecer=proto_parecer,
                    etapa_atrib=etapa_atrib,
                    etapa_par=etapa_par,
                    t_atrib=t_atrib_s,
                    t_par=t_par_s,
                    id_bloco=id_bloco,
                    etapa_blc="FALHOU",
                )
            tempos["bloco"] = time.perf_counter() - t0
            etapa_blc = "EXECUTADA"
            # Checkpoint imediato: um retry depois de falha no marcador não inclui o parecer de novo
            if ctx.repositorio is not None:
                ctx.repositorio.registrar_evento(
                    processo_id=processo.processo_id,
                    usuario_sei=ctx.config.ator_pipeline,
                    tipo="HOMOLOGADO",
                    detalhes={
                        "estado": "parcial",
                        "etapa": "bloco_incluido",
                        "origem": "pipeline",
                        "para": usuario.sigla,
                        "para_id": usuario.id_usuario,
                        "id_documento": id_doc_parecer,
                        "id_documento_parecer": id_doc_parecer,
                        "protocolo_parecer": proto_parecer,
                        "id_bloco": id_bloco,
                        "marcador_esperado_id": marcador_alvo.id_marcador,
                        "marcador_esperado": marcador_alvo.nome,
                    },
                )
        if ctx.repositorio is not None and id_bloco:
            ctx.repositorio.registrar_bloco_espelho(
                processo_id=processo.processo_id,
                id_documento_parecer=str(id_doc_parecer),
                id_bloco_assinatura=str(id_bloco),
            )

    # ETAPA 3: Aplicação do Marcador (blindada pós-atribuição com checagem prévia via SOAP)
    if marcador_atual is not None and marcador_atual.id_marcador == marcador_alvo.id_marcador:
        etapa_marc = "REAPROVEITADA"
    else:
        texto_marc = ctx.config.texto_marcador_auto if decisao.gera_parecer else ctx.config.texto_marcador_julgar
        t0_marc = time.perf_counter()
        try:
            _executar_etapa3_marcador_protegida(
                ctx,
                processo=processo,
                id_proc_sei=id_proc_sei,
                marcador_alvo=marcador_alvo,
                texto_marc=texto_marc,
            )
        except Exception as exc:
            t_marc_s = time.perf_counter() - t0_marc
            tempos["marcador"] = t_marc_s
            logger.warning("Falha na Etapa 3 (marcador) para processo_id=%s: %s", processo.processo_id, exc)
            return _resultado(
                "FALHA_PARCIAL",
                motivo="falha_marcador",
                erro=str(exc),
                etapa_falha="marcador",
                usuario=usuario,
                marcador=marcador_alvo,
                protocolo_modelo=protocolo_modelo,
                serie_doc=serie_parecer,
                id_doc_parecer=id_doc_parecer,
                proto_parecer=proto_parecer,
                etapa_atrib=etapa_atrib,
                etapa_par=etapa_par,
                etapa_marc="FALHOU",
                t_atrib=t_atrib_s,
                t_par=t_par_s,
                t_marc=t_marc_s,
                id_bloco=id_bloco,
                etapa_blc=etapa_blc,
            )
        t_marc_s = time.perf_counter() - t0_marc
        tempos["marcador"] = t_marc_s
        etapa_marc = "EXECUTADA"

    # Persistência final da Etapa 3 (evento + espelho com colunas 014 preservadas)
    if ctx.repositorio is not None:
        if decisao.gera_parecer:
            ctx.repositorio.registrar_evento(
                processo_id=processo.processo_id,
                usuario_sei=ctx.config.ator_pipeline,
                tipo="HOMOLOGADO",
                detalhes={
                    "estado": "completo",
                    "origem": "pipeline",
                    "para": usuario.sigla,
                    "para_id": usuario.id_usuario,
                    "classe_predita": processo.classe_predita,
                    "encaminhamento": decisao.encaminhamento_canonico,
                    "marcador_id": marcador_alvo.id_marcador,
                    "marcador": marcador_alvo.nome,
                    "id_documento": id_doc_parecer,
                    "id_documento_parecer": id_doc_parecer,
                    "protocolo_parecer": proto_parecer,
                    "protocolo_modelo": protocolo_modelo,
                    "id_serie": serie_parecer.id_serie if serie_parecer else None,
                    "nome_serie": serie_parecer.nome if serie_parecer else None,
                    "modo_acao": decisao.modo_acao,
                    "id_bloco": id_bloco,
                    "etapas": {
                        "atribuicao": etapa_atrib,
                        "parecer": etapa_par,
                        "bloco": etapa_blc,
                        "marcador": etapa_marc,
                    },
                },
            )
        else:
            ctx.repositorio.registrar_evento(
                processo_id=processo.processo_id,
                usuario_sei=ctx.config.ator_pipeline,
                tipo="DISTRIBUIDO",
                detalhes={
                    "estado": "completo",
                    "etapa": "completo",
                    "origem": "pipeline",
                    "para": usuario.sigla,
                    "para_id": usuario.id_usuario,
                    "para_nome": usuario.nome,
                    "bucket_carga": processo.bucket_carga,
                    "modo_acao": decisao.modo_acao,
                    "marcador_id": marcador_alvo.id_marcador,
                    "marcador": marcador_alvo.nome,
                    "marcado": True,
                    "marcador_pendente": False,
                    "etapas": {
                        "atribuicao": etapa_atrib,
                        "parecer": etapa_par,
                        "marcador": etapa_marc,
                    },
                },
            )

    _sync_espelho_escrita(
        ctx.repositorio,
        processo=processo,
        id_procedimento_sei=id_proc_sei,
        usuario=usuario,
        marcador=marcador_alvo,
        parecer_assinado=False if decisao.gera_parecer else None,
        id_documento_parecer=id_doc_parecer if decisao.gera_parecer else None,
        protocolo_parecer=proto_parecer if decisao.gera_parecer else None,
        parecer_criado_em=(parecer_criado_em or datetime.now(timezone.utc))
        if (decisao.gera_parecer and id_doc_parecer)
        else None,
    )

    return _resultado(
        "CONCLUIDO",
        usuario=usuario,
        marcador=marcador_alvo,
        protocolo_modelo=protocolo_modelo,
        serie_doc=serie_parecer,
        id_doc_parecer=id_doc_parecer,
        proto_parecer=proto_parecer,
        etapa_atrib=etapa_atrib,
        etapa_par=etapa_par,
        etapa_marc=etapa_marc,
        t_atrib=t_atrib_s,
        t_par=t_par_s,
        t_marc=t_marc_s,
        id_bloco=id_bloco,
        etapa_blc=etapa_blc,
    )


def _log_resultado_acao_sei(res: ResultadoAcaoProcesso, *, dry_run: bool) -> None:
    """Emite linha única resumida com processo, jarista, parecer/despacho e marcador para auditoria."""
    id_ref = res.id_procedimento_sei or "-"
    if res.status in ("CONCLUIDO", "PLANEJADO_DRY_RUN"):
        tag = "DRY-RUN" if dry_run else "CONCLUIDO"
        if res.protocolo_parecer or res.id_documento_parecer:
            doc_ref = res.protocolo_parecer or res.id_documento_parecer
            serie_ref = res.nome_serie_documento or "Parecer"
            parecer_txt = f"{doc_ref} ({serie_ref})"
        elif res.etapa_parecer == "PLANEJADA":
            parecer_txt = f"modelo={res.protocolo_modelo or '-'}"
        else:
            parecer_txt = "-"
        marc_txt = res.marcador_alvo_nome or "-"
        bloco_txt = res.id_bloco_assinatura or ("planejado" if res.etapa_bloco == "PLANEJADA" else "-")
        logger.info(
            "SEI [%s] %s (id=%s) | jarista=%s | modo=%s | parecer=%s | bloco=%s | marcador=%s",
            tag,
            res.numero_processo_sei,
            id_ref,
            res.jarista_login,
            res.modo_acao,
            parecer_txt,
            bloco_txt,
            marc_txt,
        )
        return

    if res.status == "IGNORADO_GUARDRAIL":
        logger.info(
            "SEI [IGNORADO] %s (id=%s) | jarista=%s | motivo=%s",
            res.numero_processo_sei,
            id_ref,
            res.jarista_login,
            res.motivo or "-",
        )
        return

    logger.warning(
        "SEI [%s] %s (id=%s) | jarista=%s | etapa=%s | motivo=%s | erro=%s",
        res.status,
        res.numero_processo_sei,
        id_ref,
        res.jarista_login,
        res.etapa_falha or "-",
        res.motivo or "-",
        (res.erro or "")[:180],
    )


def _prechecar_estado_soap_lote(
    cliente_sei: ModWsseiClient,
    itens_plano: list[tuple[str, str, CandidatoDistribuicao]],
    eventos_por_proc: dict[str, dict[str, Any]],
    *,
    max_workers: int = 4,
) -> dict[str, _PreChecagemSoap]:
    """Executa leitura SOAP prévia em paralelo respeitando o ``RateLimiter`` do cliente SOAP."""
    if not getattr(cliente_sei, "soap_habilitado", False) or max_workers <= 1 or len(itens_plano) <= 1:
        return {}

    pendentes: list[CandidatoDistribuicao] = [
        proc
        for _, _, proc in itens_plano
        if not (eventos_por_proc.get(proc.processo_id) or {}).get("ja_homologado_completo")
    ]
    if len(pendentes) <= 1:
        return {}

    def _consultar_um(proc: CandidatoDistribuicao) -> tuple[str, _PreChecagemSoap]:
        try:
            p_soap = cliente_sei.consultar_procedimento_soap(proc.numero_processo_sei)
            ands = cliente_sei.listar_andamentos_marcadores(proc.numero_processo_sei)
            return proc.processo_id, _PreChecagemSoap(proc_sei=p_soap, andamentos=ands)
        except Exception as exc:
            return proc.processo_id, _PreChecagemSoap(erro=exc)

    workers = max(1, min(int(max_workers), len(pendentes)))
    saida: dict[str, _PreChecagemSoap] = {}
    with ThreadPoolExecutor(max_workers=workers) as pool:
        for pid, snap in pool.map(_consultar_um, pendentes):
            saida[pid] = snap
    return saida


@dataclass(frozen=True)
class PoolSaneadoDistribuicao:
    """Saída da Fase A (Saneamento SOAP paralelo) pronta para alocação dinâmica *Just-in-Time*."""

    jaristas: tuple[EstadoCargaJarista, ...]
    retomadas: tuple[tuple[EstadoCargaJarista, CandidatoDistribuicao], ...]
    candidatos_livres: tuple[CandidatoDistribuicao, ...]
    snapshots_soap: dict[str, _PreChecagemSoap]
    eventos_por_proc: dict[str, dict[str, Any]]
    resultados_fase_a: tuple[ResultadoAcaoProcesso, ...]
    classes_auto_parecer: frozenset[str]
    cota_por_jarista: int | None = None
    cota_novos_por_jarista: int | None = None
    total_inspecionados: int = 0
    tempo_saneamento_s: float = 0.0

    @property
    def total_para_executar(self) -> int:
        """Total de processos livres + retomadas prontos para a Fase B."""
        return len(self.retomadas) + len(self.candidatos_livres)


def aplicar_delta_conferencia_em_memoria(
    cargas_db: dict[str, CargaJarista],
    observacoes: list[ObservacaoEspelho],
    candidatos_por_id: dict[str, CandidatoDistribuicao],
    classes_auto_parecer: frozenset[str],
) -> dict[str, CargaJarista]:
    """Aplica delta de ``CONFERENCIA`` em memória (para ``dry_run=True`` sem gravar no banco)."""
    if not observacoes:
        return dict(cargas_db)

    mutaveis: dict[str, dict[str, Any]] = {
        login: {
            "por_faixa": dict(carga.por_faixa),
            "total_aberto": int(carga.total_aberto),
            "hitl_pendente": int(carga.hitl_pendente),
            "pendente_revisao_total": int(carga.pendente_revisao_total),
            "verde_auto_aberto": int(carga.verde_auto_aberto),
        }
        for login, carga in cargas_db.items()
    }
    classes_norm = frozenset(c.strip().lower() for c in classes_auto_parecer if c and c.strip())

    for obs in observacoes:
        if not obs.na_caixa or not obs.responsavel_login:
            continue
        login = obs.responsavel_login.strip().lower()
        slot = mutaveis.get(login)
        if slot is None:
            continue
        cand = candidatos_por_id.get(obs.processo_id)
        faixa = (cand.faixa_operacional.strip().upper() if cand and cand.faixa_operacional else "SEM_FAIXA")
        classe = (cand.classe_predita.strip().lower() if cand and cand.classe_predita else "")
        tipo_marc = _classificar_marcador_espelho(obs.marcador_nome)
        eh_verde_auto_pred = faixa == "VERDE" and classe in classes_norm

        slot["por_faixa"][faixa] = slot["por_faixa"].get(faixa, 0) + 1
        slot["total_aberto"] += 1
        if tipo_marc == "VERDE_AUTO" or obs.id_documento_parecer is not None:
            slot["verde_auto_aberto"] += 1
        elif tipo_marc == "HITL":
            slot["pendente_revisao_total"] += 1
            slot["hitl_pendente"] += 1
        elif eh_verde_auto_pred:
            slot["pendente_revisao_total"] += 1
            slot["verde_auto_aberto"] += 1
        else:
            slot["pendente_revisao_total"] += 1
            slot["hitl_pendente"] += 1

    return {
        login: CargaJarista(
            login=login,
            por_faixa=dict(d["por_faixa"]),
            total_aberto=d["total_aberto"],
            hitl_pendente=d["hitl_pendente"],
            pendente_revisao_total=d["pendente_revisao_total"],
            verde_auto_aberto=d["verde_auto_aberto"],
        )
        for login, d in sorted(mutaveis.items())
    }


def _resultado_fase_a(  # noqa: PLR0913
    processo: CandidatoDistribuicao,
    *,
    classes_auto_parecer: frozenset[str],
    status: str,
    motivo: str,
    erro: str | None = None,
    etapa_falha: str | None = None,
    jarista_login: str = "",
) -> ResultadoAcaoProcesso:
    decisao = decidir_acao_processo(
        processo.faixa_operacional,
        processo.classe_predita,
        classes_auto_parecer,
    )
    return ResultadoAcaoProcesso(
        processo_id=processo.processo_id,
        numero_processo_sei=processo.numero_processo_sei,
        id_procedimento_sei=processo.id_procedimento_sei,
        jarista_login=jarista_login,
        jarista_id=None,
        faixa_operacional=processo.faixa_operacional,
        classe_predita=processo.classe_predita,
        bucket_carga=processo.bucket_carga,
        modo_acao=decisao.modo_acao,
        status=status,
        motivo=motivo,
        erro=erro,
        etapa_falha=etapa_falha,
        etapa_parecer="NAO_EXECUTADA" if decisao.gera_parecer else "NAO_APLICAVEL",
    )


def sanear_candidatos_soap(  # noqa: PLR0912, PLR0915
    candidatos: list[CandidatoDistribuicao],
    cliente_sei: ModWsseiClient,
    config: ConfigAcoesSEI,
    *,
    repositorio: RepositorioAcoesSEI | None = None,
    eventos_por_proc: dict[str, dict[str, Any]] | None = None,
) -> tuple[
    list[CandidatoDistribuicao],
    dict[str, _PreChecagemSoap],
    list[ObservacaoEspelho],
    list[ResultadoAcaoProcesso],
    float,
]:
    """Fase A: executa pré-checagem paralela SOAP, grava ``CONFERENCIA``/quarentena e retorna livres.

    Para todo candidato novo já atribuído, marcado, sigiloso, restrito (quando bloqueado) ou fora da
    unidade no SEI, acumula ``ObservacaoEspelho(origem='CONFERENCIA')`` e grava imediatamente em lote
    (quando ``dry_run=False``), mantendo apenas os processos efetivamente livres para a Fase B.
    """
    t0 = time.perf_counter()
    if not candidatos:
        return [], {}, [], [], 0.0

    eventos = (
        dict(eventos_por_proc)
        if eventos_por_proc is not None
        else (
            repositorio.consultar_eventos([c.processo_id for c in candidatos])
            if repositorio is not None
            else {}
        )
    )

    para_consultar: list[CandidatoDistribuicao] = []
    resultados_fase_a: list[ResultadoAcaoProcesso] = []
    for cand in candidatos:
        estado_ev = eventos.get(cand.processo_id, {})
        if estado_ev.get("ja_homologado_completo"):
            resultados_fase_a.append(
                _resultado_fase_a(
                    cand,
                    classes_auto_parecer=config.classes_auto_parecer,
                    status="IGNORADO_GUARDRAIL",
                    motivo="ja_homologado",
                )
            )
            continue
        para_consultar.append(cand)

    def _consultar_um(proc: CandidatoDistribuicao) -> tuple[str, _PreChecagemSoap]:
        try:
            if getattr(cliente_sei, "soap_habilitado", True):
                p_soap = cliente_sei.consultar_procedimento_soap(proc.numero_processo_sei)
                ands = cliente_sei.listar_andamentos_marcadores(proc.numero_processo_sei)
            else:
                p_soap = cliente_sei.consultar_procedimento_soap(
                    proc.numero_processo_sei,
                    id_procedimento=proc.id_procedimento_sei,
                )
                ands = cliente_sei.listar_andamentos_marcadores(
                    proc.numero_processo_sei,
                    id_procedimento=proc.id_procedimento_sei,
                )
            return proc.processo_id, _PreChecagemSoap(proc_sei=p_soap, andamentos=ands)
        except Exception as exc:
            return proc.processo_id, _PreChecagemSoap(erro=exc)

    snapshots_brutos: dict[str, _PreChecagemSoap] = {}
    if para_consultar:
        workers = max(1, min(int(config.max_workers_prechecagem_soap), len(para_consultar)))
        if workers <= 1 or len(para_consultar) <= 1:
            for cand in para_consultar:
                pid, snap = _consultar_um(cand)
                snapshots_brutos[pid] = snap
        else:
            with ThreadPoolExecutor(max_workers=workers) as pool:
                for pid, snap in pool.map(_consultar_um, para_consultar):
                    snapshots_brutos[pid] = snap

    livres: list[CandidatoDistribuicao] = []
    snapshots_livres: dict[str, _PreChecagemSoap] = {}
    observacoes_conferencia: list[ObservacaoEspelho] = []
    quarentenas: list[tuple[CandidatoDistribuicao, str]] = []
    agora = datetime.now(timezone.utc)

    for cand in para_consultar:
        snap = snapshots_brutos[cand.processo_id]
        if snap.erro is not None:
            exc = snap.erro
            if isinstance(exc, SeiSoapFaultError) and exc.categoria == "nao_encontrado":
                logger.warning(
                    "Fase A: processo inexistente no SEI (nao_encontrado); quarentenando %s (%s): %s",
                    cand.processo_id,
                    cand.numero_processo_sei,
                    exc.texto[:180],
                )
                quarentenas.append((cand, exc.texto[:300]))
                observacoes_conferencia.append(
                    ObservacaoEspelho(
                        processo_id=cand.processo_id,
                        id_procedimento_sei=cand.id_procedimento_sei,
                        observado_em=agora,
                        origem="CONFERENCIA",
                        na_caixa=False,
                        saiu_da_caixa_em=agora,
                    )
                )
                resultados_fase_a.append(
                    _resultado_fase_a(
                        cand,
                        classes_auto_parecer=config.classes_auto_parecer,
                        status="IGNORADO_GUARDRAIL",
                        motivo="processo_nao_encontrado_quarentena",
                        erro=str(exc),
                        etapa_falha="pre_checagem",
                    )
                )
                continue
            logger.warning(
                "Fase A: falha ao consultar estado prévio no SEI para processo_id=%s: %s",
                cand.processo_id,
                exc,
            )
            resultados_fase_a.append(
                _resultado_fase_a(
                    cand,
                    classes_auto_parecer=config.classes_auto_parecer,
                    status="ERRO_EXECUCAO",
                    motivo="falha_consulta_sei",
                    erro=str(exc),
                    etapa_falha="pre_checagem",
                )
            )
            continue

        assert snap.proc_sei is not None
        proc_sei = snap.proc_sei
        marcador_atual = _marcador_ativo_atual(snap.andamentos)
        atrib_atual = (proc_sei.atribuido_sigla or "").strip().lower() or None

        motivo_bloqueio: str | None = None
        if proc_sei.nivel_acesso == "sigiloso":
            motivo_bloqueio = "processo_sigiloso"
        elif proc_sei.nivel_acesso == "restrito" and not config.aceitar_restrito:
            motivo_bloqueio = "processo_restrito"
        elif not proc_sei.aberto_na_unidade:
            motivo_bloqueio = "fora_da_unidade"
        elif atrib_atual is not None:
            motivo_bloqueio = "ja_atribuido_no_sei"
        elif marcador_atual is not None:
            motivo_bloqueio = "ja_marcado_no_sei"

        if motivo_bloqueio is not None:
            observacoes_conferencia.append(
                ObservacaoEspelho(
                    processo_id=cand.processo_id,
                    id_procedimento_sei=proc_sei.id_procedimento or cand.id_procedimento_sei,
                    observado_em=agora,
                    origem="CONFERENCIA",
                    na_caixa=proc_sei.aberto_na_unidade,
                    saiu_da_caixa_em=None if proc_sei.aberto_na_unidade else agora,
                    responsavel_id=proc_sei.atribuido_id,
                    responsavel_login=proc_sei.atribuido_sigla,
                    responsavel_nome=proc_sei.atribuido_nome,
                    marcador_id=marcador_atual.id_marcador if marcador_atual else None,
                    marcador_nome=marcador_atual.nome_marcador if marcador_atual else None,
                )
            )
            resultados_fase_a.append(
                _resultado_fase_a(
                    cand,
                    classes_auto_parecer=config.classes_auto_parecer,
                    status="IGNORADO_GUARDRAIL",
                    motivo=motivo_bloqueio,
                    jarista_login=atrib_atual or "",
                )
            )
            continue

        livres.append(cand)
        snapshots_livres[cand.processo_id] = snap

    if not config.dry_run and repositorio is not None:
        for cand_q, erro_txt in quarentenas:
            repositorio.registrar_evento(
                processo_id=cand_q.processo_id,
                usuario_sei=config.ator_pipeline,
                tipo="NEGADO",
                detalhes={
                    "origem": "pipeline",
                    "motivo": "nao_encontrado_sei",
                    "quarentena": True,
                    "numero_processo_sei": cand_q.numero_processo_sei,
                    "erro": erro_txt,
                },
            )
        if observacoes_conferencia:
            repositorio.upsert_espelho(observacoes_conferencia)

    tempo_s = round(time.perf_counter() - t0, 3)
    logger.info(
        "Fase A (Saneamento SOAP) | inspecionados=%d | livres=%d | conferencia=%d | quarentena=%d | erros=%d | %.2fs",
        len(candidatos),
        len(livres),
        len(observacoes_conferencia) - len(quarentenas),
        len(quarentenas),
        sum(1 for r in resultados_fase_a if r.status == "ERRO_EXECUCAO"),
        tempo_s,
    )
    return livres, snapshots_livres, observacoes_conferencia, resultados_fase_a, tempo_s


def _converter_resultados_para_erros_db(resultados: Iterable[ResultadoAcaoProcesso]) -> list[ErroExecucaoPipeline]:
    """Converte falhas de ``ResultadoAcaoProcesso`` em registros estruturados para a Migração 015."""
    saida: list[ErroExecucaoPipeline] = []
    for res in resultados:
        if res.status not in ("ERRO_EXECUCAO", "FALHA_PARCIAL", "ERRO_CONFIGURACAO"):
            continue
        etapa = res.etapa_falha or ("configuracao" if res.status == "ERRO_CONFIGURACAO" else "execucao")
        saida.append(
            ErroExecucaoPipeline(
                processo_id=res.processo_id or None,
                jarista_login=res.jarista_login or None,
                status=res.status,
                etapa_falha=etapa,
                motivo=res.motivo or res.status.lower(),
                tentativas=res.tentativas_falha,
                erro_resumo=res.erro,
            )
        )
    return saida


def _persistir_erros_resultados(
    *,
    db_url: str | None,
    dry_run: bool,
    execucao_id: str | None,
    resultados: Iterable[ResultadoAcaoProcesso],
) -> int:
    """Persiste trilha de erros individuais em ``caixa.execucoes_pipeline_erros`` quando aplicável."""
    if dry_run or not db_url:
        return 0
    erros_db = _converter_resultados_para_erros_db(resultados)
    if not erros_db:
        return 0
    try:
        return registrar_erros_execucao_pipeline(db_url, execucao_id, erros_db)
    except Exception as exc:
        logger.warning("Não foi possível gravar erros individuais em caixa.execucoes_pipeline_erros: %s", exc)
        return 0


def executar_acoes_plano_sei(  # noqa: PLR0912, PLR0913, PLR0915
    plano: PlanoDistribuicao,
    cliente_sei: ModWsseiClient,
    config: ConfigAcoesSEI | None = None,
    *,
    db_url: str | None = None,
    repositorio: RepositorioAcoesSEI | None = None,
    referencias_sei: dict[str, Any] | None = None,
    execucao_id: str | None = None,
) -> ResultadoExecucaoAcoesSEI:
    """Executa (ou simula em ``dry_run=True``) um plano estático no SEI com intercalação round-robin."""
    cfg = config or ConfigAcoesSEI()
    repo: RepositorioAcoesSEI | None = repositorio
    repo_proprio = False
    if repo is None and db_url:
        repo = RepositorioPostgresAcoesSEI(db_url)
        repo_proprio = True

    itens_plano = intercalar_atribuicoes_round_robin(plano)
    if not itens_plano:
        if repo_proprio and isinstance(repo, RepositorioPostgresAcoesSEI):
            repo.close()
        return ResultadoExecucaoAcoesSEI(
            dry_run=cfg.dry_run,
            total_planejados=0,
            concluidos=0,
            planejados_dry_run=0,
            ignorados_guardrail=0,
            falhas_parciais=0,
            erros=0,
            contagem_por_status={},
            contagem_por_motivo={},
            resultados=(),
        )

    try:
        refs = referencias_sei or {}
        usuarios = (
            list(refs["usuarios"])
            if "usuarios" in refs and refs["usuarios"] is not None
            else cliente_sei.listar_usuarios_unidade()
        )
        marcadores = (
            list(refs["marcadores"])
            if "marcadores" in refs and refs["marcadores"] is not None
            else cliente_sei.listar_marcadores_unidade()
        )
        precisa_parecer = any(
            decidir_acao_processo(proc.faixa_operacional, proc.classe_predita, cfg.classes_auto_parecer).gera_parecer
            for _, _, proc in itens_plano
        )
        if precisa_parecer:
            series = (
                list(refs["series"])
                if "series" in refs and refs["series"] is not None
                else cliente_sei.listar_series_documento()
            )
        else:
            series = []
        eventos_por_proc = (
            repo.consultar_eventos([proc.processo_id for _, _, proc in itens_plano]) if repo is not None else {}
        )
        prechecagem_soap = _prechecar_estado_soap_lote(
            cliente_sei,
            itens_plano,
            eventos_por_proc,
            max_workers=cfg.max_workers_prechecagem_soap,
        )

        workers_acoes = max(1, int(cfg.max_workers_acoes_sei))
        repo_exec: RepositorioAcoesSEI | None = repo
        if (
            workers_acoes > 1
            and repo is not None
            and not isinstance(repo, RepositorioPostgresAcoesSEI)
        ):
            repo_exec = _RepositorioThreadSafeProxy(repo)

        ctx = _ContextoExecucao(
            cliente_sei=cliente_sei,
            config=cfg,
            repositorio=repo_exec,
            db_url=db_url,
            usuarios_por_login={u.sigla.lower(): u for u in usuarios},
            usuarios_por_id={u.id_usuario: u for u in usuarios},
            marcadores=marcadores,
            series=series,
            eventos_por_proc=eventos_por_proc,
            prechecagem_soap=prechecagem_soap,
        )

        resultados: list[ResultadoAcaoProcesso] = []
        total_itens = len(itens_plano)
        falhas_consecutivas = 0
        circuit_breaker_acionado = False
        limite_cb_sei = max(0, int(cfg.max_falhas_consecutivas_sei))

        def _registrar_resultado(item_res: ResultadoAcaoProcesso) -> bool:
            nonlocal falhas_consecutivas, circuit_breaker_acionado
            resultados.append(item_res)
            idx = len(resultados)
            _log_resultado_acao_sei(item_res, dry_run=cfg.dry_run)
            if item_res.status in ("ERRO_EXECUCAO", "FALHA_PARCIAL"):
                falhas_consecutivas += 1
            elif item_res.status in ("CONCLUIDO", "PLANEJADO_DRY_RUN"):
                falhas_consecutivas = 0
            if idx % 25 == 0 or idx == total_itens:
                logger.info(
                    "Ações SEI progresso (%s): %d/%d processo(s) avaliado(s).",
                    "dry-run" if cfg.dry_run else "escrita",
                    idx,
                    total_itens,
                )
            if limite_cb_sei > 0 and falhas_consecutivas >= limite_cb_sei:
                circuit_breaker_acionado = True
                logger.error(
                    "CIRCUIT BREAKER SEI ACIONADO após %d falhas consecutivas (%d/%d avaliados; ultimo_motivo=%s). "
                    "Interrompendo lote com checkpoints já salvos no banco.",
                    falhas_consecutivas,
                    idx,
                    total_itens,
                    item_res.motivo or item_res.status,
                )
                return True
            return False

        if workers_acoes <= 1 or total_itens <= 1:
            for login, id_hint, proc in itens_plano:
                item_res = _processar_item_plano(ctx, login, id_hint, proc)
                if _registrar_resultado(item_res):
                    break
        else:
            tamanho_onda = max(workers_acoes * 4, 16)
            with ThreadPoolExecutor(max_workers=workers_acoes) as pool:
                for inicio in range(0, total_itens, tamanho_onda):
                    onda = itens_plano[inicio : inicio + tamanho_onda]
                    futuros = [
                        pool.submit(_processar_item_plano, ctx, login, id_hint, proc)
                        for login, id_hint, proc in onda
                    ]
                    for fut in as_completed(futuros):
                        item_res = fut.result()
                        if _registrar_resultado(item_res):
                            for pendente in futuros:
                                pendente.cancel()
                            break
                    if circuit_breaker_acionado:
                        break
    finally:
        if repo_proprio and isinstance(repo, RepositorioPostgresAcoesSEI):
            repo.close()

    por_status = dict(Counter(r.status for r in resultados))
    por_motivo = dict(Counter(r.motivo for r in resultados if r.motivo))
    pareceres_exec = sum(1 for r in resultados if r.etapa_parecer == "EXECUTADA")
    marcadores_exec = sum(1 for r in resultados if r.etapa_marcador == "EXECUTADA")
    tempos_etapas_sei = {
        "atribuicao": round(sum(r.tempo_atribuicao_s for r in resultados), 3),
        "parecer": round(sum(r.tempo_parecer_s for r in resultados), 3),
        "marcador": round(sum(r.tempo_marcador_s for r in resultados), 3),
    }

    logger.info(
        "Ações SEI finalizadas | dry_run=%s | planejados=%d | avaliados=%d | concluidos=%d | "
        "pareceres=%d | marcadores=%d | ignorados=%d | parciais=%d | erros=%d | circuit_breaker=%s",
        cfg.dry_run,
        total_itens,
        len(resultados),
        por_status.get("CONCLUIDO", 0),
        pareceres_exec,
        marcadores_exec,
        por_status.get("IGNORADO_GUARDRAIL", 0),
        por_status.get("FALHA_PARCIAL", 0),
        por_status.get("ERRO_CONFIGURACAO", 0) + por_status.get("ERRO_EXECUCAO", 0),
        circuit_breaker_acionado,
    )

    _persistir_erros_resultados(
        db_url=db_url,
        dry_run=cfg.dry_run,
        execucao_id=execucao_id,
        resultados=resultados,
    )

    return ResultadoExecucaoAcoesSEI(
        dry_run=cfg.dry_run,
        total_planejados=len(resultados),
        concluidos=por_status.get("CONCLUIDO", 0),
        planejados_dry_run=por_status.get("PLANEJADO_DRY_RUN", 0),
        ignorados_guardrail=por_status.get("IGNORADO_GUARDRAIL", 0),
        falhas_parciais=por_status.get("FALHA_PARCIAL", 0),
        erros=por_status.get("ERRO_CONFIGURACAO", 0) + por_status.get("ERRO_EXECUCAO", 0),
        contagem_por_status=por_status,
        contagem_por_motivo=por_motivo,
        resultados=tuple(resultados),
        circuit_breaker_acionado=circuit_breaker_acionado,
        tempos_por_etapa=tempos_etapas_sei,
    )


def executar_acoes_dinamicas_sei(  # noqa: PLR0912, PLR0913, PLR0915
    pool_saneado: PoolSaneadoDistribuicao,
    cliente_sei: ModWsseiClient,
    config: ConfigAcoesSEI | None = None,
    *,
    db_url: str | None = None,
    repositorio: RepositorioAcoesSEI | None = None,
    referencias_sei: dict[str, Any] | None = None,
    execucao_id: str | None = None,
) -> tuple[PlanoDistribuicao, ResultadoExecucaoAcoesSEI]:
    """Fase B: executa ações no SEI com alocação dinâmica *Just-in-Time* e janela deslizante.

    - Conclui primeiro as retomadas de ``FALHA_PARCIAL`` preservando o relator original.
    - Aloca cada candidato livre somente no instante do despacho ao jarista elegível com menor
      estoque efetivo (``confirmado + in_flight``) via ``AlocadorDinamicoJaristas``.
    - Se um item falhar antes da Etapa 1 ou cair em guardrail tardio, a reserva é liberada e o
      próximo processo compensa a vaga automaticamente.
    """
    cfg = config or ConfigAcoesSEI()
    alocador = AlocadorDinamicoJaristas(
        list(pool_saneado.jaristas),
        cota_por_jarista=pool_saneado.cota_por_jarista,
        cota_novos_por_jarista=pool_saneado.cota_novos_por_jarista,
        classes_auto_parecer=pool_saneado.classes_auto_parecer,
    )

    retomadas_lista = list(pool_saneado.retomadas)
    candidatos_ordenados = alocador.ordenar_pool_jit(list(pool_saneado.candidatos_livres))
    resultados_fase_a = list(pool_saneado.resultados_fase_a)
    total_fase_b = len(retomadas_lista) + len(candidatos_ordenados)

    if total_fase_b == 0:
        _persistir_erros_resultados(
            db_url=db_url,
            dry_run=cfg.dry_run,
            execucao_id=execucao_id,
            resultados=resultados_fase_a,
        )
        plano_vazio = alocador.exportar_plano_efetivo(
            total_elegiveis=0,
            retomadas=retomadas_lista,
        )
        por_status_a = dict(Counter(r.status for r in resultados_fase_a))
        por_motivo_a = dict(Counter(r.motivo for r in resultados_fase_a if r.motivo))
        tempos_a = {"saneamento_soap": round(pool_saneado.tempo_saneamento_s, 3)}
        return plano_vazio, ResultadoExecucaoAcoesSEI(
            dry_run=cfg.dry_run,
            total_planejados=len(resultados_fase_a),
            concluidos=0,
            planejados_dry_run=0,
            ignorados_guardrail=por_status_a.get("IGNORADO_GUARDRAIL", 0),
            falhas_parciais=0,
            erros=por_status_a.get("ERRO_CONFIGURACAO", 0) + por_status_a.get("ERRO_EXECUCAO", 0),
            contagem_por_status=por_status_a,
            contagem_por_motivo=por_motivo_a,
            resultados=tuple(resultados_fase_a),
            circuit_breaker_acionado=False,
            tempos_por_etapa=tempos_a,
        )

    repo: RepositorioAcoesSEI | None = repositorio
    repo_proprio = False
    if repo is None and db_url:
        repo = RepositorioPostgresAcoesSEI(db_url)
        repo_proprio = True

    resultados_fase_b: list[ResultadoAcaoProcesso] = []
    falhas_consecutivas = 0
    circuit_breaker_acionado = False
    limite_cb_sei = max(0, int(cfg.max_falhas_consecutivas_sei))

    try:
        refs = referencias_sei or {}
        usuarios = (
            list(refs["usuarios"])
            if "usuarios" in refs and refs["usuarios"] is not None
            else cliente_sei.listar_usuarios_unidade()
        )
        marcadores = (
            list(refs["marcadores"])
            if "marcadores" in refs and refs["marcadores"] is not None
            else cliente_sei.listar_marcadores_unidade()
        )
        todos_procs_b = [p for _, p in retomadas_lista] + candidatos_ordenados
        precisa_parecer = any(
            decidir_acao_processo(p.faixa_operacional, p.classe_predita, cfg.classes_auto_parecer).gera_parecer
            for p in todos_procs_b
        )
        if precisa_parecer:
            series = (
                list(refs["series"])
                if "series" in refs and refs["series"] is not None
                else cliente_sei.listar_series_documento()
            )
        else:
            series = []

        eventos_por_proc = dict(pool_saneado.eventos_por_proc)
        ids_sem_evento = [p.processo_id for p in todos_procs_b if p.processo_id not in eventos_por_proc]
        if ids_sem_evento and repo is not None:
            eventos_por_proc.update(repo.consultar_eventos(ids_sem_evento))

        workers_acoes = max(1, int(cfg.max_workers_acoes_sei))
        repo_exec: RepositorioAcoesSEI | None = repo
        if (
            workers_acoes > 1
            and repo is not None
            and not isinstance(repo, RepositorioPostgresAcoesSEI)
        ):
            repo_exec = _RepositorioThreadSafeProxy(repo)

        ctx = _ContextoExecucao(
            cliente_sei=cliente_sei,
            config=cfg,
            repositorio=repo_exec,
            db_url=db_url,
            usuarios_por_login={u.sigla.lower(): u for u in usuarios},
            usuarios_por_id={u.id_usuario: u for u in usuarios},
            marcadores=marcadores,
            series=series,
            eventos_por_proc=eventos_por_proc,
            prechecagem_soap=dict(pool_saneado.snapshots_soap),
        )

        def _registrar_resultado_b(item_res: ResultadoAcaoProcesso) -> bool:
            nonlocal falhas_consecutivas, circuit_breaker_acionado
            resultados_fase_b.append(item_res)
            idx = len(resultados_fase_b)
            _log_resultado_acao_sei(item_res, dry_run=cfg.dry_run)
            if item_res.status in ("ERRO_EXECUCAO", "FALHA_PARCIAL"):
                falhas_consecutivas += 1
            elif item_res.status in ("CONCLUIDO", "PLANEJADO_DRY_RUN"):
                falhas_consecutivas = 0
            if idx % 25 == 0 or idx == total_fase_b:
                logger.info(
                    "Ações SEI Fase B (%s): %d/%d processo(s) avaliado(s).",
                    "dry-run" if cfg.dry_run else "escrita",
                    idx,
                    total_fase_b,
                )
            if limite_cb_sei > 0 and falhas_consecutivas >= limite_cb_sei:
                circuit_breaker_acionado = True
                logger.error(
                    "CIRCUIT BREAKER SEI ACIONADO após %d falhas consecutivas (%d/%d avaliados; ultimo_motivo=%s). "
                    "Interrompendo lote com checkpoints já salvos no banco.",
                    falhas_consecutivas,
                    idx,
                    total_fase_b,
                    item_res.motivo or item_res.status,
                )
                return True
            return False

        def _finalizar_reserva_jit(
            login_dest: str,
            cand: CandidatoDistribuicao,
            item_res: ResultadoAcaoProcesso,
        ) -> None:
            atrib_confirmada = (
                item_res.etapa_atribuicao in ("EXECUTADA", "REAPROVEITADA")
                or item_res.status == "PLANEJADO_DRY_RUN"
            )
            if atrib_confirmada:
                alocador.confirmar_reserva(login_dest, cand)
            else:
                alocador.liberar_reserva(login_dest, cand)

        # 1. Concluir retomadas de FALHA_PARCIAL preservando o jarista original (sem alterar estoque JIT)
        for jar_orig, cand_ret in retomadas_lista:
            if circuit_breaker_acionado:
                break
            item_res = _processar_item_plano(ctx, jar_orig.login, jar_orig.id_usuario, cand_ret)
            _registrar_resultado_b(item_res)

        # 2. Alocação Dinâmica JIT sobre candidatos livres (janela deslizante FIRST_COMPLETED)
        if not circuit_breaker_acionado and candidatos_ordenados:
            if workers_acoes <= 1 or len(candidatos_ordenados) <= 1 or cfg.dry_run:
                for cand in candidatos_ordenados:
                    if circuit_breaker_acionado:
                        break
                    jar_dest = alocador.reservar_jarista(cand)
                    if jar_dest is None:
                        break
                    item_res = _processar_item_plano(ctx, jar_dest.login, jar_dest.id_usuario, cand)
                    _finalizar_reserva_jit(jar_dest.login, cand, item_res)
                    _registrar_resultado_b(item_res)
            else:
                iter_cands = iter(candidatos_ordenados)
                esgotado = False
                em_voo: dict[Future[ResultadoAcaoProcesso], tuple[str, CandidatoDistribuicao]] = {}
                with ThreadPoolExecutor(max_workers=workers_acoes) as pool:
                    while (em_voo or not esgotado) and not circuit_breaker_acionado:
                        while len(em_voo) < workers_acoes and not esgotado and not circuit_breaker_acionado:
                            cand = next(iter_cands, None)
                            if cand is None:
                                esgotado = True
                                break
                            jar_dest = alocador.reservar_jarista(cand)
                            if jar_dest is None:
                                esgotado = True
                                break
                            fut = pool.submit(_processar_item_plano, ctx, jar_dest.login, jar_dest.id_usuario, cand)
                            em_voo[fut] = (jar_dest.login, cand)

                        if not em_voo:
                            break

                        concluidos_set, _ = wait(em_voo.keys(), return_when=FIRST_COMPLETED)
                        for fut in concluidos_set:
                            login_dest, cand_done = em_voo.pop(fut)
                            item_res = fut.result()
                            _finalizar_reserva_jit(login_dest, cand_done, item_res)
                            if _registrar_resultado_b(item_res):
                                for pendente in em_voo:
                                    pendente.cancel()
                                break
    finally:
        if repo_proprio and isinstance(repo, RepositorioPostgresAcoesSEI):
            repo.close()

    resultados_todos = resultados_fase_a + resultados_fase_b
    _persistir_erros_resultados(
        db_url=db_url,
        dry_run=cfg.dry_run,
        execucao_id=execucao_id,
        resultados=resultados_todos,
    )

    plano_efetivo = alocador.exportar_plano_efetivo(
        total_elegiveis=len(candidatos_ordenados),
        retomadas=retomadas_lista,
    )
    por_status = dict(Counter(r.status for r in resultados_todos))
    por_motivo = dict(Counter(r.motivo for r in resultados_todos if r.motivo))
    pareceres_exec = sum(1 for r in resultados_fase_b if r.etapa_parecer == "EXECUTADA")
    marcadores_exec = sum(1 for r in resultados_fase_b if r.etapa_marcador == "EXECUTADA")
    tempos_etapas_sei = {
        "saneamento_soap": round(pool_saneado.tempo_saneamento_s, 3),
        "atribuicao": round(sum(r.tempo_atribuicao_s for r in resultados_fase_b), 3),
        "parecer": round(sum(r.tempo_parecer_s for r in resultados_fase_b), 3),
        "marcador": round(sum(r.tempo_marcador_s for r in resultados_fase_b), 3),
    }

    logger.info(
        "Ações SEI (2 fases JIT) finalizadas | dry_run=%s | fase_a_ignorados=%d | fase_b_avaliados=%d | "
        "concluidos=%d | pareceres=%d | marcadores=%d | parciais=%d | erros=%d | "
        "hitl_dif=%d->%d | total_dif=%d->%d | circuit_breaker=%s",
        cfg.dry_run,
        sum(1 for r in resultados_fase_a if r.status == "IGNORADO_GUARDRAIL"),
        len(resultados_fase_b),
        por_status.get("CONCLUIDO", 0),
        pareceres_exec,
        marcadores_exec,
        por_status.get("FALHA_PARCIAL", 0),
        por_status.get("ERRO_CONFIGURACAO", 0) + por_status.get("ERRO_EXECUCAO", 0),
        plano_efetivo.equilibrio_antes.hitl.diferenca,
        plano_efetivo.equilibrio_depois.hitl.diferenca,
        plano_efetivo.equilibrio_antes.total.diferenca,
        plano_efetivo.equilibrio_depois.total.diferenca,
        circuit_breaker_acionado,
    )

    return plano_efetivo, ResultadoExecucaoAcoesSEI(
        dry_run=cfg.dry_run,
        total_planejados=len(resultados_todos),
        concluidos=por_status.get("CONCLUIDO", 0),
        planejados_dry_run=por_status.get("PLANEJADO_DRY_RUN", 0),
        ignorados_guardrail=por_status.get("IGNORADO_GUARDRAIL", 0),
        falhas_parciais=por_status.get("FALHA_PARCIAL", 0),
        erros=por_status.get("ERRO_CONFIGURACAO", 0) + por_status.get("ERRO_EXECUCAO", 0),
        contagem_por_status=por_status,
        contagem_por_motivo=por_motivo,
        resultados=tuple(resultados_todos),
        circuit_breaker_acionado=circuit_breaker_acionado,
        tempos_por_etapa=tempos_etapas_sei,
    )
