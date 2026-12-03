"""Cliente híbrido SEI-Rio (SOAP Nativo v5.0 + REST ``mod-wssei``) para a pipeline SMTR.

Mantém 100% de retrocompatibilidade com ``ModWsseiClient`` (usando ``sei_client_smtr.SeiClientSync``
quando instalado ou ``FallbackSeiSync`` como fallback autônomo) e adiciona roteamento híbrido:

- **SOAP v5.0 (``helpers/sei_soap.py``):** catálogos (``listarUsuarios``, ``listarMarcadoresUnidade``,
  ``listarSeries``), consultas de estado (``consultarProcedimento``, ``consultarDocumento``,
  ``listarAndamentosMarcadores``), escritas seguras (``atribuirProcesso``, ``definirMarcador`` em lote)
  e inclusão HTML opcional (``incluirDocumento``).
- **REST (``mod-wssei``):** listagem da caixa (``GET /processo/listar``), listagem/download de anexos
  com semáforo conservador (padrão ``max_downloads_sei=2``), consulta de template e criação sequencial
  de parecer clonando modelo favorito (``POST /documento/{id}/interno/criar``).
"""

from __future__ import annotations

import re
import threading
import unicodedata
from collections.abc import Iterable, Iterator
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import date, datetime
from http import HTTPStatus
from typing import Any, Self

import httpx
import pymupdf as fitz

from pipelines.rj_smtr__triagem_recursos.constants import (
    HIPOTESE_LEGAL_PARECER_PADRAO,
    MAX_REST_WRITES_SEI,
    NIVEL_ACESSO_PARECER_PADRAO,
    obter_env,
)
from pipelines.rj_smtr__triagem_recursos.helpers._sei_fallback import (
    NIVEL_ACESSO_REST,
    FallbackHooks,
    FallbackSeiSync,
    FallbackTemplateDocumento,
    _parse_template_documento,
    _unescape,
)
from pipelines.rj_smtr__triagem_recursos.helpers.db_repository import (
    atualizar_protocolo_documento_por_sei,
)
from pipelines.rj_smtr__triagem_recursos.helpers.sei_soap import (
    AndamentoMarcadorSEI,
    DefinicaoMarcadorInput,
    DocumentoCriadoSEI,
    DocumentoInternoSoapInput,
    DocumentoSoapSEI,
    MarcadorUnidadeSEI,
    ProcedimentoSoapSEI,
    SeiSoapClient,
    SeiSoapConfig,
    SeiSoapError,
    SeiSoapFault,
    SerieDocumentoSEI,
    UsuarioUnidadeSEI,
)
from pipelines.rj_smtr__triagem_recursos.helpers.windowing import FITZ_LOCK
from prefect_rj_iplanrio.logging import get_logger

try:
    from sei_client_smtr import (
        PoolConfig,
        RetryConfig,
        SeiClientSync,
        SeiHooks,
        TimeoutConfig,
    )
    from sei_client_smtr import SeiConfig as CoreSeiConfig
    from sei_client_smtr.config import DEFAULT_MAX_DOWNLOAD_BYTES

    USANDO_CLIENTE_EXTERNO = True
except ImportError:
    SeiClientSync = None  # type: ignore[assignment,misc]
    CoreSeiConfig = None  # type: ignore[assignment,misc]
    DEFAULT_MAX_DOWNLOAD_BYTES = 30 * 1024 * 1024
    USANDO_CLIENTE_EXTERNO = False

logger = get_logger(__name__)

MAX_DOCUMENT_BYTES = DEFAULT_MAX_DOWNLOAD_BYTES  # 30 MB teto de memória por documento
MAX_DOWNLOADS_SEI_PADRAO = 4
MODO_PARECER_PADRAO = "rest_modelo"
MODOS_PARECER_VALIDOS: frozenset[str] = frozenset({"rest_modelo", "soap_html"})
_NIVEL_ACESSO_NOME = {
    "0": "publico",
    "1": "restrito",
    "publico": "publico",
    "público": "publico",
    "restrito": "restrito",
}
_ANO_YY_MIN = 20
_ANO_YY_MAX = 35
_MES_MAX = 12
_DIA_MAX = 31
_NIVEL_ACESSO_GLOBAL_MAP = {"0": "publico", "1": "restrito", "2": "sigiloso"}
_RE_DATA_ARQUIVO_YYMMDD = re.compile(r"(?:^|[^0-9])(\d{2})(\d{2})(\d{2})(?:_|[^0-9]|$)")
_RE_SIGLA_PARENTESES = re.compile(r"\(([^()]+)\)\s*$")
_RE_TIPO_PROCESSO_FAULT = re.compile(r"com\s+tipo\s+de\s+processo\s*(?:\[([^\]]+)\]|([^\.\n]+))", re.IGNORECASE)


def _normalizar_tipo_processo_soap(texto: str | None) -> str:
    """Normaliza nome ou ID de tipo de processo SEI para chave estável de cache de fault."""
    sem_acento = "".join(c for c in unicodedata.normalize("NFD", texto or "") if unicodedata.category(c) != "Mn")
    return " ".join(sem_acento.casefold().split())


@dataclass(frozen=True)
class SeiConfig:
    """Configuração de conexão e autenticação para a API REST ``mod-wssei``."""

    base_url: str = "http://localhost:8000"
    usuario: str = "usuario_servico"
    senha: str = "senha_servico"
    id_unidade: str = "110000001"
    orgao: int = 12
    timeout: int = 60
    verify_ssl: bool = True

    @classmethod
    def from_env(cls, is_local: bool = False) -> "SeiConfig":
        """Carrega configuração SEI das variáveis de ambiente, exigindo credenciais em cloud/staging."""
        env_base_url = obter_env("SEI_URL") or obter_env("SEI_API_BASE_URL") or ""
        env_usuario = obter_env("SEI_USUARIO") or obter_env("SEI_SERVICE_USER") or ""
        env_senha = obter_env("SEI_SENHA") or obter_env("SEI_SERVICE_PASSWORD") or ""
        env_unidade = obter_env("SEI_UNIDADE_ID") or obter_env("SEI_ID_UNIDADE") or ""
        env_verify_raw = (obter_env("SEI_VERIFY_SSL", "true") or "true").lower()
        env_verify_ssl = env_verify_raw not in ("false", "0", "no", "disabled")

        if not is_local:
            ausentes = [
                nome
                for nome, val in (
                    ("SEI_API_BASE_URL", env_base_url),
                    ("SEI_SERVICE_USER", env_usuario),
                    ("SEI_SERVICE_PASSWORD", env_senha),
                    ("SEI_ID_UNIDADE", env_unidade),
                )
                if not val
            ]
            if ausentes:
                raise RuntimeError(
                    f"Variáveis obrigatórias do SEI ausentes no ambiente staging/cloud: {', '.join(ausentes)}"
                )

        return cls(
            base_url=env_base_url or "http://localhost:8000",
            usuario=env_usuario or "usuario_servico",
            senha=env_senha or "senha_servico",
            id_unidade=env_unidade or "110000001",
            orgao=int(obter_env("SEI_ORGAO", "12") or "12"),
            timeout=int(obter_env("SEI_TIMEOUT", "45") or "45"),
            verify_ssl=env_verify_ssl,
        )

    def to_core_config(self, max_connections: int = 16) -> Any:
        """Converte a configuração da pipeline para ``sei_client_smtr.SeiConfig`` quando disponível."""
        if CoreSeiConfig is None:
            raise RuntimeError("Pacote externo 'sei-client-smtr' não instalado neste ambiente.")
        cap = max(4, max_connections)
        timeout_float = float(self.timeout)
        return CoreSeiConfig(
            url=self.base_url,
            usuario=self.usuario,
            senha=self.senha,
            orgao=str(self.orgao),
            unidade_id=self.id_unidade,
            timeout=TimeoutConfig(
                connect=5.0,
                read=timeout_float,
                write=min(timeout_float, 30.0),
                pool=10.0,
            ),
            pool=PoolConfig(
                max_connections=cap,
                max_keepalive_connections=max(4, min(cap, 12)),
                keepalive_expiry=30.0,
            ),
            retry=RetryConfig.batch(),
            verify_ssl=self.verify_ssl,
        )


@dataclass(frozen=True)
class ParecerInput:
    """Parâmetros estruturados para criação desacoplada de Parecer (REST modelo ou SOAP HTML)."""

    id_procedimento: str
    protocolo_procedimento: str
    id_serie: str
    protocolo_modelo: str | None = None
    conteudo_html: str | None = None
    nivel_acesso: str = NIVEL_ACESSO_PARECER_PADRAO
    id_hipotese_legal: str = HIPOTESE_LEGAL_PARECER_PADRAO
    descricao: str = ""
    nome_arvore: str = ""
    interessados: tuple[str, ...] | None = None
    consultar_template: bool = True


def _parse_data_sei_texto(valor: Any) -> date | None:
    """Converte string de data vinda do SEI (``DD/MM/AAAA`` ou ``YYYY-MM-DD``) em ``date``."""
    if isinstance(valor, datetime):
        return valor.date()
    if isinstance(valor, date):
        return valor
    bruto = str(valor or "").strip()
    if not bruto:
        return None
    for fmt in ("%d/%m/%Y", "%Y-%m-%d", "%d/%m/%Y %H:%M:%S", "%Y-%m-%dT%H:%M:%S", "%Y-%m-%d %H:%M:%S"):
        try:
            return datetime.strptime(bruto[:19], fmt).date()  # noqa: DTZ007
        except ValueError:
            continue
    return None


def extrair_data_nome_arquivo(nome: str | None) -> date | None:
    """Infere data ``YYYY-MM-DD`` a partir de nomes SMTR no padrão ``<AIT>_YYMMDD_HHMMSS.pdf``."""
    bruto = str(nome or "").strip()
    if not bruto:
        return None
    for m in _RE_DATA_ARQUIVO_YYMMDD.finditer(bruto):
        yy, mm, dd = int(m.group(1)), int(m.group(2)), int(m.group(3))
        if _ANO_YY_MIN <= yy <= _ANO_YY_MAX and 1 <= mm <= _MES_MAX and 1 <= dd <= _DIA_MAX:
            try:
                return date(2000 + yy, mm, dd)
            except ValueError:
                continue
    return None


def extrair_data_documentos(documentos: list[dict[str, Any]]) -> str | None:
    """Infere a data de autuação mais antiga a partir dos metadados/nomes dos documentos do processo."""
    datas: list[date] = []
    for doc in documentos:
        bruto = doc.get("dados_brutos") if isinstance(doc.get("dados_brutos"), dict) else {}
        attrs = bruto.get("atributos") if isinstance(bruto.get("atributos"), dict) else {}
        for campo in (
            attrs.get("data"),
            attrs.get("dataElaboracao"),
            attrs.get("dataInclusao"),
            bruto.get("data"),
            bruto.get("dataElaboracao"),
        ):
            dt = _parse_data_sei_texto(campo)
            if dt is not None:
                datas.append(dt)
                break
        else:
            dt_nome = extrair_data_nome_arquivo(attrs.get("nome") or doc.get("nome_composto"))
            if dt_nome is not None:
                datas.append(dt_nome)
    return min(datas).isoformat() if datas else None


def _processo_para_dict(proc: Any) -> dict[str, Any]:
    """Converte ``ProcessoSEI`` (externo ou fallback) para o dicionário esperado pela pipeline."""
    atributos = proc.raw.get("atributos") if isinstance(proc.raw.get("atributos"), dict) else {}
    id_doc = proc.raw.get("idDocumento") or atributos.get("idDocumento")
    usuario_atrib_sigla = None
    if proc.atribuido_unidade_atual is not None:
        usuario_atrib_sigla = proc.atribuido_unidade_atual.sigla or proc.atribuido_unidade_atual.nome or None
    marcador_nome = proc.marcador.nome if getattr(proc, "marcador", None) is not None else None
    descricao_auto = _unescape(atributos.get("descricao") or proc.raw.get("especificacao")) or None

    return {
        "processo_id": proc.id_procedimento,
        "id_procedimento_sei": proc.id_procedimento,
        "numero_processo_sei": proc.protocolo,
        "numero_processo": proc.protocolo,
        "id_documento_sei": id_doc,
        "id_documento": id_doc,
        "numero_auto_infracao": descricao_auto,
        "sigla_unidade": proc.unidade_geradora_sigla or "10_JARI",
        "usuario_atribuido_sigla": usuario_atrib_sigla,
        "marcador": marcador_nome,
        "data_autuacao": proc.data_autuacao,
        "dados_brutos": proc.raw,
    }


def _documento_para_dict(doc: Any) -> dict[str, Any]:
    """Converte ``DocumentoSEI`` (externo ou fallback) para o dicionário legado da pipeline."""
    return {
        "id_documento_sei": doc.id,
        "id_procedimento_sei": doc.id_procedimento,
        "protocolo_formatado": doc.protocolo_formatado,
        "tipo_documento": doc.tipo_documento,
        "mime_type": doc.mime_type,
        "nome_composto": doc.nome_composto,
        "tipo": doc.tipo,
        "cancelado": doc.cancelado,
        "dados_brutos": doc.raw,
    }


def _selecionar_documentos_recurso(documentos: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Seleciona os documentos candidatos de petição recursal na ordem da árvore do processo."""
    candidatos: list[dict[str, Any]] = []
    for doc in documentos:
        tipo_doc = str(doc.get("tipo_documento", "")).upper()
        mime = str(doc.get("mime_type", "")).lower()
        nome = str(doc.get("nome_composto", "")).lower()
        tipo = str(doc.get("tipo", "")).lower()

        if (
            tipo_doc in ("E", "X")
            or "pdf" in mime
            or "recurso" in nome
            or "recurso" in tipo
            or "anexo" in nome
            or "requerimento" in nome
        ):
            candidatos.append(doc)

    nao_cancelados = [doc for doc in candidatos if not doc.get("cancelado")]
    if nao_cancelados:
        candidatos = nao_cancelados

    if not candidatos and documentos:
        candidatos = [doc for doc in documentos if not doc.get("cancelado")] or [documentos[0]]

    return candidatos


def _extrair_protocolo_documento_principal(documentos: list[dict[str, Any]]) -> str | None:
    """Extrai o ``protocolo_formatado`` do documento principal de recurso de uma lista do SEI."""
    for doc in _selecionar_documentos_recurso(documentos):
        proto = str(doc.get("protocolo_formatado") or "").strip()
        if proto:
            return proto
    return None


class ModWsseiClient:
    """Adapter híbrido da pipeline SMTR sobre REST ``mod-wssei`` e SOAP Nativo SEI v5.0."""

    def __init__(  # noqa: PLR0913, PLR0915, PLR0917
        self,
        config: SeiConfig | None = None,
        base_url: str | None = None,
        is_local: bool = False,
        http_client: httpx.Client | None = None,
        max_connections: int = 16,
        usar_cliente_externo: bool | None = None,
        *,
        soap_config: SeiSoapConfig | None = None,
        soap_client: SeiSoapClient | None = None,
        soap_http_client: httpx.Client | None = None,
        max_downloads_sei: int = MAX_DOWNLOADS_SEI_PADRAO,
        max_rest_writes_sei: int = MAX_REST_WRITES_SEI,
        modo_parecer: str = MODO_PARECER_PADRAO,
        db_url: str | None = None,
        permitir_fallback_rest_leitura: bool = False,
    ) -> None:
        """Inicializa o cliente SEI preservando retrocompatibilidade e suporte híbrido SOAP+REST.

        :param config: Configuração REST explícita.
        :param base_url: Sobrescrita opcional da URL REST.
        :param is_local: Quando ``True``, permite fallbacks locais de desenvolvimento/mock.
        :param http_client: Pool ``httpx.Client`` opcional injetado para a camada REST.
        :param max_connections: Limite de conexões do pool REST.
        :param usar_cliente_externo: Força ou desativa o uso de ``sei-client-smtr`` quando instalado.
        :param soap_config: Configuração opcional para o cliente SOAP v5.0.
        :param soap_client: Instância ``SeiSoapClient`` pré-construída (não será fechada no ``close``).
        :param soap_http_client: Pool ``httpx.Client`` opcional para a camada SOAP.
        :param max_downloads_sei: Limite conservador de downloads simultâneos no REST (padrão 2).
        :param modo_parecer: Modo padrão de criação de Parecer (``"rest_modelo"`` ou ``"soap_html"``).
        :param db_url: URL opcional do PostgreSQL para persistência automática de ``protocolo_documento_sei``.
        """
        if modo_parecer not in MODOS_PARECER_VALIDOS:
            validos = sorted(MODOS_PARECER_VALIDOS)
            raise ValueError(f"modo_parecer inválido: {modo_parecer!r} (esperado um de {validos}).")

        if config is not None:
            self.config = config
        elif base_url is not None:
            cfg_env = SeiConfig.from_env(is_local=bool(is_local or obter_env("SEI_SERVICE_USER") is None))
            self.config = SeiConfig(
                base_url=base_url,
                usuario=cfg_env.usuario,
                senha=cfg_env.senha,
                id_unidade=cfg_env.id_unidade,
                orgao=cfg_env.orgao,
                timeout=cfg_env.timeout,
                verify_ssl=cfg_env.verify_ssl,
            )
        else:
            self.config = SeiConfig.from_env(is_local=is_local)

        self.base_url = self.config.base_url.rstrip("/")
        self._rest_metrics_lock = threading.Lock()
        self._rest_total_chamadas = 0
        self._rest_retries = 0
        self._rest_erros_504 = 0
        self._rest_tempo_total_ms = 0.0
        self._rest_por_status: dict[int, int] = {}
        self._datas_autuacao_cache: dict[str, str | None] = {}
        self._rest_proc_snapshot_cache: dict[str, tuple[ProcedimentoSoapSEI, list[AndamentoMarcadorSEI]]] = {}
        self._soap_escritas_nao_configuradas: set[str] = set()
        self._soap_tipos_processo_recusados: set[tuple[str, str]] = set()
        self._tipo_procedimento_por_protocolo: dict[str, tuple[str, str]] = {}
        self._soap_fault_bypass_hits = 0
        self._soap_fallback_lock = threading.Lock()
        self._template_cache_lock = threading.Lock()
        self._template_cache: dict[tuple[str, str], FallbackTemplateDocumento] = {}
        self._template_cache_hits = 0
        self._template_cache_misses = 0
        self._modelo_serie_cache_lock = threading.Lock()
        self._modelo_serie_cache: dict[str, SerieDocumentoSEI | None] = {}
        self._modelo_serie_cache_hits = 0
        self._modelo_serie_cache_misses = 0
        self._documentos_cache_lock = threading.Lock()
        self._documentos_cache: dict[str, list[dict[str, Any]]] = {}
        self._documentos_cache_hits = 0
        self._documentos_cache_misses = 0
        self._permitir_fallback_rest_leitura = bool(permitir_fallback_rest_leitura)

        quer_externo = USANDO_CLIENTE_EXTERNO if usar_cliente_externo is None else usar_cliente_externo
        self._usando_externo = bool(quer_externo and SeiClientSync is not None)
        self._sei: Any = self._criar_backend(http_client=http_client, max_connections=max_connections)

        self._max_downloads_sei = max(1, int(max_downloads_sei))
        self._max_rest_writes_sei = max(1, int(max_rest_writes_sei))
        self._rest_download_semaphore = threading.BoundedSemaphore(self._max_downloads_sei)
        self._rest_write_semaphore = threading.BoundedSemaphore(self._max_rest_writes_sei)
        self._rest_write_lock = self._rest_write_semaphore
        self.modo_parecer = modo_parecer
        self._db_url = db_url.strip() if isinstance(db_url, str) and db_url.strip() else None

        self._soap: SeiSoapClient | None = None
        self._owns_soap_client = False
        if soap_client is not None:
            self._soap = soap_client
            self._owns_soap_client = False
        elif soap_config is not None:
            if soap_config.configurada:
                self._soap = SeiSoapClient(soap_config, http_client=soap_http_client)
                self._owns_soap_client = True
        elif obter_env("SEI_SOAP_URL") or (is_local and config is None and base_url is None):
            cfg_soap = SeiSoapConfig.from_env(is_local=is_local)
            if cfg_soap.configurada:
                self._soap = SeiSoapClient(cfg_soap, http_client=soap_http_client)
                self._owns_soap_client = True

    def _criar_backend(self, *, http_client: httpx.Client | None, max_connections: int) -> Any:
        if self._usando_externo and SeiClientSync is not None:
            hooks = SeiHooks(on_retry=self._hook_retry, on_response=self._hook_response)
            return SeiClientSync(
                self.config.to_core_config(max_connections=max_connections),
                http_client=http_client,
                hooks=hooks,
            )

        logger.debug("Pacote externo 'sei-client-smtr' indisponível; usando FallbackSeiSync interno.")
        return FallbackSeiSync(
            url=self.config.base_url,
            usuario=self.config.usuario,
            senha=self.config.senha,
            orgao=str(self.config.orgao),
            unidade_id=self.config.id_unidade,
            timeout=float(self.config.timeout),
            verify_ssl=self.config.verify_ssl,
            max_connections=max_connections,
            max_download_bytes=MAX_DOCUMENT_BYTES,
            http_client=http_client,
            hooks=FallbackHooks(on_retry=self._hook_retry, on_response=self._hook_response),
        )

    def _hook_retry(self, method: str, endpoint: str, attempt: int, status: int | None, delay: float) -> None:
        with self._rest_metrics_lock:
            self._rest_retries += 1
            if status == HTTPStatus.GATEWAY_TIMEOUT:
                self._rest_erros_504 += 1
        logger.warning(
            "SEI retentativa %d em %s %s (status=%s, aguardando %.2fs)",
            attempt,
            method,
            endpoint,
            status if status is not None else "erro_transporte",
            delay,
        )

    def _hook_response(self, method: str, endpoint: str, status_code: int, elapsed_ms: float) -> None:
        with self._rest_metrics_lock:
            self._rest_total_chamadas += 1
            self._rest_tempo_total_ms += float(elapsed_ms)
            self._rest_por_status[int(status_code)] = self._rest_por_status.get(int(status_code), 0) + 1
        logger.debug("SEI %s %s -> HTTP %d (%.1f ms)", method, endpoint, status_code, elapsed_ms)

    @property
    def metricas_rest(self) -> dict[str, Any]:
        """Resumo thread-safe de latência e taxa de erros 504 observados na camada REST."""
        with self._rest_metrics_lock:
            total = self._rest_total_chamadas
            erros_504 = self._rest_por_status.get(504, 0)
            media_ms = (self._rest_tempo_total_ms / total) if total > 0 else 0.0
            taxa_504_pct = (erros_504 / total * 100.0) if total > 0 else 0.0
            return {
                "total_chamadas": total,
                "retries": self._rest_retries,
                "erros_504": erros_504,
                "taxa_erro_504_pct": round(taxa_504_pct, 2),
                "tempo_medio_s": round(media_ms / 1000.0, 3),
                "tempo_total_s": round(self._rest_tempo_total_ms / 1000.0, 2),
                "por_status": dict(sorted(self._rest_por_status.items())),
            }

    @property
    def metricas_soap(self) -> dict[str, Any] | None:
        """Resumo thread-safe de latência e volume na camada SOAP v5.0 (ou ``None`` se desativada)."""
        if self._soap is None or not hasattr(self._soap, "metricas_soap"):
            return None
        return self._soap.metricas_soap

    @property
    def metricas_cache(self) -> dict[str, Any]:
        """Resumo thread-safe de acertos e falhas dos caches em memória (templates REST e séries SOAP)."""
        with self._template_cache_lock:
            tpl_hits = self._template_cache_hits
            tpl_misses = self._template_cache_misses
            tpl_entries = len(self._template_cache)
        with self._modelo_serie_cache_lock:
            mod_hits = self._modelo_serie_cache_hits
            mod_misses = self._modelo_serie_cache_misses
            mod_entries = len(self._modelo_serie_cache)
        with self._documentos_cache_lock:
            doc_hits = self._documentos_cache_hits
            doc_misses = self._documentos_cache_misses
            doc_entries = len(self._documentos_cache)
        with self._soap_fallback_lock:
            soap_bypass_hits = self._soap_fault_bypass_hits
            soap_tipos_recusados = len(self._soap_tipos_processo_recusados)
        return {
            "template_documento": {"hits": tpl_hits, "misses": tpl_misses, "chaves": tpl_entries},
            "serie_modelo": {"hits": mod_hits, "misses": mod_misses, "chaves": mod_entries},
            "documentos_processo": {"hits": doc_hits, "misses": doc_misses, "chaves": doc_entries},
            "soap_fault_bypass": {"hits": soap_bypass_hits, "tipos_recusados": soap_tipos_recusados},
        }

    @property
    def token(self) -> str | None:
        """Token JWT ativo da sessão REST atual."""
        return self._sei.token

    @token.setter
    def token(self, value: str | None) -> None:
        """Permite injeção direta de token (usado em testes de expiração 401)."""
        self._sei._token = value
        self._sei._sessao = None

    @property
    def sigla_usuario(self) -> str | None:
        """Sigla do usuário autenticado na última sessão REST."""
        return self._sei.sessao.sigla if self._sei.sessao else None

    @property
    def nome_usuario(self) -> str | None:
        """Nome completo do usuário autenticado na última sessão REST."""
        return self._sei.sessao.nome if self._sei.sessao else None

    @property
    def http_client(self) -> httpx.Client:
        """Expõe o pool HTTP persistente compartilhado pela camada REST."""
        return self._sei.http_client

    @property
    def soap_client(self) -> SeiSoapClient | None:
        """Retorna o cliente SOAP v5.0 associado quando configurado."""
        return self._soap

    @property
    def soap_habilitado(self) -> bool:
        """Indica se a camada SOAP Nativa v5.0 está ativa nesta instância."""
        return self._soap is not None and self._soap.config.configurada

    def get_http_client(self) -> httpx.Client:
        """Retorna o pool ``httpx.Client`` subjacente da camada REST."""
        return self._sei.http_client

    def close(self) -> None:
        """Fecha os pools HTTP REST e SOAP pertencentes a esta instância."""
        self._sei.close()
        if self._soap is not None and self._owns_soap_client:
            self._soap.close()

    def __enter__(self) -> Self:
        """Suporta uso com gerenciador de contexto."""
        return self

    def __exit__(self, *args: object) -> None:
        """Garante liberação dos pools HTTP ao sair do contexto."""
        self.close()

    def _exigir_soap(self) -> SeiSoapClient:
        if self._soap is None or not self._soap.config.configurada:
            raise SeiSoapError(
                "Cliente SOAP v5.0 não configurado nesta instância. Defina SEI_SOAP_URL, "
                "SEI_SOAP_SISTEMA, SEI_SOAP_CHAVE e SEI_UNIDADE_ID ou informe soap_config."
            )
        return self._soap

    def _persistir_protocolo_documento_se_configurado(
        self,
        *,
        protocolo_documento_sei: str | None,
        processo_id: str | None = None,
        id_procedimento_sei: str | None = None,
        numero_processo_sei: str | None = None,
        db_url_override: str | None = None,
    ) -> int:
        target_db = (db_url_override or self._db_url or "").strip()
        proto = (protocolo_documento_sei or "").strip()
        if not target_db or not proto:
            return 0
        atualizadas = atualizar_protocolo_documento_por_sei(
            target_db,
            protocolo_documento_sei=proto,
            processo_id=processo_id,
            id_procedimento_sei=id_procedimento_sei,
            numero_processo_sei=numero_processo_sei,
        )
        if atualizadas:
            logger.debug(
                "protocolo_documento_sei=%s persistido em public.processos_administrativos (proc=%s).",
                proto,
                processo_id or id_procedimento_sei or numero_processo_sei,
            )
        return atualizadas

    # ------------------------------------------------------------------
    # Operações REST (mod-wssei) — 100% retrocompatíveis
    # ------------------------------------------------------------------

    def autenticar(
        self,
        usuario: str | None = None,
        senha: str | None = None,
        orgao: int | None = None,
    ) -> str:
        """Autentica via ``POST /autenticar`` e retorna o token JWT."""
        sessao = self._sei.autenticar(usuario=usuario, senha=senha, orgao=orgao)
        return str(sessao.token)

    def executar_requisicao(
        self,
        metodo: str,
        endpoint: str,
        params: dict[str, Any] | None = None,
        json_data: dict[str, Any] | None = None,
        timeout: int | float | None = None,
    ) -> httpx.Response:
        """Delega uma requisição autenticada ao backend REST ativo."""
        metodo_up = metodo.upper()
        return self._sei._executar_http_com_reauth(
            metodo_up,
            endpoint,
            params=params,
            json_data=json_data,
            timeout=float(timeout) if timeout is not None else None,
            operacao=f"{metodo_up} {endpoint}",
        )

    def listar_pagina_caixa_com_total(
        self,
        apenas_meus: bool = False,
        usuario_id: int | str | None = None,
        limit: int = 100,
        start: int = 0,
    ) -> tuple[list[dict[str, Any]], int]:
        """Lista uma página da caixa da unidade retornando ``(processos, total_itens)``."""
        pagina = self._sei.listar_processos_pagina(
            limit=limit,
            start=start,
            apenas_meus=apenas_meus,
            usuario=usuario_id,
        )
        return [_processo_para_dict(proc) for proc in pagina.itens], int(pagina.total_itens)

    def listar_processos_caixa(
        self,
        apenas_meus: bool = False,
        usuario_id: int | str | None = None,
        limit: int = 100,
        start: int = 0,
    ) -> list[dict[str, Any]]:
        """Lista processos de uma única página da caixa da unidade."""
        processos, _ = self.listar_pagina_caixa_com_total(
            apenas_meus=apenas_meus,
            usuario_id=usuario_id,
            limit=limit,
            start=start,
        )
        return processos

    def iterar_paginas_caixa(
        self,
        apenas_meus: bool = False,
        usuario_id: int | str | None = None,
        limit: int = 100,
        start: int = 0,
        max_paginas: int = 500,
    ) -> Iterator[list[dict[str, Any]]]:
        """Itera páginas deduplicadas da caixa até esgotar ou atingir ``max_paginas``."""
        for pagina in self._sei.iterar_paginas_processos(
            limit=limit,
            start=start,
            max_paginas=max_paginas,
            apenas_meus=apenas_meus,
            usuario=usuario_id,
        ):
            yield [_processo_para_dict(proc) for proc in pagina.itens]

    def consultar_processo_completo(self, protocolo_ou_id: str) -> dict[str, Any]:
        """Consulta detalhes completos de um processo via REST ``mod-wssei``."""
        chave = str(protocolo_ou_id).strip()
        if chave.isdigit():
            proc = self._sei.consultar_processo_por_id(chave)
        else:
            proc = self._sei.consultar_processo_completo(chave)
        return dict(proc.raw)

    def listar_documentos_processo(
        self,
        id_procedimento: int | str,
        *,
        persistir_db_url: str | None = None,
        processo_id: str | None = None,
        usar_cache_intra_run: bool = False,
    ) -> list[dict[str, Any]]:
        """Lista todos os documentos de um processo via REST e persiste ``protocolo_documento_sei`` quando habilitado.

        Quando ``usar_cache_intra_run=True``, reaproveita o snapshot de documentos já coletado
        nesta mesma execução do flow (ex.: recém-baixado na Etapa 1), evitando repetir
        ``GET /documento/listar/{id}`` segundos depois.

        :param id_procedimento: ID numérico do procedimento no SEI.
        :param persistir_db_url: URL opcional do PostgreSQL para gravar ``protocolo_documento_sei``.
        :param processo_id: UUID opcional em ``public.processos_administrativos``.
        :param usar_cache_intra_run: Se ``True``, usa snapshot em memória quando disponível.
        :returns: Lista de dicionários de documentos do processo.
        """
        id_proc_str = str(id_procedimento).strip()
        if usar_cache_intra_run and id_proc_str:
            with self._documentos_cache_lock:
                cached_docs = self._documentos_cache.get(id_proc_str)
                if cached_docs is not None:
                    self._documentos_cache_hits += 1
                    return [dict(d) for d in cached_docs]

        pagina = self._sei.listar_documentos_todos(id_procedimento)
        docs = [_documento_para_dict(doc) for doc in pagina.itens]
        if id_proc_str:
            with self._documentos_cache_lock:
                self._documentos_cache[id_proc_str] = [dict(d) for d in docs]
                if usar_cache_intra_run:
                    self._documentos_cache_misses += 1
        if id_proc_str and id_proc_str not in self._datas_autuacao_cache:
            dt_doc = extrair_data_documentos(docs)
            if dt_doc:
                self._datas_autuacao_cache[id_proc_str] = dt_doc
        proto_principal = _extrair_protocolo_documento_principal(docs)
        if proto_principal:
            self._persistir_protocolo_documento_se_configurado(
                protocolo_documento_sei=proto_principal,
                processo_id=processo_id,
                id_procedimento_sei=id_proc_str,
                db_url_override=persistir_db_url,
            )
        return docs

    def obter_data_autuacao_em_cache(self, id_procedimento: int | str) -> str | None:
        """Retorna data de autuação já inferida/consultada em cache para ``id_procedimento``."""
        return self._datas_autuacao_cache.get(str(id_procedimento).strip())

    def consultar_data_autuacao_processo(  # noqa: PLR0912
        self,
        id_procedimento: int | str,
        *,
        numero_processo_sei: str | None = None,
    ) -> str | None:
        """Resolve a data de autuação (``YYYY-MM-DD``) via SOAP, ``GET /atividade/listar`` ou documentos.

        Contorna a ausência de ``dataGeracao`` em ``GET /processo/listar`` do ``mod-wssei`` de forma
        100% somente leitura e com cache por ``id_procedimento``.
        """
        id_proc_str = str(id_procedimento).strip()
        if not id_proc_str:
            return None
        if id_proc_str in self._datas_autuacao_cache:
            return self._datas_autuacao_cache[id_proc_str]

        data_iso: str | None = None
        if self.soap_habilitado and numero_processo_sei:
            try:
                proc_soap = self.consultar_procedimento_soap(numero_processo_sei)
                dt_soap = _parse_data_sei_texto(proc_soap.data_autuacao)
                if dt_soap is not None:
                    data_iso = dt_soap.isoformat()
            except Exception as exc:
                logger.debug("SOAP consultarProcedimento indisponível para data de %s: %s", id_proc_str, exc)

        if data_iso is None:
            try:
                atividades = (
                    self._sei.listar_atividades_processo(id_proc_str, limit=20, start=0)
                    if hasattr(self._sei, "listar_atividades_processo")
                    else (
                        self.executar_requisicao(
                            "GET",
                            "/atividade/listar",
                            params={"procedimento": id_proc_str, "limit": 20, "start": 0},
                        ).json().get("data")
                        or []
                    )
                )
                datas_ativ: list[date] = []
                for item in atividades:
                    if not isinstance(item, dict):
                        continue
                    attrs = item.get("atributos") if isinstance(item.get("atributos"), dict) else {}
                    dt = _parse_data_sei_texto(attrs.get("data") or item.get("data"))
                    if dt is not None:
                        datas_ativ.append(dt)
                if datas_ativ:
                    data_iso = min(datas_ativ).isoformat()
            except Exception as exc:
                logger.debug("Fallback /atividade/listar falhou para data de %s: %s", id_proc_str, exc)

        if data_iso is None:
            try:
                docs = self.listar_documentos_processo(id_proc_str)
                data_iso = extrair_data_documentos(docs)
            except Exception as exc:
                logger.debug("Fallback /documento/listar falhou para data de %s: %s", id_proc_str, exc)

        self._datas_autuacao_cache[id_proc_str] = data_iso
        return data_iso

    def resolver_protocolo_documento_sei(
        self,
        id_procedimento: int | str,
        *,
        processo_id: str | None = None,
        persistir_db_url: str | None = None,
    ) -> str | None:
        """Resolve e persiste ``protocolo_documento_sei`` via REST sem baixar o binário PDF.

        :param id_procedimento: ID numérico do procedimento no SEI.
        :param processo_id: UUID opcional em ``public.processos_administrativos``.
        :param persistir_db_url: URL opcional do PostgreSQL (usa ``self._db_url`` se omitida).
        :returns: Protocolo formatado do documento principal ou ``None``.
        """
        docs = self.listar_documentos_processo(
            id_procedimento,
            persistir_db_url=persistir_db_url,
            processo_id=processo_id,
        )
        return _extrair_protocolo_documento_principal(docs)

    def baixar_documento(
        self,
        id_documento: int | str,
        max_bytes: int = MAX_DOCUMENT_BYTES,
        timeout: int | float | None = None,
    ) -> bytes:
        """Baixa anexo em streaming protegido por semáforo conservador de concorrência REST."""
        with self._rest_download_semaphore:
            conteudo_doc = self._sei.baixar_documento(
                id_documento,
                max_bytes=max_bytes,
                timeout=float(timeout) if timeout is not None else None,
            )
        if not conteudo_doc.is_pdf:
            logger.warning(
                "Anexo %s baixado (%d bytes) nao inicia com magic bytes %%PDF-.",
                id_documento,
                len(conteudo_doc.conteudo),
            )
        return bytes(conteudo_doc.conteudo)

    def baixar_anexo_seguro(self, id_documento: str, id_procedimento: int | str) -> tuple[str, bytes | None]:
        """Baixa anexo individual registrando aviso sem interromper os demais anexos."""
        try:
            return id_documento, self.baixar_documento(id_documento)
        except Exception as exc:
            logger.warning(
                "Falha ao baixar anexo %s do processo %s: %s",
                id_documento,
                id_procedimento,
                exc,
            )
            return id_documento, None

    def obter_pdf_recurso_com_metadados(
        self,
        id_procedimento: int | str,
        *,
        persistir_db_url: str | None = None,
        processo_id: str | None = None,
    ) -> tuple[str, str | None, bytes]:
        """Localiza anexos recursais e retorna ``(ids_csv, protocolo_documento_sei, pdf_bytes)``."""
        documentos = self.listar_documentos_processo(
            id_procedimento,
            persistir_db_url=persistir_db_url,
            processo_id=processo_id,
        )
        candidatos = _selecionar_documentos_recurso(documentos)

        if not candidatos:
            raise FileNotFoundError(f"Nenhum documento anexado localizado para o processo {id_procedimento}.")

        proto_por_id = {
            str(d["id_documento_sei"]): str(d.get("protocolo_formatado") or "").strip() or None
            for d in candidatos
        }

        if len(candidatos) == 1:
            id_doc = str(candidatos[0]["id_documento_sei"])
            pdf_bytes = self.baixar_documento(id_doc)
            proto_unico = proto_por_id.get(id_doc)
            if proto_unico:
                self._persistir_protocolo_documento_se_configurado(
                    protocolo_documento_sei=proto_unico,
                    processo_id=processo_id,
                    id_procedimento_sei=str(id_procedimento).strip(),
                    db_url_override=persistir_db_url,
                )
            return id_doc, proto_unico, pdf_bytes

        # Múltiplos anexos: respeita o semáforo conservador REST (padrão max_downloads_sei=2).
        logger.info(
            "Processo %s possui %d anexos. Consolidando em fluxo unico em RAM...",
            id_procedimento,
            len(candidatos),
        )
        ids_candidatos = [str(d["id_documento_sei"]) for d in candidatos]
        max_workers = max(1, min(self._max_downloads_sei, len(ids_candidatos)))
        with ThreadPoolExecutor(max_workers=max_workers) as executor:
            anexos_baixados = list(
                executor.map(lambda id_d: self.baixar_anexo_seguro(id_d, id_procedimento), ids_candidatos)
            )

        ids_docs_baixados: list[str] = []
        with FITZ_LOCK:
            doc_consolidado = fitz.open()
            try:
                for id_d, conteudo in anexos_baixados:
                    if conteudo is None:
                        continue
                    try:
                        doc_parte = fitz.open(stream=conteudo, filetype="pdf")
                        try:
                            doc_consolidado.insert_pdf(doc_parte)
                        finally:
                            doc_parte.close()
                        ids_docs_baixados.append(id_d)
                    except Exception as exc:
                        logger.warning(
                            "Falha ao unir anexo %s do processo %s: %s",
                            id_d,
                            id_procedimento,
                            exc,
                        )

                if len(doc_consolidado) == 0:
                    raise RuntimeError(f"Nenhum PDF valido pode ser baixado para o processo {id_procedimento}.")

                pdf_bytes = doc_consolidado.tobytes(garbage=4, deflate=True)
            finally:
                doc_consolidado.close()

        proto_principal = next(
            (proto_por_id.get(id_d) for id_d in ids_docs_baixados if proto_por_id.get(id_d)),
            None,
        )
        if proto_principal:
            self._persistir_protocolo_documento_se_configurado(
                protocolo_documento_sei=proto_principal,
                processo_id=processo_id,
                id_procedimento_sei=str(id_procedimento).strip(),
                db_url_override=persistir_db_url,
            )
        return ",".join(ids_docs_baixados), proto_principal, pdf_bytes

    def obter_pdf_recurso_processo(self, id_procedimento: int | str) -> tuple[str, bytes]:
        """Localiza anexos recursais e retorna ``(ids_csv, pdf_bytes)`` em RAM."""
        ids_csv, _, pdf_bytes = self.obter_pdf_recurso_com_metadados(id_procedimento)
        return ids_csv, pdf_bytes

    def consultar_template_documento(
        self,
        id_procedimento: int | str,
        id_serie: int | str,
        *,
        nivel_acesso: str = NIVEL_ACESSO_PARECER_PADRAO,
        usar_cache: bool = True,
    ) -> FallbackTemplateDocumento:
        """Consulta interessados e níveis de acesso permitidos via ``GET /documento/tipo/template``.

        Quando ``usar_cache=True``, cacheia em memória (thread-safe) as regras estáticas do template
        por ``(id_serie, nivel_acesso)`` sem reter ``interessados`` específicos de um processo anterior,
        evitando vazamento de interessados entre processos e eliminando chamadas REST redundantes em lote.
        """
        serie_str = str(id_serie).strip()
        nivel_raw = str(nivel_acesso or NIVEL_ACESSO_PARECER_PADRAO).strip().lower()
        nivel_norm = _NIVEL_ACESSO_NOME.get(nivel_raw, nivel_raw)
        chave_cache = (serie_str, nivel_norm)

        if usar_cache:
            with self._template_cache_lock:
                cached = self._template_cache.get(chave_cache)
                if cached is not None:
                    self._template_cache_hits += 1
                    return cached

        if hasattr(self._sei, "consultar_template_documento"):
            template = self._sei.consultar_template_documento(id_procedimento, serie_str)
        else:
            resp = self.executar_requisicao(
                "GET",
                "/documento/tipo/template",
                params={"id": serie_str, "procedimento": str(id_procedimento).strip()},
            )
            if resp.status_code != HTTPStatus.OK:
                raise RuntimeError(f"Falha ao consultar template do documento ({resp.status_code}): {resp.text}")
            payload = resp.json()
            if not isinstance(payload, dict) or not payload.get("sucesso"):
                raise RuntimeError(f"Erro ao consultar template do documento: {payload}")
            template = _parse_template_documento(payload.get("data"))

        if usar_cache:
            # Remove interessados específicos do processo consultado antes de guardar no cache da série
            template_compartilhavel = FallbackTemplateDocumento(
                interessados=(),
                permite_interessados=template.permite_interessados,
                niveis_permitidos=dict(template.niveis_permitidos) if template.niveis_permitidos is not None else None,
                obrigatoriedade_hipotese_legal=template.obrigatoriedade_hipotese_legal,
            )
            with self._template_cache_lock:
                self._template_cache[chave_cache] = template_compartilhavel
                self._template_cache_misses += 1

        return template

    def resolver_serie_modelo_favorito(
        self,
        protocolo_modelo: str,
        *,
        series_catalogo: list[SerieDocumentoSEI] | None = None,
    ) -> SerieDocumentoSEI | None:
        """Descobre a série real (ex.: ``Parecer 191`` vs ``Despacho 5``) de um Favorito via SOAP com cache.

        Usa ``consultarDocumento`` sem persistir o protocolo do Favorito em ``processos_administrativos``.
        Retorna ``None`` se o SOAP não estiver ativo ou se o modelo não puder ser consultado.
        """
        proto = str(protocolo_modelo or "").strip()
        if not proto:
            return None

        with self._modelo_serie_cache_lock:
            if proto in self._modelo_serie_cache:
                self._modelo_serie_cache_hits += 1
                return self._modelo_serie_cache[proto]

        if not self.soap_habilitado:
            return None

        try:
            doc = self._exigir_soap().consultar_documento(proto, retornar_assinaturas=False)
        except SeiSoapFault as exc:
            logger.warning("SOAP consultarDocumento falhou ao descobrir série do modelo %s: %s", proto, exc.texto[:180])
            with self._modelo_serie_cache_lock:
                self._modelo_serie_cache_misses += 1
                self._modelo_serie_cache[proto] = None
            return None
        except Exception as exc:
            logger.warning("Erro transitório ao consultar série SOAP do modelo %s: %s", proto, exc)
            return None

        serie_id = str(doc.serie_id or "").strip()
        serie_nome = str(doc.serie_nome or "").strip()
        if series_catalogo:
            if serie_id and not serie_nome:
                match_id = next((s for s in series_catalogo if s.id_serie == serie_id), None)
                if match_id is not None:
                    serie_nome = match_id.nome
            elif serie_nome and not serie_id:
                alvo = serie_nome.casefold()
                match_nome = next((s for s in series_catalogo if s.nome.strip().casefold() == alvo), None)
                if match_nome is not None:
                    serie_id = match_nome.id_serie
                    serie_nome = match_nome.nome

        resolvida = SerieDocumentoSEI(id_serie=serie_id, nome=serie_nome) if serie_id else None
        with self._modelo_serie_cache_lock:
            self._modelo_serie_cache_misses += 1
            self._modelo_serie_cache[proto] = resolvida
        return resolvida

    def criar_documento_interno_com_modelo(  # noqa: PLR0913
        self,
        id_procedimento: int | str,
        id_serie: int | str,
        protocolo_modelo: str | None = None,
        *,
        interessados: tuple[str, ...] | list[str] = (),
        nivel_acesso: str = NIVEL_ACESSO_PARECER_PADRAO,
        id_hipotese_legal: str = HIPOTESE_LEGAL_PARECER_PADRAO,
        descricao: str = "",
    ) -> DocumentoCriadoSEI:
        """Cria documento interno via REST ``POST /documento/{id}/interno/criar`` (sequencial e sem retry).

        :param id_procedimento: ID numérico do procedimento no SEI.
        :param id_serie: ID da série documental (ex.: Parecer).
        :param protocolo_modelo: Protocolo formatado do Favorito/Modelo a clonar (ex.: ``"0304913"``).
        :param interessados: IDs de contato interessados a vincular.
        :param nivel_acesso: ``"0"``/``"publico"`` ou ``"1"``/``"restrito"``.
        :param id_hipotese_legal: ID da hipótese legal SEI (obrigatório para ``restrito``, padrão ``"4"``).
        :param descricao: Descrição opcional do documento.
        :returns: ``DocumentoCriadoSEI`` com ``via="rest_modelo"``.
        """
        with self._rest_write_lock:
            if hasattr(self._sei, "criar_documento_interno_com_modelo"):
                res = self._sei.criar_documento_interno_com_modelo(
                    id_procedimento,
                    id_serie,
                    protocolo_modelo,
                    interessados=interessados,
                    nivel_acesso=nivel_acesso,
                    id_hipotese_legal=id_hipotese_legal,
                    descricao=descricao,
                )
                return DocumentoCriadoSEI(
                    id_documento=str(res["id_documento"]),
                    protocolo_formatado=str(res.get("protocolo_formatado") or ""),
                    via="rest_modelo",
                )

            # Caminho defensivo caso o pacote externo sei-client-smtr não exponha o método:
            # executa POST único SEM retry automático em timeout/5xx.
            chave_nivel = str(nivel_acesso).strip().lower()
            if chave_nivel not in NIVEL_ACESSO_REST:
                raise ValueError(f"Nível de acesso {nivel_acesso!r} não suportado para parecer REST.")
            nivel_wssei = NIVEL_ACESSO_REST[chave_nivel]
            hipotese_wssei = str(id_hipotese_legal or "").strip() if nivel_wssei == "1" else ""
            proc_str = str(id_procedimento).strip()
            form_data = {
                "idSerie": str(id_serie).strip(),
                "numero": "",
                "descricao": descricao.strip(),
                "dataElaboracao": "",
                "nivelAcesso": nivel_wssei,
                "idHipoteseLegal": hipotese_wssei,
                "grauSigilo": "",
                "idUnidadeGeradoraProtocolo": "",
                "assuntos": "",
                "interessados": ",".join(str(i).strip() for i in interessados if str(i).strip()),
                "remetente": "",
                "destinatarios": "",
                "observacao": "",
                "idTextoPadraoInterno": "",
                "idTipoConferencia": "",
                "protocoloDocumentoModelo": (protocolo_modelo or "").strip(),
            }
            if not self.token:
                self.autenticar()
            headers = {"token": str(self.token), "unidade": self.config.id_unidade}
            url = f"{self.base_url}/documento/{proc_str}/interno/criar"
            resp = self.http_client.post(url, headers=headers, data=form_data)
            if resp.status_code in (HTTPStatus.UNAUTHORIZED, HTTPStatus.FORBIDDEN):
                self.autenticar()
                headers["token"] = str(self.token)
                resp = self.http_client.post(url, headers=headers, data=form_data)
            if resp.status_code != HTTPStatus.OK:
                raise RuntimeError(f"Falha ao criar documento interno ({resp.status_code}): {resp.text}")
            payload = resp.json()
            if not isinstance(payload, dict) or not payload.get("sucesso"):
                raise RuntimeError(f"Erro ao criar documento interno no SEI: {payload}")
            dados = payload.get("data") if isinstance(payload.get("data"), dict) else {}
            id_doc = str(dados.get("idDocumento") or "").strip()
            if not id_doc:
                raise RuntimeError(f"O SEI não retornou idDocumento para o processo {proc_str}.")
            return DocumentoCriadoSEI(
                id_documento=id_doc,
                protocolo_formatado=_unescape(dados.get("protocoloDocumentoFormatado")),
                via="rest_modelo",
            )

    # ------------------------------------------------------------------
    # Operações SOAP Nativo SEI v5.0 (Leitura idempotente e Escrita segura)
    # ------------------------------------------------------------------

    @staticmethod
    def _extrair_sigla_usuario_rest(raw_sigla: Any) -> str:
        bruto = _unescape(raw_sigla)
        m = _RE_SIGLA_PARENTESES.search(bruto)
        return m.group(1).strip() if m else bruto

    def _carregar_snapshot_processo_rest(
        self,
        protocolo: str,
        id_procedimento: str | None = None,
    ) -> tuple[ProcedimentoSoapSEI, list[AndamentoMarcadorSEI]]:
        id_proc = str(id_procedimento or "").strip()
        if not id_proc:
            d1 = self.executar_requisicao(
                "GET",
                "/processo/consultar",
                params={"protocoloFormatado": protocolo.strip()},
            ).json().get("data") or {}
            id_proc = str(d1.get("IdProcedimento") or "").strip()
        if not id_proc:
            proc_vazio = ProcedimentoSoapSEI(
                id_procedimento="",
                protocolo=protocolo.strip(),
                nivel_acesso="publico",
                aberto_na_unidade=False,
            )
            return proc_vazio, []

        itens = (
            self._sei.listar_processo_por_id(id_proc)
            if hasattr(self._sei, "listar_processo_por_id")
            else []
        )
        encontrado = next(
            (p for p in itens if p.id_procedimento == id_proc or p.protocolo == protocolo.strip()),
            itens[0] if len(itens) == 1 else None,
        )
        if encontrado is None:
            proc_fora = ProcedimentoSoapSEI(
                id_procedimento=id_proc,
                protocolo=protocolo.strip(),
                nivel_acesso="publico",
                aberto_na_unidade=False,
            )
            return proc_fora, []

        raw = encontrado.raw if isinstance(encontrado.raw, dict) else {}
        att = raw.get("atributos") if isinstance(raw.get("atributos"), dict) else {}
        status = att.get("status") if isinstance(att.get("status"), dict) else {}
        nivel_cod = str(status.get("nivelAcessoGlobal") or "").strip()
        if not nivel_cod:
            if str(status.get("documentoSigiloso") or "").strip().upper() == "S":
                nivel_cod = "2"
            elif str(status.get("documentoRestrito") or "").strip().upper() == "S":
                nivel_cod = "1"
            else:
                nivel_cod = "0"
        nivel_nome = _NIVEL_ACESSO_GLOBAL_MAP.get(nivel_cod, "publico")

        atrib_id: str | None = None
        atrib_sigla: str | None = None
        atrib_nome: str | None = None
        ua = att.get("usuarioAtribuido") if isinstance(att.get("usuarioAtribuido"), dict) else {}
        if ua:
            atrib_id = str(ua.get("idUsuario") or "").strip() or None
            atrib_sigla = _unescape(ua.get("sigla")) or None
            atrib_nome = _unescape(ua.get("nome")) or None
        elif encontrado.atribuido_unidade_atual is not None:
            atrib_id = encontrado.atribuido_unidade_atual.id_usuario
            atrib_sigla = encontrado.atribuido_unidade_atual.sigla or encontrado.atribuido_unidade_atual.nome
            atrib_nome = encontrado.atribuido_unidade_atual.nome

        andamentos: list[AndamentoMarcadorSEI] = []
        marc_list = att.get("marcador") if isinstance(att.get("marcador"), list) else []
        for m in marc_list:
            if not isinstance(m, dict):
                continue
            mid = str(m.get("idMarcador") or m.get("id") or "").strip()
            mnome = _unescape(m.get("nome"))
            if mid or mnome:
                andamentos.append(
                    AndamentoMarcadorSEI(
                        id_andamento_marcador="",
                        id_marcador=mid,
                        nome_marcador=mnome,
                        texto=_unescape(m.get("texto")),
                        ativo=True,
                    )
                )

        proc_soap = ProcedimentoSoapSEI(
            id_procedimento=encontrado.id_procedimento or id_proc,
            protocolo=encontrado.protocolo or protocolo.strip(),
            especificacao=_unescape(att.get("descricao")),
            data_autuacao=self._datas_autuacao_cache.get(id_proc) or (encontrado.data_autuacao or ""),
            nivel_acesso=nivel_nome,
            aberto_na_unidade=True,
            atribuido_id=atrib_id,
            atribuido_sigla=atrib_sigla,
            atribuido_nome=atrib_nome,
        )
        self._rest_proc_snapshot_cache[protocolo.strip()] = (proc_soap, andamentos)
        return proc_soap, andamentos

    def listar_usuarios_unidade(
        self,
        id_usuario: str = "",
        *,
        logins_adicionais: Iterable[str] | None = None,
    ) -> list[UsuarioUnidadeSEI]:
        """Lista usuários ativos da unidade via SOAP ``listarUsuarios`` (ou fallback REST somente leitura)."""
        if self.soap_habilitado or not self._permitir_fallback_rest_leitura:
            return self._exigir_soap().listar_usuarios(id_usuario=id_usuario)

        brutos = (
            self._sei.listar_usuarios_unidade_rest()
            if hasattr(self._sei, "listar_usuarios_unidade_rest")
            else []
        )
        por_sigla: dict[str, UsuarioUnidadeSEI] = {}
        for item in brutos:
            uid = str(item.get("id_usuario") or item.get("idUsuario") or item.get("id") or "").strip()
            sigla = _unescape(item.get("sigla"))
            nome = _unescape(item.get("nome"))
            if uid and sigla:
                por_sigla[sigla.lower()] = UsuarioUnidadeSEI(id_usuario=uid, sigla=sigla, nome=nome)

        # Inclui usuário autenticado da sessão caso /usuario/listar?unidade= o omita (perfil admin/gestor)
        sess = getattr(self._sei, "sessao", None)
        if sess is not None and getattr(sess, "id_usuario", "") and getattr(sess, "sigla", None):
            sigla_s = str(sess.sigla).strip()
            por_sigla.setdefault(
                sigla_s.lower(),
                UsuarioUnidadeSEI(
                    id_usuario=str(sess.id_usuario).strip(),
                    sigla=sigla_s,
                    nome=str(getattr(sess, "nome", "") or "").strip(),
                ),
            )

        # Complementa logins ativos cadastrados em public.papeis ausentes em /usuario/listar?unidade=
        for login_raw in logins_adicionais or ():
            chave = str(login_raw or "").strip().lower()
            if not chave or chave in por_sigla:
                continue
            if not hasattr(self._sei, "pesquisar_usuario_rest"):
                continue
            try:
                achados = self._sei.pesquisar_usuario_rest(chave, limit=20)
            except Exception as exc:
                logger.warning("Fallback /usuario/pesquisar falhou para login=%s: %s", chave, exc)
                continue
            for cand in achados:
                uid = str(cand.get("id_usuario") or cand.get("idUsuario") or cand.get("id") or "").strip()
                sigla_extraida = self._extrair_sigla_usuario_rest(cand.get("sigla"))
                nome = _unescape(cand.get("nome"))
                if uid and sigla_extraida.lower() == chave:
                    por_sigla[chave] = UsuarioUnidadeSEI(id_usuario=uid, sigla=sigla_extraida, nome=nome)
                    break

        resultado = sorted(por_sigla.values(), key=lambda u: (u.nome.lower(), u.sigla.lower()))
        if id_usuario:
            return [u for u in resultado if u.id_usuario == str(id_usuario).strip()]
        return resultado

    def listar_marcadores_unidade(self) -> list[MarcadorUnidadeSEI]:
        """Lista marcadores da unidade via SOAP ``listarMarcadoresUnidade`` (ou fallback REST somente leitura)."""
        if self.soap_habilitado or not self._permitir_fallback_rest_leitura:
            return self._exigir_soap().listar_marcadores_unidade()

        brutos = (
            self._sei.listar_marcadores_unidade_rest()
            if hasattr(self._sei, "listar_marcadores_unidade_rest")
            else []
        )
        marcadores: list[MarcadorUnidadeSEI] = []
        for item in brutos:
            mid = str(item.get("id") or item.get("idMarcador") or "").strip()
            nome = _unescape(item.get("nome"))
            if not mid or not nome:
                continue
            ativo = str(item.get("ativo", "S")).strip().upper() != "N"
            marcadores.append(
                MarcadorUnidadeSEI(
                    id_marcador=mid,
                    nome=nome,
                    ativo=ativo,
                )
            )
        return marcadores

    def listar_series_documento(self, id_tipo_procedimento: str = "") -> list[SerieDocumentoSEI]:
        """Lista tipos documentais (séries) via SOAP ``listarSeries`` (ou fallback REST somente leitura)."""
        if self.soap_habilitado or not self._permitir_fallback_rest_leitura:
            return self._exigir_soap().listar_series(id_tipo_procedimento=id_tipo_procedimento)

        por_id: dict[str, SerieDocumentoSEI] = {}
        if hasattr(self._sei, "pesquisar_series_documento_rest"):
            for termo in ("Parecer", "Despacho"):
                for item in self._sei.pesquisar_series_documento_rest(termo):
                    sid = str(item.get("id") or item.get("idSerie") or "").strip()
                    nome = _unescape(item.get("nome"))
                    if sid and nome:
                        por_id.setdefault(sid, SerieDocumentoSEI(id_serie=sid, nome=nome))
        return list(por_id.values())

    def consultar_procedimento_soap(
        self,
        protocolo: str,
        *,
        id_procedimento: str | None = None,
    ) -> ProcedimentoSoapSEI:
        """Consulta metadados, nível de acesso e atribuição atual via SOAP (ou fallback REST somente leitura)."""
        if self.soap_habilitado or not self._permitir_fallback_rest_leitura:
            proc_soap = self._exigir_soap().consultar_procedimento(protocolo)
        else:
            proc_soap, _ = self._carregar_snapshot_processo_rest(protocolo, id_procedimento=id_procedimento)
        tipo_id = (proc_soap.tipo_procedimento_id or "").strip()
        tipo_nome = (proc_soap.tipo_procedimento_nome or "").strip()
        if tipo_id or tipo_nome:
            chave_proto = protocolo.strip()
            with self._soap_fallback_lock:
                self._tipo_procedimento_por_protocolo[chave_proto] = (tipo_id, tipo_nome)
                if proc_soap.protocolo and proc_soap.protocolo.strip() != chave_proto:
                    self._tipo_procedimento_por_protocolo[proc_soap.protocolo.strip()] = (tipo_id, tipo_nome)
        return proc_soap

    def consultar_documento_soap(
        self,
        protocolo_documento: str,
        *,
        retornar_assinaturas: bool = True,
        persistir_db_url: str | None = None,
        processo_id: str | None = None,
    ) -> DocumentoSoapSEI:
        """Consulta documento via SOAP e persiste ``protocolo_documento_sei`` quando habilitado."""
        doc = self._exigir_soap().consultar_documento(
            protocolo_documento,
            retornar_assinaturas=retornar_assinaturas,
        )
        if doc.protocolo_formatado:
            self._persistir_protocolo_documento_se_configurado(
                protocolo_documento_sei=doc.protocolo_formatado,
                processo_id=processo_id,
                id_procedimento_sei=doc.id_procedimento or None,
                numero_processo_sei=doc.protocolo_procedimento or None,
                db_url_override=persistir_db_url,
            )
        return doc

    def listar_andamentos_marcadores(
        self,
        protocolo: str,
        marcadores: list[str] | None = None,
        *,
        id_procedimento: str | None = None,
    ) -> list[AndamentoMarcadorSEI]:
        """Consulta histórico de marcadores do processo via SOAP (ou fallback REST somente leitura)."""
        if self.soap_habilitado or not self._permitir_fallback_rest_leitura:
            return self._exigir_soap().listar_andamentos_marcadores(protocolo, marcadores=marcadores)

        chave = protocolo.strip()
        if chave in self._rest_proc_snapshot_cache:
            _, andamentos = self._rest_proc_snapshot_cache[chave]
            return list(andamentos)
        _, andamentos = self._carregar_snapshot_processo_rest(protocolo, id_procedimento=id_procedimento)
        return list(andamentos)

    def _atribuir_processo_via_rest(self, protocolo: str, id_usuario: str) -> bool:
        """Executa atribuição sequencial via REST ``POST /processo/atribuir`` sem retry automático."""
        with self._rest_write_lock:
            if hasattr(self._sei, "atribuir_processo_rest"):
                return bool(self._sei.atribuir_processo_rest(protocolo, id_usuario))
            if not self.token:
                self.autenticar()
            headers = {"token": str(self.token), "unidade": self.config.id_unidade}
            url = f"{self.base_url}/processo/atribuir"
            data = {"numeroProcesso": protocolo.strip(), "usuario": str(id_usuario).strip()}
            resp = self.http_client.post(url, headers=headers, data=data)
            if resp.status_code in (HTTPStatus.UNAUTHORIZED, HTTPStatus.FORBIDDEN):
                self.autenticar()
                headers["token"] = str(self.token)
                resp = self.http_client.post(url, headers=headers, data=data)
            if resp.status_code != HTTPStatus.OK:
                raise RuntimeError(f"Falha ao atribuir processo via REST ({resp.status_code}): {resp.text}")
            payload = resp.json()
            if not isinstance(payload, dict) or not payload.get("sucesso"):
                raise RuntimeError(f"Erro ao atribuir processo via REST: {payload}")
            return True

    def _marcar_processo_via_rest(self, id_procedimento: str, id_marcador: str, texto: str = "") -> bool:
        """Executa marcação sequencial via REST ``POST /marcador/processo/{id}/marcar`` sem retry."""
        with self._rest_write_lock:
            if hasattr(self._sei, "marcar_processo_rest"):
                return bool(self._sei.marcar_processo_rest(id_procedimento, id_marcador, texto=texto))
            if not self.token:
                self.autenticar()
            headers = {"token": str(self.token), "unidade": self.config.id_unidade}
            url = f"{self.base_url}/marcador/processo/{id_procedimento.strip()}/marcar"
            texto_limpo = (
                unicodedata.normalize("NFKD", str(texto or "").strip())
                .encode("ascii", "ignore")
                .decode("ascii")
                .strip()
            )
            data = {"marcador": str(id_marcador).strip(), "texto": texto_limpo}
            resp = self.http_client.post(url, headers=headers, data=data)
            if resp.status_code in (HTTPStatus.UNAUTHORIZED, HTTPStatus.FORBIDDEN):
                self.autenticar()
                headers["token"] = str(self.token)
                resp = self.http_client.post(url, headers=headers, data=data)
            if resp.status_code != HTTPStatus.OK:
                raise RuntimeError(f"Falha ao marcar processo via REST ({resp.status_code}): {resp.text}")
            payload = resp.json()
            if not isinstance(payload, dict) or not payload.get("sucesso"):
                raise RuntimeError(f"Erro ao marcar processo via REST: {payload}")
            return True

    @staticmethod
    def _eh_recusa_soap_com_fallback_rest(exc: SeiSoapFault) -> bool:
        """Identifica SOAP Fault de configuração/acesso ou recusa por tipo de processo elegível ao REST."""
        if exc.categoria in ("configuracao", "acesso"):
            return True
        texto_low = (exc.texto or "").lower()
        return (exc.tipo_excecao or "").upper() == "INFRA_VALIDACAO" and "tipo de processo" in texto_low

    def _chaves_tipo_processo_protocolo(
        self,
        protocolo: str,
        *,
        tipo_procedimento: str | None = None,
    ) -> list[str]:
        chaves: list[str] = []
        if tipo_procedimento:
            norm = _normalizar_tipo_processo_soap(tipo_procedimento)
            if norm:
                chaves.append(norm)
        with self._soap_fallback_lock:
            cached = self._tipo_procedimento_por_protocolo.get(protocolo.strip())
        if cached:
            for parte in cached:
                norm = _normalizar_tipo_processo_soap(parte)
                if norm and norm not in chaves:
                    chaves.append(norm)
        return chaves

    def _soap_operacao_recusada_para_protocolo(
        self,
        operacao: str,
        protocolo: str,
        *,
        tipo_procedimento: str | None = None,
    ) -> bool:
        chaves_tipo = self._chaves_tipo_processo_protocolo(protocolo, tipo_procedimento=tipo_procedimento)
        with self._soap_fallback_lock:
            if operacao in self._soap_escritas_nao_configuradas:
                return True
            for chave_tipo in chaves_tipo:
                if (operacao, chave_tipo) in self._soap_tipos_processo_recusados:
                    self._soap_fault_bypass_hits += 1
                    return True
        return False

    def _registrar_recusa_soap_escrita(  # noqa: PLR0912
        self,
        operacao: str,
        texto: str,
        destino_rest: str,
        *,
        protocolo: str | None = None,
        tipo_procedimento: str | None = None,
    ) -> None:
        """Registra recusa SOAP global ou por tipo de processo (ativando bypass direto para REST)."""
        texto_limpo = texto.strip()
        if "tipo de processo" in texto_limpo.lower():
            chaves_norm: list[str] = []
            match_tipo = _RE_TIPO_PROCESSO_FAULT.search(texto_limpo)
            if match_tipo:
                extraido = (match_tipo.group(1) or match_tipo.group(2) or "").strip()
                norm_extraido = _normalizar_tipo_processo_soap(extraido)
                if norm_extraido:
                    chaves_norm.append(norm_extraido)
            if protocolo:
                for ch in self._chaves_tipo_processo_protocolo(protocolo, tipo_procedimento=tipo_procedimento):
                    if ch not in chaves_norm:
                        chaves_norm.append(ch)
            elif tipo_procedimento:
                norm_arg = _normalizar_tipo_processo_soap(tipo_procedimento)
                if norm_arg and norm_arg not in chaves_norm:
                    chaves_norm.append(norm_arg)
            if not chaves_norm:
                chaves_norm.append(_normalizar_tipo_processo_soap(texto_limpo[:240]))

            logar = False
            with self._soap_fallback_lock:
                for ch in chaves_norm:
                    chave = (operacao, ch)
                    if chave not in self._soap_tipos_processo_recusados:
                        self._soap_tipos_processo_recusados.add(chave)
                        logar = True
            if logar:
                logger.warning(
                    "SOAP %s recusado para este tipo de processo (%s). "
                    "Ativando bypass direto para REST %s nas próximas chamadas deste tipo nesta execução.",
                    operacao,
                    texto_limpo[:300],
                    destino_rest,
                )
            return

        with self._soap_fallback_lock:
            ja_registrada = operacao in self._soap_escritas_nao_configuradas
            self._soap_escritas_nao_configuradas.add(operacao)
        if not ja_registrada:
            logger.warning(
                "SOAP %s recusado por configuração/acesso no serviço (%s). "
                "Alternando com segurança para REST %s (sem retry cego).",
                operacao,
                texto_limpo[:300],
                destino_rest,
            )

    def atribuir_processo(
        self,
        protocolo: str,
        id_usuario: str,
        *,
        reabrir: bool = False,
        tipo_procedimento: str | None = None,
    ) -> bool:
        """Atribui processo via SOAP ``atribuirProcesso`` com cache de fault por tipo e fallback REST."""
        soap = self._exigir_soap()
        if not self._soap_operacao_recusada_para_protocolo(
            "atribuirProcesso",
            protocolo,
            tipo_procedimento=tipo_procedimento,
        ):
            try:
                return soap.atribuir_processo(protocolo, id_usuario, reabrir=reabrir)
            except SeiSoapFault as exc:
                if not self._eh_recusa_soap_com_fallback_rest(exc):
                    raise
                self._registrar_recusa_soap_escrita(
                    "atribuirProcesso",
                    exc.texto,
                    "POST /processo/atribuir",
                    protocolo=protocolo,
                    tipo_procedimento=tipo_procedimento,
                )
        return self._atribuir_processo_via_rest(protocolo, id_usuario)

    def definir_marcadores(
        self,
        definicoes: list[DefinicaoMarcadorInput],
        *,
        ids_procedimento: dict[str, str] | None = None,
        tipos_procedimento: dict[str, str] | None = None,
    ) -> bool:
        """Aplica marcadores via SOAP ``definirMarcador`` com cache de fault por tipo e fallback REST."""
        soap = self._exigir_soap()
        mapa_tipos = tipos_procedimento or {}
        pular_soap = bool(definicoes) and all(
            self._soap_operacao_recusada_para_protocolo(
                "definirMarcador",
                item.protocolo_procedimento,
                tipo_procedimento=mapa_tipos.get(item.protocolo_procedimento.strip()),
            )
            for item in definicoes
        )
        if not pular_soap:
            try:
                return soap.definir_marcadores(definicoes)
            except SeiSoapFault as exc:
                if not self._eh_recusa_soap_com_fallback_rest(exc):
                    raise
                proto_ref = definicoes[0].protocolo_procedimento if len(definicoes) == 1 else None
                tipo_ref = mapa_tipos.get(proto_ref.strip()) if proto_ref else None
                self._registrar_recusa_soap_escrita(
                    "definirMarcador",
                    exc.texto,
                    "POST /marcador/processo/{id}/marcar",
                    protocolo=proto_ref,
                    tipo_procedimento=tipo_ref,
                )
        mapa_ids = ids_procedimento or {}
        for item in definicoes:
            proto = item.protocolo_procedimento.strip()
            id_proc = str(mapa_ids.get(proto) or "").strip()
            if not id_proc:
                p_soap = self.consultar_procedimento_soap(proto)
                id_proc = p_soap.id_procedimento
            if not id_proc:
                raise RuntimeError(f"Não foi possível resolver id_procedimento para marcar {proto} via REST.")
            self._marcar_processo_via_rest(id_proc, item.id_marcador, texto=item.texto)
        return True

    def definir_marcador(self, protocolo: str, id_marcador: str, texto: str = "") -> bool:
        """Aplica um único marcador via SOAP ``definirMarcador`` (sem retry automático)."""
        return self.definir_marcadores(
            [
                DefinicaoMarcadorInput(
                    protocolo_procedimento=protocolo,
                    id_marcador=id_marcador,
                    texto=texto,
                )
            ]
        )

    # ------------------------------------------------------------------
    # Bloco de assinatura (REST mod-wssei, o mesmo caminho validado pelo MCP na homologação de 27/11)
    # ------------------------------------------------------------------

    def _rest_json_bloco(
        self,
        method: str,
        endpoint: str,
        *,
        data: dict[str, Any] | None = None,
        params: dict[str, Any] | None = None,
        idempotente: bool,
    ) -> dict[str, Any]:
        """Chamada REST com ``sucesso`` conferido; usa o ``_request_json`` do cliente interno quando existe."""
        if isinstance(self._sei, FallbackSeiSync):
            return self._sei._request_json(method, endpoint, data=data, params=params, idempotente=idempotente)
        if not self.token:
            self.autenticar()
        headers = {"token": str(self.token), "unidade": self.config.id_unidade}
        url = f"{self.base_url}{endpoint}"
        resp = self.http_client.request(method, url, headers=headers, data=data, params=params)
        if resp.status_code in (HTTPStatus.UNAUTHORIZED, HTTPStatus.FORBIDDEN):
            self.autenticar()
            headers["token"] = str(self.token)
            resp = self.http_client.request(method, url, headers=headers, data=data, params=params)
        if resp.status_code != HTTPStatus.OK:
            raise RuntimeError(f"Falha em {endpoint} ({resp.status_code}).")
        payload = resp.json()
        if not isinstance(payload, dict) or not payload.get("sucesso"):
            msg = payload.get("mensagem") if isinstance(payload, dict) else None
            raise RuntimeError(f"Erro retornado pelo SEI em {endpoint}: {msg}")
        return payload

    def criar_bloco_assinatura(self, descricao: str) -> str:
        """Cria um bloco de assinatura na unidade via ``POST /bloco/assinatura/criar`` (sem retry).

        :param descricao: Texto que o jarista vê na lista de blocos do SEI.
        :returns: ID do bloco criado.
        :raises RuntimeError: Se o SEI recusar ou não devolver o id.
        """
        with self._rest_write_lock:
            payload = self._rest_json_bloco(
                "POST",
                "/bloco/assinatura/criar",
                data={"descricao": descricao.strip()},
                idempotente=False,
            )
        dados = payload.get("data") if isinstance(payload.get("data"), dict) else {}
        id_bloco = str(dados.get("id") or dados.get("idBloco") or "").strip()
        if not id_bloco:
            raise RuntimeError("O SEI não informou o id do bloco de assinatura criado: confira no SEI.")
        return id_bloco

    def incluir_documento_bloco_assinatura(self, id_bloco: str, id_documento: str) -> None:
        """Inclui um documento no bloco via ``POST /bloco/assinatura/{id}/documentos/incluir`` (sem retry)."""
        with self._rest_write_lock:
            self._rest_json_bloco(
                "POST",
                f"/bloco/assinatura/{str(id_bloco).strip()}/documentos/incluir",
                data={"documentos": str(id_documento).strip()},
                idempotente=False,
            )

    def listar_documentos_bloco_assinatura(self, id_bloco: str) -> list[str]:
        """IDs dos documentos de um bloco via ``GET /bloco/assinatura/{id}/documentos/listar``."""
        payload = self._rest_json_bloco(
            "GET",
            f"/bloco/assinatura/{str(id_bloco).strip()}/documentos/listar",
            params={"limit": 200},
            idempotente=True,
        )
        itens: Any = payload.get("data")
        if isinstance(itens, dict):  # o wssei real devolve {"permissoes": {...}, "dados": [...]}
            itens = itens.get("dados") or []
        ids: list[str] = []
        for item in itens or []:
            if isinstance(item, dict):
                atributos = item.get("atributos") if isinstance(item.get("atributos"), dict) else {}
                ident = item.get("idDocumento") or atributos.get("idDocumento") or item.get("id")
                if ident not in (None, ""):
                    ids.append(str(ident))
        return ids

    def incluir_documento_html_soap(self, documento: DocumentoInternoSoapInput) -> DocumentoCriadoSEI:
        """Cria documento interno HTML em Base64 via SOAP ``incluirDocumento`` (sem retry automático)."""
        criado = self._exigir_soap().incluir_documento_html(documento)
        return DocumentoCriadoSEI(
            id_documento=criado.id_documento,
            protocolo_formatado=criado.protocolo_formatado,
            link_acesso=criado.link_acesso,
            via="soap_html",
        )

    # ------------------------------------------------------------------
    # Geração de Parecer Desacoplada (Opção B padrão: rest_modelo | soap_html)
    # ------------------------------------------------------------------

    def criar_parecer(
        self,
        parecer: ParecerInput,
        *,
        modo_parecer: str | None = None,
    ) -> DocumentoCriadoSEI:
        """Cria documento interno de Parecer via REST modelo (padrão) ou SOAP HTML.

        :param parecer: Dados estruturados do Parecer a incluir no processo.
        :param modo_parecer: Sobrescrita opcional (``"rest_modelo"`` ou ``"soap_html"``).
        :returns: ``DocumentoCriadoSEI`` indicando o transporte utilizado (``via``).
        :raises ValueError: Se o modo for inválido, o nível de acesso for proibido ou faltar HTML no modo SOAP.
        """
        modo = (modo_parecer or self.modo_parecer).strip().lower()
        if modo not in MODOS_PARECER_VALIDOS:
            raise ValueError(f"modo_parecer inválido: {modo!r} (esperado um de {sorted(MODOS_PARECER_VALIDOS)}).")

        if modo == "soap_html":
            if not (parecer.conteudo_html and parecer.conteudo_html.strip()):
                raise ValueError("conteudo_html é obrigatório quando modo_parecer='soap_html'.")
            chave_nivel = str(parecer.nivel_acesso).strip().lower()
            nivel_soap = NIVEL_ACESSO_REST.get(chave_nivel, str(parecer.nivel_acesso).strip())
            return self.incluir_documento_html_soap(
                DocumentoInternoSoapInput(
                    protocolo_procedimento=parecer.protocolo_procedimento,
                    id_serie=parecer.id_serie,
                    conteudo_html=parecer.conteudo_html,
                    descricao=parecer.descricao,
                    nome_arvore=parecer.nome_arvore,
                    nivel_acesso=nivel_soap,
                )
            )

        # Opção B (padrão): REST POST /documento/{id}/interno/criar clonando protocoloDocumentoModelo
        interessados: tuple[str, ...] = parecer.interessados or ()
        if parecer.consultar_template and parecer.interessados is None:
            template = self.consultar_template_documento(
                parecer.id_procedimento,
                parecer.id_serie,
                nivel_acesso=parecer.nivel_acesso,
            )
            if template.niveis_permitidos is not None:
                chave_nivel = _NIVEL_ACESSO_NOME.get(str(parecer.nivel_acesso).strip().lower())
                if chave_nivel and template.niveis_permitidos.get(chave_nivel) is False:
                    raise ValueError(
                        f"Nível de acesso {chave_nivel!r} não permitido pelo template da série {parecer.id_serie}."
                    )
            if template.permite_interessados is not False:
                interessados = template.interessados

        return self.criar_documento_interno_com_modelo(
            id_procedimento=parecer.id_procedimento,
            id_serie=parecer.id_serie,
            protocolo_modelo=parecer.protocolo_modelo,
            interessados=interessados,
            nivel_acesso=parecer.nivel_acesso,
            id_hipotese_legal=parecer.id_hipotese_legal,
            descricao=parecer.descricao,
        )


class SeiHybridClient(ModWsseiClient):
    """Cliente híbrido explícito (SOAP Nativo v5.0 + REST ``mod-wssei``) para a pipeline SMTR."""

    @classmethod
    def from_env(  # noqa: PLR0913
        cls,
        *,
        is_local: bool = False,
        db_url: str | None = None,
        modo_parecer: str | None = None,
        max_downloads_sei: int | None = None,
        max_rest_writes_sei: int | None = None,
        http_client: httpx.Client | None = None,
        soap_http_client: httpx.Client | None = None,
        permitir_fallback_rest_leitura: bool = False,
    ) -> "SeiHybridClient":
        """Constrói ``SeiHybridClient`` carregando configurações REST e SOAP do ambiente.

        :param is_local: Quando ``True``, usa fallbacks locais compatíveis com ``mock_sei_server.py``.
        :param db_url: URL opcional do PostgreSQL para persistência de ``protocolo_documento_sei``.
        :param modo_parecer: Modo de geração de parecer (padrão ``SEI_MODO_PARECER`` ou ``"rest_modelo"``).
        :param max_downloads_sei: Concorrência máxima de downloads REST (padrão ``SEI_MAX_DOWNLOADS`` ou ``4``).
        :param max_rest_writes_sei: Concorrência máxima de escritas REST (padrão ``SEI_MAX_REST_WRITES`` ou ``2``).
        :param http_client: Pool HTTP opcional para a camada REST.
        :param soap_http_client: Pool HTTP opcional para a camada SOAP.
        :returns: Instância pronta de ``SeiHybridClient``.
        """
        rest_cfg = SeiConfig.from_env(is_local=is_local)
        soap_cfg = SeiSoapConfig.from_env(is_local=is_local)
        modo_bruto = modo_parecer or obter_env("SEI_MODO_PARECER", MODO_PARECER_PADRAO) or MODO_PARECER_PADRAO
        modo_efetivo = modo_bruto.strip().lower()
        max_dl_efetivo = (
            max_downloads_sei
            if max_downloads_sei is not None
            else int(obter_env("SEI_MAX_DOWNLOADS", str(MAX_DOWNLOADS_SEI_PADRAO)) or str(MAX_DOWNLOADS_SEI_PADRAO))
        )
        max_wr_efetivo = (
            max_rest_writes_sei
            if max_rest_writes_sei is not None
            else int(obter_env("SEI_MAX_REST_WRITES", str(MAX_REST_WRITES_SEI)) or str(MAX_REST_WRITES_SEI))
        )
        return cls(
            config=rest_cfg,
            is_local=is_local,
            http_client=http_client,
            soap_config=soap_cfg,
            soap_http_client=soap_http_client,
            max_downloads_sei=max_dl_efetivo,
            max_rest_writes_sei=max_wr_efetivo,
            modo_parecer=modo_efetivo,
            db_url=db_url,
            permitir_fallback_rest_leitura=permitir_fallback_rest_leitura,
        )
