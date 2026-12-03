"""Cliente síncrono SOAP Nativo SEI-Rio v5.0 sobre ``httpx`` e XML stdlib.

Implementa o protocolo ``rpc/encoded`` do WSDL oficial do SEI sem dependência de
``zeep`` ou ``lxml``, com proteção contra XXE/DTD, mascaramento rigoroso de
``IdentificacaoServico``, controle de taxa thread-safe (``RateLimiter``) e
retentativa restrita exclusivamente às operações idempotentes de leitura.
"""

from __future__ import annotations

import base64
import logging
import re
import threading
import time
import xml.etree.ElementTree as ET
from collections.abc import Callable
from dataclasses import dataclass, field
from http import HTTPStatus
from typing import Any, Self
from urllib.parse import urlparse, urlunparse

import httpx

from pipelines.rj_smtr__triagem_recursos.constants import obter_env
from prefect_rj_iplanrio.logging import get_logger

logger = get_logger(__name__)

NS_ENV = "http://schemas.xmlsoap.org/soap/envelope/"
NS_ENC = "http://schemas.xmlsoap.org/soap/encoding/"
NS_XSI = "http://www.w3.org/2001/XMLSchema-instance"
NS_XSD = "http://www.w3.org/2001/XMLSchema"
NS_WSDL = "http://schemas.xmlsoap.org/wsdl/"

NS_PADRAO = "Sei"
ACAO_PADRAO = "SeiAction"
MAX_XML_BYTES = 20 * 1024 * 1024
STATUS_RETENTAVEIS = frozenset(
    {HTTPStatus.BAD_GATEWAY, HTTPStatus.SERVICE_UNAVAILABLE, HTTPStatus.GATEWAY_TIMEOUT}
)
ATRASOS_PADRAO: tuple[float, ...] = (0.5, 1.0, 2.0)

OPERACOES_LEITURA_IDEMPOTENTES: frozenset[str] = frozenset(
    {
        "listarUsuarios",
        "listarMarcadoresUnidade",
        "listarSeries",
        "listarUnidades",
        "consultarProcedimento",
        "consultarDocumento",
        "listarAndamentos",
        "listarAndamentosMarcadores",
        "consultarBloco",
    }
)

OPERACOES_ESCRITA: frozenset[str] = frozenset(
    {
        "atribuirProcesso",
        "definirMarcador",
        "incluirDocumento",
        "gerarBloco",
        "incluirDocumentoBloco",
        "disponibilizarBloco",
    }
)

PARTES_ARRAY_PADRAO: frozenset[str] = frozenset(
    {
        "Andamentos",
        "Tarefas",
        "TarefasModulos",
        "Marcadores",
        "Definicoes",
        "Interessados",
        "Destinatarios",
        "UnidadesDisponibilizacao",
        "Documentos",
    }
)

TIPO_ITEM_ARRAY_PADRAO: dict[str, str] = {
    "Definicoes": "tns:DefinicaoMarcador",
    "Interessados": "tns:Interessado",
    "Destinatarios": "tns:Destinatario",
}

ORDEM_PADRAO: dict[str, list[str]] = {
    "consultarProcedimento": [
        "SiglaSistema",
        "IdentificacaoServico",
        "IdUnidade",
        "ProtocoloProcedimento",
        "SinRetornarAssuntos",
        "SinRetornarInteressados",
        "SinRetornarObservacoes",
        "SinRetornarAndamentoGeracao",
        "SinRetornarAndamentoConclusao",
        "SinRetornarUltimoAndamento",
        "SinRetornarUnidadesProcedimentoAberto",
        "SinRetornarProcedimentosRelacionados",
        "SinRetornarProcedimentosAnexados",
    ],
    "consultarDocumento": [
        "SiglaSistema",
        "IdentificacaoServico",
        "IdUnidade",
        "ProtocoloDocumento",
        "SinRetornarAndamentoGeracao",
        "SinRetornarAssinaturas",
        "SinRetornarPublicacao",
        "SinRetornarCampos",
        "SinRetornarBlocos",
    ],
    "listarAndamentos": [
        "SiglaSistema",
        "IdentificacaoServico",
        "IdUnidade",
        "ProtocoloProcedimento",
        "SinRetornarAtributos",
        "Andamentos",
        "Tarefas",
        "TarefasModulos",
    ],
    "listarAndamentosMarcadores": [
        "SiglaSistema",
        "IdentificacaoServico",
        "IdUnidade",
        "ProtocoloProcedimento",
        "Marcadores",
    ],
    "listarUsuarios": [
        "SiglaSistema",
        "IdentificacaoServico",
        "IdUnidade",
        "IdUsuario",
    ],
    "listarMarcadoresUnidade": [
        "SiglaSistema",
        "IdentificacaoServico",
        "IdUnidade",
    ],
    "listarSeries": [
        "SiglaSistema",
        "IdentificacaoServico",
        "IdUnidade",
        "IdTipoProcedimento",
    ],
    "listarUnidades": [
        "SiglaSistema",
        "IdentificacaoServico",
        "IdTipoProcedimento",
        "IdSerie",
    ],
    "atribuirProcesso": [
        "SiglaSistema",
        "IdentificacaoServico",
        "IdUnidade",
        "ProtocoloProcedimento",
        "IdUsuario",
        "SinReabrir",
    ],
    "definirMarcador": [
        "SiglaSistema",
        "IdentificacaoServico",
        "IdUnidade",
        "Definicoes",
    ],
    "incluirDocumento": [
        "SiglaSistema",
        "IdentificacaoServico",
        "IdUnidade",
        "Documento",
    ],
    "gerarBloco": [
        "SiglaSistema",
        "IdentificacaoServico",
        "IdUnidade",
        "Tipo",
        "Descricao",
        "UnidadesDisponibilizacao",
        "Documentos",
        "SinDisponibilizar",
    ],
    "incluirDocumentoBloco": [
        "SiglaSistema",
        "IdentificacaoServico",
        "IdUnidade",
        "IdBloco",
        "ProtocoloDocumento",
        "Anotacao",
    ],
}

RE_XML_INSEGURO = re.compile(rb"<!(?:DOCTYPE|ENTITY|ELEMENT|ATTLIST)\b", re.IGNORECASE)
RE_CONFIGURACAO = re.compile(
    r"nenhuma opera[cç][aã]o configurada|"
    r"servi[cç]o\b.*\bsistema\b.*n[aã]o encontrad|"
    r"\bsistema\b\s*\[[^\]]*\].*n[aã]o (?:encontrad|cadastrad|autorizad)|"
    r"servi[cç]o\b.*n[aã]o (?:cadastrad|autorizad|liberad)",
    re.IGNORECASE | re.DOTALL,
)
RE_ACESSO = re.compile(
    r"acesso negado|n[aã]o autorizad|"
    r"identifica[cç][aã]o.{0,40}(?:inv[aá]lid|n[aã]o)|chave.{0,40}inv[aá]lid|"
    r"(?:unidade|opera[cç][aã]o).{0,80}n[aã]o.{0,40}(?:permit|autoriz|liberad|associad)",
    re.IGNORECASE | re.DOTALL,
)
RE_NAO_ENCONTRADO = re.compile(
    r"\b(?:processo|procedimento|documento|protocolo)\b.*(?:n[aã]o encontrad|inexistente)",
    re.IGNORECASE | re.DOTALL,
)

NIVEL_ACESSO_MAPA = {0: "publico", 1: "restrito", 2: "sigiloso"}


class SeiSoapError(RuntimeError):
    """Erro base de comunicação ou protocolo no cliente SOAP do SEI."""


class SeiSoapIndisponivelError(SeiSoapError):
    """Erro de indisponibilidade, timeout ou falha transitória HTTP (502/503/504)."""


class SeiSoapFaultError(SeiSoapError):
    """SOAP Fault classificado com texto previamente mascarado sem credenciais."""

    def __init__(
        self,
        codigo: str,
        texto: str,
        categoria: str,
        operacao: str,
        tipo_excecao: str | None = None,
    ) -> None:
        super().__init__(f"O SEI devolveu SOAP Fault ({categoria}) na operação {operacao}: {texto}")
        self.codigo = codigo
        self.texto = texto
        self.categoria = categoria
        self.operacao = operacao
        self.tipo_excecao = tipo_excecao


# Aliases mantidos para retrocompatibilidade com importadores existentes.
SeiSoapIndisponivel = SeiSoapIndisponivelError
SeiSoapFault = SeiSoapFaultError


@dataclass(frozen=True)
class SeiSoapConfig:
    """Configuração imutável de conexão para a API SOAP Nativa do SEI v5.0."""

    url: str = ""
    sistema: str = ""
    chave: str = field(default="", repr=False)
    unidade_id: str = ""
    wsdl_url: str | None = None
    timeout: float = 30.0
    verify_ssl: bool = True
    max_rps: float = 2.0

    @property
    def configurada(self) -> bool:
        """Indica se URL, sistema, chave e unidade estão preenchidos."""
        return bool(self.url.strip() and self.sistema.strip() and self.chave.strip() and self.unidade_id.strip())

    @classmethod
    def from_env(cls, is_local: bool = False) -> "SeiSoapConfig":
        """Carrega a configuração SOAP das variáveis de ambiente.

        :param is_local: Quando ``True``, fornece fallback local para o servidor mock.
        :returns: Instância de ``SeiSoapConfig``.
        """
        url = obter_env("SEI_SOAP_URL") or ""
        sistema = obter_env("SEI_SOAP_SISTEMA") or ""
        chave = normalizar_chave_servico(obter_env("SEI_SOAP_CHAVE") or "")
        unidade = obter_env("SEI_UNIDADE_ID") or obter_env("SEI_ID_UNIDADE") or ""
        wsdl_url = obter_env("SEI_SOAP_WSDL_URL") or None
        timeout = float(obter_env("SEI_SOAP_TIMEOUT", "30") or "30")
        max_rps = float(obter_env("SEI_SOAP_MAX_RPS", "2.0") or "2.0")
        verify_raw = (obter_env("SEI_VERIFY_SSL", "true") or "true").lower()
        verify_ssl = verify_raw not in ("false", "0", "no", "disabled")

        if is_local and not url:
            url = "http://localhost:8000/ws/SeiWS.php"
            sistema = sistema or "SMTR_TRIAGEM"
            chave = chave or "chave-mock-smtr"
            unidade = unidade or "110000001"

        return cls(
            url=url.strip(),
            sistema=sistema.strip(),
            chave=chave,
            unidade_id=str(unidade).strip(),
            wsdl_url=wsdl_url.strip() if wsdl_url else None,
            timeout=timeout,
            verify_ssl=verify_ssl,
            max_rps=max(0.1, max_rps),
        )


@dataclass
class InfoOperacaoWSDL:
    """Metadados de uma operação lidos do WSDL do SEI."""

    acao: str | None = None
    partes: list[str] = field(default_factory=list)
    tipos: dict[str, str] = field(default_factory=dict)


@dataclass
class InfoWSDL:
    """Resumo estrutural do WSDL ``rpc/encoded`` do SEI."""

    namespace: str | None = None
    estilo: str | None = None
    uso: str | None = None
    operacoes: dict[str, InfoOperacaoWSDL] = field(default_factory=dict)
    tipo_item_array: dict[str, str] = field(default_factory=dict)


@dataclass(frozen=True)
class UsuarioUnidadeSEI:
    """Usuário com perfil ativo retornado por ``listarUsuarios``."""

    id_usuario: str
    sigla: str
    nome: str


@dataclass(frozen=True)
class MarcadorUnidadeSEI:
    """Marcador cadastrado na unidade retornado por ``listarMarcadoresUnidade``."""

    id_marcador: str
    nome: str
    ativo: bool = True


@dataclass(frozen=True)
class SerieDocumentoSEI:
    """Tipo de documento retornado por ``listarSeries``."""

    id_serie: str
    nome: str
    aplicabilidade: str = ""


@dataclass(frozen=True)
class ProcedimentoSoapSEI:
    """Retorno normalizado de ``consultarProcedimento``."""

    id_procedimento: str
    protocolo: str
    especificacao: str = ""
    data_autuacao: str | None = None
    nivel_acesso: str = "publico"
    aberto_na_unidade: bool = False
    atribuido_id: str | None = None
    atribuido_sigla: str | None = None
    atribuido_nome: str | None = None
    link_acesso: str = ""
    tipo_procedimento_id: str = ""
    tipo_procedimento_nome: str = ""


@dataclass(frozen=True)
class AndamentoMarcadorSEI:
    """Ocorrência normalizada de ``listarAndamentosMarcadores``."""

    id_andamento_marcador: str
    id_marcador: str | None
    nome_marcador: str | None
    texto: str = ""
    data_hora: str = ""
    usuario_sigla: str | None = None
    ativo: bool = True


@dataclass(frozen=True)
class DocumentoSoapSEI:
    """Retorno normalizado de ``consultarDocumento``."""

    id_documento: str
    protocolo_formatado: str
    id_procedimento: str
    protocolo_procedimento: str
    serie_id: str = ""
    serie_nome: str = ""
    nivel_acesso: str = "publico"
    assinado: bool = False
    link_acesso: str = ""


@dataclass(frozen=True)
class DefinicaoMarcadorInput:
    """Item de entrada para ``definirMarcador`` (suporta envio em lote)."""

    protocolo_procedimento: str
    id_marcador: str
    texto: str = ""


@dataclass(frozen=True)
class DocumentoInternoSoapInput:
    """Parâmetros para inclusão de documento interno HTML via SOAP ``incluirDocumento``."""

    protocolo_procedimento: str
    id_serie: str
    conteudo_html: str
    descricao: str = ""
    nome_arvore: str = ""
    nivel_acesso: str = "0"
    observacao: str = ""
    interessados: tuple[dict[str, str], ...] = ()


@dataclass(frozen=True)
class DocumentoCriadoSEI:
    """Identificadores retornados após criação de documento interno no SEI."""

    id_documento: str
    protocolo_formatado: str
    link_acesso: str = ""
    via: str = "soap"


def normalizar_chave_servico(bruta: str) -> str:
    """Remove espaços, aspas e prefixo ``Token de acesso:`` da chave SOAP.

    :param bruta: Valor bruto vindo de variável de ambiente ou secret.
    :returns: Chave normalizada pronta para uso.
    """
    texto = (bruta or "").strip().strip('"').strip("'").strip()
    texto = re.sub(r"^token\s+de\s+acesso\s*:\s*", "", texto, flags=re.IGNORECASE).strip()
    return texto


MIN_CHAVE_MASCARA_LEN = 4


def ocultar_chave(texto: str, chave: str) -> str:
    """Substitui ocorrências da chave de serviço por ``***`` antes de logar ou lançar erro.

    :param texto: Texto bruto potencialmente contendo a chave ecoada pelo SEI.
    :param chave: Chave secreta de acesso ao serviço SOAP.
    :returns: Texto sanitizado sem credenciais.
    """
    if chave and len(chave) >= MIN_CHAVE_MASCARA_LEN:
        return re.sub(
            r"(?:Token de acesso:\s*)?" + re.escape(chave),
            "***",
            texto,
            flags=re.IGNORECASE,
        )
    return texto


def classificar_fault(texto: str) -> str:
    """Classifica o ``faultstring`` já mascarado em categoria operacional.

    :param texto: Mensagem de erro do SOAP Fault já sanitizada.
    :returns: Uma entre ``configuracao``, ``acesso``, ``nao_encontrado`` ou ``outro``.
    """
    if RE_CONFIGURACAO.search(texto):
        return "configuracao"
    if RE_ACESSO.search(texto):
        return "acesso"
    if RE_NAO_ENCONTRADO.search(texto):
        return "nao_encontrado"
    return "outro"


def derivar_wsdl_url(url: str) -> str:
    """Deriva a URL do WSDL oficial a partir do endpoint ``/ws/SeiWS.php``.

    :param url: Endpoint POST do serviço SOAP do SEI.
    :returns: URL esperada do documento WSDL.
    """
    parsed = urlparse(url)
    match = re.search(r"/ws/SeiWS\.php", parsed.path, re.IGNORECASE)
    if match:
        caminho = parsed.path[: match.start()] + "/controlador_ws.php"
        return urlunparse((parsed.scheme, parsed.netloc, caminho, "", "servico=sei&wsdl", ""))
    query = (parsed.query + "&" if parsed.query else "") + "wsdl"
    return urlunparse((parsed.scheme, parsed.netloc, parsed.path, parsed.params, query, ""))


def nome_local(tag: object) -> str:
    """Retorna o localname de uma tag XML ignorando namespace Clark.

    :param tag: Tag do elemento ``ElementTree``.
    :returns: Nome local sem namespace.
    """
    if not isinstance(tag, str):
        return ""
    if "}" in tag:
        return tag.rsplit("}", 1)[1]
    return tag


def parsear_xml_seguro(conteudo: bytes) -> ET.Element:
    """Faz parse de bytes XML rejeitando DTD, ``ENTITY`` e payloads acima do limite seguro.

    :param conteudo: Bytes crus do XML recebido.
    :returns: Elemento raiz ``xml.etree.ElementTree.Element``.
    :raises SeiSoapError: Se o XML contiver DTD/ENTITY, exceder o teto ou estiver malformado.
    """
    if len(conteudo) > MAX_XML_BYTES:
        raise SeiSoapError(f"XML recebido excede limite seguro ({len(conteudo)} > {MAX_XML_BYTES} bytes).")
    if RE_XML_INSEGURO.search(conteudo):
        raise SeiSoapError("XML inseguro recusado (declaração DTD/ENTITY não permitida).")
    try:
        return ET.fromstring(conteudo)
    except ET.ParseError as exc:
        raise SeiSoapError(f"XML inválido recebido do SEI: {exc}") from None


def eh_wsdl(corpo: bytes) -> bool:
    """Verifica rapidamente se o payload HTTP corresponde a um documento WSDL.

    :param corpo: Bytes retornados pela consulta GET ao WSDL.
    :returns: ``True`` quando aparenta ser um WSDL válido.
    """
    cabecalho = corpo[:4000].lower()
    return b"definitions" in cabecalho and b"wsdl" in cabecalho


def parsear_wsdl(corpo: bytes) -> InfoWSDL:  # noqa: PLR0912
    """Extrai namespace, estilo, uso, SOAPAction, ordem de parâmetros e tipos de array do WSDL.

    :param corpo: Bytes do WSDL do SEI.
    :returns: Estrutura ``InfoWSDL`` preenchida.
    """
    raiz = parsear_xml_seguro(corpo)
    info = InfoWSDL(namespace=raiz.get("targetNamespace"))

    mensagens: dict[str, list[tuple[str, str]]] = {}
    for elem in raiz.iter():
        if nome_local(elem.tag) == "message":
            msg_nome = elem.get("name") or ""
            mensagens[msg_nome] = [
                (p.get("name") or "", p.get("type") or p.get("element") or "")
                for p in elem
                if nome_local(p.tag) == "part"
            ]

    porttype: dict[str, str] = {}
    for pt in raiz.iter():
        if nome_local(pt.tag) == "portType":
            for op in pt:
                if nome_local(op.tag) == "operation":
                    op_nome = op.get("name") or ""
                    for filho in op:
                        if nome_local(filho.tag) == "input":
                            msg = (filho.get("message") or "").split(":")[-1]
                            porttype[op_nome] = msg

    for binding in raiz.iter():
        if nome_local(binding.tag) != "binding":
            continue
        for filho in binding:
            if nome_local(filho.tag) == "binding" and info.estilo is None:
                info.estilo = filho.get("style")
            if nome_local(filho.tag) != "operation":
                continue
            op_nome = filho.get("name") or ""
            partes = mensagens.get(porttype.get(op_nome, ""), [])
            op_info = InfoOperacaoWSDL(
                partes=[p for p, _ in partes if p],
                tipos={p: t for p, t in partes if p},
            )
            for sub in filho.iter():
                if nome_local(sub.tag) == "operation" and sub is not filho:
                    op_info.acao = sub.get("soapAction")
                if nome_local(sub.tag) == "body" and info.uso is None:
                    info.uso = sub.get("use")
                    if info.namespace is None or sub.get("namespace"):
                        info.namespace = sub.get("namespace") or info.namespace
            if op_nome:
                info.operacoes[op_nome] = op_info

    for ct in raiz.iter():
        if nome_local(ct.tag) == "complexType" and ct.get("name"):
            ct_nome = ct.get("name") or ""
            for at in ct.iter():
                if nome_local(at.tag) == "attribute":
                    arr_type = at.get(f"{{{NS_WSDL}}}arrayType")
                    if arr_type:
                        info.tipo_item_array[ct_nome] = arr_type.replace("[]", "")
    return info


def _eh_nil(el: ET.Element) -> bool:
    return (el.get(f"{{{NS_XSI}}}nil") or "").lower() in ("true", "1")


def valor_de(el: ET.Element) -> Any:
    """Converte recursivamente um elemento XML SOAP em ``str | None | dict | list``.

    :param el: Elemento XML da resposta SOAP.
    :returns: Estrutura Python normalizada.
    """
    if _eh_nil(el):
        return None
    filhos = [c for c in el if isinstance(c.tag, str)]
    if not filhos:
        return el.text or ""
    eh_array = bool(el.get(f"{{{NS_ENC}}}arrayType")) or all(nome_local(c.tag) == "item" for c in filhos)
    if eh_array:
        return [valor_de(c) for c in filhos]
    saida: dict[str, Any] = {}
    repetidos: set[str] = set()
    for filho in filhos:
        chave = nome_local(filho.tag)
        val = valor_de(filho)
        if chave not in saida:
            saida[chave] = val
        elif chave in repetidos:
            saida[chave].append(val)
        else:
            saida[chave] = [saida[chave], val]
            repetidos.add(chave)
    return saida


def como_lista(valor: Any, nome_item: str | None = None) -> list[Any]:
    """Normaliza um campo SOAP que pode vir como lista, dict de item único ou vazio.

    :param valor: Valor retornado por ``valor_de``.
    :param nome_item: Chave opcional interna em caso de envelope de array nomeado.
    :returns: Lista Python.
    """
    if valor is None or valor == "":
        return []
    if isinstance(valor, list):
        return valor
    if isinstance(valor, dict):
        if nome_item and nome_item in valor:
            return como_lista(valor[nome_item])
        return [valor]
    return [valor]


def _extrair_tipo_excecao(valor: Any) -> str | None:
    achado: Any = None
    if isinstance(valor, dict):
        if "infra_tipo_excecao" in valor:
            achado = valor["infra_tipo_excecao"]
        elif valor.get("key") == "infra_tipo_excecao" and "value" in valor:
            achado = valor["value"]
        else:
            for item in valor.values():
                achado = _extrair_tipo_excecao(item)
                if achado:
                    break
    elif isinstance(valor, list):
        for item in valor:
            achado = _extrair_tipo_excecao(item)
            if achado:
                break
    if isinstance(achado, str) and re.fullmatch(r"[A-Za-z_]{1,40}", achado.strip()):
        return achado.strip()
    return None


def _serializar_valor(  # noqa: PLR0912, PLR0913
    elemento: ET.Element,
    valor: Any,
    *,
    codificado: bool,
    omitidos: str,
    eh_array: bool = False,
    tipo_item: str | None = None,
) -> None:
    if valor is None:
        if omitidos == "nulo":
            elemento.set(f"{{{NS_XSI}}}nil", "true")
        elif eh_array:
            if codificado:
                elemento.set(f"{{{NS_XSI}}}type", "SOAP-ENC:Array")
                elemento.set(f"{{{NS_ENC}}}arrayType", f"{tipo_item or 'xsd:string'}[0]")
        elif codificado:
            elemento.set(f"{{{NS_XSI}}}type", "xsd:string")
        return

    if isinstance(valor, dict):
        for sub_chave, sub_val in valor.items():
            sub_el = ET.SubElement(elemento, sub_chave)
            sub_is_arr = isinstance(sub_val, (list, tuple)) or sub_chave in PARTES_ARRAY_PADRAO
            sub_tipo = TIPO_ITEM_ARRAY_PADRAO.get(sub_chave)
            _serializar_valor(
                sub_el,
                sub_val,
                codificado=codificado,
                omitidos=omitidos,
                eh_array=sub_is_arr,
                tipo_item=sub_tipo,
            )
        return

    if eh_array or isinstance(valor, (list, tuple)):
        itens = list(valor) if isinstance(valor, (list, tuple)) else []
        tipo_arr = (tipo_item or "xsd:string").replace("ns1:", "tns:")
        if codificado:
            elemento.set(f"{{{NS_XSI}}}type", "SOAP-ENC:Array")
            elemento.set(f"{{{NS_ENC}}}arrayType", f"{tipo_arr}[{len(itens)}]")
        for item in itens:
            item_el = ET.SubElement(elemento, "item")
            if isinstance(item, dict):
                if codificado and tipo_arr != "xsd:string":
                    item_el.set(f"{{{NS_XSI}}}type", tipo_arr)
                _serializar_valor(item_el, item, codificado=codificado, omitidos=omitidos)
            elif item is None:
                item_el.set(f"{{{NS_XSI}}}nil", "true")
            else:
                if codificado:
                    item_el.set(f"{{{NS_XSI}}}type", "xsd:string")
                item_el.text = str(item)
        return

    if codificado:
        elemento.set(f"{{{NS_XSI}}}type", "xsd:string")
    elemento.text = str(valor)


def montar_envelope(  # noqa: PLR0913
    operacao: str,
    valores: dict[str, Any],
    *,
    namespace: str = NS_PADRAO,
    ordem: list[str] | None = None,
    codificado: bool = True,
    omitidos: str = "vazio",
    eh_array: Callable[[str], bool] | None = None,
    tipo_item: Callable[[str], str | None] | None = None,
) -> bytes:
    """Constrói envelope SOAP ``rpc/encoded`` compatível com SEI v5.0, inclusive structs e arrays.

    :param operacao: Nome da operação WSDL (ex.: ``definirMarcador``).
    :param valores: Dicionário de argumentos da chamada.
    :param namespace: Namespace alvo do WSDL (padrão ``Sei``).
    :param ordem: Ordem exata dos parâmetros exigida pelo WSDL.
    :param codificado: Quando ``True``, inclui atributos ``SOAP-ENC`` e ``xsi:type``.
    :param omitidos: Estratégia para campos ``None`` (``"vazio"`` ou ``"nulo"``).
    :param eh_array: Predicado opcional que identifica parâmetros array do WSDL.
    :param tipo_item: Função opcional que retorna o tipo do item para ``SOAP-ENC:arrayType``.
    :returns: Envelope XML UTF-8 pronto para envio via POST.
    """
    ET.register_namespace("SOAP-ENV", NS_ENV)
    ET.register_namespace("tns", namespace)
    ET.register_namespace("xsd", NS_XSD)
    ET.register_namespace("xsi", NS_XSI)
    ET.register_namespace("SOAP-ENC", NS_ENC)

    raiz = ET.Element(f"{{{NS_ENV}}}Envelope")
    corpo = ET.SubElement(raiz, f"{{{NS_ENV}}}Body")
    op_el = ET.SubElement(corpo, f"{{{namespace}}}{operacao}")
    if codificado:
        op_el.set(f"{{{NS_ENV}}}encodingStyle", NS_ENC)

    ordem_base = list(ordem or [])
    nomes = [*ordem_base, *[k for k in valores if k not in ordem_base]]
    for nome in nomes:
        el = ET.SubElement(op_el, nome)
        val = valores.get(nome)
        is_arr = bool(eh_array and eh_array(nome)) or isinstance(val, (list, tuple))
        item_type = (tipo_item(nome) if tipo_item else None) or TIPO_ITEM_ARRAY_PADRAO.get(nome)
        _serializar_valor(
            el,
            val,
            codificado=codificado,
            omitidos=omitidos,
            eh_array=is_arr,
            tipo_item=item_type,
        )

    # Declara explicitamente apenas namespaces que ElementTree não emite por Clark-name,
    # garantindo zero atributos xmlns duplicados e presença constante de xsd/xsi/SOAP-ENC.
    uris_em_uso: set[str] = set()
    for elem in raiz.iter():
        if isinstance(elem.tag, str) and elem.tag.startswith("{"):
            uris_em_uso.add(elem.tag[1:].split("}", 1)[0])
        for attr_nome in elem.attrib:
            if attr_nome.startswith("{"):
                uris_em_uso.add(attr_nome[1:].split("}", 1)[0])

    for prefixo, uri in (
        ("SOAP-ENV", NS_ENV),
        ("tns", namespace),
        ("xsd", NS_XSD),
        ("xsi", NS_XSI),
        ("SOAP-ENC", NS_ENC),
    ):
        if uri not in uris_em_uso:
            raiz.set(f"xmlns:{prefixo}", uri)

    return ET.tostring(raiz, encoding="utf-8", xml_declaration=True)


class RateLimiter:
    """Controlador de taxa thread-safe (requisições por segundo) para chamadas SOAP."""

    def __init__(
        self,
        max_rps: float,
        *,
        clock: Callable[[], float] = time.monotonic,
        sleep_fn: Callable[[float], None] = time.sleep,
    ) -> None:
        self.max_rps = max(0.1, float(max_rps))
        self._intervalo = 1.0 / self.max_rps
        self._clock = clock
        self._sleep = sleep_fn
        self._lock = threading.Lock()
        self._proximo_slot = 0.0

    def aguardar(self) -> float:
        """Aguarda o próximo slot disponível respeitando ``max_rps``.

        :returns: Tempo em segundos aguardado antes da liberação.
        """
        espera = 0.0
        with self._lock:
            agora = self._clock()
            if agora < self._proximo_slot:
                espera = self._proximo_slot - agora
                self._proximo_slot += self._intervalo
            else:
                self._proximo_slot = agora + self._intervalo
        if espera > 0.0:
            self._sleep(espera)
        return espera


def _nivel_acesso(dados: dict[str, Any]) -> str:
    def _conv(v: Any) -> int:
        try:
            return max(0, min(2, int(str(v).strip())))
        except (TypeError, ValueError):
            return 0

    maior = max(_conv(dados.get("NivelAcessoLocal")), _conv(dados.get("NivelAcessoGlobal")))
    return NIVEL_ACESSO_MAPA[maior]


def _texto(valor: Any) -> str:
    return valor.strip() if isinstance(valor, str) else ""


class SeiSoapClient:
    """Cliente síncrono para operações SOAP Nativo v5.0 do SEI-Rio."""

    def __init__(  # noqa: PLR0913
        self,
        config: SeiSoapConfig,
        *,
        http_client: httpx.Client | None = None,
        atrasos: tuple[float, ...] = ATRASOS_PADRAO,
        sleep_fn: Callable[[float], None] = time.sleep,
        wsdl: InfoWSDL | None = None,
        rate_limiter: RateLimiter | None = None,
    ) -> None:
        self.config = config
        self._wsdl_url = config.wsdl_url or derivar_wsdl_url(config.url)
        self._atrasos = atrasos
        self._sleep = sleep_fn
        self._wsdl = wsdl
        self._wsdl_tentado = wsdl is not None
        self._wsdl_lock = threading.Lock()
        self._metrics_lock = threading.Lock()
        self._total_chamadas = 0
        self._retries = 0
        self._erros_http = 0
        self._tempo_total_ms = 0.0
        self._por_operacao: dict[str, int] = {}
        self._rate_limiter = rate_limiter or RateLimiter(config.max_rps, sleep_fn=sleep_fn)
        self._owns_http_client = http_client is None
        self._http_client = http_client or httpx.Client(
            timeout=httpx.Timeout(config.timeout, connect=min(config.timeout, 10.0)),
            verify=config.verify_ssl,
            trust_env=False,
            limits=httpx.Limits(max_connections=8, max_keepalive_connections=6, keepalive_expiry=30.0),
            headers={"User-Agent": "rj-smtr-triagem-recursos/soap-v5"},
        )
        for nome_log in ("httpx", "httpcore"):
            logging.getLogger(nome_log).setLevel(logging.WARNING)

    def __repr__(self) -> str:
        return (
            f"SeiSoapClient(url={self.config.url!r}, sistema={self.config.sistema!r}, "
            f"unidade_id={self.config.unidade_id!r}, max_rps={self.config.max_rps})"
        )

    def __enter__(self) -> Self:
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        self.close()

    def close(self) -> None:
        """Fecha o pool HTTP quando criado por esta instância."""
        if self._owns_http_client and self._http_client is not None:
            self._http_client.close()

    @property
    def metricas_soap(self) -> dict[str, Any]:
        """Resumo thread-safe de latência, volume e retries observados na camada SOAP v5.0."""
        with self._metrics_lock:
            total = self._total_chamadas
            media_ms = (self._tempo_total_ms / total) if total > 0 else 0.0
            return {
                "total_chamadas": total,
                "retries": self._retries,
                "erros_http": self._erros_http,
                "tempo_medio_s": round(media_ms / 1000.0, 3),
                "tempo_total_s": round(self._tempo_total_ms / 1000.0, 2),
                "por_operacao": dict(sorted(self._por_operacao.items())),
            }

    def ocultar(self, texto: str) -> str:
        """Mascaramento centralizado da chave SOAP para logs e mensagens de erro.

        :param texto: String potencialmente contendo ``IdentificacaoServico``.
        :returns: Texto com a chave substituída por ``***``.
        """
        return ocultar_chave(texto, self.config.chave)

    def descobrir_wsdl(self) -> InfoWSDL | None:
        """Carrega e interpreta o WSDL uma única vez por instância (com fallback para padrões).

        :returns: Metadados do WSDL ou ``None`` em caso de indisponibilidade.
        """
        if self._wsdl_tentado:
            return self._wsdl
        with self._wsdl_lock:
            if self._wsdl_tentado:
                return self._wsdl
            self._wsdl_tentado = True
            if not self._wsdl_url:
                return None
            try:
                resp = self._http_client.get(self._wsdl_url)
                if resp.status_code == HTTPStatus.OK and eh_wsdl(resp.content):
                    self._wsdl = parsear_wsdl(resp.content)
                else:
                    logger.warning(
                        "SEI SOAP WSDL indisponível (status=%s); utilizando ordem padrão.",
                        resp.status_code,
                    )
            except (httpx.HTTPError, SeiSoapError) as exc:
                logger.warning(
                    "Falha ao obter WSDL SOAP (%s); utilizando ordem padrão.",
                    type(exc).__name__,
                )
            return self._wsdl

    def _enviar_http(
        self,
        envelope: bytes,
        acao: str,
        operacao: str,
        *,
        permitir_retry: bool,
    ) -> httpx.Response:
        headers = {"Content-Type": "text/xml; charset=utf-8", "SOAPAction": f'"{acao}"'}
        atrasos = (*self._atrasos, None) if permitir_retry else (None,)
        ultimo_status: int | None = None

        for tentativa, atraso in enumerate(atrasos):
            self._rate_limiter.aguardar()
            try:
                resp = self._http_client.post(self.config.url, content=envelope, headers=headers)
            except httpx.TransportError as exc:
                logger.warning(
                    "SEI SOAP falha de transporte | op=%s | tipo=%s | tentativa=%d | retry=%s",
                    operacao,
                    type(exc).__name__,
                    tentativa + 1,
                    permitir_retry and atraso is not None,
                )
                if atraso is None:
                    raise SeiSoapIndisponivel(
                        f"Falha de transporte ao executar operação SOAP {operacao} ({type(exc).__name__})."
                    ) from None
                self._sleep(atraso)
                continue

            if resp.status_code in STATUS_RETENTAVEIS:
                ultimo_status = resp.status_code
                with self._metrics_lock:
                    self._erros_http += 1
                    if atraso is not None:
                        self._retries += 1
                logger.warning(
                    "SEI SOAP HTTP %d | op=%s | tentativa=%d | retry=%s",
                    resp.status_code,
                    operacao,
                    tentativa + 1,
                    permitir_retry and atraso is not None,
                )
                if atraso is None:
                    raise SeiSoapIndisponivel(
                        f"SEI SOAP indisponível na operação {operacao} (HTTP {ultimo_status})."
                    )
                self._sleep(atraso)
                continue
            return resp

        raise SeiSoapIndisponivel(f"SEI SOAP indisponível na operação {operacao}.")

    def _interpretar_resposta(self, resp: httpx.Response, operacao: str) -> Any:
        try:
            raiz = parsear_xml_seguro(resp.content)
        except SeiSoapError as exc:
            logger.error("SEI SOAP resposta XML inválida | op=%s | status=%d", operacao, resp.status_code)
            msg_xml = self.ocultar(f"Resposta XML inválida em {operacao} (HTTP {resp.status_code}): {exc}")
            raise SeiSoapError(msg_xml) from None

        if nome_local(raiz.tag) != "Envelope":
            logger.error("SEI SOAP resposta não-SOAP | op=%s | status=%d", operacao, resp.status_code)
            raise SeiSoapError(f"Resposta inesperada do SEI (não é Envelope SOAP; HTTP {resp.status_code}).")

        corpo = next((c for c in raiz if nome_local(c.tag) == "Body"), None)
        primeiro = next((c for c in (corpo if corpo is not None else []) if isinstance(c.tag, str)), None)
        if primeiro is None:
            raise SeiSoapError(f"Envelope SOAP sem corpo na operação {operacao}.")

        if nome_local(primeiro.tag) == "Fault":
            dados_fault = valor_de(primeiro)
            dados_fault = dados_fault if isinstance(dados_fault, dict) else {}
            texto_seguro = self.ocultar(str(dados_fault.get("faultstring") or ""))
            codigo = self.ocultar(str(dados_fault.get("faultcode") or ""))
            tipo_ex = _extrair_tipo_excecao(dados_fault.get("detail"))
            categoria = classificar_fault(texto_seguro)
            logger.warning(
                "SEI SOAP Fault | op=%s | categoria=%s | tipo=%s | texto=%s",
                operacao,
                categoria,
                tipo_ex,
                texto_seguro[:180],
            )
            raise SeiSoapFault(codigo, texto_seguro, categoria, operacao, tipo_ex)

        if resp.status_code >= HTTPStatus.BAD_REQUEST:
            raise SeiSoapError(f"SEI SOAP recusou {operacao} com HTTP {resp.status_code}.")

        filhos = [c for c in primeiro if isinstance(c.tag, str)]
        if not filhos:
            return None
        if len(filhos) == 1:
            return valor_de(filhos[0])
        return {nome_local(c.tag): valor_de(c) for c in filhos}

    def chamar(
        self,
        operacao: str,
        *,
        omitidos: str = "vazio",
        permitir_retry: bool | None = None,
        **valores: Any,
    ) -> Any:
        """Executa uma operação SOAP RPC no SEI aplicando rate-limit e política segura de retry.

        :param operacao: Nome exato da operação no WSDL v5.0.
        :param omitidos: Como serializar valores ``None`` (``"vazio"`` ou ``"nulo"``).
        :param permitir_retry: Sobrescrita opcional; por padrão ``True`` apenas para leituras idempotentes.
        :param valores: Parâmetros específicos da operação (credenciais e ``IdUnidade`` são injetados).
        :returns: Payload deserializado do retorno SOAP.
        :raises SeiSoapError: Em falhas de configuração, XML inválido ou protocolo.
        :raises SeiSoapFault: Quando o SEI devolve um SOAP Fault.
        :raises SeiSoapIndisponivel: Em falhas transitórias HTTP ou de rede.
        """
        if not self.config.configurada:
            raise SeiSoapError(
                "Configuração SOAP incompleta "
                "(defina SEI_SOAP_URL, SEI_SOAP_SISTEMA, SEI_SOAP_CHAVE e SEI_UNIDADE_ID)."
            )

        info = self.descobrir_wsdl()
        op_info = info.operacoes.get(operacao) if info else None
        ordem = op_info.partes if op_info and op_info.partes else ORDEM_PADRAO.get(operacao, [])
        namespace = info.namespace if info and info.namespace else NS_PADRAO
        acao = op_info.acao if op_info and op_info.acao else ACAO_PADRAO
        codificado = (info.uso if info and info.uso else "encoded") == "encoded"

        if info and info.estilo and info.estilo != "rpc":
            raise SeiSoapError(f"Estilo WSDL não suportado: {info.estilo!r} (esperado 'rpc').")

        def _tipo_parte(parte: str) -> str:
            return ((op_info.tipos.get(parte) if op_info else None) or "").split(":")[-1]

        def _eh_array(parte: str) -> bool:
            if op_info and op_info.tipos:
                return _tipo_parte(parte).startswith("ArrayOf")
            return parte in PARTES_ARRAY_PADRAO

        def _tipo_item(parte: str) -> str | None:
            if info and op_info:
                return info.tipo_item_array.get(_tipo_parte(parte))
            return TIPO_ITEM_ARRAY_PADRAO.get(parte)

        payload_args: dict[str, Any] = {
            "SiglaSistema": self.config.sistema,
            "IdentificacaoServico": self.config.chave,
        }
        if not ordem or "IdUnidade" in ordem:
            payload_args["IdUnidade"] = self.config.unidade_id
        payload_args.update(valores)

        if ordem:
            payload_args = {k: v for k, v in payload_args.items() if k in ordem}

        envelope = montar_envelope(
            operacao,
            payload_args,
            namespace=namespace,
            ordem=ordem,
            codificado=codificado,
            omitidos=omitidos,
            eh_array=_eh_array,
            tipo_item=_tipo_item,
        )

        # Operações de escrita NUNCA fazem retry automático cego.
        pode_repetir = (
            operacao in OPERACOES_LEITURA_IDEMPOTENTES
            if permitir_retry is None
            else (permitir_retry and operacao not in OPERACOES_ESCRITA)
        )

        t0 = time.monotonic()
        resp = self._enviar_http(envelope, acao, operacao, permitir_retry=pode_repetir)
        elapsed_ms = (time.monotonic() - t0) * 1000.0
        with self._metrics_lock:
            self._total_chamadas += 1
            self._tempo_total_ms += elapsed_ms
            self._por_operacao[operacao] = self._por_operacao.get(operacao, 0) + 1
        resultado = self._interpretar_resposta(resp, operacao)
        logger.info("SEI SOAP op=%s status=%d ms=%.1f", operacao, resp.status_code, elapsed_ms)
        return resultado

    # ------------------------------------------------------------------
    # Operações de Leitura (Idempotentes)
    # ------------------------------------------------------------------

    def listar_usuarios(self, id_usuario: str = "") -> list[UsuarioUnidadeSEI]:
        """Lista os usuários com perfil ativo na unidade via ``listarUsuarios``.

        :param id_usuario: Filtro opcional de ID de usuário.
        :returns: Lista de ``UsuarioUnidadeSEI``.
        """
        bruto = self.chamar("listarUsuarios", IdUsuario=id_usuario)
        saida: list[UsuarioUnidadeSEI] = []
        for item in como_lista(bruto, "Usuario"):
            if not isinstance(item, dict):
                continue
            uid = _texto(str(item.get("IdUsuario") or ""))
            sigla = _texto(str(item.get("Sigla") or "")).lower()
            nome = _texto(str(item.get("Nome") or ""))
            if uid and sigla:
                saida.append(UsuarioUnidadeSEI(id_usuario=uid, sigla=sigla, nome=nome))
        return saida

    def listar_marcadores_unidade(self) -> list[MarcadorUnidadeSEI]:
        """Lista os marcadores cadastrados na unidade via ``listarMarcadoresUnidade``.

        :returns: Lista de ``MarcadorUnidadeSEI``.
        """
        bruto = self.chamar("listarMarcadoresUnidade")
        saida: list[MarcadorUnidadeSEI] = []
        for item in como_lista(bruto, "Marcador"):
            if not isinstance(item, dict):
                continue
            mid = _texto(str(item.get("IdMarcador") or ""))
            nome = _texto(str(item.get("Nome") or ""))
            ativo_raw = _texto(str(item.get("SinAtivo") or "S")).upper()
            if mid and nome:
                saida.append(MarcadorUnidadeSEI(id_marcador=mid, nome=nome, ativo=ativo_raw != "N"))
        return saida

    def listar_series(self, id_tipo_procedimento: str = "") -> list[SerieDocumentoSEI]:
        """Lista as séries (tipos de documento) liberadas para o serviço via ``listarSeries``.

        :param id_tipo_procedimento: Filtro opcional de tipo de processo.
        :returns: Lista de ``SerieDocumentoSEI``.
        """
        bruto = self.chamar("listarSeries", IdTipoProcedimento=id_tipo_procedimento)
        saida: list[SerieDocumentoSEI] = []
        for item in como_lista(bruto, "Serie"):
            if not isinstance(item, dict):
                continue
            sid = _texto(str(item.get("IdSerie") or ""))
            nome = _texto(str(item.get("Nome") or ""))
            aplic = _texto(str(item.get("Aplicabilidade") or ""))
            if sid and nome:
                saida.append(SerieDocumentoSEI(id_serie=sid, nome=nome, aplicabilidade=aplic))
        return saida

    def consultar_procedimento(self, protocolo: str) -> ProcedimentoSoapSEI:
        """Consulta metadados, nível de acesso e atribuição atual via ``consultarProcedimento``.

        :param protocolo: Número formatado do processo no SEI.
        :returns: Estrutura ``ProcedimentoSoapSEI``.
        :raises SeiSoapError: Se o processo não for retornado pelo SEI.
        """
        proto = protocolo.strip()
        dados = self.chamar(
            "consultarProcedimento",
            ProtocoloProcedimento=proto,
            SinRetornarAssuntos="N",
            SinRetornarInteressados="N",
            SinRetornarObservacoes="N",
            SinRetornarAndamentoGeracao="N",
            SinRetornarAndamentoConclusao="N",
            SinRetornarUltimoAndamento="N",
            SinRetornarUnidadesProcedimentoAberto="S",
            SinRetornarProcedimentosRelacionados="N",
            SinRetornarProcedimentosAnexados="N",
        )
        if not isinstance(dados, dict) or not dados.get("IdProcedimento"):
            raise SeiSoapError(f"Processo {proto} não retornado pelo SEI via SOAP.")

        aberto = False
        atrib_id: str | None = None
        atrib_sigla: str | None = None
        atrib_nome: str | None = None
        for u_item in como_lista(dados.get("UnidadesProcedimentoAberto"), "UnidadeProcedimentoAberto"):
            if not isinstance(u_item, dict):
                continue
            un = u_item.get("Unidade")
            if isinstance(un, dict) and str(un.get("IdUnidade") or "").strip() == self.config.unidade_id:
                aberto = True
                ua = u_item.get("UsuarioAtribuicao")
                if isinstance(ua, dict) and (ua.get("Sigla") or ua.get("IdUsuario")):
                    atrib_id = _texto(str(ua.get("IdUsuario") or "")) or None
                    atrib_sigla = _texto(str(ua.get("Sigla") or "")).lower() or None
                    atrib_nome = _texto(str(ua.get("Nome") or "")) or None
                break

        tipo_proc = dados.get("TipoProcedimento") if isinstance(dados.get("TipoProcedimento"), dict) else {}
        return ProcedimentoSoapSEI(
            id_procedimento=str(dados["IdProcedimento"]).strip(),
            protocolo=_texto(str(dados.get("ProcedimentoFormatado") or "")) or proto,
            especificacao=_texto(str(dados.get("Especificacao") or "")),
            data_autuacao=_texto(str(dados.get("DataAutuacao") or "")) or None,
            nivel_acesso=_nivel_acesso(dados),
            aberto_na_unidade=aberto,
            atribuido_id=atrib_id,
            atribuido_sigla=atrib_sigla,
            atribuido_nome=atrib_nome,
            link_acesso=_texto(str(dados.get("LinkAcesso") or "")),
            tipo_procedimento_id=_texto(str(tipo_proc.get("IdTipoProcedimento") or "")),
            tipo_procedimento_nome=_texto(str(tipo_proc.get("Nome") or "")),
        )

    def consultar_documento(
        self,
        protocolo_documento: str,
        *,
        retornar_assinaturas: bool = True,
    ) -> DocumentoSoapSEI:
        """Consulta metadados e assinaturas de um documento via ``consultarDocumento``.

        :param protocolo_documento: Número formatado do documento no SEI.
        :param retornar_assinaturas: Se ``True``, solicita ``SinRetornarAssinaturas='S'``.
        :returns: Estrutura ``DocumentoSoapSEI``.
        :raises SeiSoapError: Se o documento não for retornado pelo SEI.
        """
        proto_doc = protocolo_documento.strip()
        dados = self.chamar(
            "consultarDocumento",
            ProtocoloDocumento=proto_doc,
            SinRetornarAndamentoGeracao="N",
            SinRetornarAssinaturas="S" if retornar_assinaturas else "N",
            SinRetornarPublicacao="N",
            SinRetornarCampos="N",
            SinRetornarBlocos="N",
        )
        if not isinstance(dados, dict) or not dados.get("IdDocumento"):
            raise SeiSoapError(f"Documento {proto_doc} não retornado pelo SEI via SOAP.")

        serie = dados.get("Serie") if isinstance(dados.get("Serie"), dict) else {}
        assinaturas = como_lista(dados.get("Assinaturas"), "Assinatura")
        return DocumentoSoapSEI(
            id_documento=str(dados["IdDocumento"]).strip(),
            protocolo_formatado=_texto(str(dados.get("DocumentoFormatado") or "")) or proto_doc,
            id_procedimento=str(dados.get("IdProcedimento") or "").strip(),
            protocolo_procedimento=_texto(str(dados.get("ProcedimentoFormatado") or "")),
            serie_id=str(serie.get("IdSerie") or "").strip(),
            serie_nome=_texto(str(serie.get("Nome") or "")),
            nivel_acesso=_nivel_acesso(dados),
            assinado=bool(assinaturas),
            link_acesso=_texto(str(dados.get("LinkAcesso") or "")),
        )

    def listar_andamentos_marcadores(
        self,
        protocolo: str,
        marcadores: list[str] | None = None,
    ) -> list[AndamentoMarcadorSEI]:
        """Consulta o histórico de marcadores de um processo via ``listarAndamentosMarcadores``.

        :param protocolo: Número formatado do processo no SEI.
        :param marcadores: Lista opcional de IDs de marcadores para filtro.
        :returns: Lista de ``AndamentoMarcadorSEI``.
        """
        bruto = self.chamar(
            "listarAndamentosMarcadores",
            ProtocoloProcedimento=protocolo.strip(),
            Marcadores=list(marcadores or []),
        )
        saida: list[AndamentoMarcadorSEI] = []
        for item in como_lista(bruto, "AndamentoMarcador"):
            if not isinstance(item, dict):
                continue
            marc = item.get("Marcador") if isinstance(item.get("Marcador"), dict) else None
            usr = item.get("Usuario") if isinstance(item.get("Usuario"), dict) else {}
            ativo_raw = _texto(str(marc.get("SinAtivo") or "S")).upper() if marc else "N"
            saida.append(
                AndamentoMarcadorSEI(
                    id_andamento_marcador=str(item.get("IdAndamentoMarcador") or "").strip(),
                    id_marcador=str(marc.get("IdMarcador") or "").strip() if marc else None,
                    nome_marcador=_texto(str(marc.get("Nome") or "")) if marc else None,
                    texto=_texto(str(item.get("Texto") or "")),
                    data_hora=_texto(str(item.get("DataHora") or "")),
                    usuario_sigla=_texto(str(usr.get("Sigla") or "")).lower() or None,
                    ativo=bool(marc) and ativo_raw != "N",
                )
            )
        return saida

    # ------------------------------------------------------------------
    # Operações de Escrita (SEM retry automático em timeout/5xx)
    # ------------------------------------------------------------------

    def atribuir_processo(
        self,
        protocolo: str,
        id_usuario: str,
        *,
        reabrir: bool = False,
    ) -> bool:
        """Atribui um processo a um usuário da unidade via ``atribuirProcesso``.

        :param protocolo: Número formatado do processo no SEI.
        :param id_usuario: ID numérico do usuário no SIP/SEI.
        :param reabrir: Se ``True``, envia ``SinReabrir='S'``.
        :returns: ``True`` quando confirmado pelo SEI.
        """
        retorno = self.chamar(
            "atribuirProcesso",
            permitir_retry=False,
            ProtocoloProcedimento=protocolo.strip(),
            IdUsuario=str(id_usuario).strip(),
            SinReabrir="S" if reabrir else "N",
        )
        return str(retorno).strip().lower() in ("true", "1", "s")

    def definir_marcadores(self, definicoes: list[DefinicaoMarcadorInput]) -> bool:
        """Aplica um ou mais marcadores em lote via ``definirMarcador``.

        :param definicoes: Lista de ``DefinicaoMarcadorInput`` a aplicar.
        :returns: ``True`` quando confirmado pelo SEI (ou se a lista estiver vazia).
        """
        if not definicoes:
            return True
        payload = [
            {
                "ProtocoloProcedimento": item.protocolo_procedimento.strip(),
                "IdMarcador": str(item.id_marcador).strip(),
                "Texto": item.texto,
            }
            for item in definicoes
        ]
        retorno = self.chamar(
            "definirMarcador",
            permitir_retry=False,
            Definicoes=payload,
        )
        return str(retorno).strip().lower() in ("true", "1", "s")

    def incluir_documento_html(self, documento: DocumentoInternoSoapInput) -> DocumentoCriadoSEI:
        """Cria documento interno (``Tipo='G'``) com conteúdo HTML em Base64 via ``incluirDocumento``.

        :param documento: Dados estruturados do documento interno a gerar.
        :returns: ``DocumentoCriadoSEI`` com ID e protocolo formatado gerados.
        :raises SeiSoapError: Se o retorno do SEI não trouxer ``IdDocumento``.
        """
        conteudo_b64 = base64.b64encode(documento.conteudo_html.encode("utf-8")).decode("ascii")
        struct_doc: dict[str, Any] = {
            "Tipo": "G",
            "IdProcedimento": None,
            "ProtocoloProcedimento": documento.protocolo_procedimento.strip(),
            "IdSerie": str(documento.id_serie).strip(),
            "Numero": None,
            "NomeArvore": documento.nome_arvore or None,
            "Data": None,
            "Descricao": documento.descricao or None,
            "Remetente": None,
            "Interessados": list(documento.interessados),
            "Destinatarios": [],
            "Observacao": documento.observacao or None,
            "NomeArquivo": None,
            "NivelAcesso": str(documento.nivel_acesso),
            "Conteudo": conteudo_b64,
        }
        retorno = self.chamar(
            "incluirDocumento",
            omitidos="nulo",
            permitir_retry=False,
            Documento=struct_doc,
        )
        if not isinstance(retorno, dict) or not retorno.get("IdDocumento"):
            raise SeiSoapError("SEI SOAP não retornou IdDocumento após incluirDocumento.")
        return DocumentoCriadoSEI(
            id_documento=str(retorno["IdDocumento"]).strip(),
            protocolo_formatado=_texto(str(retorno.get("DocumentoFormatado") or "")),
            link_acesso=_texto(str(retorno.get("LinkAcesso") or "")),
            via="soap",
        )
