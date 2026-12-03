"""Servidor Mock Híbrido SEI-Rio (SOAP Nativo v5.0 + REST ``mod-wssei``) para testes locais e CI/CD.

Simula fielmente os dois transportes utilizados pela pipeline SMTR:

1. **API REST ``mod-wssei`` v2:**
   - ``POST /autenticar``: valida usuário/senha e emite token JWT.
   - ``GET /processo/listar``: lista a caixa da unidade refletindo atribuições e marcadores atuais.
   - ``GET /documento/listar/{procedimento}``: retorna anexos externos e documentos internos criados.
   - ``GET /documento/baixar/anexo/{protocolo}``: serve stream PDF real (ou PDF mínimo em RAM).
   - ``GET /documento/tipo/template``: retorna interessados e níveis de acesso permitidos.
   - ``POST /documento/{procedimento}/interno/criar``: cria Parecer clonando ``protocoloDocumentoModelo``.
   - ``POST /bloco/assinatura/criar``, ``POST /bloco/assinatura/{id}/documentos/incluir`` e
     ``GET /bloco/assinatura/{id}/documentos/listar``: bloco de assinatura do parecer.
2. **API SOAP Nativa SEI v5.0 (``rpc/encoded``):**
   - ``GET /controlador_ws.php?servico=sei&wsdl``: serve WSDL ``rpc/encoded`` realista.
   - ``POST /ws/SeiWS.php``: processa envelopes SOAP para ``listarUsuarios`` (6 jaristas da JARI),
     ``listarMarcadoresUnidade``, ``listarSeries``, ``consultarProcedimento``, ``consultarDocumento``,
     ``listarAndamentosMarcadores``, ``atribuirProcesso``, ``definirMarcador`` (inclusive lote) e
     ``incluirDocumento``.
"""

from __future__ import annotations

import base64
import copy
import os
import threading
import xml.etree.ElementTree as ET
from datetime import datetime, timezone
from http import HTTPStatus
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs

import uvicorn
from fastapi import FastAPI, Header, HTTPException, Query, Request, Response

from pipelines.rj_smtr__triagem_recursos.helpers.sei_soap import (
    NS_ENC,
    NS_ENV,
    NS_PADRAO,
    NS_WSDL,
    NS_XSD,
    NS_XSI,
    como_lista,
    nome_local,
    parsear_xml_seguro,
    valor_de,
)
from prefect_rj_iplanrio.logging import get_logger

logger = get_logger(__name__)

app = FastAPI(
    title="Simulador Híbrido SEI-Rio (SOAP v5.0 + REST mod-wssei)",
    description="Mock SOAP e REST para desenvolvimento e testes da Pipeline SMTR",
    version="2.0.0",
)

BASE_DIR = Path(__file__).resolve().parent.parent
PDFS_DIR = BASE_DIR / "pdfs"

VALID_TOKEN = "mock-token-sei-smtr-2026"
VALID_SOAP_SISTEMA = "SMTR_TRIAGEM"
VALID_SOAP_CHAVE = "chave-mock-smtr"
VALID_UNIDADE_ID = "110000001"
VALID_UNIDADE_SIGLA = "TR/10ª JARI"

MOCK_USUARIOS: list[dict[str, str]] = [
    {"IdUsuario": "100142718", "Sigla": "26235578", "Nome": "JOAO GABRIEL MACHADO"},
    {"IdUsuario": "100078492", "Sigla": "02994119", "Nome": "LEANDRO DOS SANTOS RODRIGUES"},
    {"IdUsuario": "100094386", "Sigla": "26235232", "Nome": "FERNANDA SCOVINO MACHADO"},
    {"IdUsuario": "100002262", "Sigla": "26220216", "Nome": "TATIANE CARRILHO RIBEIRO"},
]

MOCK_SERIES: list[dict[str, str]] = [
    {"IdSerie": "414", "Nome": "Parecer", "Aplicabilidade": "T"},
    {"IdSerie": "380", "Nome": "Anexo", "Aplicabilidade": "E"},
    {"IdSerie": "112", "Nome": "Despacho", "Aplicabilidade": "T"},
]


def _construir_marcadores_padrao() -> list[dict[str, str]]:
    """Gera o catálogo realista de marcadores da unidade para os 4 jaristas ativos."""
    prefixos = ("JOAO", "LEANDRO", "FERNANDA", "TATIANE")
    sufixos = (
        "JULGAR",
        "JULGADOS",
        "GIT - PRESCRIÇÃO",
        "ABRIR PROCESSO CITRAN",
        "ABRIR PROCESSO RADAR",
        "GIT",
    )
    marcadores: list[dict[str, str]] = []
    seq = 100
    for pref in prefixos:
        for suf in sufixos:
            seq += 1
            nome = f"{pref} -  {suf}" if pref == "FERNANDA" and suf == "ABRIR PROCESSO RADAR" else f"{pref} - {suf}"
            marcadores.append({"IdMarcador": str(seq), "Nome": nome, "SinAtivo": "S"})
    marcadores.append({"IdMarcador": "999", "Nome": "LEGADO - INATIVO", "SinAtivo": "N"})
    return marcadores


MOCK_MARCADORES: list[dict[str, str]] = _construir_marcadores_padrao()

_PROCESSOS_BASE: list[dict[str, Any]] = [
    {
        "id": "10001",
        "dataGeracao": "10/03/2026",
        "atributos": {
            "idProcedimento": "10001",
            "numero": "2026-00001/JARI",
            "tipoProcesso": "Recurso de Multa",
            "unidade": {"idUnidade": VALID_UNIDADE_ID, "sigla": VALID_UNIDADE_SIGLA},
            "usuarioAtribuido": {
                "idUsuario": "100142718",
                "sigla": "26235578",
                "nome": "JOAO GABRIEL MACHADO",
            },
            "marcador": [],
            "status": {"processoAberto": "S"},
        },
        "pdf_vinculado": "00.pdf",
    },
    {
        "id": "10002",
        "dataGeracao": "11/03/2026",
        "atributos": {
            "idProcedimento": "10002",
            "numero": "2026-00002/JARI",
            "tipoProcesso": "Recurso de Multa",
            "unidade": {"idUnidade": VALID_UNIDADE_ID, "sigla": VALID_UNIDADE_SIGLA},
            "usuarioAtribuido": {
                "idUsuario": "100142718",
                "sigla": "26235578",
                "nome": "JOAO GABRIEL MACHADO",
            },
            "marcador": [],
            "status": {"processoAberto": "S"},
        },
        "pdf_vinculado": "01.pdf",
    },
    {
        "id": "10003",
        "dataGeracao": "12/03/2026",
        "atributos": {
            "idProcedimento": "10003",
            "numero": "2026-00003/JARI",
            "tipoProcesso": "Recurso de Multa",
            "unidade": {"idUnidade": VALID_UNIDADE_ID, "sigla": VALID_UNIDADE_SIGLA},
            "usuarioAtribuido": {
                "idUsuario": "100078492",
                "sigla": "02994119",
                "nome": "LEANDRO DOS SANTOS RODRIGUES",
            },
            "marcador": [],
            "status": {"processoAberto": "S"},
        },
        "pdf_vinculado": "02.pdf",
    },
    {
        "id": "10004",
        "dataGeracao": "13/03/2026",
        "atributos": {
            "idProcedimento": "10004",
            "numero": "2026-00004/JARI",
            "tipoProcesso": "Recurso de Multa",
            "unidade": {"idUnidade": VALID_UNIDADE_ID, "sigla": VALID_UNIDADE_SIGLA},
            "usuarioAtribuido": {
                "idUsuario": "100078492",
                "sigla": "02994119",
                "nome": "LEANDRO DOS SANTOS RODRIGUES",
            },
            "marcador": [],
            "status": {"processoAberto": "S"},
        },
        "pdf_vinculado": "03.pdf",
    },
    {
        "id": "10005",
        "dataGeracao": "14/03/2026",
        "atributos": {
            "idProcedimento": "10005",
            "numero": "2026-00005/JARI",
            "tipoProcesso": "Recurso de Multa",
            "unidade": {"idUnidade": VALID_UNIDADE_ID, "sigla": VALID_UNIDADE_SIGLA},
            "usuarioAtribuido": None,
            "marcador": [],
            "status": {"processoAberto": "S"},
        },
        "pdf_vinculado": "04.pdf",
    },
]

_STATE_LOCK = threading.Lock()
MOCK_PROCESSOS: list[dict[str, Any]] = []
_DOCUMENTOS_POR_PROC: dict[str, list[dict[str, Any]]] = {}
_ANDAMENTOS_MARCADOR: dict[str, list[dict[str, Any]]] = {}
_SEQ = {"doc": 500000, "andamento": 700000, "bloco": 900}
_BLOCOS_ASSINATURA: dict[str, dict[str, Any]] = {}

_PDF_MINIMO_FALLBACK = (
    b"%PDF-1.4\n1 0 obj<</Type/Catalog/Pages 2 0 R>>endobj\n"
    b"2 0 obj<</Type/Pages/Count 1/Kids[3 0 R]>>endobj\n"
    b"3 0 obj<</Type/Page/Parent 2 0 R/MediaBox[0 0 200 200]>>endobj\n"
    b"xref\n0 4\n0000000000 65535 f \n0000000009 00000 n \n0000000052 00000 n \n0000000101 00000 n \n"
    b"trailer<</Size 4/Root 1 0 R>>\nstartxref\n163\n%%EOF\n"
)


def resetar_estado_mock() -> None:
    """Reinicia todo o estado em memória do servidor mock (processos, documentos e marcadores)."""
    with _STATE_LOCK:
        MOCK_PROCESSOS.clear()
        MOCK_PROCESSOS.extend(copy.deepcopy(_PROCESSOS_BASE))
        _DOCUMENTOS_POR_PROC.clear()
        _ANDAMENTOS_MARCADOR.clear()
        _SEQ["doc"] = 500000
        _SEQ["andamento"] = 700000
        _SEQ["bloco"] = 900
        _BLOCOS_ASSINATURA.clear()
        for proc in MOCK_PROCESSOS:
            pid = str(proc["id"])
            doc_id = f"doc_{pid}"
            proto_doc = f"21{pid}"
            _DOCUMENTOS_POR_PROC[pid] = [
                {
                    "id": doc_id,
                    "serie_id": "380",
                    "serie_nome": "Anexo",
                    "assinado": False,
                    "nivel_acesso": "0",
                    "protocolo_modelo": "",
                    "conteudo_html": "",
                    "atributos": {
                        "idProtocolo": doc_id,
                        "idProcedimento": pid,
                        "protocoloFormatado": proto_doc,
                        "tipo": "Recurso de Multa (Petição Inicial)",
                        "tipoDocumento": "E",
                        "mimeType": "pdf",
                        "nomeComposto": f"Petição Recurso ({proc['pdf_vinculado']})",
                    },
                }
            ]
            _ANDAMENTOS_MARCADOR[pid] = []


resetar_estado_mock()


def _encontrar_processo(chave: str) -> dict[str, Any] | None:
    alvo = str(chave).strip()
    for proc in MOCK_PROCESSOS:
        if proc["id"] == alvo or proc["atributos"]["numero"] == alvo:
            return proc
    return None


def _encontrar_documento(protocolo_ou_id: str) -> tuple[dict[str, Any], dict[str, Any]] | None:
    alvo = str(protocolo_ou_id).strip()
    for proc in MOCK_PROCESSOS:
        for doc in _DOCUMENTOS_POR_PROC.get(proc["id"], []):
            attrs = doc["atributos"]
            if doc["id"] == alvo or attrs.get("protocoloFormatado") == alvo:
                return proc, doc
    return None


def _registrar_documento_interno(  # noqa: PLR0913
    proc: dict[str, Any],
    *,
    id_serie: str,
    nivel_acesso: str = "0",
    descricao: str = "",
    protocolo_modelo: str = "",
    conteudo_html: str = "",
) -> dict[str, Any]:
    _SEQ["doc"] += 1
    doc_id = str(_SEQ["doc"])
    proto_doc = f"0{_SEQ['doc']}"
    serie = next(
        (s for s in MOCK_SERIES if s["IdSerie"] == str(id_serie)),
        {"IdSerie": str(id_serie), "Nome": "Parecer"},
    )
    doc_entry: dict[str, Any] = {
        "id": doc_id,
        "serie_id": serie["IdSerie"],
        "serie_nome": serie["Nome"],
        "assinado": False,
        "nivel_acesso": str(nivel_acesso or "0"),
        "protocolo_modelo": protocolo_modelo,
        "conteudo_html": conteudo_html,
        "atributos": {
            "idProtocolo": doc_id,
            "idProcedimento": proc["id"],
            "protocoloFormatado": proto_doc,
            "tipo": serie["Nome"],
            "tipoDocumento": "G",
            "mimeType": "text/html",
            "nomeComposto": f"{serie['Nome']} {proto_doc}" + (f" - {descricao}" if descricao else ""),
        },
    }
    _DOCUMENTOS_POR_PROC.setdefault(proc["id"], []).append(doc_entry)
    return doc_entry


# ==============================================================================
# HELPERS SOAP XML (WSDL E ENVELOPES rpc/encoded)
# ==============================================================================


def _gerar_wsdl_sei_mock() -> bytes:
    """Constrói um documento WSDL ``rpc/encoded`` compatível com o SEI v5.0."""
    operacoes: list[tuple[str, list[tuple[str, str]]]] = [
        (
            "listarUsuarios",
            [
                ("SiglaSistema", "xsd:string"),
                ("IdentificacaoServico", "xsd:string"),
                ("IdUnidade", "xsd:string"),
                ("IdUsuario", "xsd:string"),
            ],
        ),
        (
            "listarMarcadoresUnidade",
            [
                ("SiglaSistema", "xsd:string"),
                ("IdentificacaoServico", "xsd:string"),
                ("IdUnidade", "xsd:string"),
            ],
        ),
        (
            "listarSeries",
            [
                ("SiglaSistema", "xsd:string"),
                ("IdentificacaoServico", "xsd:string"),
                ("IdUnidade", "xsd:string"),
                ("IdTipoProcedimento", "xsd:string"),
            ],
        ),
        (
            "consultarProcedimento",
            [
                ("SiglaSistema", "xsd:string"),
                ("IdentificacaoServico", "xsd:string"),
                ("IdUnidade", "xsd:string"),
                ("ProtocoloProcedimento", "xsd:string"),
                ("SinRetornarAssuntos", "xsd:string"),
                ("SinRetornarInteressados", "xsd:string"),
                ("SinRetornarObservacoes", "xsd:string"),
                ("SinRetornarAndamentoGeracao", "xsd:string"),
                ("SinRetornarAndamentoConclusao", "xsd:string"),
                ("SinRetornarUltimoAndamento", "xsd:string"),
                ("SinRetornarUnidadesProcedimentoAberto", "xsd:string"),
                ("SinRetornarProcedimentosRelacionados", "xsd:string"),
                ("SinRetornarProcedimentosAnexados", "xsd:string"),
            ],
        ),
        (
            "consultarDocumento",
            [
                ("SiglaSistema", "xsd:string"),
                ("IdentificacaoServico", "xsd:string"),
                ("IdUnidade", "xsd:string"),
                ("ProtocoloDocumento", "xsd:string"),
                ("SinRetornarAndamentoGeracao", "xsd:string"),
                ("SinRetornarAssinaturas", "xsd:string"),
                ("SinRetornarPublicacao", "xsd:string"),
                ("SinRetornarCampos", "xsd:string"),
                ("SinRetornarBlocos", "xsd:string"),
            ],
        ),
        (
            "listarAndamentosMarcadores",
            [
                ("SiglaSistema", "xsd:string"),
                ("IdentificacaoServico", "xsd:string"),
                ("IdUnidade", "xsd:string"),
                ("ProtocoloProcedimento", "xsd:string"),
                ("Marcadores", "tns:ArrayOfIdMarcador"),
            ],
        ),
        (
            "atribuirProcesso",
            [
                ("SiglaSistema", "xsd:string"),
                ("IdentificacaoServico", "xsd:string"),
                ("IdUnidade", "xsd:string"),
                ("ProtocoloProcedimento", "xsd:string"),
                ("IdUsuario", "xsd:string"),
                ("SinReabrir", "xsd:string"),
            ],
        ),
        (
            "definirMarcador",
            [
                ("SiglaSistema", "xsd:string"),
                ("IdentificacaoServico", "xsd:string"),
                ("IdUnidade", "xsd:string"),
                ("Definicoes", "tns:ArrayOfDefinicaoMarcador"),
            ],
        ),
        (
            "incluirDocumento",
            [
                ("SiglaSistema", "xsd:string"),
                ("IdentificacaoServico", "xsd:string"),
                ("IdUnidade", "xsd:string"),
                ("Documento", "tns:Documento"),
            ],
        ),
    ]

    linhas_msg: list[str] = []
    linhas_pt: list[str] = []
    linhas_bind: list[str] = []
    for op, partes in operacoes:
        partes_xml = "".join(f'<part name="{nome}" type="{tipo}"/>' for nome, tipo in partes)
        linhas_msg.append(f'<message name="{op}Request">{partes_xml}</message>')
        linhas_msg.append(f'<message name="{op}Response"><part name="parametros" type="xsd:anyType"/></message>')
        linhas_pt.append(
            f'<operation name="{op}"><input message="tns:{op}Request"/><output message="tns:{op}Response"/></operation>'
        )
        linhas_bind.append(
            f'<operation name="{op}"><soap:operation soapAction="SeiAction"/>'
            f'<input><soap:body use="encoded" namespace="{NS_PADRAO}" encodingStyle="{NS_ENC}"/></input>'
            f'<output><soap:body use="encoded" namespace="{NS_PADRAO}" encodingStyle="{NS_ENC}"/></output></operation>'
        )

    wsdl = (
        f'<?xml version="1.0" encoding="utf-8"?>'
        f'<definitions xmlns="{NS_WSDL}" xmlns:tns="{NS_PADRAO}" xmlns:xsd="{NS_XSD}" '
        f'xmlns:soap="http://schemas.xmlsoap.org/wsdl/soap/" xmlns:soapenc="{NS_ENC}" '
        f'xmlns:wsdl="{NS_WSDL}" targetNamespace="{NS_PADRAO}">'
        f"<types><xsd:schema targetNamespace=\"{NS_PADRAO}\">"
        f'<xsd:complexType name="ArrayOfDefinicaoMarcador"><xsd:complexContent>'
        f'<xsd:restriction base="soapenc:Array">'
        f'<xsd:attribute ref="soapenc:arrayType" wsdl:arrayType="tns:DefinicaoMarcador[]"/>'
        f"</xsd:restriction></xsd:complexContent></xsd:complexType>"
        f'<xsd:complexType name="ArrayOfIdMarcador"><xsd:complexContent>'
        f'<xsd:restriction base="soapenc:Array">'
        f'<xsd:attribute ref="soapenc:arrayType" wsdl:arrayType="xsd:string[]"/>'
        f"</xsd:restriction></xsd:complexContent></xsd:complexType>"
        f"</xsd:schema></types>"
        + "".join(linhas_msg)
        + f'<portType name="SeiPortType">{"".join(linhas_pt)}</portType>'
        + '<binding name="SeiBinding" type="tns:SeiPortType">'
        '<soap:binding style="rpc" transport="http://schemas.xmlsoap.org/soap/http"/>'
        + "".join(linhas_bind)
        + "</binding></definitions>"
    )
    return wsdl.encode("utf-8")


def _serializar_retorno_soap(el: ET.Element, valor: Any) -> None:
    if valor is None:
        el.set(f"{{{NS_XSI}}}nil", "true")
        return
    if isinstance(valor, bool):
        el.set(f"{{{NS_XSI}}}type", "xsd:boolean")
        el.text = "true" if valor else "false"
        return
    if isinstance(valor, dict):
        for chave, sub_val in valor.items():
            sub_el = ET.SubElement(el, chave)
            _serializar_retorno_soap(sub_el, sub_val)
        return
    if isinstance(valor, list):
        el.set(f"{{{NS_XSI}}}type", "SOAP-ENC:Array")
        el.set(f"{{{NS_ENC}}}arrayType", f"xsd:anyType[{len(valor)}]")
        for item in valor:
            item_el = ET.SubElement(el, "item")
            _serializar_retorno_soap(item_el, item)
        return
    el.set(f"{{{NS_XSI}}}type", "xsd:string")
    el.text = str(valor)


def _envelope_soap_ok(operacao: str, retorno: Any) -> Response:
    ET.register_namespace("SOAP-ENV", NS_ENV)
    ET.register_namespace("tns", NS_PADRAO)
    ET.register_namespace("xsd", NS_XSD)
    ET.register_namespace("xsi", NS_XSI)
    ET.register_namespace("SOAP-ENC", NS_ENC)

    raiz = ET.Element(f"{{{NS_ENV}}}Envelope")
    corpo = ET.SubElement(raiz, f"{{{NS_ENV}}}Body")
    resp_el = ET.SubElement(corpo, f"{{{NS_PADRAO}}}{operacao}Response")
    param_el = ET.SubElement(resp_el, "parametros")
    _serializar_retorno_soap(param_el, retorno)

    uris_em_uso: set[str] = set()
    for elem in raiz.iter():
        if isinstance(elem.tag, str) and elem.tag.startswith("{"):
            uris_em_uso.add(elem.tag[1:].split("}", 1)[0])
        for attr in elem.attrib:
            if attr.startswith("{"):
                uris_em_uso.add(attr[1:].split("}", 1)[0])
    for pref, uri in (("SOAP-ENV", NS_ENV), ("tns", NS_PADRAO), ("xsd", NS_XSD), ("xsi", NS_XSI), ("SOAP-ENC", NS_ENC)):
        if uri not in uris_em_uso:
            raiz.set(f"xmlns:{pref}", uri)

    xml_bytes = ET.tostring(raiz, encoding="utf-8", xml_declaration=True)
    return Response(content=xml_bytes, status_code=HTTPStatus.OK, media_type="text/xml; charset=utf-8")


def _envelope_soap_fault(
    faultstring: str,
    faultcode: str = "SOAP-ENV:Server",
    tipo_excecao: str = "InfraException",
) -> Response:
    ET.register_namespace("SOAP-ENV", NS_ENV)
    raiz = ET.Element(f"{{{NS_ENV}}}Envelope")
    corpo = ET.SubElement(raiz, f"{{{NS_ENV}}}Body")
    fault = ET.SubElement(corpo, f"{{{NS_ENV}}}Fault")
    ET.SubElement(fault, "faultcode").text = faultcode
    ET.SubElement(fault, "faultstring").text = faultstring
    detail = ET.SubElement(fault, "detail")
    ET.SubElement(detail, "infra_tipo_excecao").text = tipo_excecao
    xml_bytes = ET.tostring(raiz, encoding="utf-8", xml_declaration=True)
    return Response(
        content=xml_bytes,
        status_code=HTTPStatus.INTERNAL_SERVER_ERROR,
        media_type="text/xml; charset=utf-8",
    )


# ==============================================================================
# ENDPOINTS REST (mod-wssei v2)
# ==============================================================================


def validar_token(token: str | None) -> None:
    """Valida a presença e validade do token de autenticação recebido no cabeçalho.

    :param token: String do token JWT recebida no header HTTP.
    :raises HTTPException: Se o token for inválido ou ausente.
    """
    if not token or token != VALID_TOKEN:
        raise HTTPException(
            status_code=HTTPStatus.UNAUTHORIZED,
            detail="Token inválido ou ausente.",
        )


@app.post("/autenticar")
async def autenticar(request: Request) -> dict[str, Any]:
    """Simula o endpoint ``POST /autenticar`` do ``mod-wssei``."""
    content_type = request.headers.get("content-type", "")
    if "json" in content_type:
        body = await request.json()
    else:
        raw_body = await request.body()
        parsed = parse_qs(raw_body.decode("utf-8", errors="ignore"))
        body = {k: v[0] for k, v in parsed.items()}

    usuario = body.get("usuario")
    senha = body.get("senha")
    orgao = int(body.get("orgao", 0))

    if not usuario or not senha:
        return {"sucesso": False, "mensagem": "Usuário e senha são obrigatórios."}

    logger.info("Mock SEI: autenticação solicitada para usuário=%s órgão=%d", usuario, orgao)
    return {
        "sucesso": True,
        "data": {
            "token": VALID_TOKEN,
            "expiracao": "2099-12-31T23:59:59Z",
            "usuario": usuario,
            "loginData": {
                "IdUsuario": "100142718",
                "sigla": str(usuario),
                "nome": f"{usuario} (Simulador SEI)",
                "IdUnidadeAtual": VALID_UNIDADE_ID,
            },
        },
    }


@app.get("/processo/listar")
def listar_processos(  # noqa: PLR0913, PLR0917
    token: str = Header(..., description="Token JWT retornado pelo login"),
    unidade: int | None = Header(None, description="Id da unidade JARI"),
    apenas_meus: str | None = Query(None, alias="apenasMeus", description="'S' para apenas os do relator"),
    usuario: int | None = Query(None, description="ID do usuário atribuído"),
    limit: int = Query(100),
    start: int = Query(0),
) -> dict[str, Any]:
    """Simula o endpoint ``GET /processo/listar`` (Visão Gestor vs Jarista)."""
    validar_token(token)
    logger.info("Mock SEI: listar_processos unidade=%s apenas_meus=%s usuario=%s", unidade, apenas_meus, usuario)

    with _STATE_LOCK:
        processos = [
            p
            for p in MOCK_PROCESSOS
            if str((p.get("status") or {}).get("processoAberto", "S")).upper() != "N"
        ]
        if apenas_meus == "S" or usuario is not None:
            target_uid = str(usuario) if usuario else "100142718"
            processos = [
                p
                for p in processos
                if p["atributos"]["usuarioAtribuido"]
                and str(p["atributos"]["usuarioAtribuido"]["idUsuario"]) == target_uid
            ]
        total = len(processos)
        offset = start * limit
        paged = processos[offset : offset + limit]
        data = [
            {"id": p["id"], "dataGeracao": p.get("dataGeracao"), "atributos": copy.deepcopy(p["atributos"])}
            for p in paged
        ]

    return {"sucesso": True, "total": str(total), "data": data}


@app.get("/documento/listar/{procedimento}")
def listar_documentos_processo(
    procedimento: str,
    token: str = Header(...),
    unidade: int | None = Header(None),
    limit: int = Query(200),
    start: int = Query(0),
) -> dict[str, Any]:
    """Simula ``GET /documento/listar/{procedimento}`` refletindo anexos e pareceres criados."""
    validar_token(token)
    with _STATE_LOCK:
        proc_achado = _encontrar_processo(procedimento)
        if not proc_achado:
            raise HTTPException(
                status_code=HTTPStatus.NOT_FOUND,
                detail=f"Processo {procedimento} não encontrado (unidade={unidade}).",
            )
        docs = _DOCUMENTOS_POR_PROC.get(proc_achado["id"], [])
        total = len(docs)
        offset = start * limit
        fatia = [{"id": d["id"], "atributos": copy.deepcopy(d["atributos"])} for d in docs[offset : offset + limit]]

    return {"sucesso": True, "total": str(total), "data": fatia}


@app.get("/documento/baixar/anexo/{protocolo}")
def baixar_anexo_documento(
    protocolo: str,
    token: str = Header(...),
    unidade: int | None = Header(None),
) -> Response:
    """Simula ``GET /documento/baixar/anexo/{protocolo}`` devolvendo stream PDF."""
    validar_token(token)
    proc_id = protocolo.replace("doc_", "")
    with _STATE_LOCK:
        proc_achado = _encontrar_processo(proc_id)
    nome_pdf = proc_achado["pdf_vinculado"] if proc_achado else "00.pdf"
    caminho_pdf = PDFS_DIR / nome_pdf

    if caminho_pdf.exists():
        pdf_bytes = caminho_pdf.read_bytes()
    else:
        pdfs_existentes = list(PDFS_DIR.glob("*.pdf")) if PDFS_DIR.exists() else []
        pdf_bytes = pdfs_existentes[0].read_bytes() if pdfs_existentes else _PDF_MINIMO_FALLBACK

    logger.debug("Mock SEI: servindo PDF %s (%d bytes, unidade=%s)", nome_pdf, len(pdf_bytes), unidade)
    return Response(
        content=pdf_bytes,
        media_type="application/pdf",
        headers={
            "Content-Disposition": f"attachment; filename={nome_pdf}",
            "Content-Length": str(len(pdf_bytes)),
        },
    )


@app.get("/documento/tipo/template")
def consultar_template_documento(
    id_serie: str = Query(..., alias="id"),
    procedimento: str = Query(...),
    token: str = Header(...),
    unidade: int | None = Header(None),
) -> dict[str, Any]:
    """Simula ``GET /documento/tipo/template`` retornando interessados e níveis de acesso."""
    validar_token(token)
    with _STATE_LOCK:
        proc = _encontrar_processo(procedimento)
    if not proc:
        raise HTTPException(
            status_code=HTTPStatus.NOT_FOUND,
            detail=f"Processo {procedimento} não encontrado (unidade={unidade}).",
        )
    return {
        "sucesso": True,
        "data": {
            "idSerie": str(id_serie),
            "permiteInteressados": "S",
            "nivelAcessoPermitido": {"publico": "S", "restrito": "S", "sigiloso": "N"},
            "interessados": [{"id": f"9{proc['id']}", "nome": f"Recorrente {proc['atributos']['numero']}"}],
        },
    }


@app.post("/documento/{procedimento}/interno/criar")
async def criar_documento_interno_rest(
    procedimento: str,
    request: Request,
    token: str = Header(...),
    unidade: int | None = Header(None),
) -> dict[str, Any]:
    """Simula ``POST /documento/{procedimento}/interno/criar`` com ``protocoloDocumentoModelo``."""
    validar_token(token)
    content_type = request.headers.get("content-type", "")
    if "json" in content_type:
        body = await request.json()
    else:
        raw_body = await request.body()
        parsed = parse_qs(raw_body.decode("utf-8", errors="ignore"), keep_blank_values=True)
        body = {k: v[0] for k, v in parsed.items()}

    id_serie = str(body.get("idSerie") or "").strip()
    protocolo_modelo = str(body.get("protocoloDocumentoModelo") or "").strip()
    nivel_acesso = str(body.get("nivelAcesso") or "0").strip()
    descricao = str(body.get("descricao") or "").strip()

    if not id_serie:
        return {"sucesso": False, "mensagem": "Campo idSerie é obrigatório."}

    with _STATE_LOCK:
        proc = _encontrar_processo(procedimento)
        if not proc:
            raise HTTPException(
                status_code=HTTPStatus.NOT_FOUND,
                detail=f"Processo {procedimento} não encontrado (unidade={unidade}).",
            )
        doc_criado = _registrar_documento_interno(
            proc,
            id_serie=id_serie,
            nivel_acesso=nivel_acesso,
            descricao=descricao,
            protocolo_modelo=protocolo_modelo,
        )

    return {
        "sucesso": True,
        "data": {
            "idDocumento": doc_criado["id"],
            "protocoloDocumentoFormatado": doc_criado["atributos"]["protocoloFormatado"],
            "protocoloDocumentoModelo": protocolo_modelo,
        },
    }


async def _corpo_form(request: Request) -> dict[str, str]:
    raw_body = await request.body()
    parsed = parse_qs(raw_body.decode("utf-8", errors="ignore"), keep_blank_values=True)
    return {k: v[0] for k, v in parsed.items()}


@app.post("/bloco/assinatura/criar")
async def criar_bloco_assinatura_rest(request: Request, token: str = Header(...)) -> dict[str, Any]:
    """Simula ``POST /bloco/assinatura/criar`` (mod-wssei devolve ``data.id``)."""
    validar_token(token)
    body = await _corpo_form(request)
    descricao = str(body.get("descricao") or "").strip()
    if not descricao:
        return {"sucesso": False, "mensagem": "Campo descricao é obrigatório."}
    with _STATE_LOCK:
        _SEQ["bloco"] += 1
        id_bloco = str(_SEQ["bloco"])
        _BLOCOS_ASSINATURA[id_bloco] = {"descricao": descricao, "documentos": []}
    return {"sucesso": True, "mensagem": "Bloco criado.", "data": {"id": id_bloco}}


@app.post("/bloco/assinatura/{id_bloco}/documentos/incluir")
async def incluir_documento_bloco_rest(id_bloco: str, request: Request, token: str = Header(...)) -> dict[str, Any]:
    """Simula ``POST /bloco/assinatura/{id}/documentos/incluir`` (``documentos`` = ids separados por vírgula)."""
    validar_token(token)
    body = await _corpo_form(request)
    ids = [d.strip() for d in str(body.get("documentos") or "").split(",") if d.strip()]
    with _STATE_LOCK:
        bloco = _BLOCOS_ASSINATURA.get(id_bloco)
        if bloco is None:
            return {"sucesso": False, "mensagem": f"Bloco {id_bloco} não encontrado."}
        for id_doc in ids:
            if id_doc not in bloco["documentos"]:
                bloco["documentos"].append(id_doc)
    return {"sucesso": True, "mensagem": "Documento(s) incluído(s) no bloco."}


@app.get("/bloco/assinatura/{id_bloco}/documentos/listar")
async def listar_documentos_bloco_rest(id_bloco: str, token: str = Header(...)) -> dict[str, Any]:
    """Simula ``GET /bloco/assinatura/{id}/documentos/listar`` no formato do wssei real (``permissoes``/``dados``)."""
    validar_token(token)
    with _STATE_LOCK:
        bloco = _BLOCOS_ASSINATURA.get(id_bloco)
        if bloco is None:
            return {"sucesso": False, "mensagem": f"Bloco {id_bloco} não encontrado."}
        dados = [{"atributos": {"idDocumento": d}} for d in bloco["documentos"]]
    return {"sucesso": True, "data": {"permissoes": {}, "dados": dados}}


# ==============================================================================
# ENDPOINTS SOAP NATIVO SEI v5.0 (WSDL + POST /ws/SeiWS.php)
# ==============================================================================


@app.get("/controlador_ws.php")
def obter_wsdl_soap(request: Request, servico: str = Query("")) -> Response:
    """Serve o documento WSDL ``rpc/encoded`` do SEI v5.0 em ``?servico=sei&wsdl``."""
    if servico.lower() == "sei" and "wsdl" in request.query_params:
        return Response(content=_gerar_wsdl_sei_mock(), status_code=HTTPStatus.OK, media_type="text/xml; charset=utf-8")
    return Response(content=b"", status_code=HTTPStatus.NOT_FOUND)


def _executar_operacao_soap(operacao: str, args: dict[str, Any]) -> Response:  # noqa: PLR0911, PLR0912, PLR0915
    """Despacha uma operação SOAP v5.0 sobre o estado em memória do simulador."""
    sistema = str(args.get("SiglaSistema") or "").strip()
    chave = str(args.get("IdentificacaoServico") or "").strip()
    id_unidade = str(args.get("IdUnidade") or "").strip()

    if sistema != VALID_SOAP_SISTEMA:
        return _envelope_soap_fault(f"Sistema [{sistema}] não encontrado.")
    if chave != VALID_SOAP_CHAVE:
        # Simula comportamento real do SEI-Rio de ecoar a chave no faultstring
        return _envelope_soap_fault(
            f"Identificação do serviço inválida para o sistema {sistema} (Token de acesso: {chave})."
        )
    if id_unidade and id_unidade != VALID_UNIDADE_ID:
        return _envelope_soap_fault(f"Unidade [{id_unidade}] não autorizada para esta operação.")

    with _STATE_LOCK:
        if operacao == "listarUsuarios":
            filtro_uid = str(args.get("IdUsuario") or "").strip()
            usuarios = [u for u in MOCK_USUARIOS if not filtro_uid or u["IdUsuario"] == filtro_uid]
            return _envelope_soap_ok(operacao, usuarios)

        if operacao == "listarMarcadoresUnidade":
            return _envelope_soap_ok(operacao, list(MOCK_MARCADORES))

        if operacao == "listarSeries":
            return _envelope_soap_ok(operacao, list(MOCK_SERIES))

        if operacao == "consultarProcedimento":
            proto = str(args.get("ProtocoloProcedimento") or "").strip()
            proc = _encontrar_processo(proto)
            if not proc:
                return _envelope_soap_fault(f"Processo [{proto}] não encontrado.")
            ua = proc["atributos"].get("usuarioAtribuido")
            usuario_atrib = (
                {"IdUsuario": ua["idUsuario"], "Sigla": ua["sigla"], "Nome": ua["nome"]}
                if isinstance(ua, dict)
                else None
            )
            aberto_na_unidade = str((proc.get("status") or {}).get("processoAberto", "S")).upper() != "N"
            unidades_abertas = (
                [
                    {
                        "Unidade": {
                            "IdUnidade": VALID_UNIDADE_ID,
                            "Sigla": VALID_UNIDADE_SIGLA,
                            "Descricao": "10ª Junta Administrativa de Recursos de Infrações",
                        },
                        "UsuarioAtribuicao": usuario_atrib,
                    }
                ]
                if aberto_na_unidade
                else []
            )
            retorno = {
                "IdProcedimento": proc["id"],
                "ProcedimentoFormatado": proc["atributos"]["numero"],
                "Especificacao": proc["atributos"].get("tipoProcesso", ""),
                "TipoProcedimento": {
                    "IdTipoProcedimento": str(proc.get("idTipoProcedimento") or "100000371"),
                    "Nome": str(
                        proc.get("tipoProcedimentoNome")
                        or proc["atributos"].get("tipoProcesso")
                        or "SERVIÇOS PRESTADOS AO CIDADÃO: ACOMPANHAMENTO DO ATENDIMENTO AO CIDADÃO"
                    ),
                },
                "DataAutuacao": proc.get("dataGeracao", "10/03/2026"),
                "LinkAcesso": f"https://sei.mock.local/sei/controlador.php?acao=procedimento_trabalhar&id={proc['id']}",
                "NivelAcessoLocal": "0",
                "NivelAcessoGlobal": "0",
                "UnidadesProcedimentoAberto": unidades_abertas,
            }
            return _envelope_soap_ok(operacao, retorno)

        if operacao == "consultarDocumento":
            proto_doc = str(args.get("ProtocoloDocumento") or "").strip()
            achado = _encontrar_documento(proto_doc)
            if not achado:
                return _envelope_soap_fault(f"Documento [{proto_doc}] não encontrado.")
            proc, doc = achado
            retorno_doc = {
                "IdProcedimento": proc["id"],
                "ProcedimentoFormatado": proc["atributos"]["numero"],
                "IdDocumento": doc["id"],
                "DocumentoFormatado": doc["atributos"]["protocoloFormatado"],
                "LinkAcesso": f"https://sei.mock.local/sei/controlador.php?acao=documento_visualizar&id={doc['id']}",
                "Serie": {"IdSerie": doc["serie_id"], "Nome": doc["serie_nome"]},
                "NivelAcessoLocal": doc["nivel_acesso"],
                "NivelAcessoGlobal": doc["nivel_acesso"],
                "Assinaturas": [{"Nome": "Relator Mock"}] if doc["assinado"] else [],
            }
            return _envelope_soap_ok(operacao, retorno_doc)

        if operacao == "listarAndamentosMarcadores":
            proto = str(args.get("ProtocoloProcedimento") or "").strip()
            proc = _encontrar_processo(proto)
            if not proc:
                return _envelope_soap_fault(f"Processo [{proto}] não encontrado.")
            filtro_marcs = {str(m).strip() for m in como_lista(args.get("Marcadores")) if str(m).strip()}
            historico = _ANDAMENTOS_MARCADOR.get(proc["id"], [])
            if filtro_marcs:
                historico = [
                    h
                    for h in historico
                    if isinstance(h.get("Marcador"), dict) and str(h["Marcador"].get("IdMarcador")) in filtro_marcs
                ]
            return _envelope_soap_ok(operacao, historico)

        if operacao == "atribuirProcesso":
            proto = str(args.get("ProtocoloProcedimento") or "").strip()
            id_usuario = str(args.get("IdUsuario") or "").strip()
            proc = _encontrar_processo(proto)
            if not proc:
                return _envelope_soap_fault(f"Processo [{proto}] não encontrado.")
            if not id_usuario:
                proc["atributos"]["usuarioAtribuido"] = None
            else:
                usr = next((u for u in MOCK_USUARIOS if u["IdUsuario"] == id_usuario), None)
                if not usr:
                    return _envelope_soap_fault(f"Usuário [{id_usuario}] não encontrado na unidade.")
                proc["atributos"]["usuarioAtribuido"] = {
                    "idUsuario": usr["IdUsuario"],
                    "sigla": usr["Sigla"],
                    "nome": usr["Nome"],
                }
            return _envelope_soap_ok(operacao, True)

        if operacao == "definirMarcador":
            definicoes = como_lista(args.get("Definicoes"), "DefinicaoMarcador")
            agora_str = datetime.now(timezone.utc).strftime("%d/%m/%Y %H:%M:%S")
            for item in definicoes:
                if not isinstance(item, dict):
                    continue
                proto = str(item.get("ProtocoloProcedimento") or "").strip()
                id_marc = str(item.get("IdMarcador") or "").strip()
                texto = str(item.get("Texto") or "").strip()
                proc = _encontrar_processo(proto)
                if not proc:
                    return _envelope_soap_fault(f"Processo [{proto}] não encontrado.")
                marc = next((m for m in MOCK_MARCADORES if m["IdMarcador"] == id_marc), None) if id_marc else None
                if id_marc and not marc:
                    return _envelope_soap_fault(f"Marcador [{id_marc}] não encontrado na unidade.")

                _SEQ["andamento"] += 1
                andamento = {
                    "IdAndamentoMarcador": str(_SEQ["andamento"]),
                    "Texto": texto,
                    "DataHora": agora_str,
                    "Usuario": {"IdUsuario": "1001", "Sigla": "pipeline_smtr", "Nome": "Pipeline SMTR"},
                    "Marcador": copy.deepcopy(marc) if marc else None,
                }
                _ANDAMENTOS_MARCADOR.setdefault(proc["id"], []).insert(0, andamento)
                proc["atributos"]["marcador"] = (
                    [{"idMarcador": marc["IdMarcador"], "nome": marc["Nome"]}] if marc else []
                )
            return _envelope_soap_ok(operacao, True)

        if operacao == "incluirDocumento":
            doc_in = args.get("Documento")
            if not isinstance(doc_in, dict):
                return _envelope_soap_fault("Estrutura Documento ausente em incluirDocumento.")
            proto = str(doc_in.get("ProtocoloProcedimento") or "").strip()
            proc = _encontrar_processo(proto)
            if not proc:
                return _envelope_soap_fault(f"Processo [{proto}] não encontrado.")
            conteudo_b64 = str(doc_in.get("Conteudo") or "")
            try:
                html_decodificado = (
                    base64.b64decode(conteudo_b64).decode("utf-8", errors="replace") if conteudo_b64 else ""
                )
            except Exception:
                return _envelope_soap_fault("Conteudo Base64 inválido em incluirDocumento.")
            doc_criado = _registrar_documento_interno(
                proc,
                id_serie=str(doc_in.get("IdSerie") or "414"),
                nivel_acesso=str(doc_in.get("NivelAcesso") or "0"),
                descricao=str(doc_in.get("Descricao") or ""),
                conteudo_html=html_decodificado,
            )
            retorno_inc = {
                "IdDocumento": doc_criado["id"],
                "DocumentoFormatado": doc_criado["atributos"]["protocoloFormatado"],
                "LinkAcesso": f"https://sei.mock.local/sei/controlador.php?acao=documento_visualizar&id={doc_criado['id']}",
            }
            return _envelope_soap_ok(operacao, retorno_inc)

    return _envelope_soap_fault(f"Operação SOAP [{operacao}] não suportada pelo mock.")


@app.post("/ws/SeiWS.php")
async def endpoint_soap_sei(request: Request) -> Response:
    """Processa chamadas SOAP v5.0 ``rpc/encoded`` no endpoint ``POST /ws/SeiWS.php``."""
    raw = await request.body()
    try:
        raiz = parsear_xml_seguro(raw)
    except Exception as exc:
        return _envelope_soap_fault(f"Envelope SOAP inválido: {exc}", faultcode="SOAP-ENV:Client")

    corpo = next((c for c in raiz if nome_local(c.tag) == "Body"), None)
    op_el = next((c for c in (corpo if corpo is not None else []) if isinstance(c.tag, str)), None)
    if op_el is None:
        return _envelope_soap_fault("Corpo SOAP vazio.", faultcode="SOAP-ENV:Client")

    operacao = nome_local(op_el.tag)
    args = {nome_local(filho.tag): valor_de(filho) for filho in op_el if isinstance(filho.tag, str)}
    return _executar_operacao_soap(operacao, args)


if __name__ == "__main__":
    porta = int(os.getenv("PORT", "8000"))
    logger.info("Iniciando Mock Híbrido SEI-Rio (SOAP v5.0 + REST) em http://localhost:%d", porta)
    uvicorn.run(app, host="0.0.0.0", port=porta)
