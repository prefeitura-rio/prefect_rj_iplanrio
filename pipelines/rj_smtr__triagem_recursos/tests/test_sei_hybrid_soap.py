"""Testes unitários e integrados do cliente híbrido SEI (SOAP Nativo v5.0 + REST mod-wssei)."""

# ruff: noqa: PLR2004

from __future__ import annotations

import logging
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import date
from typing import Any
from urllib.parse import parse_qs, urlparse, urlunparse

import httpx
import psycopg2
import pytest
from fastapi.testclient import TestClient
from psycopg2 import sql

from pipelines.rj_smtr__triagem_recursos.constants import (
    NIVEL_ACESSO_PARECER_PADRAO,
    resolver_banco_url,
)
from pipelines.rj_smtr__triagem_recursos.helpers.acoes_sei import ConfigAcoesSEI
from pipelines.rj_smtr__triagem_recursos.helpers.sei_client import (
    ModWsseiClient,
    ParecerInput,
    SeiConfig,
    SeiHybridClient,
    extrair_data_nome_arquivo,
)
from pipelines.rj_smtr__triagem_recursos.helpers.sei_soap import (
    NS_ENC,
    NS_XSI,
    DefinicaoMarcadorInput,
    DocumentoInternoSoapInput,
    RateLimiter,
    SeiSoapClient,
    SeiSoapConfig,
    SeiSoapError,
    SeiSoapFault,
    SeiSoapIndisponivel,
    classificar_fault,
    derivar_wsdl_url,
    montar_envelope,
    normalizar_chave_servico,
    ocultar_chave,
    parsear_wsdl,
    parsear_xml_seguro,
    valor_de,
)
from pipelines.rj_smtr__triagem_recursos.scripts import mock_sei_server
from pipelines.rj_smtr__triagem_recursos.scripts.migrar_banco_local import (
    DIR_MIGRACOES_MCP_PADRAO,
    DIR_MIGRACOES_PIPELINE_PADRAO,
    aplicar_migracoes,
)
from pipelines.rj_smtr__triagem_recursos.tests.conftest import build_pdf_bytes, json_response

CHAVE_SECRETA_TESTE = "chave-super-secreta-9876543210-smtr"


def _soap_config(
    *,
    url: str = "https://sei.local/ws/SeiWS.php",
    chave: str = CHAVE_SECRETA_TESTE,
    max_rps: float = 100.0,
) -> SeiSoapConfig:
    return SeiSoapConfig(
        url=url,
        sistema="SMTR_TRIAGEM",
        chave=chave,
        unidade_id="110000001",
        max_rps=max_rps,
    )


def _rest_config(base_url: str = "https://sei.local/api/v2") -> SeiConfig:
    return SeiConfig(
        base_url=base_url,
        usuario="bot_triagem",
        senha="senha_mock",
        id_unidade="110000001",
        orgao=12,
        timeout=15,
    )


def _fault_xml(faultstring: str, faultcode: str = "SOAP-ENV:Server", tipo: str = "InfraException") -> bytes:
    return (
        '<?xml version="1.0" encoding="utf-8"?>'
        '<SOAP-ENV:Envelope xmlns:SOAP-ENV="http://schemas.xmlsoap.org/soap/envelope/">'
        "<SOAP-ENV:Body><SOAP-ENV:Fault>"
        f"<faultcode>{faultcode}</faultcode>"
        f"<faultstring>{faultstring}</faultstring>"
        f"<detail><infra_tipo_excecao>{tipo}</infra_tipo_excecao></detail>"
        "</SOAP-ENV:Fault></SOAP-ENV:Body></SOAP-ENV:Envelope>"
    ).encode("utf-8")


# ==============================================================================
# 1. Serialização/Deserialização XML rpc/encoded e Proteção XXE/DTD
# ==============================================================================


def test_montar_envelope_rpc_encoded_com_array_definicao_marcador_e_roundtrip() -> None:
    """Valida serialização rpc/encoded de DefinicaoMarcador[] sem xmlns duplicados e round-trip XML."""
    wsdl_bytes = mock_sei_server._gerar_wsdl_sei_mock()
    info = parsear_wsdl(wsdl_bytes)
    assert info.namespace == "Sei"
    assert info.estilo == "rpc"
    assert info.uso == "encoded"
    assert info.tipo_item_array.get("ArrayOfDefinicaoMarcador") == "tns:DefinicaoMarcador"
    assert derivar_wsdl_url("https://sei.rio/sei/ws/SeiWS.php") == (
        "https://sei.rio/sei/controlador_ws.php?servico=sei&wsdl"
    )

    envelope = montar_envelope(
        "definirMarcador",
        {
            "SiglaSistema": "SMTR_TRIAGEM",
            "IdentificacaoServico": "abc12345",
            "IdUnidade": "110000001",
            "Definicoes": [
                {
                    "ProtocoloProcedimento": "000351.000001/2026-10",
                    "IdMarcador": "101",
                    "Texto": "Triagem automática",
                },
                {
                    "ProtocoloProcedimento": "000351.000002/2026-20",
                    "IdMarcador": "102",
                    "Texto": "",
                },
            ],
        },
        ordem=["SiglaSistema", "IdentificacaoServico", "IdUnidade", "Definicoes"],
        eh_array=lambda nome: nome == "Definicoes",
        tipo_item=lambda nome: "tns:DefinicaoMarcador" if nome == "Definicoes" else None,
    )

    # Round-trip obrigatório: rejeita qualquer atributo xmlns duplicado ou XML malformado
    raiz = parsear_xml_seguro(envelope)
    xml_texto = envelope.decode("utf-8")
    assert 'xmlns:SOAP-ENV="http://schemas.xmlsoap.org/soap/envelope/"' in xml_texto
    assert 'xmlns:xsd="http://www.w3.org/2001/XMLSchema"' in xml_texto
    assert 'xmlns:SOAP-ENC="http://schemas.xmlsoap.org/soap/encoding/"' in xml_texto

    corpo = next(c for c in raiz if c.tag.endswith("Body"))
    op_el = next(iter(corpo))
    def_el = op_el.find("Definicoes")
    assert def_el is not None
    assert def_el.get(f"{{{NS_XSI}}}type") == "SOAP-ENC:Array"
    assert def_el.get(f"{{{NS_ENC}}}arrayType") == "tns:DefinicaoMarcador[2]"

    deserializado = valor_de(op_el)
    assert isinstance(deserializado, dict)
    assert deserializado["SiglaSistema"] == "SMTR_TRIAGEM"
    assert isinstance(deserializado["Definicoes"], list)
    assert len(deserializado["Definicoes"]) == 2
    assert deserializado["Definicoes"][0]["ProtocoloProcedimento"] == "000351.000001/2026-10"
    assert deserializado["Definicoes"][0]["IdMarcador"] == "101"
    assert deserializado["Definicoes"][1]["IdMarcador"] == "102"


@pytest.mark.parametrize(
    "payload_malicioso",
    [
        pytest.param(
            b'<?xml version="1.0"?><!DOCTYPE foo [<!ENTITY xxe SYSTEM "file:///etc/passwd">]><root>&xxe;</root>',
            id="xxe_external_entity",
        ),
        pytest.param(
            b'<?xml version="1.0"?><!DOCTYPE lolz [<!ENTITY lol "lol"><!ENTITY lol2 "&lol;&lol;">]><root>&lol2;</root>',
            id="billion_laughs_entity_expansion",
        ),
        pytest.param(
            b"<!ELEMENT root ANY><root>x</root>",
            id="dtd_element_declaration",
        ),
    ],
)
def test_parsear_xml_seguro_rejeita_xxe_e_dtd(payload_malicioso: bytes) -> None:
    """Garante recusa imediata de DTD/ENTITY antes do parser XML stdlib."""
    with pytest.raises(SeiSoapError, match="DTD/ENTITY"):
        parsear_xml_seguro(payload_malicioso)


# ==============================================================================
# 2. Classificação de SOAP Faults e Mascaramento Absoluto da Chave nos Logs
# ==============================================================================


@pytest.mark.parametrize(
    ("mensagem", "categoria_esperada"),
    [
        ("Serviço [SMTR] do sistema [TRIAGEM] não encontrado.", "configuracao"),
        ("Sistema [INVALIDO] não encontrado.", "configuracao"),
        ("Identificação do serviço inválida para o sistema SMTR (Token de acesso: ***).", "acesso"),
        ("Unidade [999] não autorizada para esta operação.", "acesso"),
        ("Processo [000351.000099/2026-00] não encontrado.", "nao_encontrado"),
        ("Documento [9999999] inexistente.", "nao_encontrado"),
        ("Erro interno inesperado ao gravar registro.", "outro"),
    ],
)
def test_classificar_fault_categorias(mensagem: str, categoria_esperada: str) -> None:
    """Verifica classificação padronizada dos SOAP Faults do SEI."""
    assert classificar_fault(mensagem) == categoria_esperada


def test_soap_fault_mascara_chave_em_excecao_e_logs(caplog: pytest.LogCaptureFixture) -> None:
    """Confirma que IdentificacaoServico ecoada pelo SEI nunca vaza em logs ou exceções."""
    assert normalizar_chave_servico(f'  "Token de acesso: {CHAVE_SECRETA_TESTE}" ') == CHAVE_SECRETA_TESTE
    assert CHAVE_SECRETA_TESTE not in ocultar_chave(
        f"Erro Token de acesso: {CHAVE_SECRETA_TESTE} inválida",
        CHAVE_SECRETA_TESTE,
    )

    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "GET":
            return httpx.Response(status_code=200, content=mock_sei_server._gerar_wsdl_sei_mock())
        return httpx.Response(
            status_code=500,
            content=_fault_xml(
                f"Identificação do serviço inválida (Token de acesso: {CHAVE_SECRETA_TESTE})."
            ),
            headers={"Content-Type": "text/xml; charset=utf-8"},
        )

    http_client = httpx.Client(transport=httpx.MockTransport(handler))
    soap = SeiSoapClient(_soap_config(), http_client=http_client, sleep_fn=lambda _s: None)

    caplog.set_level(logging.DEBUG, logger="pipelines.rj_smtr__triagem_recursos")
    with pytest.raises(SeiSoapFault) as exc_info:
        soap.listar_usuarios()
    http_client.close()

    fault = exc_info.value
    assert fault.categoria == "acesso"
    assert fault.tipo_excecao == "InfraException"
    assert "***" in fault.texto
    assert CHAVE_SECRETA_TESTE not in str(fault)
    assert CHAVE_SECRETA_TESTE not in fault.texto
    assert CHAVE_SECRETA_TESTE not in repr(soap)
    assert CHAVE_SECRETA_TESTE not in repr(soap.config)
    for record in caplog.records:
        assert CHAVE_SECRETA_TESTE not in record.getMessage()


# ==============================================================================
# 3. Política de Retry (Leitura faz retry; Escrita NUNCA repete) e RateLimiter
# ==============================================================================


def test_soap_leitura_faz_retry_em_502_503_504_e_transporte_e_recupera() -> None:
    """Confirma retry com backoff exponencial em leituras idempotentes SOAP."""
    tentativas_post = 0
    atrasos_registrados: list[float] = []

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal tentativas_post
        if request.method == "GET":
            return httpx.Response(status_code=200, content=mock_sei_server._gerar_wsdl_sei_mock())
        tentativas_post += 1
        if tentativas_post == 1:
            return httpx.Response(status_code=502)
        if tentativas_post == 2:
            raise httpx.ReadTimeout("timeout simulado", request=request)
        if tentativas_post == 3:
            return httpx.Response(status_code=504)
        resp_ok = mock_sei_server._envelope_soap_ok("listarUsuarios", mock_sei_server.MOCK_USUARIOS[:2])
        return httpx.Response(status_code=200, content=resp_ok.body, headers={"Content-Type": "text/xml"})

    http_client = httpx.Client(transport=httpx.MockTransport(handler))
    soap = SeiSoapClient(
        _soap_config(),
        http_client=http_client,
        atrasos=(0.5, 1.0, 2.0),
        sleep_fn=atrasos_registrados.append,
        rate_limiter=RateLimiter(max_rps=1000.0, sleep_fn=lambda _s: None),
    )

    usuarios = soap.listar_usuarios()
    http_client.close()

    assert len(usuarios) == 2
    assert tentativas_post == 4
    assert atrasos_registrados == [0.5, 1.0, 2.0]


@pytest.mark.parametrize(
    ("operacao", "chamada"),
    [
        pytest.param(
            "atribuirProcesso",
            lambda soap: soap.atribuir_processo("2026-00005/JARI", "1001"),
            id="soap_atribuir_processo",
        ),
        pytest.param(
            "definirMarcador",
            lambda soap: soap.definir_marcadores(
                [DefinicaoMarcadorInput(protocolo_procedimento="2026-00005/JARI", id_marcador="101")]
            ),
            id="soap_definir_marcador",
        ),
        pytest.param(
            "incluirDocumento",
            lambda soap: soap.incluir_documento_html(
                DocumentoInternoSoapInput(
                    protocolo_procedimento="2026-00005/JARI",
                    id_serie="414",
                    conteudo_html="<p>Parecer</p>",
                )
            ),
            id="soap_incluir_documento",
        ),
    ],
)
@pytest.mark.parametrize("modo_falha", ["timeout", "http_504"])
def test_soap_escritas_nunca_fazem_retry_em_timeout_ou_504(
    operacao: str,
    chamada: Any,
    modo_falha: str,
) -> None:
    """Garante exatamente 1 tentativa HTTP para escritas SOAP em erro de rede ou HTTP 504."""
    tentativas_post = 0
    atrasos: list[float] = []

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal tentativas_post
        if request.method == "GET":
            return httpx.Response(status_code=200, content=mock_sei_server._gerar_wsdl_sei_mock())
        tentativas_post += 1
        if modo_falha == "timeout":
            raise httpx.ReadTimeout(f"timeout em {operacao}", request=request)
        return httpx.Response(status_code=504)

    http_client = httpx.Client(transport=httpx.MockTransport(handler))
    soap = SeiSoapClient(
        _soap_config(),
        http_client=http_client,
        atrasos=(0.5, 1.0, 2.0),
        sleep_fn=atrasos.append,
    )

    with pytest.raises(SeiSoapIndisponivel):
        chamada(soap)
    http_client.close()

    assert tentativas_post == 1
    assert atrasos == []


@pytest.mark.parametrize("modo_falha", ["timeout", "http_504"])
def test_rest_criar_documento_interno_nunca_faz_retry_em_timeout_ou_504(modo_falha: str) -> None:
    """Garante exatamente 1 tentativa HTTP no POST /documento/{id}/interno/criar em erro de rede ou 504."""
    post_calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal post_calls
        if request.url.path.endswith("/interno/criar"):
            post_calls += 1
            if modo_falha == "timeout":
                raise httpx.ReadTimeout("timeout proxy mod-wssei", request=request)
            return httpx.Response(status_code=504, text="Gateway Timeout")
        return httpx.Response(status_code=404)

    http_client = httpx.Client(transport=httpx.MockTransport(handler))
    client = SeiHybridClient(
        config=_rest_config(),
        http_client=http_client,
        usar_cliente_externo=False,
    )
    client.token = "tok-valido"

    with pytest.raises(RuntimeError):
        client.criar_documento_interno_com_modelo(
            id_procedimento="10005",
            id_serie="414",
            protocolo_modelo="0304913",
        )
    http_client.close()

    assert post_calls == 1


def test_rate_limiter_respeita_max_rps_e_thread_safety() -> None:
    """Verifica espaçamento exato de RateLimiter (2.0 req/s => intervalo de 0.5s) sob concorrência."""
    relogio = [100.0]
    esperas: list[float] = []
    lock = threading.Lock()

    def clock() -> float:
        return relogio[0]

    def sleep_fn(seg: float) -> None:
        with lock:
            esperas.append(round(seg, 4))

    limiter = RateLimiter(max_rps=2.0, clock=clock, sleep_fn=sleep_fn)
    with ThreadPoolExecutor(max_workers=4) as pool:
        retornos = list(pool.map(lambda _: limiter.aguardar(), range(4)))

    assert sorted(round(r, 4) for r in retornos) == [0.0, 0.5, 1.0, 1.5]
    assert sorted(esperas) == [0.5, 1.0, 1.5]


def test_semaforo_rest_limita_downloads_simultaneos_a_2() -> None:
    """Confirma que max_downloads_sei=2 impede mais de 2 downloads simultâneos no mod-wssei."""
    pdf_bytes = build_pdf_bytes(num_pages=1)
    em_voo = 0
    pico_em_voo = 0
    lock = threading.Lock()

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal em_voo, pico_em_voo
        if "/documento/baixar/anexo/" in request.url.path:
            with lock:
                em_voo += 1
                pico_em_voo = max(pico_em_voo, em_voo)
            time.sleep(0.05)
            with lock:
                em_voo -= 1
            return httpx.Response(status_code=200, content=pdf_bytes)
        return httpx.Response(status_code=404)

    http_client = httpx.Client(transport=httpx.MockTransport(handler))
    client = SeiHybridClient(
        config=_rest_config(),
        http_client=http_client,
        max_downloads_sei=2,
        usar_cliente_externo=False,
    )
    client.token = "tok-valido"

    with ThreadPoolExecutor(max_workers=6) as pool:
        res = list(pool.map(lambda idx: client.baixar_documento(f"doc-{idx}"), range(6)))
    http_client.close()

    assert len(res) == 6
    assert all(b == pdf_bytes for b in res)
    assert pico_em_voo <= 2


# ==============================================================================
# 4. Roteamento Híbrido (SOAP vs REST) e Ciclo Completo Contra mock_sei_server
# ==============================================================================


@pytest.mark.filterwarnings("ignore:.*timeout.*:DeprecationWarning:starlette.testclient")
def test_ciclo_completo_hibrido_contra_mock_sei_server() -> None:  # noqa: PLR0915
    """Exercita ciclo completo REST + SOAP v5.0 contra o servidor FastAPI mock_sei_server.py."""
    mock_sei_server.resetar_estado_mock()

    with TestClient(mock_sei_server.app) as test_http:
        rest_cfg = SeiConfig(
            base_url="http://testserver",
            usuario="bot_triagem",
            senha="senha_mock",
            id_unidade=mock_sei_server.VALID_UNIDADE_ID,
            orgao=12,
        )
        soap_cfg = SeiSoapConfig(
            url="http://testserver/ws/SeiWS.php",
            sistema=mock_sei_server.VALID_SOAP_SISTEMA,
            chave=mock_sei_server.VALID_SOAP_CHAVE,
            unidade_id=mock_sei_server.VALID_UNIDADE_ID,
            max_rps=50.0,
        )
        client = SeiHybridClient(
            config=rest_cfg,
            soap_config=soap_cfg,
            http_client=test_http,
            soap_http_client=test_http,
            usar_cliente_externo=False,
        )
        assert isinstance(client, ModWsseiClient)
        assert client.soap_habilitado is True

        # 1. Catálogos via SOAP v5.0 (quadro real atual de 4 jaristas ativos)
        usuarios = client.listar_usuarios_unidade()
        assert len(usuarios) == 4
        assert {u.sigla for u in usuarios} == {"26235578", "02994119", "26235232", "26220216"}

        marcadores = client.listar_marcadores_unidade()
        marc_joao_julgados = next(m for m in marcadores if m.nome == "JOAO - JULGADOS")
        marc_tatiane_julgar = next(m for m in marcadores if m.nome == "TATIANE - JULGAR")
        assert any(m.nome == "FERNANDA - JULGAR" and m.ativo for m in marcadores)
        marc_inativo = next(m for m in marcadores if m.nome == "LEGADO - INATIVO")
        assert marc_inativo.ativo is False

        series = client.listar_series_documento()
        serie_parecer = next(s for s in series if s.nome == "Parecer")
        assert serie_parecer.id_serie == "414"

        # 2. Descoberta da caixa e download de recurso via REST
        processos = client.listar_processos_caixa()
        assert len(processos) == 5
        proc_sem_relator = next(p for p in processos if p["id_procedimento_sei"] == "10005")
        assert proc_sem_relator["usuario_atribuido_sigla"] is None

        ids_csv, proto_doc, pdf_bytes = client.obter_pdf_recurso_com_metadados("10005")
        assert ids_csv == "doc_10005"
        assert proto_doc == "2110005"
        assert pdf_bytes.startswith(b"%PDF")

        # 3. Consulta de estado e documento via SOAP
        proc_soap = client.consultar_procedimento_soap("2026-00005/JARI")
        assert proc_soap.id_procedimento == "10005"
        assert proc_soap.aberto_na_unidade is True
        assert proc_soap.atribuido_sigla is None

        doc_soap = client.consultar_documento_soap("2110005")
        assert doc_soap.id_documento == "doc_10005"
        assert doc_soap.protocolo_procedimento == "2026-00005/JARI"

        # 4. Atribuição e definição de marcadores em lote via SOAP
        tatiane = next(u for u in usuarios if u.sigla == "26220216")
        assert client.atribuir_processo("2026-00005/JARI", tatiane.id_usuario) is True

        assert (
            client.definir_marcadores(
                [
                    DefinicaoMarcadorInput(
                        protocolo_procedimento="2026-00001/JARI",
                        id_marcador=marc_joao_julgados.id_marcador,
                        texto="Verde intempestivo - parecer incluído",
                    ),
                    DefinicaoMarcadorInput(
                        protocolo_procedimento="2026-00005/JARI",
                        id_marcador=marc_tatiane_julgar.id_marcador,
                        texto="Distribuído para revisão HITL",
                    ),
                ]
            )
            is True
        )

        # Confirma reflexão imediata em SOAP e REST
        proc_soap_apos = client.consultar_procedimento_soap("2026-00005/JARI")
        assert proc_soap_apos.atribuido_sigla == "26220216"
        assert proc_soap_apos.atribuido_id == tatiane.id_usuario

        andamentos = client.listar_andamentos_marcadores("2026-00005/JARI")
        assert len(andamentos) == 1
        assert andamentos[0].nome_marcador == "TATIANE - JULGAR"
        assert andamentos[0].ativo is True

        # 5. Geração de Parecer desacoplada: Opção B (REST modelo padrão) e alternativa SOAP HTML
        parecer_rest = client.criar_parecer(
            ParecerInput(
                id_procedimento="10001",
                protocolo_procedimento="2026-00001/JARI",
                id_serie=serie_parecer.id_serie,
                protocolo_modelo="0304913",
                descricao="PUBLICAR INTEMPESTIVO",
            )
        )
        assert parecer_rest.via == "rest_modelo"
        assert parecer_rest.id_documento
        assert parecer_rest.protocolo_formatado.startswith("0")

        parecer_soap = client.criar_parecer(
            ParecerInput(
                id_procedimento="10005",
                protocolo_procedimento="2026-00005/JARI",
                id_serie=serie_parecer.id_serie,
                conteudo_html="<html><body><p>Parecer via SOAP HTML</p></body></html>",
                descricao="PARECER SOAP",
            ),
            modo_parecer="soap_html",
        )
        assert parecer_soap.via == "soap_html"
        assert parecer_soap.id_documento

        # Verifica que ambos os pareceres aparecem na listagem REST e consulta SOAP
        docs_10001 = client.listar_documentos_processo("10001")
        assert any(d["protocolo_formatado"] == parecer_rest.protocolo_formatado for d in docs_10001)
        doc_parecer_soap = client.consultar_documento_soap(parecer_soap.protocolo_formatado)
        assert doc_parecer_soap.serie_nome == "Parecer"
        assert doc_parecer_soap.assinado is False


def test_roteamento_sem_soap_configurado_lanca_erro_claro_sem_quebrar_rest() -> None:
    """Garante que ModWsseiClient legado sem SOAP continua 100% funcional no REST e avisa no SOAP."""

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/processo/listar"):
            return json_response({"sucesso": True, "total": "0", "data": []})
        return httpx.Response(status_code=404)

    http_client = httpx.Client(transport=httpx.MockTransport(handler))
    client = ModWsseiClient(config=_rest_config(), http_client=http_client, usar_cliente_externo=False)
    client.token = "tok"

    assert client.soap_habilitado is False
    assert client.listar_processos_caixa() == []
    with pytest.raises(SeiSoapError, match=r"SOAP v5\.0 não configurado"):
        client.listar_usuarios_unidade()
    http_client.close()


# ==============================================================================
# 5. Persistência de protocolo_documento_sei sem tocar predicoes_pipeline
# ==============================================================================


def _trocar_nome_banco(db_url: str, novo_banco: str) -> str:
    parsed = urlparse(db_url)
    return urlunparse(parsed._replace(path=f"/{novo_banco}"))


@pytest.fixture
def temp_pg_db_url() -> Any:
    """Cria banco temporário local com migrações 001..013 se PostgreSQL local estiver acessível."""
    base_url = resolver_banco_url(is_local=True)
    base_admin_url = _trocar_nome_banco(base_url, "postgres")
    db_name = f"smtr_hybrid_test_{uuid.uuid4().hex[:10]}"
    try:
        admin_conn = psycopg2.connect(base_admin_url, connect_timeout=3)
    except psycopg2.OperationalError as exc:
        pytest.skip(f"PostgreSQL local indisponível para teste de integração: {exc}")
    admin_conn.autocommit = True
    try:
        with admin_conn.cursor() as cur:
            cur.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(db_name)))
    finally:
        admin_conn.close()

    test_url = _trocar_nome_banco(base_url, db_name)
    try:
        aplicar_migracoes(
            db_url=test_url,
            diretorios=[DIR_MIGRACOES_MCP_PADRAO, DIR_MIGRACOES_PIPELINE_PADRAO],
            a_partir_de=1,
            ambiente="dev",
        )
        yield test_url
    finally:
        cleanup = psycopg2.connect(base_admin_url)
        cleanup.autocommit = True
        try:
            with cleanup.cursor() as cur:
                cur.execute(
                    "SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
                    "WHERE datname = %s AND pid <> pg_backend_pid()",
                    (db_name,),
                )
                cur.execute(sql.SQL("DROP DATABASE IF EXISTS {}").format(sql.Identifier(db_name)))
        finally:
            cleanup.close()


@pytest.mark.filterwarnings("ignore:.*timeout.*:DeprecationWarning:starlette.testclient")
def test_consulta_rest_e_soap_persiste_protocolo_documento_sei_preservando_predicoes(
    temp_pg_db_url: str,
) -> None:
    """Confirma persistência de protocolo_documento_sei via REST e SOAP sem alterar predições já gravadas."""
    mock_sei_server.resetar_estado_mock()
    proc_uuid_rest = str(uuid.uuid4())
    proc_uuid_soap = str(uuid.uuid4())

    conn = psycopg2.connect(temp_pg_db_url)
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO public.processos_administrativos (
                    processo_id, numero_processo_sei, id_procedimento_sei, id_documento_sei,
                    protocolo_documento_sei, numero_auto_infracao, data_autuacao, origem_lote
                ) VALUES
                    (%s, '2026-00001/JARI', '10001', 'doc_10001', NULL, 'AUTO_01', '2026-03-01', 'MENSAL'),
                    (%s, '2026-00002/JARI', '10002', 'doc_10002', NULL, 'AUTO_02', '2026-03-02', 'MENSAL')
                """,
                (proc_uuid_rest, proc_uuid_soap),
            )
            cur.execute(
                """
                INSERT INTO public.predicoes_pipeline (
                    processo_id, modelo_llm, versao_prompt, id_documento_sei,
                    n1_classe_predita, n1_encaminhamento, n1_cot_justificativa,
                    n1_lauda_evidencia, n1_frase_citada, n1_tipo_citacao,
                    feat_fuzz_ratio, feat_token_containment, feat_exact_match,
                    feat_adversarial_density, feat_sim_centroid_pred, feat_mahalanobis_dist,
                    feat_is_manuscrito, feat_tesseract_mean_conf,
                    probabilidade_calibrada_n1, conjunto_conformal, tamanho_conjunto_conformal,
                    estagio2_executado, probabilidade_final, rota_execucao, faixa_operacional,
                    tempo_execucao_s, custo_estimado_usd
                ) VALUES
                    (%s, 'vertex/gemini-3.7-flash', 'v4_baseline', 'doc_10001',
                     'hipotese_esgotada', 'INDEFERIR', 'Justificativa preservada 1',
                     1, 'Frase 1', 'FATO_DECLARADO',
                     0.92, 0.91, 1.0, 0.03, 0.91, 1.2, 0.0, 0.96,
                     0.97, ARRAY['hipotese_esgotada'], 1, FALSE, 0.97, 'N1_DIRETO', 'VERDE', 4.32, 0.0018),
                    (%s, 'vertex/gemini-3.7-flash', 'v4_baseline', 'doc_10002',
                     'prescricao', 'ARQUIVAR', 'Justificativa preservada 2',
                     1, 'Frase 2', 'FATO_DECLARADO',
                     0.91, 0.90, 1.0, 0.04, 0.90, 1.3, 0.0, 0.95,
                     0.96, ARRAY['prescricao'], 1, FALSE, 0.96, 'N1_DIRETO', 'VERDE', 3.91, 0.0015)
                """,
                (proc_uuid_rest, proc_uuid_soap),
            )
        conn.commit()
    finally:
        conn.close()

    with TestClient(mock_sei_server.app) as test_http:
        client = SeiHybridClient(
            config=SeiConfig(
                base_url="http://testserver",
                usuario="bot_triagem",
                senha="senha_mock",
                id_unidade=mock_sei_server.VALID_UNIDADE_ID,
                orgao=12,
            ),
            soap_config=SeiSoapConfig(
                url="http://testserver/ws/SeiWS.php",
                sistema=mock_sei_server.VALID_SOAP_SISTEMA,
                chave=mock_sei_server.VALID_SOAP_CHAVE,
                unidade_id=mock_sei_server.VALID_UNIDADE_ID,
                max_rps=50.0,
            ),
            http_client=test_http,
            soap_http_client=test_http,
            usar_cliente_externo=False,
            db_url=temp_pg_db_url,
        )

        # Via REST GET /documento/listar/{id}
        docs = client.listar_documentos_processo("10001")
        assert docs[0]["protocolo_formatado"] == "2110001"

        # Via SOAP consultarDocumento
        doc_soap = client.consultar_documento_soap("2110002")
        assert doc_soap.protocolo_formatado == "2110002"

    conn = psycopg2.connect(temp_pg_db_url)
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT p.id_procedimento_sei, p.protocolo_documento_sei,
                       pr.tempo_execucao_s, pr.custo_estimado_usd
                FROM public.processos_administrativos p
                JOIN public.predicoes_pipeline pr ON pr.processo_id = p.processo_id
                ORDER BY p.id_procedimento_sei
                """
            )
            linhas = cur.fetchall()
    finally:
        conn.close()

    assert len(linhas) == 2
    assert linhas[0][0] == "10001"
    assert linhas[0][1] == "2110001"
    assert float(linhas[0][2]) == pytest.approx(4.32)
    assert float(linhas[0][3]) == pytest.approx(0.0018)

    assert linhas[1][0] == "10002"
    assert linhas[1][1] == "2110002"
    assert float(linhas[1][2]) == pytest.approx(3.91)
    assert float(linhas[1][3]) == pytest.approx(0.0015)


def test_nivel_acesso_restrito_padrao_e_fallback_rest_somente_leitura() -> None:
    """Confirma padrão restrito ('1'), extração de data e fallback REST somente leitura sem permitir escritas."""
    assert NIVEL_ACESSO_PARECER_PADRAO == "1"
    assert ConfigAcoesSEI().nivel_acesso_parecer == "1"
    assert ParecerInput("100", "000310.000001/2026-00", "191").nivel_acesso == "1"
    assert extrair_data_nome_arquivo("RA40072497_260305_110401.pdf") == date(2026, 3, 5)
    assert extrair_data_nome_arquivo("documento_sem_data.pdf") is None

    def handler(request: httpx.Request) -> httpx.Response:  # noqa: PLR0911
        path = request.url.path
        if path.endswith("/autenticar"):
            return json_response(
                {
                    "sucesso": True,
                    "data": {
                        "token": "tok-fb",
                        "loginData": {
                            "IdUsuario": "100142718",
                            "sigla": "26235578",
                            "nome": "JOAO GABRIEL MACHADO",
                            "IdUnidadeAtual": "110000715",
                        },
                    },
                }
            )
        if path.endswith("/usuario/listar"):
            assert request.url.params.get("unidade") == "110000715"
            return json_response(
                {
                    "sucesso": True,
                    "data": [{"id_usuario": "100006285", "sigla": "02190577", "nome": "PRISCILA FERNANDES PEREIRA"}],
                }
            )
        if path.endswith("/usuario/pesquisar"):
            return json_response(
                {
                    "sucesso": True,
                    "data": [
                        {
                            "id_usuario": "100002262",
                            "sigla": "TATIANE CARRILHO RIBEIRO (26220216)",
                            "nome": "TATIANE CARRILHO RIBEIRO",
                        }
                    ],
                }
            )
        if path.endswith("/marcador/pesquisar"):
            return json_response(
                {
                    "sucesso": True,
                    "total": 1,
                    "data": [{"id": "22842", "nome": "TATIANE - JULGAR", "ativo": "S"}],
                }
            )
        if path.endswith("/documento/tipo/pesquisar"):
            filtro = request.url.params.get("filter")
            if filtro == "Parecer":
                return json_response({"sucesso": True, "data": [{"id": "191", "nome": "Parecer"}]})
            return json_response({"sucesso": True, "data": []})
        if path.endswith("/processo/listar") and request.url.params.get("id") == "2596797":
            return json_response(
                {
                    "sucesso": True,
                    "total": 1,
                    "data": [
                        {
                            "id": "2596797",
                            "atributos": {
                                "idProcedimento": "2596797",
                                "numero": "000310.002530/2026-36",
                                "descricao": "RA40072497",
                                "marcador": [],
                                "status": {"nivelAcessoGlobal": "1", "documentoRestrito": "S"},
                            },
                        }
                    ],
                }
            )
        if path.endswith("/atividade/listar"):
            return json_response(
                {
                    "sucesso": True,
                    "data": [
                        {"id": "2", "atributos": {"data": "06/03/2026", "hora": "10:00:00"}},
                        {"id": "1", "atributos": {"data": "05/03/2026", "hora": "09:15:00"}},
                    ],
                }
            )
        return httpx.Response(status_code=404)

    http_client = httpx.Client(transport=httpx.MockTransport(handler))
    cfg = SeiConfig(
        base_url="https://sei.local/api/v2",
        usuario="26235578",
        senha="x",
        id_unidade="110000715",
        orgao=12,
    )
    client = SeiHybridClient(
        config=cfg,
        http_client=http_client,
        usar_cliente_externo=False,
        permitir_fallback_rest_leitura=True,
    )
    client.autenticar()

    usuarios = client.listar_usuarios_unidade(logins_adicionais=["26220216", "26235578", "02190577"])
    assert {u.sigla for u in usuarios} == {"02190577", "26220216", "26235578"}

    marcadores = client.listar_marcadores_unidade()
    assert len(marcadores) == 1
    assert marcadores[0].id_marcador == "22842"

    series = client.listar_series_documento()
    assert any(s.id_serie == "191" and s.nome == "Parecer" for s in series)

    assert client.consultar_data_autuacao_processo("2596797") == "2026-03-05"

    proc_snap = client.consultar_procedimento_soap("000310.002530/2026-36", id_procedimento="2596797")
    assert proc_snap.nivel_acesso == "restrito"
    assert proc_snap.aberto_na_unidade is True
    assert client.listar_andamentos_marcadores("000310.002530/2026-36", id_procedimento="2596797") == []

    # Escritas continuam exigindo SOAP explicitamente
    with pytest.raises(SeiSoapError, match=r"SOAP v5\.0 não configurado"):
        client.atribuir_processo("000310.002530/2026-36", "100002262")
    assert client.metricas_rest["total_chamadas"] >= 5
    http_client.close()


def test_criar_documento_interno_envia_hipotese_legal_apenas_para_restrito() -> None:
    """Garante idHipoteseLegal='4' para parecer restrito e vazio quando público."""
    captured_forms: list[dict[str, str]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/documento/tipo/template"):
            return httpx.Response(
                status_code=200,
                json={
                    "sucesso": True,
                    "data": {
                        "obrigatoriedadeInteressado": "0",
                        "obrigatoriedadeHipoteseLegal": "2",
                        "interessados": [],
                    },
                },
            )
        if request.url.path.endswith("/interno/criar"):
            parsed = {k: v[0] for k, v in parse_qs(request.content.decode("utf-8"), keep_blank_values=True).items()}
            captured_forms.append(parsed)
            return httpx.Response(
                status_code=200,
                json={
                    "sucesso": True,
                    "data": {
                        "idDocumento": f"900{len(captured_forms)}",
                        "protocoloDocumentoFormatado": f"784400{len(captured_forms)}",
                    },
                },
            )
        return httpx.Response(status_code=404)

    http_client = httpx.Client(transport=httpx.MockTransport(handler))
    client = SeiHybridClient(config=_rest_config(), http_client=http_client, usar_cliente_externo=False)
    client.token = "tok-valido"

    res_restrito = client.criar_parecer(
        ParecerInput(
            protocolo_procedimento="000351.002287/2026-70",
            id_procedimento="2712886",
            id_serie="191",
            protocolo_modelo="0307182",
            nivel_acesso="restrito",
            descricao="PUBLICAR INTEMPESTIVO",
        )
    )
    res_publico = client.criar_parecer(
        ParecerInput(
            protocolo_procedimento="000351.002288/2026-14",
            id_procedimento="2713383",
            id_serie="191",
            protocolo_modelo="0304913",
            nivel_acesso="publico",
            id_hipotese_legal="4",
            descricao="PUBLICAR INTEMPESTIVO",
        )
    )
    http_client.close()

    assert res_restrito.id_documento == "9001"
    assert res_publico.id_documento == "9002"
    assert captured_forms[0]["nivelAcesso"] == "1"
    assert captured_forms[0]["idHipoteseLegal"] == "4"
    assert captured_forms[0]["protocoloDocumentoModelo"] == "0307182"
    assert captured_forms[1]["nivelAcesso"] == "0"
    assert captured_forms[1]["idHipoteseLegal"] == ""


def test_soap_escrita_recusada_por_configuracao_faz_fallback_rest_e_sanitiza_texto() -> None:
    """SOAP Fault 'Nenhuma operação configurada' alterna para REST sequencial sem mojibake e faz cache."""
    soap_posts: list[str] = []
    rest_posts: list[tuple[str, dict[str, str]]] = []

    def _soap_fault_xml(msg: str) -> bytes:
        return (
            '<?xml version="1.0" encoding="UTF-8"?>'
            '<SOAP-ENV:Envelope xmlns:SOAP-ENV="http://schemas.xmlsoap.org/soap/envelope/">'
            "<SOAP-ENV:Body><SOAP-ENV:Fault>"
            "<faultcode>INFRA_VALIDACAO</faultcode>"
            f"<faultstring>{msg}</faultstring>"
            "</SOAP-ENV:Fault></SOAP-ENV:Body></SOAP-ENV:Envelope>"
        ).encode("utf-8")

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if request.method == "GET" and (path.endswith("SeiWS.php") or path.endswith("controlador_ws.php")):
            return httpx.Response(status_code=200, content=mock_sei_server._gerar_wsdl_sei_mock())
        if path.endswith("SeiWS.php") and request.method == "POST":
            body = request.content.decode("utf-8", errors="replace")
            if "atribuirProcesso" in body:
                soap_posts.append("atribuirProcesso")
                return httpx.Response(
                    status_code=500,
                    content=_soap_fault_xml(
                        "Nenhuma operação configurada para [atribuirProcesso] no serviço [TRIA-SEI]."
                    ),
                )
            if "definirMarcador" in body:
                soap_posts.append("definirMarcador")
                return httpx.Response(
                    status_code=500,
                    content=_soap_fault_xml(
                        "Nenhuma operação configurada para [definirMarcador] no serviço [TRIA-SEI]."
                    ),
                )
        if path.endswith("/processo/atribuir"):
            parsed = {k: v[0] for k, v in parse_qs(request.content.decode("utf-8"), keep_blank_values=True).items()}
            rest_posts.append((path, parsed))
            return httpx.Response(status_code=200, json={"sucesso": True, "data": {}})
        if "/marcador/processo/" in path and path.endswith("/marcar"):
            parsed = {k: v[0] for k, v in parse_qs(request.content.decode("utf-8"), keep_blank_values=True).items()}
            rest_posts.append((path, parsed))
            return httpx.Response(status_code=200, json={"sucesso": True, "data": {}})
        return httpx.Response(status_code=404)

    http_client = httpx.Client(transport=httpx.MockTransport(handler))
    soap = SeiSoapClient(_soap_config(), http_client=http_client)
    client = SeiHybridClient(
        config=_rest_config(),
        soap_client=soap,
        http_client=http_client,
        usar_cliente_externo=False,
    )
    client.token = "tok-valido"

    assert client.atribuir_processo("000351.002287/2026-70", "100002262") is True
    assert client.atribuir_processo("000351.002288/2026-14", "100142718") is True
    assert (
        client.definir_marcadores(
            [
                DefinicaoMarcadorInput(
                    protocolo_procedimento="000351.002287/2026-70",
                    id_marcador="2856",
                    texto="Triagem automática SMTR",
                )
            ],
            ids_procedimento={"000351.002287/2026-70": "2712886"},
        )
        is True
    )
    assert (
        client.definir_marcadores(
            [
                DefinicaoMarcadorInput(
                    protocolo_procedimento="000301.004377/2026-91",
                    id_marcador="1105",
                    texto="Distribuído pela pipeline SMTR",
                )
            ],
            ids_procedimento={"000301.004377/2026-91": "2723196"},
        )
        is True
    )
    http_client.close()

    # Cada operação SOAP foi tentada apenas 1x e depois cacheada como não configurada
    assert soap_posts == ["atribuirProcesso", "definirMarcador"]
    assert len(rest_posts) == 4
    assert rest_posts[0][0].endswith("/processo/atribuir")
    assert rest_posts[2][0].endswith("/marcador/processo/2712886/marcar")
    # Texto sanitizado para ASCII puro (evita mojibake UTF-8->Latin-1 no mod-wssei PHP)
    assert rest_posts[2][1]["texto"] == "Triagem automatica SMTR"
    assert rest_posts[3][1]["texto"] == "Distribuido pela pipeline SMTR"


@pytest.mark.parametrize("modo_falha", ["timeout", "http_504"])
def test_soap_escrita_timeout_ou_504_nunca_faz_fallback_rest(modo_falha: str) -> None:
    """Erro ambíguo (timeout/504) em escrita SOAP NUNCA dispara fallback REST (evita duplicação)."""
    rest_writes = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal rest_writes
        path = request.url.path
        if request.method == "GET" and (path.endswith("SeiWS.php") or path.endswith("controlador_ws.php")):
            return httpx.Response(status_code=200, content=mock_sei_server._gerar_wsdl_sei_mock())
        if path.endswith("SeiWS.php") and request.method == "POST":
            if modo_falha == "timeout":
                raise httpx.ReadTimeout("timeout escrita SOAP", request=request)
            return httpx.Response(status_code=504)
        rest_writes += 1
        return httpx.Response(status_code=200, json={"sucesso": True, "data": {}})

    http_client = httpx.Client(transport=httpx.MockTransport(handler))
    soap = SeiSoapClient(_soap_config(), http_client=http_client)
    client = SeiHybridClient(
        config=_rest_config(),
        soap_client=soap,
        http_client=http_client,
        usar_cliente_externo=False,
    )
    client.token = "tok-valido"

    with pytest.raises(SeiSoapIndisponivel):
        client.atribuir_processo("000351.002287/2026-70", "100002262")
    with pytest.raises(SeiSoapIndisponivel):
        client.definir_marcadores(
            [
                DefinicaoMarcadorInput(
                    protocolo_procedimento="000351.002287/2026-70",
                    id_marcador="2856",
                    texto="Teste",
                )
            ],
            ids_procedimento={"000351.002287/2026-70": "2712886"},
        )
    http_client.close()

    assert rest_writes == 0


def test_cache_template_documento_por_serie_nivel_sem_vazar_interessados() -> None:
    """Cacheia GET /documento/tipo/template por (id_serie, nivel_acesso) sem vazar interessados entre processos."""
    template_calls: list[tuple[str, str]] = []
    criar_forms: list[dict[str, str]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/documento/tipo/template"):
            serie = request.url.params.get("id", "")
            proc = request.url.params.get("procedimento", "")
            template_calls.append((serie, proc))
            return httpx.Response(
                status_code=200,
                json={
                    "sucesso": True,
                    "data": {
                        "permiteInteressados": True,
                        "nivelAcessoPermitido": {"publico": True, "restrito": True, "sigiloso": False},
                        "obrigatoriedadeHipoteseLegal": "2",
                        "interessados": [{"id": f"cidadao_{proc}", "nome": f"Pessoa {proc}"}],
                    },
                },
            )
        if request.url.path.endswith("/interno/criar"):
            parsed = {k: v[0] for k, v in parse_qs(request.content.decode("utf-8"), keep_blank_values=True).items()}
            criar_forms.append(parsed)
            idx = len(criar_forms)
            return httpx.Response(
                status_code=200,
                json={
                    "sucesso": True,
                    "data": {"idDocumento": f"910{idx}", "protocoloDocumentoFormatado": f"784910{idx}"},
                },
            )
        return httpx.Response(status_code=404)

    http_client = httpx.Client(transport=httpx.MockTransport(handler))
    client = SeiHybridClient(config=_rest_config(), http_client=http_client, usar_cliente_externo=False)
    client.token = "tok-valido"

    for pid, serie, proto in (
        ("2001", "191", "0304913"),
        ("2002", "191", "0307182"),
        ("2003", "191", "0303194"),
        ("2004", "5", "3037983"),
    ):
        client.criar_parecer(
            ParecerInput(
                protocolo_procedimento=f"000351.00{pid}/2026-00",
                id_procedimento=pid,
                id_serie=serie,
                protocolo_modelo=proto,
                nivel_acesso="restrito",
            )
        )
    http_client.close()

    # Apenas 1 GET /documento/tipo/template por (id_serie, nivel_acesso)
    assert template_calls == [("191", "2001"), ("5", "2004")]
    assert client.metricas_cache["template_documento"] == {"hits": 2, "misses": 2, "chaves": 2}
    # 1º processo usa seu próprio interessado; processos subsequentes no cache NÃO herdam interessado do 1º!
    assert criar_forms[0]["interessados"] == "cidadao_2001"
    assert criar_forms[1]["interessados"] == ""
    assert criar_forms[2]["interessados"] == ""
    assert criar_forms[3]["idSerie"] == "5"


def test_descoberta_automatica_serie_modelo_via_soap_com_cache_parecer_vs_despacho() -> None:
    """Descobre IdSerie real (Parecer 191 vs Despacho 5) de modelos Favoritos via SOAP com cache em memória."""
    soap_consultas: list[str] = []

    def _xml_doc(proto: str, serie_id: str, serie_nome: str) -> bytes:
        return (
            '<?xml version="1.0" encoding="UTF-8"?>'
            '<SOAP-ENV:Envelope xmlns:SOAP-ENV="http://schemas.xmlsoap.org/soap/envelope/">'
            "<SOAP-ENV:Body><consultarDocumentoResponse><parametros>"
            "<IdProcedimento>999</IdProcedimento>"
            "<ProcedimentoFormatado>000351.000999/2026-00</ProcedimentoFormatado>"
            f"<IdDocumento>8{proto}</IdDocumento>"
            f"<DocumentoFormatado>{proto}</DocumentoFormatado>"
            f"<Serie><IdSerie>{serie_id}</IdSerie><Nome>{serie_nome}</Nome></Serie>"
            "</parametros></consultarDocumentoResponse></SOAP-ENV:Body></SOAP-ENV:Envelope>"
        ).encode("utf-8")

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if request.method == "GET" and (path.endswith("SeiWS.php") or path.endswith("controlador_ws.php")):
            return httpx.Response(status_code=200, content=mock_sei_server._gerar_wsdl_sei_mock())
        if path.endswith("SeiWS.php") and request.method == "POST":
            body = request.content.decode("utf-8", errors="replace")
            if "0135601" in body:
                soap_consultas.append("0135601")
                return httpx.Response(status_code=200, content=_xml_doc("0135601", "191", "Parecer"))
            if "3037983" in body:
                soap_consultas.append("3037983")
                return httpx.Response(status_code=200, content=_xml_doc("3037983", "5", "Despacho"))
        return httpx.Response(status_code=404)

    http_client = httpx.Client(transport=httpx.MockTransport(handler))
    soap = SeiSoapClient(_soap_config(), http_client=http_client)
    client = SeiHybridClient(
        config=_rest_config(),
        soap_client=soap,
        http_client=http_client,
        usar_cliente_externo=False,
    )

    s1 = client.resolver_serie_modelo_favorito("0135601")
    s1_cached = client.resolver_serie_modelo_favorito("0135601")
    s2 = client.resolver_serie_modelo_favorito("3037983")
    s2_cached = client.resolver_serie_modelo_favorito("3037983")
    http_client.close()

    assert s1 is not None
    assert s1.id_serie == "191"
    assert s1.nome == "Parecer"
    assert s1_cached == s1
    assert s2 is not None
    assert s2.id_serie == "5"
    assert s2.nome == "Despacho"
    assert s2_cached == s2
    assert soap_consultas == ["0135601", "3037983"]
    assert client.metricas_cache["serie_modelo"] == {"hits": 2, "misses": 2, "chaves": 2}


def test_soap_atribuir_recusado_por_tipo_processo_mantem_soap_ativo_para_outros() -> None:
    """Recusa SOAP restrita 'com tipo de processo [...]' cai para REST só naquele caso sem desligar SOAP."""
    soap_calls: list[str] = []
    rest_calls: list[str] = []

    def _fault(msg: str) -> bytes:
        return (
            '<?xml version="1.0" encoding="UTF-8"?>'
            '<SOAP-ENV:Envelope xmlns:SOAP-ENV="http://schemas.xmlsoap.org/soap/envelope/">'
            "<SOAP-ENV:Body><SOAP-ENV:Fault>"
            "<faultcode>INFRA_VALIDACAO</faultcode>"
            f"<faultstring>{msg}</faultstring>"
            "</SOAP-ENV:Fault></SOAP-ENV:Body></SOAP-ENV:Envelope>"
        ).encode("utf-8")

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if request.method == "GET" and (path.endswith("SeiWS.php") or path.endswith("controlador_ws.php")):
            return httpx.Response(status_code=200, content=mock_sei_server._gerar_wsdl_sei_mock())
        if path.endswith("SeiWS.php") and request.method == "POST":
            body = request.content.decode("utf-8", errors="replace")
            if "2026-0001/LEGADO" in body:
                soap_calls.append("2026-0001/LEGADO")
                return httpx.Response(
                    status_code=500,
                    content=_fault(
                        "Nenhuma operação configurada para [atribuirProcesso] no serviço [Integração] "
                        "com tipo de processo [SERVIÇOS PRESTADOS AO CIDADÃO] na unidade [110000715]."
                    ),
                )
            soap_calls.append("2026-0002/MULTA")
            return httpx.Response(
                status_code=200,
                content=(
                    '<?xml version="1.0" encoding="UTF-8"?>'
                    '<SOAP-ENV:Envelope xmlns:SOAP-ENV="http://schemas.xmlsoap.org/soap/envelope/">'
                    "<SOAP-ENV:Body><atribuirProcessoResponse><parametros>true</parametros>"
                    "</atribuirProcessoResponse></SOAP-ENV:Body></SOAP-ENV:Envelope>"
                ),
            )
        if path.endswith("/processo/atribuir"):
            rest_calls.append(request.content.decode("utf-8"))
            return httpx.Response(status_code=200, json={"sucesso": True, "data": {}})
        return httpx.Response(status_code=404)

    http_client = httpx.Client(transport=httpx.MockTransport(handler))
    soap = SeiSoapClient(_soap_config(), http_client=http_client)
    client = SeiHybridClient(
        config=_rest_config(),
        soap_client=soap,
        http_client=http_client,
        usar_cliente_externo=False,
    )
    client.token = "tok"

    assert client.atribuir_processo("2026-0001/LEGADO", "1001") is True
    assert client.atribuir_processo("2026-0002/MULTA", "1001") is True
    http_client.close()

    assert soap_calls == ["2026-0001/LEGADO", "2026-0002/MULTA"]
    assert len(rest_calls) == 1


def test_soap_fault_cache_por_tipo_processo_bypassa_roundtrip_repetido() -> None:
    """Após 1ª recusa SOAP para um tipo de processo, próximas chamadas desse tipo vão direto ao REST."""
    soap_atrib_calls: list[str] = []
    rest_atrib_calls: list[str] = []

    def _fault(msg: str) -> bytes:
        return (
            '<?xml version="1.0" encoding="UTF-8"?>'
            '<SOAP-ENV:Envelope xmlns:SOAP-ENV="http://schemas.xmlsoap.org/soap/envelope/">'
            "<SOAP-ENV:Body><SOAP-ENV:Fault>"
            "<faultcode>INFRA_VALIDACAO</faultcode>"
            f"<faultstring>{msg}</faultstring>"
            "<detail><item><key>infra_tipo_excecao</key><value>INFRA_VALIDACAO</value></item></detail>"
            "</SOAP-ENV:Fault></SOAP-ENV:Body></SOAP-ENV:Envelope>"
        ).encode("utf-8")

    def _consulta_ok(proto: str, id_proc: str, id_tipo: str, nome_tipo: str) -> bytes:
        return (
            '<?xml version="1.0" encoding="UTF-8"?>'
            '<SOAP-ENV:Envelope xmlns:SOAP-ENV="http://schemas.xmlsoap.org/soap/envelope/">'
            "<SOAP-ENV:Body><consultarProcedimentoResponse><parametros>"
            f"<IdProcedimento>{id_proc}</IdProcedimento>"
            f"<ProcedimentoFormatado>{proto}</ProcedimentoFormatado>"
            f"<TipoProcedimento><IdTipoProcedimento>{id_tipo}</IdTipoProcedimento><Nome>{nome_tipo}</Nome></TipoProcedimento>"
            "<NivelAcessoLocal>0</NivelAcessoLocal><NivelAcessoGlobal>0</NivelAcessoGlobal>"
            "<UnidadesProcedimentoAberto><item><Unidade><IdUnidade>110000001</IdUnidade></Unidade></item>"
            "</UnidadesProcedimentoAberto>"
            "</parametros></consultarProcedimentoResponse></SOAP-ENV:Body></SOAP-ENV:Envelope>"
        ).encode("utf-8")

    def handler(request: httpx.Request) -> httpx.Response:  # noqa: PLR0911
        path = request.url.path
        if request.method == "GET" and (path.endswith("SeiWS.php") or path.endswith("controlador_ws.php")):
            return httpx.Response(status_code=200, content=mock_sei_server._gerar_wsdl_sei_mock())
        if path.endswith("SeiWS.php") and request.method == "POST":
            body = request.content.decode("utf-8", errors="replace")
            if "consultarProcedimento" in body:
                if "2026-0001/CIDADAO" in body:
                    return httpx.Response(
                        status_code=200,
                        content=_consulta_ok("2026-0001/CIDADAO", "1", "100000371", "SERVIÇOS PRESTADOS AO CIDADÃO"),
                    )
                if "2026-0002/CIDADAO" in body:
                    return httpx.Response(
                        status_code=200,
                        content=_consulta_ok("2026-0002/CIDADAO", "2", "100000371", "SERVIÇOS PRESTADOS AO CIDADÃO"),
                    )
                return httpx.Response(
                    status_code=200,
                    content=_consulta_ok("2026-0003/MULTA", "3", "100000999", "RECURSO DE MULTA"),
                )
            if "atribuirProcesso" in body:
                for p in ("2026-0001/CIDADAO", "2026-0002/CIDADAO", "2026-0003/MULTA"):
                    if p in body:
                        soap_atrib_calls.append(p)
                if "CIDADAO" in body:
                    return httpx.Response(
                        status_code=500,
                        content=_fault(
                            "Operação [atribuirProcesso] não autorizada para o serviço [Integração] "
                            "com tipo de processo [SERVIÇOS PRESTADOS AO CIDADÃO]."
                        ),
                    )
                return httpx.Response(
                    status_code=200,
                    content=(
                        '<?xml version="1.0" encoding="UTF-8"?>'
                        '<SOAP-ENV:Envelope xmlns:SOAP-ENV="http://schemas.xmlsoap.org/soap/envelope/">'
                        "<SOAP-ENV:Body><atribuirProcessoResponse><parametros>true</parametros>"
                        "</atribuirProcessoResponse></SOAP-ENV:Body></SOAP-ENV:Envelope>"
                    ),
                )
        if path.endswith("/processo/atribuir"):
            rest_atrib_calls.append(request.content.decode("utf-8"))
            return httpx.Response(status_code=200, json={"sucesso": True, "data": {}})
        return httpx.Response(status_code=404)

    http_client = httpx.Client(transport=httpx.MockTransport(handler))
    soap = SeiSoapClient(_soap_config(), http_client=http_client)
    client = SeiHybridClient(
        config=_rest_config(),
        soap_client=soap,
        http_client=http_client,
        usar_cliente_externo=False,
    )
    client.token = "tok"

    p1 = client.consultar_procedimento_soap("2026-0001/CIDADAO")
    p2 = client.consultar_procedimento_soap("2026-0002/CIDADAO")
    p3 = client.consultar_procedimento_soap("2026-0003/MULTA")
    assert p1.tipo_procedimento_id == "100000371"
    assert p2.tipo_procedimento_nome == "SERVIÇOS PRESTADOS AO CIDADÃO"
    assert p3.tipo_procedimento_nome == "RECURSO DE MULTA"

    # 1º CIDADAO paga 1 round-trip SOAP -> fault -> cacheia tipo -> cai para REST
    assert client.atribuir_processo("2026-0001/CIDADAO", "1001") is True
    # 2º CIDADAO vai DIRETO ao REST sem chamar SOAP!
    assert client.atribuir_processo("2026-0002/CIDADAO", "1001") is True
    # 3º MULTA (outro tipo) continua usando SOAP nativamente!
    assert client.atribuir_processo("2026-0003/MULTA", "1001") is True
    http_client.close()

    assert soap_atrib_calls == ["2026-0001/CIDADAO", "2026-0003/MULTA"]
    assert len(rest_atrib_calls) == 2
    assert client.metricas_cache["soap_fault_bypass"]["hits"] == 1


def test_rest_bloco_assinatura_cria_inclui_e_lista_sem_retry_na_escrita() -> None:
    """Bloco de assinatura via REST: id de ``data.id``, ``documentos`` no form e listagem no formato ``dados``."""
    chamadas: list[tuple[str, str, str]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        corpo = request.content.decode()
        chamadas.append((request.method, request.url.path, corpo))
        if request.url.path.endswith("/bloco/assinatura/criar"):
            return httpx.Response(200, json={"sucesso": True, "data": {"id": "77"}})
        if request.url.path.endswith("/bloco/assinatura/77/documentos/incluir"):
            if "documentos=901" not in corpo:
                return httpx.Response(200, json={"sucesso": False, "mensagem": "documento ausente"})
            return httpx.Response(200, json={"sucesso": True, "mensagem": "ok"})
        if request.url.path.endswith("/bloco/assinatura/77/documentos/listar"):
            dados = [{"atributos": {"idDocumento": "901"}}, {"idDocumento": "902"}]
            return httpx.Response(200, json={"sucesso": True, "data": {"permissoes": {}, "dados": dados}})
        if request.url.path.endswith("/bloco/assinatura/88/documentos/incluir"):
            return httpx.Response(status_code=504, text="Gateway Timeout")
        return httpx.Response(status_code=404)

    http_client = httpx.Client(transport=httpx.MockTransport(handler))
    client = SeiHybridClient(config=_rest_config(), http_client=http_client, usar_cliente_externo=False)
    client.token = "tok-valido"

    assert client.criar_bloco_assinatura("Triagem automática 02/12/2026 10:00 - joao") == "77"
    client.incluir_documento_bloco_assinatura("77", "901")
    assert client.listar_documentos_bloco_assinatura("77") == ["901", "902"]

    with pytest.raises(RuntimeError):
        client.incluir_documento_bloco_assinatura("88", "903")
    http_client.close()

    assert sum(1 for c in chamadas if c[1].endswith("/bloco/assinatura/88/documentos/incluir")) == 1  # sem retry
    assert "descricao=" in chamadas[0][2]
