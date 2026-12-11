"""Testes unitários e de integração PostgreSQL da sincronização diária da caixa do SEI."""

# ruff: noqa: PLR2004

from __future__ import annotations

import logging
import uuid
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from urllib.parse import urlparse, urlunparse

import psycopg2
import pytest
import yaml
from fastapi.testclient import TestClient
from prefect.testing.utilities import prefect_test_harness
from psycopg2 import sql

from pipelines.rj_smtr__triagem_recursos.constants import resolver_banco_url
from pipelines.rj_smtr__triagem_recursos.flow import rj_smtr__triagem_recursos
from pipelines.rj_smtr__triagem_recursos.helpers.db_repository import (
    AtualizacaoAssinaturaEspelho,
    atualizar_assinaturas_espelho,
)
from pipelines.rj_smtr__triagem_recursos.helpers.sei_client import ParecerInput, SeiConfig, SeiHybridClient
from pipelines.rj_smtr__triagem_recursos.helpers.sei_soap import (
    DocumentoSoapSEI,
    ProcedimentoSoapSEI,
    SeiSoapConfig,
)
from pipelines.rj_smtr__triagem_recursos.helpers.sincronizacao_caixa import (
    ConfigSincronizacaoCaixa,
    escolher_estrategia_saidas,
    executar_sincronizacao_diaria_caixa,
)
from pipelines.rj_smtr__triagem_recursos.scripts import mock_sei_server
from pipelines.rj_smtr__triagem_recursos.scripts.migrar_banco_local import (
    DIR_MIGRACOES_MCP_PADRAO,
    DIR_MIGRACOES_PIPELINE_PADRAO,
    aplicar_migracoes,
)


def _trocar_nome_banco(db_url: str, novo_banco: str) -> str:
    parsed = urlparse(db_url)
    return urlunparse(parsed._replace(path=f"/{novo_banco}"))


@pytest.fixture
def pg_temp_sync() -> Any:
    """Cria banco PostgreSQL temporário com todas as migrações (001..015)."""
    base_url = resolver_banco_url(is_local=True)
    admin_url = _trocar_nome_banco(base_url, "postgres")
    nome_db = f"smtr_sync_test_{uuid.uuid4().hex[:10]}"

    try:
        conn_admin = psycopg2.connect(admin_url, connect_timeout=3)
    except psycopg2.OperationalError as exc:
        pytest.skip(f"PostgreSQL local indisponível para testes de sincronização: {exc}")

    conn_admin.autocommit = True
    try:
        with conn_admin.cursor() as cur:
            cur.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(nome_db)))
    finally:
        conn_admin.close()

    test_url = _trocar_nome_banco(base_url, nome_db)
    try:
        aplicar_migracoes(
            test_url,
            diretorios=[DIR_MIGRACOES_MCP_PADRAO, DIR_MIGRACOES_PIPELINE_PADRAO],
        )
        yield test_url
    finally:
        conn_admin = psycopg2.connect(admin_url)
        conn_admin.autocommit = True
        try:
            with conn_admin.cursor() as cur:
                cur.execute(
                    """
                    SELECT pg_terminate_backend(pid)
                    FROM pg_stat_activity
                    WHERE datname = %s AND pid <> pg_backend_pid();
                    """,
                    (nome_db,),
                )
                cur.execute(sql.SQL("DROP DATABASE IF EXISTS {}").format(sql.Identifier(nome_db)))
        finally:
            conn_admin.close()


class _FakeSeiSyncClient:
    """Cliente SEI fake estritamente de leitura para testar assinatura e saída da caixa."""

    def __init__(
        self,
        *,
        docs: dict[str, bool | Exception] | None = None,
        procs: dict[str, bool | Exception] | None = None,
        paginas_rest: list[list[dict[str, Any]] | Exception] | None = None,
        total_caixa_rest: int = 28600,
    ) -> None:
        self.docs = dict(docs or {})
        self.procs = dict(procs or {})
        self.paginas_rest = list(paginas_rest or [])
        self.total_caixa_rest = total_caixa_rest
        self.chamadas_escrita: list[str] = []
        self.chamadas_doc: list[str] = []
        self.chamadas_proc: list[str] = []
        self.chamadas_listar: list[tuple[int, int]] = []
        self.token = "fake-token"

    def listar_pagina_caixa_com_total(
        self,
        *,
        limit: int = 100,
        start: int = 0,
    ) -> tuple[list[dict[str, Any]], int]:
        self.chamadas_listar.append((limit, start))
        if limit == 1 and start == 0:
            return ([], self.total_caixa_rest)
        idx = start // max(1, limit)
        if idx >= len(self.paginas_rest):
            return ([], self.total_caixa_rest)
        item = self.paginas_rest[idx]
        if isinstance(item, Exception):
            raise item
        return (item, self.total_caixa_rest)

    def consultar_documento_soap(
        self,
        protocolo_documento: str,
        *,
        retornar_assinaturas: bool = True,
    ) -> DocumentoSoapSEI:
        assert retornar_assinaturas is True
        self.chamadas_doc.append(protocolo_documento)
        alvo = self.docs[protocolo_documento]
        if isinstance(alvo, Exception):
            raise alvo
        return DocumentoSoapSEI(
            id_documento=f"id_{protocolo_documento}",
            protocolo_formatado=protocolo_documento,
            id_procedimento="1000",
            protocolo_procedimento="",
            serie_id="2",
            serie_nome="Parecer",
            nivel_acesso="1",
            assinado=bool(alvo),
        )

    def consultar_procedimento_soap(
        self,
        protocolo: str,
        *,
        id_procedimento: str | None = None,
    ) -> ProcedimentoSoapSEI:
        self.chamadas_proc.append(protocolo)
        alvo = self.procs[protocolo]
        if isinstance(alvo, Exception):
            raise alvo
        return ProcedimentoSoapSEI(
            id_procedimento=id_procedimento or "1000",
            protocolo=protocolo,
            especificacao="Recurso",
            data_autuacao="01/11/2026",
            nivel_acesso="0",
            aberto_na_unidade=bool(alvo),
        )

    # Qualquer tentativa de escrita deve falhar imediatamente
    def atribuir_processo(self, *_a: Any, **_kw: Any) -> None:
        self.chamadas_escrita.append("atribuir_processo")
        raise AssertionError("Sincronização não pode escrever no SEI!")

    def definir_marcadores(self, *_a: Any, **_kw: Any) -> None:
        self.chamadas_escrita.append("definir_marcadores")
        raise AssertionError("Sincronização não pode escrever no SEI!")

    def incluir_documento(self, *_a: Any, **_kw: Any) -> None:
        self.chamadas_escrita.append("incluir_documento")
        raise AssertionError("Sincronização não pode escrever no SEI!")


def _semear_cenario_sync(db_url: str) -> dict[str, str]:
    """Insere 6 processos de teste em processos_administrativos, predicoes_pipeline e caixa_espelho."""
    agora = datetime(2026, 12, 2, 10, 0, tzinfo=timezone.utc)
    itens = [
        (
            "p_assinado",
            "000310.000101/2026-01",
            "50101",
            "90101",
            "2190101",
            "7701",
            "26235578",
            "João Machado",
            "JOAO - JULGADOS",
            "ESCRITA_MCP",
        ),
        (
            "p_nao_assinado",
            "000310.000102/2026-02",
            "50102",
            "90102",
            "2190102",
            "7701",
            "26235578",
            "João Machado",
            "JOAO - JULGADOS",
            "ESCRITA_MCP",
        ),
        (
            "p_erro_doc",
            "000310.000103/2026-03",
            "50103",
            "90103",
            "2190103",
            "7701",
            "26220216",
            "Tatiane Carrilho",
            "TATIANE - JULGADOS",
            "ESCRITA_MCP",
        ),
        (
            "p_sem_proto",
            "000310.000104/2026-04",
            "50104",
            "90104",
            None,
            None,
            "02994119",
            "Leandro Silva",
            "LEANDRO - JULGADOS",
            "ESCRITA_PIPELINE",
        ),
        (
            "p_tramitado",
            "000310.000105/2026-05",
            "50105",
            "90105",
            "2190105",
            "7702",
            "26235232",
            "Fernanda Lima",
            "FERNANDA - JULGADOS",
            "ESCRITA_MCP",
        ),
        (
            "p_pendente",
            "000310.000106/2026-06",
            "50106",
            None,
            None,
            None,
            "26235232",
            "Fernanda Lima",
            "FERNANDA - JULGAR",
            "ESCRITA_PIPELINE",
        ),
    ]
    ids: dict[str, str] = {}
    conn = psycopg2.connect(db_url)
    try:
        with conn, conn.cursor() as cur:
            for key, num_sei, id_proc, id_doc, proto, bloco, login, nome, marc, origem in itens:
                pid = str(uuid.uuid4())
                ids[key] = pid
                cur.execute(
                    """
                    INSERT INTO public.processos_administrativos (
                        processo_id, numero_processo_sei, id_procedimento_sei, id_documento_sei,
                        numero_auto_infracao, data_autuacao, origem_lote
                    ) VALUES (%s, %s, %s, %s, 'AUTO_SYNC', DATE '2026-03-01', 'MENSAL');
                    """,
                    (pid, num_sei, id_proc, f"doc_{id_proc}"),
                )
                cur.execute(
                    "INSERT INTO public.fila_trabalho (processo_id, status) VALUES (%s, 'CONCLUIDO_IA');",
                    (pid,),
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
                    ) VALUES (
                        %s, 'vertex/gemini-3.7-flash', 'v4_baseline', %s,
                        'hipotese_esgotada', 'publicar_intempestivo', 'OK', 1, 'Frase', 'FATO_DECLARADO',
                        0.9, 0.9, 1.0, 0.05, 0.9, 1.1, 0.0, 0.95,
                        0.95, ARRAY['hipotese_esgotada'], 1, FALSE, 0.95, 'N1_DIRETO', 'VERDE', 1.2, 0.001
                    );
                    """,
                    (pid, f"doc_{id_proc}"),
                )
                cur.execute(
                    """
                    INSERT INTO caixa.caixa_espelho (
                        processo_id, id_procedimento_sei, na_caixa, responsavel_id, responsavel_login,
                        responsavel_nome, marcador_nome, id_documento_parecer, protocolo_parecer,
                        parecer_criado_em, id_bloco_assinatura, parecer_assinado, observado_em, origem
                    ) VALUES (%s, %s, TRUE, '100', %s, %s, %s, %s, %s, %s, %s, NULL, %s, %s);
                    """,
                    (
                        pid,
                        id_proc,
                        login,
                        nome,
                        marc,
                        id_doc,
                        proto,
                        agora if id_doc else None,
                        bloco,
                        agora,
                        origem,
                    ),
                )
    finally:
        conn.close()
    return ids


def test_escolher_estrategia_saidas_adaptativa() -> None:
    """Valida a fórmula adaptativa E/rps vs ceil(B/100)*10s e overrides explícitos."""
    # Cenário atual: 1.330 no espelho vs 28.600 na caixa -> SOAP direto (665s <= 2860s)
    assert (
        escolher_estrategia_saidas(
            estrategia_solicitada="auto",
            total_espelho_na_caixa=1330,
            total_caixa_sei=28600,
            max_rps_soap=2.0,
        )
        == "soap_direto"
    )
    # Cenário futuro: passivo baixo (3.000 na caixa) e 2.500 no espelho -> REST+SOAP (300s < 1250s)
    assert (
        escolher_estrategia_saidas(
            estrategia_solicitada="auto",
            total_espelho_na_caixa=2500,
            total_caixa_sei=3000,
            max_rps_soap=2.0,
        )
        == "rest_mais_soap"
    )
    assert (
        escolher_estrategia_saidas(
            estrategia_solicitada="auto",
            total_espelho_na_caixa=0,
            total_caixa_sei=28600,
            max_rps_soap=2.0,
        )
        == "sem_itens"
    )
    assert (
        escolher_estrategia_saidas(
            estrategia_solicitada="auto",
            total_espelho_na_caixa=200,
            total_caixa_sei=None,
            max_rps_soap=2.0,
        )
        == "soap_direto"
    )
    assert (
        escolher_estrategia_saidas(
            estrategia_solicitada="rest_mais_soap",
            total_espelho_na_caixa=10,
            total_caixa_sei=50000,
            max_rps_soap=10.0,
        )
        == "rest_mais_soap"
    )


def test_sync_assinaturas_saidas_monotonicidade_zero_pii_e_caixa_status(  # noqa: PLR0915
    pg_temp_sync: str,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Valida todos os guardrails de assinatura, saída, monotonicidade, view caixa_status e zero PII nos logs."""
    ids = _semear_cenario_sync(pg_temp_sync)
    t_sync = datetime(2026, 12, 3, 9, 0, tzinfo=timezone.utc)

    fake_sei = _FakeSeiSyncClient(
        docs={
            "2190101": True,  # assinado
            "2190102": False,  # conferido e não assinado
            "2190103": TimeoutError("timeout SOAP 000310.000103/2026-03"),  # erro transitório
            "2190105": True,  # assinado e tramitado
        },
        procs={
            "000310.000101/2026-01": True,
            "000310.000102/2026-02": True,
            "000310.000103/2026-03": True,
            "000310.000104/2026-04": True,
            "000310.000105/2026-05": False,  # saiu da unidade -> ENCAMINHADO
            "000310.000106/2026-06": RuntimeError("504 000310.000106/2026-06"),  # erro -> mantém na_caixa=TRUE
        },
        total_caixa_rest=28600,
    )

    with caplog.at_level(logging.INFO, logger="pipelines.rj_smtr__triagem_recursos.helpers.sincronizacao_caixa"):
        res = executar_sincronizacao_diaria_caixa(
            db_url=pg_temp_sync,
            cliente_sei=fake_sei,
            config=ConfigSincronizacaoCaixa(dry_run=False, estrategia_saidas="auto", max_workers_soap=2),
            agora_fn=lambda: t_sync,
        )

    assert fake_sei.chamadas_escrita == []
    assert res.estrategia_saidas == "soap_direto"
    assert res.pendentes_assinatura == 5
    assert res.sem_protocolo_parecer == 1
    assert res.assinaturas_conferidas == 3
    assert res.assinados_detectados == 2
    assert res.nao_assinados_detectados == 1
    assert res.assinaturas_gravadas == 3
    assert res.erros_assinatura == 1
    assert res.saidas_conferidas == 5
    assert res.saidas_detectadas == 1
    assert res.saidas_gravadas == 1
    assert res.ainda_na_caixa == 4
    assert res.erros_saida == 1

    # Confirma ZERO PII / número de processo / protocolo / login / nome nos logs da sincronização
    texto_logs = "\n".join(rec.getMessage() for rec in caplog.records)
    for proibido in (
        "000310.000101/2026-01",
        "000310.000103/2026-03",
        "000310.000105/2026-05",
        "000310.000106/2026-06",
        "2190101",
        "26235578",
        "26220216",
        "26235232",
        "João Machado",
        "Tatiane Carrilho",
        "Fernanda Lima",
    ):
        assert proibido not in texto_logs, f"PII/identificador vazou no log: {proibido}"

    # Confirma estado exato em caixa.caixa_espelho e view caixa.caixa_status
    conn = psycopg2.connect(pg_temp_sync)
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT e.processo_id::text, e.na_caixa, e.saiu_da_caixa_em,
                       e.parecer_assinado, e.parecer_assinado_em,
                       e.responsavel_login, e.marcador_nome,
                       e.id_documento_parecer, e.protocolo_parecer,
                       e.id_bloco_assinatura, e.origem,
                       cs.status
                FROM caixa.caixa_espelho e
                JOIN caixa.caixa_status cs ON cs.processo_id = e.processo_id;
                """
            )
            por_id = {r[0]: r[1:] for r in cur.fetchall()}
    finally:
        conn.close()

    # P1: assinado, colunas MCP preservadas, status ASSINADO
    p1 = por_id[ids["p_assinado"]]
    assert p1[0] is True
    assert p1[1] is None
    assert p1[2] is True
    assert p1[3] == t_sync
    assert p1[4] == "26235578"
    assert p1[5] == "JOAO - JULGADOS"
    assert p1[6] == "90101"
    assert p1[7] == "2190101"
    assert p1[8] == "7701"
    assert p1[9] == "ESCRITA_MCP"
    assert p1[10] == "ASSINADO"

    # P2: conferido e não assinado -> parecer_assinado=FALSE, parecer_assinado_em=NULL
    p2 = por_id[ids["p_nao_assinado"]]
    assert p2[2] is False
    assert p2[3] is None
    assert p2[10] == "AGUARDANDO_ASSINATURA"

    # P3: erro transitório no SOAP -> parecer_assinado PERMANECE NULL!
    p3 = por_id[ids["p_erro_doc"]]
    assert p3[2] is None
    assert p3[3] is None
    assert p3[10] == "AGUARDANDO_ASSINATURA"

    # P4: protocolo_parecer NULL -> pulado sem quebrar, permanece NULL
    p4 = por_id[ids["p_sem_proto"]]
    assert p4[2] is None
    assert p4[10] == "PARECER_CRIADO"

    # P5: tramitado -> na_caixa=FALSE, saiu_da_caixa_em preenchido, status ENCAMINHADO, colunas MCP intactas
    p5 = por_id[ids["p_tramitado"]]
    assert p5[0] is False
    assert p5[1] == t_sync
    assert p5[4] == "26235232"
    assert p5[5] == "FERNANDA - JULGADOS"
    assert p5[9] == "ESCRITA_MCP"
    assert p5[10] == "ENCAMINHADO"

    # P6: erro transitório na checagem de saída -> permanece na_caixa=TRUE e AGUARDANDO_JARISTA
    p6 = por_id[ids["p_pendente"]]
    assert p6[0] is True
    assert p6[1] is None
    assert p6[10] == "AGUARDANDO_JARISTA"

    # Monotonicidade: tentar gravar FALSE sobre P1 (já TRUE) não rebaixa nem altera parecer_assinado_em
    gravados_rebaixo = atualizar_assinaturas_espelho(
        pg_temp_sync,
        [AtualizacaoAssinaturaEspelho(ids["p_assinado"], False, t_sync + timedelta(hours=1))],
    )
    assert gravados_rebaixo == 0


def test_sync_dry_run_estrito_nao_executa_update_no_banco(pg_temp_sync: str) -> None:
    """Em dry_run=True, faz leituras e calcula contagens sem nenhum UPDATE no PostgreSQL."""
    ids = _semear_cenario_sync(pg_temp_sync)
    fake_sei = _FakeSeiSyncClient(
        docs={"2190101": True, "2190102": False, "2190103": False, "2190105": True},
        procs={
            "000310.000101/2026-01": True,
            "000310.000102/2026-02": True,
            "000310.000103/2026-03": True,
            "000310.000104/2026-04": True,
            "000310.000105/2026-05": False,
            "000310.000106/2026-06": True,
        },
    )

    res = executar_sincronizacao_diaria_caixa(
        db_url=pg_temp_sync,
        cliente_sei=fake_sei,
        config=ConfigSincronizacaoCaixa(dry_run=True, estrategia_saidas="soap_direto"),
    )

    assert res.dry_run is True
    assert res.assinados_detectados == 2
    assert res.saidas_detectadas == 1
    assert res.assinaturas_gravadas == 0
    assert res.saidas_gravadas == 0

    conn = psycopg2.connect(pg_temp_sync)
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT parecer_assinado, na_caixa FROM caixa.caixa_espelho WHERE processo_id = %s::uuid;",
                (ids["p_assinado"],),
            )
            assert cur.fetchone() == (None, True)
            cur.execute(
                "SELECT na_caixa, saiu_da_caixa_em FROM caixa.caixa_espelho WHERE processo_id = %s::uuid;",
                (ids["p_tramitado"],),
            )
            assert cur.fetchone() == (True, None)
    finally:
        conn.close()


def test_sync_rest_mais_soap_bloqueia_varredura_parcial_e_confirma_ausentes_no_soap(
    pg_temp_sync: str,
) -> None:
    """Varredura REST parcial jamais marca saída; varredura completa só marca após SOAP confirmar aberto=False."""
    ids = _semear_cenario_sync(pg_temp_sync)

    # 1. Varredura parcial (página 1 com 100 itens, página 2 falha) -> ZERO saídas marcadas!
    pagina_cheia = [
        {"id_procedimento": f"99{i:03d}", "numero_processo": f"000310.099{i:03d}/2026-00"}
        for i in range(100)
    ]
    fake_parcial = _FakeSeiSyncClient(
        procs={"000310.000105/2026-05": False},
        paginas_rest=[pagina_cheia, RuntimeError("HTTP 502")],
        total_caixa_rest=150,
    )
    res_parcial = executar_sincronizacao_diaria_caixa(
        db_url=pg_temp_sync,
        cliente_sei=fake_parcial,
        config=ConfigSincronizacaoCaixa(
            dry_run=False,
            estrategia_saidas="rest_mais_soap",
            conferir_assinaturas=False,
            tentativas_pagina_rest=2,
            pausa_retry_pagina_s=0.0,
        ),
    )
    assert res_parcial.varredura_rest_completa is False
    assert res_parcial.saidas_detectadas == 0
    assert res_parcial.saidas_gravadas == 0
    assert fake_parcial.chamadas_proc == []

    # 2. Varredura completa: p_tramitado e p_pendente faltam na listagem REST,
    #    mas SOAP confirma p_tramitado=False (saiu!) e p_pendente=True (falso positivo de paginação!)
    pagina_completa = [
        {"id_procedimento": "50101", "numero_processo": "000310.000101/2026-01"},
        {"id_procedimento": "50102", "numero_processo": "000310.000102/2026-02"},
        {"id_procedimento": "50103", "numero_processo": "000310.000103/2026-03"},
        {"id_procedimento": "50104", "numero_processo": "000310.000104/2026-04"},
    ]
    fake_completo = _FakeSeiSyncClient(
        procs={
            "000310.000105/2026-05": False,  # realmente saiu
            "000310.000106/2026-06": True,  # ainda está na caixa!
        },
        paginas_rest=[pagina_completa],
        total_caixa_rest=4,
    )
    res_ok = executar_sincronizacao_diaria_caixa(
        db_url=pg_temp_sync,
        cliente_sei=fake_completo,
        config=ConfigSincronizacaoCaixa(
            dry_run=False,
            estrategia_saidas="rest_mais_soap",
            conferir_assinaturas=False,
        ),
    )
    assert res_ok.varredura_rest_completa is True
    assert res_ok.candidatos_saida == 2
    assert res_ok.saidas_detectadas == 1
    assert res_ok.saidas_gravadas == 1
    assert res_ok.ainda_na_caixa == 5  # 4 vistos no REST + 1 salvo pelo SOAP

    conn = psycopg2.connect(pg_temp_sync)
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT status FROM caixa.caixa_status WHERE processo_id = %s::uuid;",
                (ids["p_tramitado"],),
            )
            assert cur.fetchone()[0] == "ENCAMINHADO"
            cur.execute(
                "SELECT na_caixa FROM caixa.caixa_espelho WHERE processo_id = %s::uuid;",
                (ids["p_pendente"],),
            )
            assert cur.fetchone()[0] is True
    finally:
        conn.close()


def test_flow_modo_sincronizar_caixa_e_telemetria_execucoes_pipeline(
    pg_temp_sync: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Valida modo SINCRONIZAR_CAIXA no flow principal e gravação de 'sincronizacao' em execucoes_pipeline."""
    _semear_cenario_sync(pg_temp_sync)
    monkeypatch.setenv("DATABASE_URL", pg_temp_sync)
    monkeypatch.setenv("DB_URL_LOCAL", pg_temp_sync)

    fake_sei = _FakeSeiSyncClient(
        docs={"2190101": True, "2190102": False, "2190103": False, "2190105": True},
        procs={
            "000310.000101/2026-01": True,
            "000310.000102/2026-02": True,
            "000310.000103/2026-03": True,
            "000310.000104/2026-04": True,
            "000310.000105/2026-05": False,
            "000310.000106/2026-06": True,
        },
        total_caixa_rest=28600,
    )

    def _nao_chamar(*_a: Any, **_kw: Any) -> Any:
        raise AssertionError("SINCRONIZAR_CAIXA não pode acionar triagem IA nem distribuição!")

    monkeypatch.setattr("pipelines.rj_smtr__triagem_recursos.tasks.triar_processo", _nao_chamar)
    monkeypatch.setattr("pipelines.rj_smtr__triagem_recursos.tasks.carregar_artefatos_pipeline", _nao_chamar)

    with prefect_test_harness():
        sumario = rj_smtr__triagem_recursos(
            is_local=True,
            modo_execucao="SINCRONIZAR_CAIXA",
            cliente_sei=fake_sei,
            dry_run_sincronizacao_caixa=False,
            estrategia_saidas_sync="auto",
        )

    assert sumario["modo_apenas_sincronizacao"] is True
    assert sumario["sincronizacao_caixa"]["assinados_detectados"] == 2
    assert sumario["sincronizacao_caixa"]["saidas_detectadas"] == 1
    assert "sincronizacao" in sumario["tempos_por_etapa"]
    assert sumario["tempos_por_etapa"]["sincronizacao"] >= 0.0

    conn = psycopg2.connect(pg_temp_sync)
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT estado, limite, processados, erros, tempos_por_etapa, concluido_em
                FROM caixa.execucoes_pipeline
                WHERE execucao_id = %s::uuid;
                """,
                (sumario["execucao_pipeline_id"],),
            )
            row = cur.fetchone()
    finally:
        conn.close()

    assert row is not None
    assert row[0] == "CONCLUIDA"
    assert row[1] is None
    assert row[2] == sumario["sincronizacao_caixa"]["total_conferidos"]
    assert row[3] == 0
    assert "sincronizacao" in row[4]
    assert row[5] is not None


def test_prefect_yaml_deployments_sync_dedicados() -> None:
    """Valida deployments dedicados de sincronização em prefect.yaml (tags, secretName, modo e schedule)."""
    yaml_path = Path(__file__).resolve().parent.parent / "prefect.yaml"
    cfg = yaml.safe_load(yaml_path.read_text(encoding="utf-8"))
    deps = {d["name"]: d for d in cfg["deployments"]}

    for nome_dep, ambiente in (
        ("rj-smtr--triagem-recursos-sync--staging", "staging"),
        ("rj-smtr--triagem-recursos-sync--prod", "prod"),
    ):
        assert nome_dep in deps
        dep = deps[nome_dep]
        tags = set(dep["tags"])
        assert "code_owner:jgabrielsg" in tags
        assert f"environment:{ambiente}" in tags
        assert dep["work_pool"]["name"] == "onprem-pool"
        assert dep["work_pool"]["job_variables"]["secretName"] == "pipelines-infisical-dados"
        assert dep["parameters"]["modo_execucao"] == "SINCRONIZAR_CAIXA"
        assert dep["parameters"]["executar_sincronizacao_caixa"] is True

    assert deps["rj-smtr--triagem-recursos-sync--staging"]["parameters"]["dry_run_sincronizacao_caixa"] is False
    prod_sync = deps["rj-smtr--triagem-recursos-sync--prod"]
    assert prod_sync["parameters"]["dry_run_sincronizacao_caixa"] is True
    assert prod_sync["schedules"][0]["parameters"] == prod_sync["parameters"]


@pytest.mark.filterwarnings("ignore:.*timeout.*:DeprecationWarning:starlette.testclient")
def test_e2e_ciclo_completo_dia1_mcp_assinatura_tramitacao_dia2_sync(  # noqa: PLR0912, PLR0915
    pg_temp_sync: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Opção A E2E: Dia 1 (só JULGAR) -> MCP cria parecer/troca marcador -> SEI assina/tramita -> Dia 2 sincroniza."""
    mock_sei_server.resetar_estado_mock()
    with mock_sei_server._STATE_LOCK:
        mock_sei_server.MOCK_PROCESSOS[:] = [
            p for p in mock_sei_server.MOCK_PROCESSOS if p["id"] in {"10001", "10002", "10003"}
        ]
        for proc in mock_sei_server.MOCK_PROCESSOS:
            proc["atributos"]["usuarioAtribuido"] = None
            proc["atributos"]["marcador"] = []
            proc["status"] = {"processoAberto": "S"}

    # Garante jaristas ativos compatíveis com o mock_sei_server
    conn = psycopg2.connect(pg_temp_sync)
    try:
        with conn, conn.cursor() as cur:
            cur.execute("UPDATE public.papeis SET ativo = FALSE WHERE papel = 'JARISTA';")
            for login in ("26235578", "02994119", "26220216"):
                cur.execute(
                    """
                    INSERT INTO public.papeis (usuario_sei, papel, ativo)
                    VALUES (%s, 'JARISTA', TRUE)
                    ON CONFLICT (usuario_sei, papel) DO UPDATE SET ativo = TRUE;
                    """,
                    (login,),
                )
            for idx, (id_proc, num_sei) in enumerate(
                [("10001", "2026-00001/JARI"), ("10002", "2026-00002/JARI"), ("10003", "2026-00003/JARI")],
                start=1,
            ):
                pid = str(uuid.uuid4())
                cur.execute(
                    """
                    INSERT INTO public.processos_administrativos (
                        processo_id, numero_processo_sei, id_procedimento_sei, id_documento_sei,
                        numero_auto_infracao, data_autuacao, origem_lote
                    ) VALUES (%s, %s, %s, %s, 'AUTO_OPT_A', %s, 'MENSAL');
                    """,
                    (pid, num_sei, id_proc, f"doc_{id_proc}", date(2026, 2, idx)),
                )
                cur.execute(
                    "INSERT INTO public.fila_trabalho (processo_id, status) VALUES (%s, 'CONCLUIDO_IA');",
                    (pid,),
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
                    ) VALUES (
                        %s, 'vertex/gemini-3.7-flash', 'v4_baseline', %s,
                        'hipotese_esgotada', 'publicar_intempestivo', 'OK', 1, 'Frase', 'FATO_DECLARADO',
                        0.9, 0.9, 1.0, 0.05, 0.9, 1.1, 0.0, 0.95,
                        0.95, ARRAY['hipotese_esgotada'], 1, FALSE, 0.95, 'N1_DIRETO', 'VERDE', 1.2, 0.001
                    );
                    """,
                    (pid, f"doc_{id_proc}"),
                )
    finally:
        conn.close()

    monkeypatch.setenv("DATABASE_URL", pg_temp_sync)
    monkeypatch.setenv("DB_URL_LOCAL", pg_temp_sync)

    with TestClient(mock_sei_server.app) as test_http:
        cliente = SeiHybridClient(
            config=SeiConfig(
                base_url="http://testserver",
                usuario="26235578",
                senha="mock",
                orgao=12,
                id_unidade=mock_sei_server.VALID_UNIDADE_ID,
                timeout=10.0,
            ),
            soap_config=SeiSoapConfig(
                url="http://testserver/ws/SeiWS.php",
                sistema=mock_sei_server.VALID_SOAP_SISTEMA,
                chave=mock_sei_server.VALID_SOAP_CHAVE,
                unidade_id=mock_sei_server.VALID_UNIDADE_ID,
                max_rps=100.0,
            ),
            http_client=test_http,
            soap_http_client=test_http,
            usar_cliente_externo=False,
            max_downloads_sei=2,
            db_url=pg_temp_sync,
        )
        cliente.autenticar()
        monkeypatch.setattr(
            "pipelines.rj_smtr__triagem_recursos.flow._criar_cliente_sei_padrao",
            lambda **_kwargs: cliente,
        )

        with prefect_test_harness():
            # DIA 1: pipeline distribui com default incluir_parecer_verdes=False -> 100% JULGAR, 0 parecer/bloco
            sumario_dia1 = rj_smtr__triagem_recursos(
                is_local=True,
                apenas_distribuicao=True,
                limite_lote=3,
                dry_run_acoes_sei=False,
                executar_sincronizacao_caixa=False,
            )
            assert sumario_dia1["distribuicao_sei"]["concluidos"] == 3
            assert sumario_dia1["distribuicao_sei"]["pareceres_inseridos"] == 0

            # Simula ação do MCP do Felipe ao clicar "Assinar Processos Revisados" em 10001 e 10002:
            # cria Parecer no SEI + bloco + grava id_documento_parecer/protocolo_parecer/id_bloco_assinatura
            par_1 = cliente.criar_parecer(
                ParecerInput(
                    id_procedimento="10001",
                    protocolo_procedimento="2026-00001/JARI",
                    id_serie="2",
                    protocolo_modelo="0304913",
                    nivel_acesso="1",
                    id_hipotese_legal="4",
                    consultar_template=False,
                )
            )
            par_2 = cliente.criar_parecer(
                ParecerInput(
                    id_procedimento="10002",
                    protocolo_procedimento="2026-00002/JARI",
                    id_serie="2",
                    protocolo_modelo="0304913",
                    nivel_acesso="1",
                    id_hipotese_legal="4",
                    consultar_template=False,
                )
            )
            bloco_id = cliente.criar_bloco_assinatura("Pareceres JARI 03/12")
            cliente.incluir_documento_bloco_assinatura(bloco_id, par_1.id_documento)
            cliente.incluir_documento_bloco_assinatura(bloco_id, par_2.id_documento)

            conn = psycopg2.connect(pg_temp_sync)
            try:
                with conn, conn.cursor() as cur:
                    for id_proc, par in (("10001", par_1), ("10002", par_2)):
                        cur.execute(
                            """
                            UPDATE caixa.caixa_espelho e
                            SET id_documento_parecer = %s,
                                protocolo_parecer = %s,
                                parecer_criado_em = now(),
                                id_bloco_assinatura = %s,
                                marcador_nome = regexp_replace(e.marcador_nome, ' - JULGAR$', ' - JULGADOS'),
                                origem = 'ESCRITA_MCP'
                            FROM public.processos_administrativos pa
                            WHERE e.processo_id = pa.processo_id
                              AND pa.id_procedimento_sei = %s;
                            """,
                            (par.id_documento, par.protocolo_formatado, bloco_id, id_proc),
                        )
            finally:
                conn.close()

            # Simula ações manuais dentro do SEI (sem tocar no banco!):
            # - 10001: jarista assina o Parecer no bloco
            # - 10002: jarista assina E tramita o processo para fora da unidade (processoAberto='N')
            # - 10003: permanece pendente sem assinatura nem tramitação
            with mock_sei_server._STATE_LOCK:
                for d in mock_sei_server._DOCUMENTOS_POR_PROC["10001"]:
                    if d["id"] == par_1.id_documento:
                        d["assinado"] = True
                for d in mock_sei_server._DOCUMENTOS_POR_PROC["10002"]:
                    if d["id"] == par_2.id_documento:
                        d["assinado"] = True
                for p in mock_sei_server.MOCK_PROCESSOS:
                    if p["id"] == "10002":
                        p["status"]["processoAberto"] = "N"

            # DIA 2: roda somente a sincronização diária usando SeiHybridClient XML/SOAP real
            sumario_dia2 = rj_smtr__triagem_recursos(
                is_local=True,
                modo_execucao="SINCRONIZAR_CAIXA",
                dry_run_sincronizacao_caixa=False,
                estrategia_saidas_sync="rest_mais_soap",
                max_rps_soap=100.0,
            )

    assert sumario_dia2["modo_apenas_sincronizacao"] is True
    sync_m = sumario_dia2["sincronizacao_caixa"]
    assert sync_m["varredura_rest_completa"] is True
    assert sync_m["assinados_detectados"] == 2
    assert sync_m["saidas_detectadas"] == 1
    assert sync_m["saidas_gravadas"] == 1
    assert "sincronizacao" in sumario_dia2["tempos_por_etapa"]

    conn = psycopg2.connect(pg_temp_sync)
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT pa.id_procedimento_sei, cs.status, cs.parecer_assinado,
                       cs.parecer_assinado_em IS NOT NULL, cs.na_caixa, e.origem
                FROM public.processos_administrativos pa
                JOIN caixa.caixa_status cs ON cs.processo_id = pa.processo_id
                JOIN caixa.caixa_espelho e ON e.processo_id = pa.processo_id
                ORDER BY pa.id_procedimento_sei;
                """
            )
            linhas = {r[0]: r[1:] for r in cur.fetchall()}
    finally:
        conn.close()

    assert linhas["10001"] == ("ASSINADO", True, True, True, "ESCRITA_MCP")
    assert linhas["10002"][0] == "ENCAMINHADO"
    assert linhas["10002"][3] is False
    assert linhas["10002"][4] == "ESCRITA_MCP"
    assert linhas["10003"] == ("AGUARDANDO_JARISTA", None, False, True, "ESCRITA_PIPELINE")
