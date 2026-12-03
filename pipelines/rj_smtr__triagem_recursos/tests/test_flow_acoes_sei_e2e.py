"""Testes E2E da Fase 4: flow Prefect 3 integrado ao mock híbrido SEI (REST+SOAP) e PostgreSQL."""

# ruff: noqa: PLR2004

from __future__ import annotations

import copy
import uuid
from datetime import date
from pathlib import Path
from typing import Any
from urllib.parse import urlparse, urlunparse

import psycopg2
import pytest
import yaml
from fastapi.testclient import TestClient
from prefect.testing.utilities import prefect_test_harness
from psycopg2 import sql

from pipelines.rj_smtr__triagem_recursos.constants import StatusProcessamento, resolver_banco_url
from pipelines.rj_smtr__triagem_recursos.flow import rj_smtr__triagem_recursos
from pipelines.rj_smtr__triagem_recursos.helpers.db_repository import (
    buscar_processos_para_triagem_ou_fallback,
)
from pipelines.rj_smtr__triagem_recursos.helpers.sei_client import SeiConfig, SeiHybridClient
from pipelines.rj_smtr__triagem_recursos.helpers.sei_soap import SeiSoapConfig
from pipelines.rj_smtr__triagem_recursos.scripts import mock_sei_server, run_local
from pipelines.rj_smtr__triagem_recursos.scripts.migrar_banco_local import (
    DIR_MIGRACOES_MCP_PADRAO,
    DIR_MIGRACOES_PIPELINE_PADRAO,
    aplicar_migracoes,
)
from pipelines.rj_smtr__triagem_recursos.tasks import (
    task_aplicar_acoes_sei_lote,
    task_planejar_distribuicao_lote,
    task_sincronizar_referencias_sei,
)

MAPA_MODELOS_MOCK: dict[str, Any] = {
    "fernanda": {
        "publicar_intempestivo": "0306316",
        "encaminhar_git": {"prescricao": "0306369", "padrao": "0306096"},
        "abrir_processo_citran": "0306424",
        "abrir_processo": "0306476",
    },
    "joao": {
        "publicar_intempestivo": "0304913",
        "encaminhar_git": {"prescricao": "0304742", "padrao": "0305050"},
        "abrir_processo_citran": "0304353",
        "abrir_processo": "0304197",
    },
    "leandro": {
        "publicar_intempestivo": "0135601",
        "encaminhar_git": {"prescricao": "3037983", "padrao": "2122936"},
        "abrir_processo": "0178600",
    },
    "tatiane": {
        "publicar_intempestivo": "0307182",
        "encaminhar_git": {"prescricao": "0307161", "padrao": "0307277"},
        "abrir_processo_citran": "0306985",
        "abrir_processo": "0306534",
    },
}

QUATRO_JARISTAS = ("26235232", "26235578", "02994119", "26220216")


def _trocar_nome_banco(db_url: str, novo_banco: str) -> str:
    parsed = urlparse(db_url)
    return urlunparse(parsed._replace(path=f"/{novo_banco}"))


@pytest.fixture(scope="module")
def prefect_harness() -> Any:
    """Inicia ambiente efêmero isolado do Prefect 3 para os testes E2E do flow."""
    with prefect_test_harness():
        yield


@pytest.fixture
def pg_temp_e2e(prefect_harness: Any, monkeypatch: pytest.MonkeyPatch) -> Any:
    """Cria banco temporário com migrações 001..013 e os 6 jaristas ativos em ``public.papeis``."""
    _ = prefect_harness
    base_url = resolver_banco_url(is_local=True)
    admin_url = _trocar_nome_banco(base_url, "postgres")
    db_name = f"smtr_e2e_test_{uuid.uuid4().hex[:10]}"
    try:
        conn = psycopg2.connect(admin_url, connect_timeout=3)
    except psycopg2.OperationalError as exc:
        pytest.skip(f"PostgreSQL local indisponível para teste E2E: {exc}")
    conn.autocommit = True
    try:
        with conn.cursor() as cur:
            cur.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(db_name)))
    finally:
        conn.close()

    test_url = _trocar_nome_banco(base_url, db_name)
    try:
        aplicar_migracoes(
            db_url=test_url,
            diretorios=[DIR_MIGRACOES_MCP_PADRAO, DIR_MIGRACOES_PIPELINE_PADRAO],
            a_partir_de=1,
            ambiente="dev",
        )
        # Registra exatamente os 4 jaristas ativos da JARI (Fernanda, João, Leandro, Tatiane)
        conn_seed = psycopg2.connect(test_url)
        try:
            with conn_seed, conn_seed.cursor() as cur:
                cur.execute("UPDATE public.papeis SET ativo = FALSE WHERE papel = 'JARISTA';")
                for login in QUATRO_JARISTAS:
                    cur.execute(
                        """
                        INSERT INTO public.papeis (usuario_sei, papel, ativo)
                        VALUES (%s, 'JARISTA', TRUE)
                        ON CONFLICT (usuario_sei, papel) DO UPDATE SET ativo = TRUE;
                        """,
                        (login,),
                    )
        finally:
            conn_seed.close()

        monkeypatch.setenv("SMTR_TRIAGEM__DB_URL_LOCAL", test_url)
        monkeypatch.setenv("PREFECT_SERVER_ALLOW_EPHEMERAL_MODE", "true")
        monkeypatch.delenv("PREFECT_API_URL", raising=False)
        yield test_url
    finally:
        cleanup = psycopg2.connect(admin_url)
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


def _preparar_mock_6_processos_sem_atribuicao() -> None:
    """Reinicia mock SEI deixando 6 processos abertos e sem atribuição/marcador para o ciclo E2E."""
    mock_sei_server.resetar_estado_mock()
    with mock_sei_server._STATE_LOCK:
        for proc in mock_sei_server.MOCK_PROCESSOS:
            proc["atributos"]["usuarioAtribuido"] = None
            proc["atributos"]["marcador"] = []
        extra = copy.deepcopy(mock_sei_server.MOCK_PROCESSOS[0])
        extra["id"] = "10006"
        extra["dataGeracao"] = "15/03/2026"
        extra["atributos"]["idProcedimento"] = "10006"
        extra["atributos"]["numero"] = "2026-00006/JARI"
        extra["atributos"]["usuarioAtribuido"] = None
        extra["atributos"]["marcador"] = []
        mock_sei_server.MOCK_PROCESSOS.append(extra)
        mock_sei_server._DOCUMENTOS_POR_PROC["10006"] = [
            {
                "id": "doc_10006",
                "serie_id": "380",
                "serie_nome": "Anexo",
                "assinado": False,
                "nivel_acesso": "0",
                "protocolo_modelo": "",
                "conteudo_html": "",
                "atributos": {
                    "idProtocolo": "doc_10006",
                    "idProcedimento": "10006",
                    "protocoloFormatado": "2110006",
                    "tipo": "Recurso de Multa (Petição Inicial)",
                    "tipoDocumento": "E",
                    "mimeType": "pdf",
                    "nomeComposto": "Petição Recurso (00.pdf)",
                },
            }
        ]
        mock_sei_server._ANDAMENTOS_MARCADOR["10006"] = []


def _criar_cliente_hibrido_mock(test_http: TestClient, db_url: str) -> SeiHybridClient:
    return SeiHybridClient(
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
            max_rps=100.0,
        ),
        http_client=test_http,
        soap_http_client=test_http,
        usar_cliente_externo=False,
        max_downloads_sei=2,
        db_url=db_url,
    )


def test_configuracao_tasks_prefect_yaml_e_cli_run_local() -> None:
    """Confirma retries das tasks, flags CLI em run_local.py e rollout seguro em prefect.yaml."""
    assert task_sincronizar_referencias_sei.retries == 2
    assert task_planejar_distribuicao_lote.retries == 2
    assert task_aplicar_acoes_sei_lote.retries == 0

    args = run_local.parse_args(
        [
            "--local",
            "--fonte-pdf",
            "sei",
            "--aplicar-acoes-sei",
            "--apenas-distribuicao",
            "--sem-parecer-verdes",
            "--max-rps-soap",
            "3.5",
            "--max-downloads-sei",
            "2",
            "--limite",
            "50",
            "--data-inicio",
            "2026-03-01",
            "--data-fim",
            "2026-03-31",
            "--pagina-inicial-sei",
            "280",
        ]
    )
    assert args.aplicar_acoes_sei is True
    assert args.executar_escrita_sei is False  # dry_run permanece True por segurança
    assert args.apenas_distribuicao is True
    assert args.sem_parecer_verdes is True
    assert args.max_rps_soap == 3.5
    assert args.max_downloads_sei == 2
    assert args.data_inicio == "2026-03-01"
    assert args.data_fim == "2026-03-31"
    assert args.pagina_inicial_sei == 280

    args_padrao = run_local.parse_args([])
    assert args_padrao.max_downloads_sei == 4

    args_escrita = run_local.parse_args(["--aplicar-acoes-sei", "--executar-escrita-sei"])
    assert args_escrita.executar_escrita_sei is True

    yaml_path = Path(__file__).resolve().parent.parent / "prefect.yaml"
    cfg = yaml.safe_load(yaml_path.read_text(encoding="utf-8"))
    deps = {d["name"]: d for d in cfg["deployments"]}
    stg_params = deps["rj-smtr--triagem-recursos--staging"]["parameters"]
    prod_params = deps["rj-smtr--triagem-recursos--prod"]["parameters"]

    assert stg_params["aplicar_acoes_sei"] is True
    assert stg_params["dry_run_acoes_sei"] is False
    assert stg_params["max_downloads_sei"] == 4
    assert stg_params["max_rps_soap"] == 2.0
    assert stg_params["classes_auto_parecer"] == ["hipotese_esgotada", "prescricao"]

    assert prod_params["aplicar_acoes_sei"] is True
    assert prod_params["dry_run_acoes_sei"] is True
    assert prod_params["max_downloads_sei"] == 4
    assert deps["rj-smtr--triagem-recursos--prod"]["schedules"][0]["anchor_date"] == "2026-01-01T09:00:00"


@pytest.mark.filterwarnings("ignore:.*timeout.*:DeprecationWarning:starlette.testclient")
def test_flow_e2e_completo_com_mock_sei_postgres_e_idempotencia_de_lote(  # noqa: PLR0915
    pg_temp_e2e: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Executa o flow completo (triagem -> distribuição -> SEI REST+SOAP -> Looker) e valida idempotência."""
    _preparar_mock_6_processos_sem_atribuicao()

    # Mapa determinístico de classificação simulando saída da LLM/calibração para os 6 processos
    mapa_triagem = {
        "10001": ("VERDE", "hipotese_esgotada", "publicar_intempestivo", 0.97),
        "10002": ("VERDE", "prescricao", "encaminhar_git", 0.96),
        "10003": ("VERDE", "hipotese_esgotada", "publicar_intempestivo", 0.95),
        "10004": ("VERDE", "citran", "abrir_processo_citran", 0.93),
        "10005": ("AMARELA", "hipotese_esgotada", "publicar_intempestivo", 0.72),
        "10006": ("VERMELHA", "nao_indicacao_condutor", "analise_manual", 0.31),
    }

    def fake_carregar_artefatos(**_kwargs: Any) -> dict[str, Any]:
        return {"calibrador": None, "conformal": None, "prompt_sistema": "stub", "versao_prompt": "v4_baseline"}

    def fake_triar_processo(processo: dict[str, Any], cliente_sei: Any, **_kwargs: Any) -> dict[str, Any]:
        id_proc = str(processo["id_procedimento_sei"])
        ids_csv, proto_doc, pdf_bytes = cliente_sei.obter_pdf_recurso_com_metadados(id_proc)
        assert pdf_bytes.startswith(b"%PDF")
        faixa, classe, enc, prob = mapa_triagem[id_proc]
        return {
            "processo_id": processo["processo_id"],
            "id_documento_sei": ids_csv,
            "protocolo_documento_sei": proto_doc,
            "modelo_llm": "vertex/gemini-3.7-flash",
            "versao_prompt": "v4_baseline",
            "n1_classe_predita": classe,
            "n1_encaminhamento": enc,
            "n1_cot_justificativa": f"Justificativa sintética {id_proc}",
            "n1_lauda_evidencia": 1,
            "n1_frase_citada": "Evidência",
            "n1_tipo_citacao": "FATO_DECLARADO",
            "sinais_epistemicos": {
                "fuzz_ratio": 0.92,
                "token_containment": 0.91,
                "exact_match": 1.0,
                "adversarial_density": 0.02,
                "sim_centroid_pred": 0.91,
                "mahalanobis_dist": 1.1,
                "is_manuscrito": 0.0,
                "tesseract_mean_conf": 0.96,
            },
            "auditoria_sistema": {"possui_espelho_nada_consta": True},
            "probabilidade_calibrada": prob,
            "conjunto_conformal": [classe],
            "tamanho_conjunto_conformal": 1,
            "estagio2_executado": False,
            "probabilidade_final": prob,
            "rota_execucao": "N1_DIRETO",
            "faixa_operacional": faixa,
            "tokens_prompt_total": 1000,
            "tokens_completion": 100,
            "tokens_cached": 800,
            "custo_real_usd": 0.001,
            "custo_sem_cache_usd": 0.002,
            "economia_cache_usd": 0.001,
            "custo_estimado_usd": 0.001,
            "tempo_execucao_s": 1.5,
            "status_fila": StatusProcessamento.CONCLUIDO_IA.value,
        }

    monkeypatch.setattr(
        "pipelines.rj_smtr__triagem_recursos.tasks.carregar_artefatos_pipeline",
        fake_carregar_artefatos,
    )
    monkeypatch.setattr(
        "pipelines.rj_smtr__triagem_recursos.tasks.triar_processo",
        fake_triar_processo,
    )

    with TestClient(mock_sei_server.app) as test_http:
        cliente = _criar_cliente_hibrido_mock(test_http, pg_temp_e2e)
        monkeypatch.setattr(
            "pipelines.rj_smtr__triagem_recursos.flow._criar_cliente_sei_padrao",
            lambda **_kwargs: cliente,
        )

        # Rodada 1: Flow completo (Ingestão REST -> Triagem -> Persistência -> Distribuição -> Ações SEI reais)
        # Passa apenas parâmetros primitivos JSON-serializáveis ao @flow do Prefect 3!
        sumario = rj_smtr__triagem_recursos(
            is_local=True,
            fonte_pdf="sei",
            modo_execucao="INCREMENTAL",
            limite_lote=6,
            aplicar_acoes_sei=True,
            dry_run_acoes_sei=False,
            incluir_parecer_verdes=True,
            mapa_modelos=MAPA_MODELOS_MOCK,
            max_downloads_sei=2,
            max_rps_soap=100.0,
        )

        assert sumario["total"] == 6
        assert sumario["telemetria_sei_soap"]["total_chamadas"] >= 15
        assert sumario["telemetria_sei_soap"]["erros_http"] == 0
        dist = sumario["distribuicao_sei"]
        assert dist["dry_run"] is False
        assert dist["total_alocados"] == 6
        assert dist["concluidos"] == 6
        assert dist["equilibrio_hitl_depois_dif"] <= 1
        assert dist["equilibrio_total_depois_dif"] <= 1
        # Exatamente 3 casos VERDE_AUTO (10001, 10002, 10003) geram Parecer; 6 marcadores aplicados
        assert dist["pareceres_inseridos"] == 3
        assert dist["marcadores_aplicados"] == 6
        assert dist["processos_pulados_guardrail"] == 0
        # Os 6 processos foram distribuídos equilibradamente entre os 4 jaristas ativos (diff <= 1)
        assert sorted(v["novos_total"] for v in dist["volume_por_jarista"].values()) == [1, 1, 2, 2]

        # Confirma estado no mock SEI e no PostgreSQL (Looker view + eventos)
        pareceres_por_proc_r1 = {
            pid: [d for d in cliente.listar_documentos_processo(pid) if d["tipo"] == "Parecer"]
            for pid in ("10001", "10002", "10003", "10004", "10005", "10006")
        }
        assert [len(pareceres_por_proc_r1[pid]) for pid in ("10001", "10002", "10003")] == [1, 1, 1]
        assert [len(pareceres_por_proc_r1[pid]) for pid in ("10004", "10005", "10006")] == [0, 0, 0]

        conn = psycopg2.connect(pg_temp_e2e)
        try:
            with conn.cursor() as cur:
                cur.execute("SELECT count(*) FROM public.eventos;")
                total_eventos_r1 = int(cur.fetchone()[0])

                cur.execute(
                    """
                    SELECT id_procedimento_sei, status_caixa, marcador_nome, espelho_origem,
                           homologado_completo, id_documento_parecer, protocolo_documento_sei
                    FROM caixa.vw_metricas_triagem_looker
                    ORDER BY id_procedimento_sei;
                    """
                )
                linhas_looker = {r[0]: r[1:] for r in cur.fetchall()}
        finally:
            conn.close()

        assert linhas_looker["10001"][0] == "PARECER_CRIADO"  # parecer sem bloco (CRIAR_BLOCO_ASSINATURA=False)
        assert linhas_looker["10001"][1].endswith(" - JULGADOS")
        assert linhas_looker["10001"][2] == "ESCRITA_PIPELINE"
        assert linhas_looker["10001"][3] is True
        assert linhas_looker["10001"][4] is not None
        assert linhas_looker["10001"][5] == "2110001"

        assert linhas_looker["10002"][0] == "PARECER_CRIADO"  # parecer sem bloco (CRIAR_BLOCO_ASSINATURA=False)
        assert linhas_looker["10002"][1].endswith(" - GIT - PRESCRIÇÃO")
        assert linhas_looker["10002"][3] is True

        for pid_hitl in ("10004", "10005", "10006"):
            assert linhas_looker[pid_hitl][0] == "AGUARDANDO_JARISTA"
            assert linhas_looker[pid_hitl][1].endswith(" - JULGAR")
            assert linhas_looker[pid_hitl][3] is False
            assert linhas_looker[pid_hitl][4] is None

        # Rodada 2 (Idempotência de lote): reexecutar o flow sobre o mesmo estado NÃO duplica parecer nem eventos!
        sumario_r2 = rj_smtr__triagem_recursos(
            is_local=True,
            fonte_pdf="sei",
            apenas_distribuicao=True,
            limite_lote=6,
            aplicar_acoes_sei=True,
            dry_run_acoes_sei=False,
            mapa_modelos=MAPA_MODELOS_MOCK,
        )
        assert sumario_r2["distribuicao_sei"]["total_alocados"] == 0

        # Mesmo forçando reexecução direta das ações sobre o mesmo plano, zero parecer/evento duplicado
        conn = psycopg2.connect(pg_temp_e2e)
        try:
            with conn.cursor() as cur:
                cur.execute("SELECT count(*) FROM public.eventos;")
                total_eventos_r2 = int(cur.fetchone()[0])
        finally:
            conn.close()

        assert total_eventos_r2 == total_eventos_r1
        for pid in ("10001", "10002", "10003", "10004", "10005", "10006"):
            pareceres_r2 = [d for d in cliente.listar_documentos_processo(pid) if d["tipo"] == "Parecer"]
            assert len(pareceres_r2) == len(pareceres_por_proc_r1[pid])


@pytest.mark.filterwarnings("ignore:.*timeout.*:DeprecationWarning:starlette.testclient")
def test_flow_modo_apenas_distribuicao_aproveita_triados_sem_chamar_llm(  # noqa: PLR0915
    pg_temp_e2e: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Confirma distribuição de processos já em predicoes_pipeline sem acionar LLM nem alterar custos."""
    _preparar_mock_6_processos_sem_atribuicao()

    def falhar_se_chamar_llm(*_args: Any, **_kwargs: Any) -> Any:
        raise AssertionError("LLM não pode ser chamada em apenas_distribuicao=True!")

    monkeypatch.setattr("pipelines.rj_smtr__triagem_recursos.tasks.triar_processo", falhar_se_chamar_llm)
    monkeypatch.setattr("pipelines.rj_smtr__triagem_recursos.tasks.carregar_artefatos_pipeline", falhar_se_chamar_llm)

    # Pré-popula 6 processos já triados em predicoes_pipeline (simulando o backlog de 1.840 casos)
    registros = [
        ("10001", "2026-00001/JARI", "VERDE", "hipotese_esgotada", "publicar_intempestivo", date(2026, 2, 1)),
        ("10002", "2026-00002/JARI", "VERDE", "prescricao", "encaminhar_git", date(2026, 2, 2)),
        ("10003", "2026-00003/JARI", "VERDE", "hipotese_esgotada", "publicar_intempestivo", date(2026, 2, 3)),
        ("10004", "2026-00004/JARI", "VERDE", "citran", "abrir_processo_citran", date(2026, 2, 4)),
        ("10005", "2026-00005/JARI", "AMARELA", "hipotese_esgotada", "publicar_intempestivo", date(2026, 2, 5)),
        ("10006", "2026-00006/JARI", "VERMELHA", "erro_captura_imagem", "abrir_processo", date(2026, 2, 6)),
    ]
    conn = psycopg2.connect(pg_temp_e2e)
    try:
        with conn, conn.cursor() as cur:
            for id_proc, num_sei, faixa, classe, enc, dt in registros:
                pid = str(uuid.uuid4())
                cur.execute(
                    """
                    INSERT INTO public.processos_administrativos (
                        processo_id, numero_processo_sei, id_procedimento_sei, id_documento_sei,
                        numero_auto_infracao, data_autuacao, origem_lote
                    ) VALUES (%s, %s, %s, %s, 'AUTO_PRE', %s, 'MENSAL');
                    """,
                    (pid, num_sei, id_proc, f"doc_{id_proc}", dt),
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
                        %s, %s, 'Predição já gravada', 1, 'Frase', 'FATO_DECLARADO',
                        0.9, 0.9, 1.0, 0.05, 0.9, 1.1, 0.0, 0.95,
                        0.95, ARRAY[%s], 1, FALSE, 0.95, 'N1_DIRETO', %s, 4.10, 0.0017
                    );
                    """,
                    (pid, f"doc_{id_proc}", classe, enc, classe, faixa),
                )
    finally:
        conn.close()

    with TestClient(mock_sei_server.app) as test_http:
        cliente = _criar_cliente_hibrido_mock(test_http, pg_temp_e2e)
        monkeypatch.setattr(
            "pipelines.rj_smtr__triagem_recursos.flow._criar_cliente_sei_padrao",
            lambda **_kwargs: cliente,
        )

        # Primeiro em dry_run=True -> zero mutações!
        sumario_dry = rj_smtr__triagem_recursos(
            is_local=True,
            apenas_distribuicao=True,
            limite_lote=6,
            dry_run_acoes_sei=True,
            mapa_modelos=MAPA_MODELOS_MOCK,
        )
        assert sumario_dry["modo_apenas_distribuicao"] is True
        assert sumario_dry["distribuicao_sei"]["dry_run"] is True
        assert sumario_dry["distribuicao_sei"]["planejados_dry_run"] == 6
        assert sumario_dry["distribuicao_sei"]["pareceres_inseridos"] == 0
        assert sumario_dry["distribuicao_sei"]["marcadores_aplicados"] == 0

        # Agora com escrita real (dry_run_acoes_sei=False) e default incluir_parecer_verdes=False:
        # distribui os 6 casos sem tocar na LLM, 100% marcador JULGAR, 0 pareceres e 0 blocos!
        sumario_real = rj_smtr__triagem_recursos(
            is_local=True,
            apenas_distribuicao=True,
            limite_lote=6,
            dry_run_acoes_sei=False,
            mapa_modelos=MAPA_MODELOS_MOCK,
        )
        dist = sumario_real["distribuicao_sei"]
        assert dist["dry_run"] is False
        assert dist["concluidos"] == 6
        assert dist["pareceres_inseridos"] == 0
        assert dist["marcadores_aplicados"] == 6
        assert dist["equilibrio_hitl_depois_dif"] <= 1
        assert dist["equilibrio_total_depois_dif"] <= 1
        for pid in ("10001", "10002", "10003", "10004", "10005", "10006"):
            pareceres_proc = [d for d in cliente.listar_documentos_processo(pid) if d["tipo"] == "Parecer"]
            assert pareceres_proc == []
            marcadores_proc = cliente.listar_andamentos_marcadores(f"2026-0000{pid[-1]}/JARI")
            assert marcadores_proc
            assert marcadores_proc[0].nome_marcador.endswith(" - JULGAR")
        assert mock_sei_server._BLOCOS_ASSINATURA == {}

    # Confirma que os custos e tempos originais em predicoes_pipeline permaneceram intactos
    conn = psycopg2.connect(pg_temp_e2e)
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT count(*), min(tempo_execucao_s), max(custo_estimado_usd) "
                "FROM public.predicoes_pipeline;"
            )
            qtd, t_min, c_max = cur.fetchone()
    finally:
        conn.close()

    assert qtd == 6
    assert float(t_min) == pytest.approx(4.10)
    assert float(c_max) == pytest.approx(0.0017)


def test_busca_inteligente_sei_filtra_janela_de_marco_quando_listar_omite_data(
    pg_temp_e2e: str,
) -> None:
    """Valida filtro autônomo data_inicio/data_fim via /atividade/listar sem CSV quando listar omite data."""
    # 4 páginas (newest-first: pág 0 = abril, pág 1 = transição mar/abr, pág 2 = março, pág 3 = fevereiro)
    datas_reais = {
        "401": "2026-04-15",
        "402": "2026-04-10",
        "301": "2026-04-02",
        "302": "2026-03-29",
        "201": "2026-03-20",
        "202": "2026-03-05",
        "101": "2026-02-28",
        "102": "2026-02-15",
    }

    def _item(pid: str) -> dict[str, Any]:
        return {
            "id_procedimento_sei": pid,
            "numero_processo_sei": f"000310.000{pid}/2026-00",
            "numero_auto_infracao": f"RA{pid}",
            "usuario_atribuido_sigla": None,
            "marcador": None,
            "data_autuacao": None,  # exatamente como o mod-wssei real devolve!
        }

    paginas = {
        0: [_item("401"), _item("402")],
        1: [_item("301"), _item("302")],
        2: [_item("201"), _item("202")],
        3: [_item("101"), _item("102")],
    }

    class _FakeSeiSemData:
        def __init__(self) -> None:
            self.consultas_data: list[str] = []

        def listar_pagina_caixa_com_total(self, limit: int = 100, start: int = 0) -> tuple[list[dict[str, Any]], int]:
            _ = limit
            return list(paginas.get(start, [])), 302  # 4 páginas de 100 -> ultima_pagina = 3

        def consultar_data_autuacao_processo(
            self,
            id_procedimento: str,
            *,
            numero_processo_sei: str | None = None,
        ) -> str | None:
            _ = numero_processo_sei
            self.consultas_data.append(id_procedimento)
            return datas_reais.get(id_procedimento)

    fake_sei = _FakeSeiSemData()
    selecionados = buscar_processos_para_triagem_ou_fallback(
        db_url=pg_temp_e2e,
        is_local=True,
        fonte_pdf="sei",
        cliente_sei=fake_sei,
        modo="INCREMENTAL",
        limite=10,
        data_inicio="2026-03-01",
        data_fim="2026-03-31",
        ordem_mais_antigos=True,
    )

    # Deve pular fev (101, 102), trazer exatamente os 3 de março em ordem mais antigos -> recentes e parar em abril!
    assert [p["id_procedimento_sei"] for p in selecionados] == ["202", "201", "302"]
    assert all(p["numero_auto_infracao"].startswith("RA") for p in selecionados)
    # Confirma que 401/402 (página 0 inteira em abril) parou a varredura e não foi selecionado
    assert "401" not in [p["id_procedimento_sei"] for p in selecionados]
    assert "301" not in [p["id_procedimento_sei"] for p in selecionados]


def test_prefect_yaml_tags_code_owner_e_consistencia_schedules() -> None:
    """Valida tags obrigatórias (code_owner:jgabrielsg), secretName e paridade dos schedules em prefect.yaml."""
    yaml_path = Path(__file__).resolve().parent.parent / "prefect.yaml"
    cfg = yaml.safe_load(yaml_path.read_text(encoding="utf-8"))
    deps = {d["name"]: d for d in cfg["deployments"]}

    for nome_dep, ambiente in (
        ("rj-smtr--triagem-recursos--staging", "staging"),
        ("rj-smtr--triagem-recursos--prod", "prod"),
    ):
        dep = deps[nome_dep]
        tags = set(dep["tags"])
        assert "code_owner:jgabrielsg" in tags
        assert f"environment:{ambiente}" in tags
        assert any(t.startswith("severity:") for t in tags)
        assert dep["work_pool"]["name"] == "onprem-pool"
        assert dep["work_pool"]["job_variables"]["secretName"] == "pipelines-infisical-dados"

    stg_params = deps["rj-smtr--triagem-recursos--staging"]["parameters"]
    assert stg_params["aplicar_acoes_sei"] is True
    assert stg_params["dry_run_acoes_sei"] is False
    assert stg_params["incluir_parecer_verdes"] is False

    prod_dep = deps["rj-smtr--triagem-recursos--prod"]
    prod_params = prod_dep["parameters"]
    assert prod_params["aplicar_acoes_sei"] is True
    assert prod_params["dry_run_acoes_sei"] is True
    assert prod_params["incluir_parecer_verdes"] is False

    schedules = prod_dep.get("schedules") or []
    assert len(schedules) >= 1
    sched_params = schedules[0]["parameters"]
    assert sched_params == prod_params
    for chave in (
        "is_local",
        "fonte_pdf",
        "modo_execucao",
        "limite_lote",
        "aplicar_acoes_sei",
        "dry_run_acoes_sei",
        "incluir_parecer_verdes",
        "classes_auto_parecer",
        "max_downloads_sei",
        "max_rps_soap",
    ):
        assert chave in prod_params
        assert sched_params[chave] == prod_params[chave], f"Divergência em schedules[0].parameters[{chave!r}]"


@pytest.mark.filterwarnings("ignore:.*timeout.*:DeprecationWarning:starlette.testclient")
def test_auto_cura_falha_parcial_preserva_relator_entre_execucoes_do_flow(  # noqa: PLR0915
    pg_temp_e2e: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Valida auto-cura de FALHA_PARCIAL preservando relator original e cache intra-run de documentos."""
    _preparar_mock_6_processos_sem_atribuicao()
    with mock_sei_server._STATE_LOCK:
        mock_sei_server.MOCK_PROCESSOS[:] = [
            p for p in mock_sei_server.MOCK_PROCESSOS if p["id"] in {"10001", "10002"}
        ]

    mapa_triagem = {
        "10001": ("VERDE", "hipotese_esgotada", "publicar_intempestivo", 0.97),
        "10002": ("VERDE", "prescricao", "encaminhar_git", 0.96),
    }

    def fake_carregar_artefatos(**_kwargs: Any) -> dict[str, Any]:
        return {"calibrador": None, "conformal": None, "prompt_sistema": "stub", "versao_prompt": "v4_baseline"}

    def fake_triar_processo(processo: dict[str, Any], cliente_sei: Any, **_kwargs: Any) -> dict[str, Any]:
        id_proc = str(processo["id_procedimento_sei"])
        ids_csv, proto_doc, pdf_bytes = cliente_sei.obter_pdf_recurso_com_metadados(id_proc)
        assert pdf_bytes.startswith(b"%PDF")
        faixa, classe, enc, prob = mapa_triagem[id_proc]
        return {
            "processo_id": processo["processo_id"],
            "id_documento_sei": ids_csv,
            "protocolo_documento_sei": proto_doc,
            "modelo_llm": "vertex/gemini-3.7-flash",
            "versao_prompt": "v4_baseline",
            "n1_classe_predita": classe,
            "n1_encaminhamento": enc,
            "n1_cot_justificativa": f"Justificativa auto-cura {id_proc}",
            "n1_lauda_evidencia": 1,
            "n1_frase_citada": "Evidência",
            "n1_tipo_citacao": "FATO_DECLARADO",
            "sinais_epistemicos": {
                "fuzz_ratio": 0.92,
                "token_containment": 0.91,
                "exact_match": 1.0,
                "adversarial_density": 0.02,
                "sim_centroid_pred": 0.91,
                "mahalanobis_dist": 1.1,
                "is_manuscrito": 0.0,
                "tesseract_mean_conf": 0.96,
            },
            "auditoria_sistema": {"possui_espelho_nada_consta": True},
            "probabilidade_calibrada": prob,
            "conjunto_conformal": [classe],
            "tamanho_conjunto_conformal": 1,
            "estagio2_executado": False,
            "probabilidade_final": prob,
            "rota_execucao": "N1_DIRETO",
            "faixa_operacional": faixa,
            "tokens_prompt_total": 1000,
            "tokens_completion": 100,
            "tokens_cached": 800,
            "custo_real_usd": 0.001,
            "custo_sem_cache_usd": 0.002,
            "economia_cache_usd": 0.001,
            "custo_estimado_usd": 0.001,
            "tempo_execucao_s": 1.2,
            "status_fila": StatusProcessamento.CONCLUIDO_IA.value,
        }

    monkeypatch.setattr(
        "pipelines.rj_smtr__triagem_recursos.tasks.carregar_artefatos_pipeline",
        fake_carregar_artefatos,
    )
    monkeypatch.setattr(
        "pipelines.rj_smtr__triagem_recursos.tasks.triar_processo",
        fake_triar_processo,
    )

    with TestClient(mock_sei_server.app) as test_http:
        cliente = _criar_cliente_hibrido_mock(test_http, pg_temp_e2e)
        monkeypatch.setattr(
            "pipelines.rj_smtr__triagem_recursos.flow._criar_cliente_sei_padrao",
            lambda **_kwargs: cliente,
        )

        chamadas_atribuir: dict[str, int] = {}
        chamadas_parecer: dict[str, int] = {}
        falhar_marcador_10001 = {"ativo": True}

        atribuir_orig = cliente.atribuir_processo
        parecer_orig = cliente.criar_parecer
        marcador_orig = cliente.definir_marcadores

        def atribuir_spy(protocolo_procedimento: str, id_usuario: str) -> bool:
            chamadas_atribuir[protocolo_procedimento] = chamadas_atribuir.get(protocolo_procedimento, 0) + 1
            return atribuir_orig(protocolo_procedimento, id_usuario)

        def parecer_spy(parecer: Any, *args: Any, **kwargs: Any) -> Any:
            id_proc = str(getattr(parecer, "id_procedimento", ""))
            chamadas_parecer[id_proc] = chamadas_parecer.get(id_proc, 0) + 1
            return parecer_orig(parecer, *args, **kwargs)

        def marcador_spy(definicoes: Any, *args: Any, **kwargs: Any) -> bool:
            for item in definicoes:
                if getattr(item, "protocolo_procedimento", "") == "2026-00001/JARI" and falhar_marcador_10001["ativo"]:
                    raise RuntimeError("Falha simulada na Etapa 3 (marcador)")
            return marcador_orig(definicoes, *args, **kwargs)

        monkeypatch.setattr(cliente, "atribuir_processo", atribuir_spy)
        monkeypatch.setattr(cliente, "criar_parecer", parecer_spy)
        monkeypatch.setattr(cliente, "definir_marcadores", marcador_spy)
        monkeypatch.setattr("pipelines.rj_smtr__triagem_recursos.helpers.acoes_sei.time.sleep", lambda _s: None)

        # Rodada 1: 10001 falha na Etapa 3 (após atribuir e inserir Parecer); 10002 conclui
        sumario_r1 = rj_smtr__triagem_recursos(
            is_local=True,
            fonte_pdf="sei",
            modo_execucao="INCREMENTAL",
            limite_lote=2,
            aplicar_acoes_sei=True,
            dry_run_acoes_sei=False,
            incluir_parecer_verdes=True,
            mapa_modelos=MAPA_MODELOS_MOCK,
            max_downloads_sei=2,
            max_rps_soap=100.0,
        )

        assert sumario_r1["distribuicao_sei"]["concluidos"] == 1
        assert sumario_r1["distribuicao_sei"]["falhas_parciais"] == 1
        assert sumario_r1.get("execucao_pipeline_id") is not None
        assert {"download", "ia", "atribuicao", "parecer", "marcador"} <= set(sumario_r1.get("tempos_por_etapa") or {})
        # Valida cache intra-run de documentos para os 2 VERDE_AUTO recém-triados na mesma execução
        assert sumario_r1["telemetria_sei_cache"]["documentos_processo"]["hits"] >= 2

        # Descobre o relator original atribuído a 10001 e valida estado intermediário (014: PARECER_CRIADO no espelho)
        conn = psycopg2.connect(pg_temp_e2e)
        try:
            with conn, conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT ce.responsavel_login, ce.marcador_id, cs.status, ce.id_documento_parecer
                    FROM public.processos_administrativos pa
                    JOIN caixa.caixa_espelho ce ON ce.processo_id = pa.processo_id
                    JOIN caixa.caixa_status cs ON cs.processo_id = pa.processo_id
                    WHERE pa.id_procedimento_sei = '10001';
                    """
                )
                row_r1 = cur.fetchone()
                assert row_r1 is not None
                relator_original = str(row_r1[0])
                assert row_r1[1] is None
                assert row_r1[2] == "PARECER_CRIADO"  # parecer sem bloco (CRIAR_BLOCO_ASSINATURA=False)
                assert row_r1[3] is not None

                # Infla artificialmente a carga do relator_original para provar que a retomada
                # NÃO redistribui para outro jarista menos carregado
                for idx in range(5):
                    pid_extra = str(uuid.uuid4())
                    cur.execute(
                        """
                        INSERT INTO public.processos_administrativos (
                            processo_id, numero_processo_sei, id_procedimento_sei,
                            numero_auto_infracao, data_autuacao, origem_lote
                        ) VALUES (%s, %s, %s, 'AUTO_CARGA', '2026-03-01', 'MENSAL');
                        """,
                        (pid_extra, f"2026-990{idx}/JARI", f"990{idx}"),
                    )
                    cur.execute(
                        """
                        INSERT INTO caixa.caixa_espelho (
                            processo_id, id_procedimento_sei, na_caixa, responsavel_login,
                            observado_em, origem
                        ) VALUES (%s, %s, TRUE, %s, now(), 'ESCRITA_PIPELINE');
                        """,
                        (pid_extra, f"990{idx}", relator_original),
                    )
        finally:
            conn.close()

        # Rodada 2: falha resolvida; sem novos PRONTO_PARA_DISTRIBUIR, flow auto-cura 10001 preservando relator
        falhar_marcador_10001["ativo"] = False
        sumario_r2 = rj_smtr__triagem_recursos(
            is_local=True,
            fonte_pdf="sei",
            apenas_distribuicao=True,
            limite_lote=6,
            aplicar_acoes_sei=True,
            dry_run_acoes_sei=False,
            incluir_parecer_verdes=True,
            mapa_modelos=MAPA_MODELOS_MOCK,
            max_rps_soap=100.0,
            executar_sincronizacao_caixa=False,
        )

        dist_r2 = sumario_r2["distribuicao_sei"]
        assert dist_r2["total_alocados"] == 1
        assert dist_r2["concluidos"] == 1
        assert dist_r2["falhas_parciais"] == 0
        # Zero duplicidade de atribuição ou Parecer na retomada!
        assert chamadas_atribuir["2026-00001/JARI"] == 1
        assert chamadas_parecer["10001"] == 1
        pareceres_10001 = [d for d in cliente.listar_documentos_processo("10001") if d["tipo"] == "Parecer"]
        assert len(pareceres_10001) == 1

        conn = psycopg2.connect(pg_temp_e2e)
        try:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT ce.responsavel_login, v.status_caixa, v.marcador_nome, v.homologado_completo
                    FROM public.processos_administrativos pa
                    JOIN caixa.caixa_espelho ce ON ce.processo_id = pa.processo_id
                    JOIN caixa.vw_metricas_triagem_looker v ON v.processo_id = pa.processo_id
                    WHERE pa.id_procedimento_sei = '10001';
                    """
                )
                row_r2 = cur.fetchone()
                assert row_r2 is not None
                assert str(row_r2[0]) == relator_original
                assert row_r2[1] == "PARECER_CRIADO"  # parecer sem bloco (CRIAR_BLOCO_ASSINATURA=False)
                assert str(row_r2[2]).endswith(" - JULGADOS")
                assert row_r2[3] is True
        finally:
            conn.close()

        # Rodada 3: fila limpa, nada a retomar nem distribuir
        sumario_r3 = rj_smtr__triagem_recursos(
            is_local=True,
            fonte_pdf="sei",
            apenas_distribuicao=True,
            limite_lote=6,
            aplicar_acoes_sei=True,
            dry_run_acoes_sei=False,
            mapa_modelos=MAPA_MODELOS_MOCK,
        )
        assert sumario_r3["distribuicao_sei"]["total_alocados"] == 0


def test_flow_e2e_catch_up_fernanda_fail_fast_priscila_blindagem_e_telemetria_014(  # noqa: PLR0915
    pg_temp_e2e: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Valida E2E: exclusão fail-fast de Priscila, catch-up 100% para Fernanda, blindagem 504 e 014 no banco."""
    _preparar_mock_6_processos_sem_atribuicao()

    # Insere Priscila (02190577) como ativa em public.papeis para provar exclusão fail-fast pré-distribuição
    # e semeia estoque prévio assimétrico em caixa.caixa_espelho (Fernanda=0 vs demais=4..6 em HITL e VERDE_AUTO)
    conn = psycopg2.connect(pg_temp_e2e)
    try:
        with conn, conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO public.papeis (usuario_sei, papel, ativo)
                VALUES ('02190577', 'JARISTA', TRUE)
                ON CONFLICT (usuario_sei, papel) DO UPDATE SET ativo = TRUE;
                """
            )
            estoques_previos = [
                ("26235578", "100142718", "JOAO GABRIEL MACHADO", "JOAO", 6, 6),
                ("26220216", "100002262", "TATIANE CARRILHO RIBEIRO", "TATIANE", 6, 6),
                ("02994119", "100078492", "LEANDRO DOS SANTOS RODRIGUES", "LEANDRO", 4, 4),
            ]
            seq_hist = 70000
            for login, uid, nome, pref, qtd_hitl, qtd_auto in estoques_previos:
                for _ in range(qtd_hitl):
                    seq_hist += 1
                    pid_h = str(uuid.uuid4())
                    cur.execute(
                        """
                        INSERT INTO public.processos_administrativos (
                            processo_id, numero_processo_sei, id_procedimento_sei, origem_lote
                        ) VALUES (%s, %s, %s, 'MENSAL');
                        """,
                        (pid_h, f"2026-{seq_hist}/HIST", str(seq_hist)),
                    )
                    cur.execute(
                        """
                        INSERT INTO caixa.caixa_espelho (
                            processo_id, id_procedimento_sei, na_caixa, responsavel_id,
                            responsavel_login, responsavel_nome, marcador_nome, observado_em, origem
                        ) VALUES (%s, %s, TRUE, %s, %s, %s, %s, CURRENT_TIMESTAMP, 'SYNC');
                        """,
                        (pid_h, str(seq_hist), uid, login, nome, f"{pref} - JULGAR"),
                    )
                for _ in range(qtd_auto):
                    seq_hist += 1
                    pid_a = str(uuid.uuid4())
                    cur.execute(
                        """
                        INSERT INTO public.processos_administrativos (
                            processo_id, numero_processo_sei, id_procedimento_sei, origem_lote
                        ) VALUES (%s, %s, %s, 'MENSAL');
                        """,
                        (pid_a, f"2026-{seq_hist}/HIST", str(seq_hist)),
                    )
                    cur.execute(
                        """
                        INSERT INTO caixa.caixa_espelho (
                            processo_id, id_procedimento_sei, na_caixa, responsavel_id,
                            responsavel_login, responsavel_nome, marcador_nome, observado_em, origem
                        ) VALUES (%s, %s, TRUE, %s, %s, %s, %s, CURRENT_TIMESTAMP, 'SYNC');
                        """,
                        (pid_a, str(seq_hist), uid, login, nome, f"{pref} - JULGADOS"),
                    )

            # Insere lote misto elegível (3 VERDE_AUTO + 3 HITL) pronto para distribuir
            lote_misto = [
                ("10001", "2026-00001/JARI", "VERDE", "hipotese_esgotada", "publicar_intempestivo"),
                ("10002", "2026-00002/JARI", "VERDE", "prescricao", "encaminhar_git"),
                ("10003", "2026-00003/JARI", "VERDE", "hipotese_esgotada", "publicar_intempestivo"),
                ("10004", "2026-00004/JARI", "VERDE", "citran", "abrir_processo_citran"),
                ("10005", "2026-00005/JARI", "AMARELA", "prescricao", "encaminhar_git"),
                ("10006", "2026-00006/JARI", "VERMELHA", "nao_indicacao_condutor", "analise_manual"),
            ]
            for idx, (id_sei, num_sei, faixa, classe, enc) in enumerate(lote_misto, start=1):
                pid = str(uuid.uuid4())
                cur.execute(
                    """
                    INSERT INTO public.processos_administrativos (
                        processo_id, numero_processo_sei, id_procedimento_sei,
                        id_documento_sei, protocolo_documento_sei, numero_auto_infracao,
                        data_autuacao, origem_lote
                    ) VALUES (%s, %s, %s, %s, %s, %s, %s, 'MENSAL');
                    """,
                    (pid, num_sei, id_sei, f"doc_{id_sei}", f"21{id_sei}", f"AI{idx:04d}", date(2026, 3, idx)),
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
                        %s, %s, 'Justificativa E2E', 1, 'Frase', 'FATO_DECLARADO',
                        0.9, 0.9, 1.0, 0.05, 0.9, 1.1, 0.0, 0.95,
                        0.95, ARRAY[%s], 1, FALSE, 0.95, 'N1_DIRETO', %s, 2.5, 0.001
                    );
                    """,
                    (pid, f"doc_{id_sei}", classe, enc, classe, faixa),
                )
    finally:
        conn.close()

    with TestClient(mock_sei_server.app) as test_http:
        cliente = _criar_cliente_hibrido_mock(test_http, pg_temp_e2e)
        monkeypatch.setattr(
            "pipelines.rj_smtr__triagem_recursos.flow._criar_cliente_sei_padrao",
            lambda **_kwargs: cliente,
        )
        monkeypatch.setattr("pipelines.rj_smtr__triagem_recursos.helpers.acoes_sei.time.sleep", lambda _s: None)

        # Injeta 1 timeout pós-gravação no parecer de 10001 e 1 timeout transitório no marcador de 10004
        criar_orig = cliente.criar_parecer
        marcar_orig = cliente.definir_marcadores
        contagem = {"parecer_10001": 0, "marcador_10004": 0}

        def criar_com_flaky(parecer: Any, *args: Any, **kwargs: Any) -> Any:
            criado = criar_orig(parecer, *args, **kwargs)
            if str(getattr(parecer, "id_procedimento", "")) == "10001":
                contagem["parecer_10001"] += 1
                if contagem["parecer_10001"] == 1:
                    raise TimeoutError("HTTP 504 simulado pós-criação de parecer")
            return criado

        def marcar_com_flaky(definicoes: Any, *args: Any, **kwargs: Any) -> bool:
            if any(getattr(d, "protocolo_procedimento", "") == "2026-00004/JARI" for d in definicoes):
                contagem["marcador_10004"] += 1
                if contagem["marcador_10004"] == 1:
                    raise TimeoutError("HTTP 504 simulado na 1ª tentativa de marcador")
            return marcar_orig(definicoes, *args, **kwargs)

        monkeypatch.setattr(cliente, "criar_parecer", criar_com_flaky)
        monkeypatch.setattr(cliente, "definir_marcadores", marcar_com_flaky)

        sumario = rj_smtr__triagem_recursos(
            is_local=True,
            apenas_distribuicao=True,
            limite_lote=6,
            aplicar_acoes_sei=True,
            dry_run_acoes_sei=False,
            incluir_parecer_verdes=True,
            mapa_modelos=MAPA_MODELOS_MOCK,
            max_rps_soap=100.0,
            executar_sincronizacao_caixa=False,
        )

        dist = sumario["distribuicao_sei"]
        assert dist["concluidos"] == 6
        assert dist["falhas_parciais"] == 0
        assert dist["erros"] == 0
        # 1. Fail-fast: Priscila (02190577) foi excluída antes da distribuição
        assert "02190577" not in dist["volume_por_jarista"]
        # 2. Catch-up: Fernanda (26235232) absorveu 100% do lote (3 HITL + 3 VERDE_AUTO) por estar em 0 vs 4..6!
        assert dist["volume_por_jarista"]["26235232"]["novos_total"] == 6
        assert dist["volume_por_jarista"]["26235232"]["novos_hitl"] == 3
        for outro in ("26235578", "26220216", "02994119"):
            assert dist["volume_por_jarista"][outro]["novos_total"] == 0
        # 3. Blindagem: parecer 10001 criado 1x (reaproveitado após 504) e marcador 10004 concluído na 2ª tentativa
        assert contagem["parecer_10001"] == 1
        assert contagem["marcador_10004"] == 2
        docs_10001 = [d for d in cliente.listar_documentos_processo("10001") if d["tipo"] == "Parecer"]
        assert len(docs_10001) == 1

    # 4. Migração 014 persistida integralmente em caixa.caixa_espelho e caixa.execucoes_pipeline
    conn = psycopg2.connect(pg_temp_e2e)
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT pa.id_procedimento_sei, ce.responsavel_login, ce.marcador_nome,
                       ce.id_documento_parecer, ce.protocolo_parecer, ce.parecer_criado_em, v.status_caixa
                FROM public.processos_administrativos pa
                JOIN caixa.caixa_espelho ce ON ce.processo_id = pa.processo_id
                JOIN caixa.vw_metricas_triagem_looker v ON v.processo_id = pa.processo_id
                WHERE pa.id_procedimento_sei IN ('10001', '10002', '10003', '10004', '10005', '10006')
                ORDER BY pa.id_procedimento_sei;
                """
            )
            linhas = {r[0]: r[1:] for r in cur.fetchall()}
            for pid_auto in ("10001", "10002", "10003"):
                assert linhas[pid_auto][0] == "26235232"
                assert linhas[pid_auto][1].startswith("FERNANDA - ")
                assert linhas[pid_auto][2] is not None
                assert linhas[pid_auto][3] is not None
                assert linhas[pid_auto][4] is not None
                assert linhas[pid_auto][5] == "PARECER_CRIADO"
            for pid_hitl in ("10004", "10005", "10006"):
                assert linhas[pid_hitl][0] == "26235232"
                assert linhas[pid_hitl][1] == "FERNANDA - JULGAR"
                assert linhas[pid_hitl][2] is None
                assert linhas[pid_hitl][5] == "AGUARDANDO_JARISTA"

            cur.execute(
                """
                SELECT estado, limite, processados, erros, tempos_por_etapa, concluido_em
                FROM caixa.execucoes_pipeline
                WHERE execucao_id = %s::uuid;
                """,
                (sumario["execucao_pipeline_id"],),
            )
            exec_row = cur.fetchone()
            assert exec_row is not None
            assert exec_row[0] == "CONCLUIDA"
            assert exec_row[1] == 6
            assert exec_row[2] == 6
            assert exec_row[3] == 0
            assert {"atribuicao", "parecer", "marcador"} <= set(exec_row[4])
            assert exec_row[5] is not None
    finally:
        conn.close()
