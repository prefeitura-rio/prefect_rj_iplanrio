"""Testes da Fase 1: migrações 001-013, espelho da caixa, carga por jarista e eventos SEI."""


from __future__ import annotations

import uuid
from datetime import datetime, timezone
from urllib.parse import urlparse, urlunparse

import psycopg2
import pytest
from psycopg2 import sql

from pipelines.rj_smtr__triagem_recursos.constants import resolver_banco_url
from pipelines.rj_smtr__triagem_recursos.helpers.db_repository import (
    CargaJarista,
    ErroExecucaoPipeline,
    ObservacaoEspelho,
    concluir_execucao_pipeline,
    consultar_carga_jaristas,
    consultar_eventos_acoes_sei,
    finalizar_execucao_pipeline,
    iniciar_execucao_pipeline,
    limpar_cache_compat_014,
    listar_falhas_parciais_pipeline,
    listar_jaristas_ativos,
    registrar_bloco_espelho,
    registrar_erros_execucao_pipeline,
    registrar_evento_pipeline,
    registrar_parecer_espelho,
    resumir_erros_execucao_texto,
    upsert_caixa_espelho,
)
from pipelines.rj_smtr__triagem_recursos.scripts.migrar_banco_local import (
    DIR_MIGRACOES_MCP_PADRAO,
    DIR_MIGRACOES_PIPELINE_PADRAO,
    aplicar_migracoes,
)


def _trocar_nome_banco(db_url: str, novo_banco: str) -> str:
    parsed = urlparse(db_url)
    return urlunparse(parsed._replace(path=f"/{novo_banco}"))


@pytest.fixture
def banco_migrado() -> str:
    """Cria um banco PostgreSQL temporário isolado, aplica 001-013 e remove ao final."""
    base_url = resolver_banco_url(is_local=True)
    admin_url = _trocar_nome_banco(base_url, "postgres")
    nome_temp = f"smtr_triagem_test_{uuid.uuid4().hex[:10]}"

    try:
        conn_admin = psycopg2.connect(admin_url, connect_timeout=3)
    except psycopg2.OperationalError as exc:
        pytest.skip(f"PostgreSQL local indisponível para teste de integração: {exc}")

    conn_admin.autocommit = True
    try:
        with conn_admin.cursor() as cur:
            cur.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(nome_temp)))
    finally:
        conn_admin.close()

    temp_url = _trocar_nome_banco(base_url, nome_temp)
    try:
        aplicar_migracoes(
            db_url=temp_url,
            diretorios=[DIR_MIGRACOES_MCP_PADRAO, DIR_MIGRACOES_PIPELINE_PADRAO],
            a_partir_de=1,
            ambiente="dev",
        )
        yield temp_url
    finally:
        conn_cleanup = psycopg2.connect(admin_url)
        conn_cleanup.autocommit = True
        try:
            with conn_cleanup.cursor() as cur:
                cur.execute(
                    """
                    SELECT pg_terminate_backend(pid)
                    FROM pg_stat_activity
                    WHERE datname = %s AND pid <> pg_backend_pid();
                    """,
                    (nome_temp,),
                )
                cur.execute(sql.SQL("DROP DATABASE IF EXISTS {}").format(sql.Identifier(nome_temp)))
        finally:
            conn_cleanup.close()


def _inserir_processo_e_predicao(  # noqa: PLR0913
    db_url: str,
    *,
    numero_sei: str,
    id_proc_sei: str,
    faixa: str,
    classe: str,
    encaminhamento: str,
    prob: float,
    protocolo_doc: str | None = "2204001",
) -> tuple[str, str]:
    """Insere processo, fila concluída e predição de teste no banco temporário."""
    conn = psycopg2.connect(db_url)
    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO public.processos_administrativos (
                        numero_processo_sei, id_procedimento_sei, id_documento_sei,
                        protocolo_documento_sei, numero_auto_infracao, data_autuacao, origem_lote
                    )
                    VALUES (%s, %s, %s, %s, 'AUTO_TST', '2026-03-01', 'MENSAL')
                    RETURNING processo_id::text;
                    """,
                    (numero_sei, id_proc_sei, f"doc_{id_proc_sei}", protocolo_doc),
                )
                processo_id = str(cur.fetchone()[0])

                cur.execute(
                    """
                    INSERT INTO public.fila_trabalho (processo_id, status)
                    VALUES (%s, 'CONCLUIDO_IA');
                    """,
                    (processo_id,),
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
                        estagio2_executado, probabilidade_final, rota_execucao, faixa_operacional
                    )
                    VALUES (
                        %s, 'vertex/gemini-3.7-flash', 'v4_baseline', %s,
                        %s, %s, 'Justificativa teste',
                        1, 'Frase teste', 'FATO_DECLARADO',
                        0.90, 0.90, 1.00,
                        0.05, 0.90, 1.50,
                        0.00, 0.95,
                        %s, ARRAY[%s], 1,
                        FALSE, %s, 'N1_DIRETO', %s
                    )
                    RETURNING predicao_id::text;
                    """,
                    (
                        processo_id,
                        f"doc_{id_proc_sei}",
                        classe,
                        encaminhamento,
                        prob,
                        classe,
                        prob,
                        faixa,
                    ),
                )
                predicao_id = str(cur.fetchone()[0])
        return processo_id, predicao_id
    finally:
        conn.close()


def test_observacao_espelho_valida_origem_saida_e_normaliza_login() -> None:
    """Valida regras de domínio e normalização da dataclass ObservacaoEspelho."""
    agora = datetime(2026, 11, 27, 15, 0, tzinfo=timezone.utc)
    obs = ObservacaoEspelho(
        processo_id="11111111-1111-1111-1111-111111111111",
        id_procedimento_sei="90001",
        observado_em=agora,
        origem="ESCRITA_PIPELINE",
        responsavel_login="  JOAO.SMTR  ",
    )
    assert obs.responsavel_login == "joao.smtr"

    with pytest.raises(ValueError, match="Origem de espelho inválida"):
        ObservacaoEspelho(
            processo_id="11111111-1111-1111-1111-111111111111",
            id_procedimento_sei="90001",
            observado_em=agora,
            origem="ORIGEM_DESCONHECIDA",
        )

    with pytest.raises(ValueError, match="saiu_da_caixa_em é obrigatório"):
        ObservacaoEspelho(
            processo_id="11111111-1111-1111-1111-111111111111",
            id_procedimento_sei="90001",
            observado_em=agora,
            na_caixa=False,
            saiu_da_caixa_em=None,
        )

    with pytest.raises(ValueError, match="caixa_espelho_parecer_coerente"):
        ObservacaoEspelho(
            processo_id="11111111-1111-1111-1111-111111111111",
            id_procedimento_sei="90001",
            observado_em=agora,
            id_documento_parecer=None,
            parecer_criado_em=agora,
        )


def test_registrar_evento_pipeline_rejeita_tipo_ou_usuario_invalido() -> None:
    """Garante falha antecipada em tipo de evento inválido ou ator vazio."""
    with pytest.raises(ValueError, match="Tipo de evento inválido"):
        registrar_evento_pipeline(
            "postgresql://unused",
            processo_id=None,
            usuario_sei="pipeline",
            tipo="TIPO_INEXISTENTE",
        )

    with pytest.raises(ValueError, match="usuario_sei é obrigatório"):
        registrar_evento_pipeline(
            "postgresql://unused",
            processo_id=None,
            usuario_sei="   ",
            tipo="DISTRIBUIDO",
        )


def test_migracoes_001_a_013_do_zero_e_idempotencia(banco_migrado: str) -> None:
    """Confirma aplicação completa 001-013, reexecução idempotente e objetos criados."""
    segunda_rodada = aplicar_migracoes(
        db_url=banco_migrado,
        diretorios=[DIR_MIGRACOES_MCP_PADRAO, DIR_MIGRACOES_PIPELINE_PADRAO],
        a_partir_de=1,
        ambiente="dev",
    )
    assert segunda_rodada == []

    conn = psycopg2.connect(banco_migrado)
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT versao FROM public.schema_migrations ORDER BY versao;")
            versoes = [int(r[0]) for r in cur.fetchall()]
            assert versoes == [1, 2, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15]

            cur.execute(
                """
                SELECT column_name
                FROM information_schema.columns
                WHERE table_schema = 'public'
                  AND table_name = 'processos_administrativos'
                  AND column_name = 'protocolo_documento_sei';
                """
            )
            assert cur.fetchone() == ("protocolo_documento_sei",)

            cur.execute("SELECT to_regclass('caixa.caixa_espelho');")
            assert cur.fetchone()[0] == "caixa.caixa_espelho"

            cur.execute("SELECT to_regclass('caixa.execucoes_pipeline');")
            assert cur.fetchone()[0] == "caixa.execucoes_pipeline"

            cur.execute("SELECT to_regclass('caixa.vw_metricas_triagem_looker');")
            assert cur.fetchone()[0] == "caixa.vw_metricas_triagem_looker"
    finally:
        conn.close()


def test_listar_jaristas_ativos_filtra_papel_e_ativo(banco_migrado: str) -> None:
    """Verifica retorno apenas dos usuários com papel JARISTA ativo ordenados."""
    conn = psycopg2.connect(banco_migrado)
    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO public.papeis (usuario_sei, papel, ativo) VALUES
                        ('joao.smtr', 'JARISTA', TRUE),
                        ('priscila.smtr', 'JARISTA', TRUE),
                        ('inativo.smtr', 'JARISTA', FALSE),
                        ('somente.gestor', 'GESTOR', TRUE)
                    ON CONFLICT (usuario_sei, papel) DO NOTHING;
                    """
                )
    finally:
        conn.close()

    jaristas = listar_jaristas_ativos(banco_migrado)
    assert "joao.smtr" in jaristas
    assert "priscila.smtr" in jaristas
    assert "26220216" in jaristas  # inserido pela migração 004
    assert "inativo.smtr" not in jaristas
    assert "somente.gestor" not in jaristas
    assert jaristas == sorted(jaristas)


def test_upsert_caixa_espelho_idempotente_e_monotonico(banco_migrado: str) -> None:
    """Garante que leituras mais antigas não sobrescrevem estado mais recente no espelho."""
    pid, _ = _inserir_processo_e_predicao(
        banco_migrado,
        numero_sei="000351.000001/2026-01",
        id_proc_sei="910001",
        faixa="VERDE",
        classe="hipotese_esgotada",
        encaminhamento="publicar_intempestivo",
        prob=0.96,
    )
    t1 = datetime(2026, 11, 27, 11, 0, tzinfo=timezone.utc)
    t2 = datetime(2026, 11, 27, 12, 0, tzinfo=timezone.utc)
    t3 = datetime(2026, 11, 27, 13, 0, tzinfo=timezone.utc)

    # Deduplicação no mesmo lote: mantém t2 (mais nova)
    gravadas_1 = upsert_caixa_espelho(
        banco_migrado,
        [
            ObservacaoEspelho(
                processo_id=pid,
                id_procedimento_sei="910001",
                observado_em=t1,
                origem="SYNC",
                responsavel_login="antigo.smtr",
                marcador_nome="ANTIGO - JULGAR",
            ),
            ObservacaoEspelho(
                processo_id=pid,
                id_procedimento_sei="910001",
                observado_em=t2,
                origem="ESCRITA_PIPELINE",
                responsavel_id="101",
                responsavel_login="JOAO.SMTR",
                responsavel_nome="João",
                marcador_id="501",
                marcador_nome="JOAO - JULGADOS",
                parecer_assinado=True,
            ),
        ],
    )
    assert gravadas_1 == 1

    # Observação mais antiga (t1 < t2) não pode sobrescrever
    gravadas_antiga = upsert_caixa_espelho(
        banco_migrado,
        [
            ObservacaoEspelho(
                processo_id=pid,
                id_procedimento_sei="910001",
                observado_em=t1,
                origem="SYNC",
                responsavel_login="outro.smtr",
                marcador_nome="OUTRO - JULGAR",
            )
        ],
    )
    assert gravadas_antiga == 0

    # Observação mais nova (t3 > t2) atualiza marcador mantendo parecer_assinado=True
    gravadas_nova = upsert_caixa_espelho(
        banco_migrado,
        [
            ObservacaoEspelho(
                processo_id=pid,
                id_procedimento_sei="910001",
                observado_em=t3,
                origem="ESCRITA_PIPELINE",
                responsavel_id="101",
                responsavel_login="joao.smtr",
                responsavel_nome="João",
                marcador_id="502",
                marcador_nome="JOAO - JULGAR",
                parecer_assinado=None,
            )
        ],
    )
    assert gravadas_nova == 1

    conn = psycopg2.connect(banco_migrado)
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT responsavel_login, marcador_nome, parecer_assinado, origem
                FROM caixa.caixa_espelho
                WHERE processo_id = %s;
                """,
                (pid,),
            )
            assert cur.fetchone() == ("joao.smtr", "JOAO - JULGAR", True, "ESCRITA_PIPELINE")
    finally:
        conn.close()


def test_consultar_carga_jaristas_separa_faixas_hitl_e_view_looker(banco_migrado: str) -> None:
    """Confirma cálculo de carga aberta/HITL por jarista e dados derivados na view do Looker."""
    agora = datetime(2026, 11, 27, 14, 0, tzinfo=timezone.utc)
    p1, _ = _inserir_processo_e_predicao(
        banco_migrado,
        numero_sei="000351.000010/2026-10",
        id_proc_sei="920010",
        faixa="VERDE",
        classe="hipotese_esgotada",
        encaminhamento="publicar_intempestivo",
        prob=0.97,
    )
    p2, _ = _inserir_processo_e_predicao(
        banco_migrado,
        numero_sei="000351.000011/2026-11",
        id_proc_sei="920011",
        faixa="VERDE",
        classe="citran",
        encaminhamento="abrir_processo_citran",
        prob=0.95,
    )
    p3, _ = _inserir_processo_e_predicao(
        banco_migrado,
        numero_sei="000351.000012/2026-12",
        id_proc_sei="920012",
        faixa="VERMELHA",
        classe="prescricao",
        encaminhamento="encaminhar_git",
        prob=0.35,
    )
    p4, _ = _inserir_processo_e_predicao(
        banco_migrado,
        numero_sei="000351.000013/2026-13",
        id_proc_sei="920013",
        faixa="VERDE",
        classe="hipotese_esgotada",
        encaminhamento="publicar_intempestivo",
        prob=0.98,
    )
    p5, pred5 = _inserir_processo_e_predicao(
        banco_migrado,
        numero_sei="000351.000014/2026-14",
        id_proc_sei="920014",
        faixa="AMARELA",
        classe="prescricao",
        encaminhamento="encaminhar_git",
        prob=0.72,
    )

    upsert_caixa_espelho(
        banco_migrado,
        [
            ObservacaoEspelho(
                processo_id=p1,
                id_procedimento_sei="920010",
                observado_em=agora,
                responsavel_login="joao.smtr",
                marcador_nome="JOAO - JULGAR",
            ),
            ObservacaoEspelho(
                processo_id=p2,
                id_procedimento_sei="920011",
                observado_em=agora,
                responsavel_login="joao.smtr",
                marcador_nome="JOAO - JULGAR",
            ),
            ObservacaoEspelho(
                processo_id=p3,
                id_procedimento_sei="920012",
                observado_em=agora,
                responsavel_login="joao.smtr",
                marcador_nome="JOAO - JULGAR",
            ),
            ObservacaoEspelho(
                processo_id=p4,
                id_procedimento_sei="920013",
                observado_em=agora,
                responsavel_login="joao.smtr",
                marcador_nome="JOAO - JULGADOS",
            ),
            ObservacaoEspelho(
                processo_id=p5,
                id_procedimento_sei="920014",
                observado_em=agora,
                responsavel_login="maria.smtr",
                marcador_nome="MARIA - JULGAR",
            ),
        ],
    )

    # p4 homologado completo pela pipeline (não conta como pendente_revisao)
    registrar_evento_pipeline(
        banco_migrado,
        processo_id=p4,
        usuario_sei="pipeline_smtr",
        tipo="HOMOLOGADO",
        detalhes={"estado": "completo", "origem": "pipeline", "id_documento": "88001"},
    )

    # p5 já revisado manualmente por maria.smtr (não conta como hitl_pendente)
    conn = psycopg2.connect(banco_migrado)
    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO public.revisoes (
                        predicao_id, processo_id, usuario_sei, classe_final,
                        encaminhamento_final, fundamento, recomendacao_exibida, concordou
                    )
                    VALUES (%s, %s, 'maria.smtr', 'prescricao', 'encaminhar_git', NULL, TRUE, TRUE);
                    """,
                    (pred5, p5),
                )
    finally:
        conn.close()

    cargas = consultar_carga_jaristas(
        banco_migrado,
        logins=["joao.smtr", "maria.smtr", "pedro.smtr"],
    )
    assert cargas["joao.smtr"] == CargaJarista(
        login="joao.smtr",
        por_faixa={"VERDE": 3, "VERMELHA": 1},
        total_aberto=4,
        hitl_pendente=3,  # p1 (JOAO - JULGAR prevalece sobre predicao VERDE) + p2 (VERDE citran) + p3 (VERMELHA)
        pendente_revisao_total=3,  # p1 + p2 + p3 (p4 já homologado completo)
        verde_auto_aberto=1,  # p4 (JOAO - JULGADOS)
    )
    assert cargas["maria.smtr"] == CargaJarista(
        login="maria.smtr",
        por_faixa={"AMARELA": 1},
        total_aberto=1,
        hitl_pendente=0,  # p5 já revisado
        pendente_revisao_total=0,
        verde_auto_aberto=0,
    )
    assert cargas["pedro.smtr"] == CargaJarista(
        login="pedro.smtr",
        por_faixa={},
        total_aberto=0,
        hitl_pendente=0,
        pendente_revisao_total=0,
        verde_auto_aberto=0,
    )

    # Confere view analítica do Looker
    conn = psycopg2.connect(banco_migrado)
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT numero_processo_sei, status_caixa, eh_hitl, homologado_completo,
                       homologacao_origem, id_documento_parecer, revisado, concordou_ia
                FROM caixa.vw_metricas_triagem_looker
                ORDER BY numero_processo_sei;
                """
            )
            linhas = {r[0]: r[1:] for r in cur.fetchall()}
            assert linhas["000351.000010/2026-10"] == ("AGUARDANDO_JARISTA", False, False, None, None, False, None)
            assert linhas["000351.000011/2026-11"] == ("AGUARDANDO_JARISTA", True, False, None, None, False, None)
            assert linhas["000351.000013/2026-13"] == (
                "PARECER_CRIADO",  # 014: homologado completo sem bloco de assinatura
                False,
                True,
                "pipeline",
                "88001",
                False,
                None,
            )
            assert linhas["000351.000014/2026-14"] == ("REVISADO", True, False, None, None, True, True)
    finally:
        conn.close()


def test_registrar_e_consultar_eventos_acoes_sei_e_append_only(banco_migrado: str) -> None:
    """Valida consulta de idempotência em eventos e trigger append-only em public.eventos."""
    p_comp, _ = _inserir_processo_e_predicao(
        banco_migrado,
        numero_sei="000351.000020/2026-20",
        id_proc_sei="930020",
        faixa="VERDE",
        classe="hipotese_esgotada",
        encaminhamento="publicar_intempestivo",
        prob=0.96,
    )
    p_parc, _ = _inserir_processo_e_predicao(
        banco_migrado,
        numero_sei="000351.000021/2026-21",
        id_proc_sei="930021",
        faixa="VERDE",
        classe="prescricao",
        encaminhamento="encaminhar_git",
        prob=0.92,
    )
    p_novo, _ = _inserir_processo_e_predicao(
        banco_migrado,
        numero_sei="000351.000022/2026-22",
        id_proc_sei="930022",
        faixa="VERMELHA",
        classe="citran",
        encaminhamento="abrir_processo_citran",
        prob=0.30,
    )

    ev_dist = registrar_evento_pipeline(
        banco_migrado,
        processo_id=p_comp,
        usuario_sei="PIPELINE_SMTR",
        tipo="DISTRIBUIDO",
        detalhes={"destino_login": "joao.smtr", "origem": "pipeline"},
    )
    assert ev_dist["evento_id"]

    registrar_evento_pipeline(
        banco_migrado,
        processo_id=p_comp,
        usuario_sei="pipeline_smtr",
        tipo="HOMOLOGADO",
        detalhes={"estado": "parcial", "id_documento": "77001", "etapas": {"parecer": "gravado"}},
    )
    registrar_evento_pipeline(
        banco_migrado,
        processo_id=p_comp,
        usuario_sei="pipeline_smtr",
        tipo="HOMOLOGADO",
        detalhes={
            "estado": "completo",
            "id_documento": "77001",
            "marcador": "JOAO - JULGADOS",
            "origem": "pipeline",
        },
    )

    registrar_evento_pipeline(
        banco_migrado,
        processo_id=p_parc,
        usuario_sei="pipeline_smtr",
        tipo="HOMOLOGADO",
        detalhes={"estado": "parcial", "id_documento": "77002", "falhou_em": "marcador"},
    )

    estados = consultar_eventos_acoes_sei(banco_migrado, [p_comp, p_parc, p_novo])
    assert estados[p_comp]["ja_distribuido"] is True
    assert estados[p_comp]["ja_homologado_completo"] is True
    assert estados[p_comp]["ultimo_homologado"]["estado"] == "completo"
    assert estados[p_comp]["ultimo_distribuido"]["destino_login"] == "joao.smtr"

    assert estados[p_parc]["ja_distribuido"] is False
    assert estados[p_parc]["ja_homologado_completo"] is False
    assert estados[p_parc]["ultimo_homologado"]["id_documento"] == "77002"

    assert estados[p_novo]["ja_distribuido"] is False
    assert estados[p_novo]["ja_homologado_completo"] is False
    assert estados[p_novo]["eventos"] == []

    # Trigger append-only deve impedir UPDATE e DELETE em public.eventos
    conn = psycopg2.connect(banco_migrado)
    try:
        def _executar_dml(query: str, params: tuple[object, ...]) -> None:
            with conn, conn.cursor() as cur:
                cur.execute(query, params)

        with pytest.raises(psycopg2.Error, match="append-only"):
            _executar_dml(
                "UPDATE public.eventos SET usuario_sei = 'hack' WHERE evento_id = %s;",
                (ev_dist["evento_id"],),
            )
        with pytest.raises(psycopg2.Error, match="append-only"):
            _executar_dml(
                "DELETE FROM public.eventos WHERE evento_id = %s;",
                (ev_dist["evento_id"],),
            )
    finally:
        conn.close()


def test_migracao_014_espelho_parecer_preservado_e_execucoes_pipeline(  # noqa: PLR0915
    banco_migrado: str,
) -> None:
    """Valida colunas 014 no espelho (COALESCE), novos estados da view, carga por marcador e execucoes_pipeline."""
    limpar_cache_compat_014()
    t1 = datetime(2026, 12, 1, 12, 0, tzinfo=timezone.utc)
    t2 = datetime(2026, 12, 1, 13, 0, tzinfo=timezone.utc)
    t3 = datetime(2026, 12, 1, 14, 0, tzinfo=timezone.utc)

    p_parecer, _ = _inserir_processo_e_predicao(
        banco_migrado,
        numero_sei="000351.000030/2026-30",
        id_proc_sei="940030",
        faixa="VERDE",
        classe="hipotese_esgotada",
        encaminhamento="publicar_intempestivo",
        prob=0.98,
    )

    # 1. Grava parecer criado nas novas colunas 014 -> status = PARECER_CRIADO
    upsert_caixa_espelho(
        banco_migrado,
        [
            ObservacaoEspelho(
                processo_id=p_parecer,
                id_procedimento_sei="940030",
                observado_em=t1,
                origem="ESCRITA_PIPELINE",
                responsavel_login="26235232",
                responsavel_nome="FERNANDA SCOVINO MACHADO",
                marcador_id="2884",
                marcador_nome="FERNANDA - JULGADOS",
                parecer_assinado=False,
                id_documento_parecer="990101",
                protocolo_parecer="7890101",
                parecer_criado_em=t1,
            )
        ],
    )

    # 2. Sync posterior sem colunas de parecer NÃO pode apagar os campos da 014 (COALESCE)
    upsert_caixa_espelho(
        banco_migrado,
        [
            ObservacaoEspelho(
                processo_id=p_parecer,
                id_procedimento_sei="940030",
                observado_em=t2,
                origem="SYNC",
                responsavel_login="26235232",
                responsavel_nome="FERNANDA SCOVINO MACHADO",
                marcador_id="2884",
                marcador_nome="FERNANDA - JULGADOS",
            )
        ],
    )

    conn = psycopg2.connect(banco_migrado)
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT status_caixa, id_documento_parecer, protocolo_parecer, id_bloco_assinatura,
                       dias_pendente_assinatura
                FROM caixa.vw_metricas_triagem_looker
                WHERE processo_id = %s;
                """,
                (p_parecer,),
            )
            row = cur.fetchone()
            assert row is not None
            assert row[0] == "PARECER_CRIADO"
            assert row[1] == "990101"
            assert row[2] == "7890101"
            assert row[3] is None
            assert row[4] is not None
            assert row[4] >= 0
    finally:
        conn.close()

    # 3. Inclusão em bloco de assinatura -> AGUARDANDO_ASSINATURA
    upsert_caixa_espelho(
        banco_migrado,
        [
            ObservacaoEspelho(
                processo_id=p_parecer,
                id_procedimento_sei="940030",
                observado_em=t3,
                origem="ESCRITA_MCP",
                responsavel_login="26235232",
                marcador_nome="FERNANDA - JULGADOS",
                id_documento_parecer="990101",
                id_bloco_assinatura="45012",
            )
        ],
    )
    conn = psycopg2.connect(banco_migrado)
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT status, id_bloco_assinatura FROM caixa.caixa_status WHERE processo_id = %s;",
                (p_parecer,),
            )
            assert cur.fetchone() == ("AGUARDANDO_ASSINATURA", "45012")
    finally:
        conn.close()

    # 4. Processos sem predição (SEM_FAIXA) no espelho devem separar JULGAR (HITL) vs JULGADOS (VERDE_AUTO)
    conn = psycopg2.connect(banco_migrado)
    try:
        with conn, conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO public.processos_administrativos (numero_processo_sei, id_procedimento_sei, origem_lote)
                VALUES ('000351.000031/2026-31', '940031', 'MENSAL'),
                       ('000351.000032/2026-32', '940032', 'MENSAL')
                RETURNING processo_id::text;
                """
            )
            p_sem_pred_julgado, p_sem_pred_julgar = [r[0] for r in cur.fetchall()]
    finally:
        conn.close()

    upsert_caixa_espelho(
        banco_migrado,
        [
            ObservacaoEspelho(
                processo_id=p_sem_pred_julgado,
                id_procedimento_sei="940031",
                observado_em=t3,
                origem="SYNC",
                responsavel_login="26235232",
                marcador_nome="FERNANDA - JULGADOS",
            ),
            ObservacaoEspelho(
                processo_id=p_sem_pred_julgar,
                id_procedimento_sei="940032",
                observado_em=t3,
                origem="SYNC",
                responsavel_login="26235232",
                marcador_nome="FERNANDA - JULGAR",
            ),
        ],
    )
    cargas_f = consultar_carga_jaristas(banco_migrado, logins=["26235232"])
    esperado_total, esperado_hitl, esperado_auto = 3, 1, 2
    assert (
        cargas_f["26235232"].total_aberto,
        cargas_f["26235232"].hitl_pendente,
        cargas_f["26235232"].verde_auto_aberto,
    ) == (esperado_total, esperado_hitl, esperado_auto)

    # 5. Ciclo completo em caixa.execucoes_pipeline
    limite_rodada, total_proc, total_err = 50, 48, 2
    exec_id = iniciar_execucao_pipeline(banco_migrado, flow_run_id="flow-run-014-test", limite=limite_rodada)
    assert exec_id is not None
    ok_fim = finalizar_execucao_pipeline(
        banco_migrado,
        exec_id,
        estado="CONCLUIDA",
        processados=total_proc,
        erros=total_err,
        tempos_por_etapa={"download": 120.4567, "ia": 310.1, "atribuicao": 18.2, "parecer": 44.5, "marcador": 12.3},
    )
    assert ok_fim is True

    conn = psycopg2.connect(banco_migrado)
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT flow_run_id, estado, limite, processados, erros, tempos_por_etapa, concluido_em
                FROM caixa.execucoes_pipeline
                WHERE execucao_id = %s::uuid;
                """,
                (exec_id,),
            )
            r_exec = cur.fetchone()
            assert r_exec is not None
            assert r_exec[:5] == ("flow-run-014-test", "CONCLUIDA", limite_rodada, total_proc, total_err)
            assert r_exec[5] == {
                "download": 120.457,
                "ia": 310.1,
                "atribuicao": 18.2,
                "parecer": 44.5,
                "marcador": 12.3,
            }
            assert r_exec[6] is not None
    finally:
        conn.close()


# --- Migração 014: parecer no espelho e rodadas da pipeline ---------------------------------------------------------


def test_parecer_vai_para_o_espelho_e_status_acompanha(banco_migrado: str) -> None:
    processo_id, _ = _inserir_processo_e_predicao(
        banco_migrado, numero_sei="2026-0301/JARI", id_proc_sei="30301", faixa="VERDE",
        classe="hipotese_esgotada", encaminhamento="publicar_intempestivo", prob=0.97,
    )
    t0 = datetime(2026, 11, 20, 12, 0, tzinfo=timezone.utc)
    upsert_caixa_espelho(banco_migrado, [ObservacaoEspelho(
        processo_id=processo_id, id_procedimento_sei="30301", observado_em=t0,
        responsavel_login="joao", responsavel_nome="João", marcador_nome="06 - JULGAR - JOÃO")])

    assert registrar_parecer_espelho(banco_migrado, processo_id=processo_id, id_procedimento_sei="30301",
                                     id_documento_parecer="901", protocolo_parecer="0001234", criado_em=t0)
    # retry do mesmo documento mais tarde: não muda a data de criação nem apaga o protocolo
    assert registrar_parecer_espelho(banco_migrado, processo_id=processo_id, id_procedimento_sei="30301",
                                     id_documento_parecer="901", protocolo_parecer=None,
                                     criado_em=datetime.now(timezone.utc))
    conn = psycopg2.connect(banco_migrado)
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT responsavel_login, marcador_nome, observado_em, protocolo_parecer, parecer_criado_em "
                        "FROM caixa.caixa_espelho WHERE processo_id = %s", (processo_id,))
            assert cur.fetchone() == ("joao", "06 - JULGAR - JOÃO", t0, "0001234", t0)   # o resto não mexe
            cur.execute("SELECT status, id_documento_parecer, dias_pendente_assinatura FROM caixa.caixa_status "
                        "WHERE processo_id = %s", (processo_id,))
            status, id_doc, dias = cur.fetchone()
            assert (status, id_doc) == ("PARECER_CRIADO", "901")
            assert dias >= 11  # noqa: PLR2004 (o parecer foi criado há 12 dias, contado no fuso de São Paulo)
        assert registrar_bloco_espelho(banco_migrado, processo_id=processo_id, id_documento_parecer="901",
                                       id_bloco_assinatura="77")
        registrar_bloco_espelho(banco_migrado, processo_id=processo_id, id_documento_parecer="999",
                                id_bloco_assinatura="78")   # bloco de outro parecer: não mexe na linha
        with conn.cursor() as cur:
            cur.execute("SELECT status, id_bloco_assinatura FROM caixa.caixa_status WHERE processo_id = %s",
                        (processo_id,))
            assert cur.fetchone() == ("AGUARDANDO_ASSINATURA", "77")
    finally:
        conn.close()


def test_parecer_sem_linha_no_espelho_cria_a_linha(banco_migrado: str) -> None:
    processo_id, _ = _inserir_processo_e_predicao(
        banco_migrado, numero_sei="2026-0302/JARI", id_proc_sei="30302", faixa="VERDE",
        classe="hipotese_esgotada", encaminhamento="publicar_intempestivo", prob=0.97,
    )
    assert registrar_parecer_espelho(banco_migrado, processo_id=processo_id, id_procedimento_sei="30302",
                                     id_documento_parecer="902", protocolo_parecer="0001235",
                                     criado_em=datetime.now(timezone.utc))
    conn = psycopg2.connect(banco_migrado)
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT origem, na_caixa, id_documento_parecer FROM caixa.caixa_espelho WHERE processo_id = %s",
                        (processo_id,))
            assert cur.fetchone() == ("ESCRITA_PIPELINE", True, "902")
    finally:
        conn.close()


def test_rodada_da_pipeline_e_registrada(banco_migrado: str) -> None:
    execucao_id = iniciar_execucao_pipeline(banco_migrado, flow_run_id="run-teste", limite=1000)
    assert execucao_id
    assert concluir_execucao_pipeline(banco_migrado, execucao_id, estado="CONCLUIDA", processados=2, erros=1,
                                      tempos_por_etapa={"ia": 40.5, "parecer": 12.0})
    conn = psycopg2.connect(banco_migrado)
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT estado, limite, processados, erros, tempos_por_etapa, concluido_em IS NOT NULL "
                        "FROM caixa.execucoes_pipeline WHERE execucao_id = %s", (execucao_id,))
            assert cur.fetchone() == ("CONCLUIDA", 1000, 2, 1, {"ia": 40.5, "parecer": 12.0}, True)
    finally:
        conn.close()


def test_degradacao_graciosa_banco_staging_v013(  # noqa: PLR0915
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Garante operação normal sobre banco na Migração 013 emitindo um único WARNING por recurso 014."""
    base_url = resolver_banco_url(is_local=True)
    admin_url = _trocar_nome_banco(base_url, "postgres")
    nome_temp = f"smtr_triagem_v013_{uuid.uuid4().hex[:10]}"

    try:
        conn_admin = psycopg2.connect(admin_url, connect_timeout=3)
    except psycopg2.OperationalError as exc:
        pytest.skip(f"PostgreSQL local indisponível para teste de degradação 013: {exc}")

    conn_admin.autocommit = True
    try:
        with conn_admin.cursor() as cur:
            cur.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(nome_temp)))
    finally:
        conn_admin.close()

    temp_url = _trocar_nome_banco(base_url, nome_temp)
    limpar_cache_compat_014()
    avisos: list[str] = []
    from pipelines.rj_smtr__triagem_recursos.helpers import db_repository as db_repo_mod  # noqa: PLC0415

    monkeypatch.setattr(
        db_repo_mod.logger,
        "warning",
        lambda msg, *args: avisos.append(msg % args if args else str(msg)),
    )

    try:
        # Aplica APENAS migrações 001-013 (simulando staging antes da 014)
        conn = psycopg2.connect(temp_url)
        try:
            from pipelines.rj_smtr__triagem_recursos.scripts.migrar_banco_local import (  # noqa: PLC0415
                listar_migracoes_combinadas,
            )

            versao_teto_v013 = 13
            migracoes = listar_migracoes_combinadas([DIR_MIGRACOES_MCP_PADRAO, DIR_MIGRACOES_PIPELINE_PADRAO])
            for versao, arq in migracoes:
                if versao > versao_teto_v013:
                    continue
                with conn, conn.cursor() as cur:
                    cur.execute("SELECT set_config('app.ambiente', 'dev', false);")
                    cur.execute(arq.read_text(encoding="utf-8"))
        finally:
            conn.close()

        p_id, _ = _inserir_processo_e_predicao(
            temp_url,
            numero_sei="000351.000040/2026-40",
            id_proc_sei="950040",
            faixa="VERDE",
            classe="hipotese_esgotada",
            encaminhamento="publicar_intempestivo",
            prob=0.96,
        )
        agora = datetime(2026, 12, 1, 15, 0, tzinfo=timezone.utc)

        # Duas chamadas de upsert e consulta com campos 014 em banco 013: devem funcionar e emitir 1 único WARNING
        assert upsert_caixa_espelho(
            temp_url,
            [
                ObservacaoEspelho(
                    processo_id=p_id,
                    id_procedimento_sei="950040",
                    observado_em=agora,
                    responsavel_login="26235232",
                    marcador_nome="FERNANDA - JULGADOS",
                    id_documento_parecer="888001",
                    protocolo_parecer="777001",
                    parecer_criado_em=agora,
                )
            ],
        ) == 1
        assert upsert_caixa_espelho(
            temp_url,
            [
                ObservacaoEspelho(
                    processo_id=p_id,
                    id_procedimento_sei="950040",
                    observado_em=agora,
                    responsavel_login="26235232",
                    marcador_nome="FERNANDA - JULGADOS",
                )
            ],
        ) == 1

        cargas = consultar_carga_jaristas(temp_url, logins=["26235232"])
        assert cargas["26235232"].total_aberto == 1
        assert cargas["26235232"].verde_auto_aberto == 1
        assert cargas["26235232"].hitl_pendente == 0

        # execucoes_pipeline inexistente na 013: degrada para None/False com 1 único WARNING
        assert iniciar_execucao_pipeline(temp_url, flow_run_id="fr-v013", limite=10) is None
        assert iniciar_execucao_pipeline(temp_url, flow_run_id="fr-v013-2", limite=10) is None
        assert finalizar_execucao_pipeline(temp_url, None, estado="CONCLUIDA", processados=1) is False

        # Exatamente 2 avisos no total: 1 para caixa_espelho_014 e 1 para execucoes_pipeline_014
        qtd_avisos_esperados = 2
        assert len(avisos) == qtd_avisos_esperados
        assert any("caixa_espelho_014" in a for a in avisos)
        assert any("execucoes_pipeline_014" in a for a in avisos)
    finally:
        limpar_cache_compat_014()
        conn_cleanup = psycopg2.connect(admin_url)
        conn_cleanup.autocommit = True
        try:
            with conn_cleanup.cursor() as cur:
                cur.execute(
                    """
                    SELECT pg_terminate_backend(pid)
                    FROM pg_stat_activity
                    WHERE datname = %s AND pid <> pg_backend_pid();
                    """,
                    (nome_temp,),
                )
                cur.execute(sql.SQL("DROP DATABASE IF EXISTS {}").format(sql.Identifier(nome_temp)))
        finally:
            conn_cleanup.close()


def test_migracao_015_backfill_parecer_erros_individuais_e_filtro_jarista_inativo(
    banco_migrado: str,
) -> None:
    """Valida Migração 015: backfill idempotente pré-014, tabela de erros e filtro de jarista inativo."""
    agora = datetime(2026, 12, 2, 12, 0, tzinfo=timezone.utc)
    p_backfill, _ = _inserir_processo_e_predicao(
        banco_migrado,
        numero_sei="000351.000150/2026-01",
        id_proc_sei="950150",
        faixa="VERDE",
        classe="hipotese_esgotada",
        encaminhamento="publicar_intempestivo",
        prob=0.97,
    )
    p_ativo_parcial, _ = _inserir_processo_e_predicao(
        banco_migrado,
        numero_sei="000351.000151/2026-02",
        id_proc_sei="950151",
        faixa="VERDE",
        classe="hipotese_esgotada",
        encaminhamento="publicar_intempestivo",
        prob=0.96,
    )
    p_inativo_parcial, _ = _inserir_processo_e_predicao(
        banco_migrado,
        numero_sei="000351.000152/2026-03",
        id_proc_sei="950152",
        faixa="AMARELA",
        classe="prescricao",
        encaminhamento="encaminhar_git",
        prob=0.70,
    )

    conn = psycopg2.connect(banco_migrado)
    try:
        with conn, conn.cursor() as cur:
            cur.execute("UPDATE public.papeis SET ativo = FALSE WHERE papel = 'JARISTA';")
            cur.execute(
                """
                INSERT INTO public.papeis (usuario_sei, papel, ativo)
                VALUES ('26235232', 'JARISTA', TRUE), ('02190577', 'JARISTA', FALSE)
                ON CONFLICT (usuario_sei, papel) DO UPDATE SET ativo = EXCLUDED.ativo;
                """
            )
    finally:
        conn.close()

    # 1. Processo pré-014 com evento HOMOLOGADO completo mas id_documento_parecer=NULL no espelho
    upsert_caixa_espelho(
        banco_migrado,
        [
            ObservacaoEspelho(
                processo_id=p_backfill,
                id_procedimento_sei="950150",
                observado_em=agora,
                origem="ESCRITA_PIPELINE",
                responsavel_login="26235232",
                marcador_nome="FERNANDA - JULGADOS",
            ),
            ObservacaoEspelho(
                processo_id=p_ativo_parcial,
                id_procedimento_sei="950151",
                observado_em=agora,
                origem="ESCRITA_PIPELINE",
                responsavel_login="26235232",
            ),
            ObservacaoEspelho(
                processo_id=p_inativo_parcial,
                id_procedimento_sei="950152",
                observado_em=agora,
                origem="ESCRITA_PIPELINE",
                responsavel_login="02190577",
            ),
        ],
    )
    registrar_evento_pipeline(
        banco_migrado,
        processo_id=p_backfill,
        usuario_sei="pipeline_smtr",
        tipo="HOMOLOGADO",
        detalhes={
            "estado": "completo",
            "origem": "pipeline",
            "id_documento": "770150",
            "protocolo_parecer": "0770150",
        },
    )
    for pid, login in ((p_ativo_parcial, "26235232"), (p_inativo_parcial, "02190577")):
        registrar_evento_pipeline(
            banco_migrado,
            processo_id=pid,
            usuario_sei="pipeline_smtr",
            tipo="DISTRIBUIDO",
            detalhes={"origem": "pipeline", "etapa": "atribuicao", "para": login, "marcado": False},
        )

    # Reexecuta SQL da Migração 015 para validar backfill idempotente
    sql_015 = (DIR_MIGRACOES_PIPELINE_PADRAO / "015_erros_pipeline_e_backfill_parecer.sql").read_text(
        encoding="utf-8"
    )
    conn = psycopg2.connect(banco_migrado)
    try:
        with conn, conn.cursor() as cur:
            cur.execute(sql_015)
            cur.execute(sql_015)
            cur.execute(
                """
                SELECT id_documento_parecer, protocolo_parecer, parecer_criado_em
                FROM caixa.caixa_espelho
                WHERE processo_id = %s::uuid;
                """,
                (p_backfill,),
            )
            row_bf = cur.fetchone()
            assert row_bf is not None
            assert row_bf[0] == "770150"
            assert row_bf[1] == "0770150"
            assert row_bf[2] is not None
    finally:
        conn.close()

    # 2. Filtro de jarista inativo em listar_falhas_parciais_pipeline
    parciais = listar_falhas_parciais_pipeline(banco_migrado, limite=10)
    ids_retornados = {r["processo_id"] for r in parciais}
    assert p_ativo_parcial in ids_retornados
    assert p_inativo_parcial not in ids_retornados

    # 3. Registro estruturado de erros individuais em caixa.execucoes_pipeline_erros
    exec_id = iniciar_execucao_pipeline(banco_migrado, flow_run_id="fr-015", limite=10)
    assert exec_id is not None
    erros = [
        ErroExecucaoPipeline(
            processo_id=p_ativo_parcial,
            jarista_login="26235232",
            status="ERRO_EXECUCAO",
            etapa_falha="atribuicao",
            motivo="falha_atribuicao",
            tentativas=3,
            erro_resumo="Falha ao atribuir processo via REST (504): upstream request timeout",
        )
    ]
    assert registrar_erros_execucao_pipeline(banco_migrado, exec_id, erros) == 1
    assert resumir_erros_execucao_texto(erros) == "atribuicao:falha_atribuicao=1"

    conn = psycopg2.connect(banco_migrado)
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT processo_id::text, jarista_login, status, etapa_falha, motivo, codigo_http, tentativas
                FROM caixa.execucoes_pipeline_erros
                WHERE execucao_id = %s::uuid;
                """,
                (exec_id,),
            )
            row_err = cur.fetchone()
            assert row_err == (
                p_ativo_parcial,
                "26235232",
                "ERRO_EXECUCAO",
                "atribuicao",
                "falha_atribuicao",
                504,
                3,
            )
    finally:
        conn.close()


def test_sem_a_migracao_014_a_pipeline_so_avisa(banco_migrado: str) -> None:
    conn = psycopg2.connect(banco_migrado)
    conn.autocommit = True
    with conn.cursor() as cur:
        cur.execute("DROP TABLE caixa.execucoes_pipeline CASCADE")
        cur.execute("ALTER TABLE caixa.caixa_espelho DROP COLUMN protocolo_parecer CASCADE")
    conn.close()
    processo_id, _ = _inserir_processo_e_predicao(
        banco_migrado, numero_sei="2026-0303/JARI", id_proc_sei="30303", faixa="VERDE",
        classe="hipotese_esgotada", encaminhamento="publicar_intempestivo", prob=0.97,
    )
    assert iniciar_execucao_pipeline(banco_migrado, flow_run_id=None, limite=10) is None
    assert registrar_parecer_espelho(banco_migrado, processo_id=processo_id, id_procedimento_sei="30303",
                                     id_documento_parecer="903", protocolo_parecer="1",
                                     criado_em=datetime.now(timezone.utc)) is False
