"""Testes da Fase 3: distribuição justa em 6 jaristas, marcadores, gating e executor idempotente."""

# ruff: noqa: PLR2004

from __future__ import annotations

import logging
import threading
import time
import uuid
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
from typing import Any
from urllib.parse import urlparse, urlunparse

import psycopg2
import pytest
from psycopg2 import sql

from pipelines.rj_smtr__triagem_recursos.constants import (
    CLASSES_AUTO_PARECER_PADRAO,
    resolver_banco_url,
)
from pipelines.rj_smtr__triagem_recursos.helpers.acoes_sei import (
    MAPA_ACAO_POR_CLASSE,
    MAPA_CLASSE_ENCAMINHAMENTO,
    MODO_ACAO_AUTO_PARECER,
    MODO_ACAO_SOMENTE_JULGAR,
    ConfigAcoesSEI,
    PoolSaneadoDistribuicao,
    decidir_acao_processo,
    executar_acoes_dinamicas_sei,
    executar_acoes_plano_sei,
    resolver_marcador_unico,
    resolver_modelo_documento,
    resolver_protocolo_modelo,
    resolver_serie_parecer,
    sanear_candidatos_soap,
    validar_elegibilidade_jaristas,
)
from pipelines.rj_smtr__triagem_recursos.helpers.db_repository import (
    CargaJarista,
    ObservacaoEspelho,
    listar_falhas_parciais_pipeline,
    listar_processos_prontos_para_distribuir,
)
from pipelines.rj_smtr__triagem_recursos.helpers.distribuicao import (
    BUCKET_AMARELA,
    BUCKET_HITL_VERDE,
    BUCKET_VERDE_AUTO,
    BUCKET_VERMELHA,
    CandidatoDistribuicao,
    EstadoCargaJarista,
    classificar_bucket_carga,
    propor_distribuicao_equitativa,
)
from pipelines.rj_smtr__triagem_recursos.helpers.sei_client import ParecerInput
from pipelines.rj_smtr__triagem_recursos.helpers.sei_soap import (
    AndamentoMarcadorSEI,
    DefinicaoMarcadorInput,
    DocumentoCriadoSEI,
    MarcadorUnidadeSEI,
    ProcedimentoSoapSEI,
    RateLimiter,
    SeiSoapFaultError,
    SeiSoapIndisponivel,
    SerieDocumentoSEI,
    UsuarioUnidadeSEI,
)
from pipelines.rj_smtr__triagem_recursos.scripts.migrar_banco_local import (
    DIR_MIGRACOES_MCP_PADRAO,
    DIR_MIGRACOES_PIPELINE_PADRAO,
    aplicar_migracoes,
)

# ==============================================================================
# FIXTURES AUXILIARES EM MEMÓRIA (SEI INSTRUMENTADO + REPOSITÓRIO DE EVENTOS)
# ==============================================================================

USUARIOS_6_JARI: list[UsuarioUnidadeSEI] = [
    UsuarioUnidadeSEI(id_usuario="1001", sigla="joao", nome="João Machado"),
    UsuarioUnidadeSEI(id_usuario="1002", sigla="leandro", nome="Leandro Silva"),
    UsuarioUnidadeSEI(id_usuario="1003", sigla="priscila", nome="Priscila Costa"),
    UsuarioUnidadeSEI(id_usuario="1004", sigla="tatiane", nome="Tatiane Carrilho"),
    UsuarioUnidadeSEI(id_usuario="1005", sigla="jair", nome="Jair Oliveira"),
    UsuarioUnidadeSEI(id_usuario="1006", sigla="carlos", nome="Carlos Relator"),
]


def _construir_catalogo_marcadores() -> list[MarcadorUnidadeSEI]:
    prefixos = ("JOAO", "LEANDRO", "PRISCILA", "TATIANE", "JAIR", "CARLOS")
    sufixos = (
        "JULGAR",
        "JULGADOS",
        "GIT - PRESCRIÇÃO",
        "GIT",
        "ABRIR PROCESSO CITRAN",
        "ABRIR PROCESSO RADAR",
    )
    lista: list[MarcadorUnidadeSEI] = []
    seq = 100
    for pref in prefixos:
        for suf in sufixos:
            seq += 1
            lista.append(MarcadorUnidadeSEI(id_marcador=str(seq), nome=f"{pref} - {suf}", ativo=True))
    lista.append(MarcadorUnidadeSEI(id_marcador="999", nome="JOAO - LEGADO INATIVO", ativo=False))
    return lista


MAPA_MODELOS_6_JARI: dict[str, Any] = {
    "joao": {
        "publicar_intempestivo": "0304913",
        "encaminhar_git": {"prescricao": "0304742", "padrao": "0305050"},
        "abrir_processo_citran": "0304353",
        "abrir_processo": "0304197",
    },
    "leandro": {
        "publicar_intempestivo": "0305101",
        "encaminhar_git": {"prescricao": "0305102", "padrao": "0305103"},
    },
    "priscila": {
        "publicar_intempestivo": "0305201",
        "encaminhar_git": {"prescricao": "0305202", "padrao": "0305203"},
    },
    "tatiane": {
        "publicar_intempestivo": "0307100",
        "encaminhar_git": {"prescricao": "0307161", "padrao": "0307162"},
    },
    "jair": {
        "publicar_intempestivo": "0304976",
        "encaminhar_git": {"prescricao": "0304977", "padrao": "0304978"},
    },
    "carlos": {
        "publicar_intempestivo": "0308001",
        "encaminhar_git": {"prescricao": "0308002", "padrao": "0308003"},
    },
}


@dataclass
class _EstadoProcFake:
    id_procedimento: str
    protocolo: str
    nivel_acesso: str = "publico"
    aberto_na_unidade: bool = True
    atribuido_id: str | None = None
    atribuido_sigla: str | None = None
    atribuido_nome: str | None = None
    andamentos: list[AndamentoMarcadorSEI] = field(default_factory=list)
    documentos: list[dict[str, Any]] = field(default_factory=list)


class _ClienteSeiFakeInstrumentado:
    """Fake síncrono de ``SeiHybridClient`` com contagem de chamadas e injeção de falha por etapa."""

    def __init__(
        self,
        processos: list[_EstadoProcFake],
        *,
        marcadores: list[MarcadorUnidadeSEI] | None = None,
        usuarios: list[UsuarioUnidadeSEI] | None = None,
        series: list[SerieDocumentoSEI] | None = None,
    ) -> None:
        self.modo_parecer = "rest_modelo"
        self._usuarios = list(usuarios if usuarios is not None else USUARIOS_6_JARI)
        self._marcadores = list(marcadores if marcadores is not None else _construir_catalogo_marcadores())
        self._series = list(
            series
            if series is not None
            else [
                SerieDocumentoSEI(id_serie="414", nome="Parecer", aplicabilidade="T"),
                SerieDocumentoSEI(id_serie="380", nome="Anexo", aplicabilidade="E"),
            ]
        )
        self._por_protocolo = {p.protocolo: p for p in processos}
        self._por_id = {p.id_procedimento: p for p in processos}
        self._seq_doc = 600000
        self.falhar_em_marcador: set[str] = set()
        self.falhar_em_parecer: set[str] = set()
        self.chamadas_atribuir: list[tuple[str, str]] = []
        self.chamadas_parecer: list[ParecerInput] = []
        self.chamadas_marcador: list[DefinicaoMarcadorInput] = []
        self.falhar_em_bloco: set[str] = set()
        self.blocos: dict[str, list[str]] = {}
        self.descricoes_bloco: dict[str, str] = {}
        self._seq_bloco = 70

    def listar_usuarios_unidade(self) -> list[UsuarioUnidadeSEI]:
        return list(self._usuarios)

    def listar_marcadores_unidade(self) -> list[MarcadorUnidadeSEI]:
        return list(self._marcadores)

    def listar_series_documento(self) -> list[SerieDocumentoSEI]:
        return list(self._series)

    def consultar_procedimento_soap(self, protocolo: str) -> ProcedimentoSoapSEI:
        p = self._por_protocolo[protocolo]
        return ProcedimentoSoapSEI(
            id_procedimento=p.id_procedimento,
            protocolo=p.protocolo,
            nivel_acesso=p.nivel_acesso,
            aberto_na_unidade=p.aberto_na_unidade,
            atribuido_id=p.atribuido_id,
            atribuido_sigla=p.atribuido_sigla,
            atribuido_nome=p.atribuido_nome,
        )

    def listar_andamentos_marcadores(self, protocolo: str) -> list[AndamentoMarcadorSEI]:
        return list(self._por_protocolo[protocolo].andamentos)

    def listar_documentos_processo(
        self,
        id_procedimento: str | int,
        *,
        persistir_db_url: str | None = None,
        processo_id: str | None = None,
    ) -> list[dict[str, Any]]:
        _ = (persistir_db_url, processo_id)
        return list(self._por_id[str(id_procedimento)].documentos)

    def atribuir_processo(self, protocolo: str, id_usuario: str, *, reabrir: bool = False) -> bool:
        _ = reabrir
        self.chamadas_atribuir.append((protocolo, id_usuario))
        p = self._por_protocolo[protocolo]
        u = next(x for x in self._usuarios if x.id_usuario == id_usuario)
        p.atribuido_id = u.id_usuario
        p.atribuido_sigla = u.sigla
        p.atribuido_nome = u.nome
        return True

    def criar_parecer(self, parecer: ParecerInput, *, modo_parecer: str | None = None) -> DocumentoCriadoSEI:
        self.chamadas_parecer.append(parecer)
        if parecer.protocolo_procedimento in self.falhar_em_parecer:
            raise RuntimeError("Falha simulada na criação de parecer")
        self._seq_doc += 1
        id_doc = str(self._seq_doc)
        proto_doc = f"0{self._seq_doc}"
        p = self._por_id[parecer.id_procedimento]
        p.documentos.append(
            {
                "id_documento_sei": id_doc,
                "protocolo_formatado": proto_doc,
                "tipo": "Parecer",
                "cancelado": False,
            }
        )
        return DocumentoCriadoSEI(
            id_documento=id_doc,
            protocolo_formatado=proto_doc,
            via=modo_parecer or self.modo_parecer,
        )

    def criar_bloco_assinatura(self, descricao: str) -> str:
        self._seq_bloco += 1
        id_bloco = str(self._seq_bloco)
        self.blocos[id_bloco] = []
        self.descricoes_bloco[id_bloco] = descricao
        return id_bloco

    def incluir_documento_bloco_assinatura(self, id_bloco: str, id_documento: str) -> None:
        if id_documento in self.falhar_em_bloco:
            raise RuntimeError("Falha simulada ao incluir no bloco")
        self.blocos[id_bloco].append(id_documento)

    def definir_marcadores(self, definicoes: list[DefinicaoMarcadorInput]) -> bool:
        for item in definicoes:
            self.chamadas_marcador.append(item)
            if item.protocolo_procedimento in self.falhar_em_marcador:
                raise SeiSoapIndisponivel(f"Timeout simulado ao marcar {item.protocolo_procedimento}")
            p = self._por_protocolo[item.protocolo_procedimento]
            m = next(x for x in self._marcadores if x.id_marcador == item.id_marcador)
            p.andamentos.insert(
                0,
                AndamentoMarcadorSEI(
                    id_andamento_marcador=f"and-{len(p.andamentos) + 1}",
                    id_marcador=m.id_marcador,
                    nome_marcador=m.nome,
                    texto=item.texto,
                    ativo=True,
                ),
            )
        return True


class _RepositorioMemoriaAcoes:
    """Repositório append-only em memória com mesma semântica de ``db_repository.py``."""

    def __init__(self) -> None:
        self.eventos: list[dict[str, Any]] = []
        self.espelho: dict[str, ObservacaoEspelho] = {}
        self.pareceres: dict[str, dict[str, Any]] = {}
        self.blocos_espelho: dict[str, str] = {}

    def consultar_eventos(self, processo_ids: list[str]) -> dict[str, dict[str, Any]]:
        saida: dict[str, dict[str, Any]] = {
            pid: {
                "ja_homologado_completo": False,
                "ja_distribuido": False,
                "ja_revisado": False,
                "ultimo_homologado": None,
                "ultimo_distribuido": None,
                "eventos": [],
            }
            for pid in processo_ids
        }
        for ev in reversed(self.eventos):
            pid = ev["processo_id"]
            if pid not in saida:
                continue
            slot = saida[pid]
            slot["eventos"].append(ev)
            tipo = ev["tipo"]
            det = ev["detalhes"]
            if tipo == "HOMOLOGADO":
                if slot["ultimo_homologado"] is None:
                    slot["ultimo_homologado"] = det
                if det.get("estado") == "completo":
                    slot["ja_homologado_completo"] = True
            elif tipo in ("DISTRIBUIDO", "REDISTRIBUIDO"):
                slot["ja_distribuido"] = True
                if slot["ultimo_distribuido"] is None:
                    slot["ultimo_distribuido"] = det
            elif tipo == "REVISOU":
                slot["ja_revisado"] = True
        return saida

    def registrar_evento(
        self,
        *,
        processo_id: str | None,
        usuario_sei: str,
        tipo: str,
        detalhes: dict[str, Any],
    ) -> dict[str, Any]:
        ev_id = str(uuid.uuid4())
        agora = datetime.now(timezone.utc)
        self.eventos.append(
            {
                "evento_id": ev_id,
                "processo_id": processo_id,
                "usuario_sei": usuario_sei,
                "tipo": tipo,
                "detalhes": dict(detalhes),
                "criado_em": agora,
            }
        )
        return {"evento_id": ev_id, "criado_em": agora}

    def upsert_espelho(self, observacoes: list[ObservacaoEspelho]) -> int:
        for obs in observacoes:
            atual = self.espelho.get(obs.processo_id)
            if atual is None or obs.observado_em >= atual.observado_em:
                self.espelho[obs.processo_id] = obs
        return len(observacoes)

    def registrar_parecer_espelho(
        self,
        *,
        processo_id: str,
        id_procedimento_sei: str,
        id_documento_parecer: str,
        protocolo_parecer: str | None,
        criado_em: datetime,
    ) -> bool:
        atual = self.pareceres.get(processo_id)
        mesmo_doc = atual is not None and atual["id_documento_parecer"] == id_documento_parecer
        self.pareceres[processo_id] = {
            "id_procedimento_sei": id_procedimento_sei,
            "id_documento_parecer": id_documento_parecer,
            "protocolo_parecer": protocolo_parecer or (atual or {}).get("protocolo_parecer"),
            "parecer_criado_em": atual["parecer_criado_em"] if mesmo_doc else criado_em,
        }
        return True

    def registrar_bloco_espelho(
        self,
        *,
        processo_id: str,
        id_documento_parecer: str,
        id_bloco_assinatura: str,
    ) -> bool:
        if (self.pareceres.get(processo_id) or {}).get("id_documento_parecer") == id_documento_parecer:
            self.blocos_espelho[processo_id] = id_bloco_assinatura
        return True


# ==============================================================================
# 1. DISTRIBUIÇÃO JUSTA ENTRE 6 JARISTAS (CARGAS DESIGUAIS, 15% E 25% HITL)
# ==============================================================================


@pytest.mark.parametrize(
    ("pct_hitl", "total_lote"),
    [
        pytest.param(0.15, 180, id="lote_15pct_hitl"),
        pytest.param(0.25, 180, id="lote_25pct_hitl"),
    ],
)
def test_distribuicao_justa_6_jaristas_cargas_desiguais_e_determinismo(
    pct_hitl: float,
    total_lote: int,
) -> None:
    """Garante max - min <= 1 em HITL, total e buckets, além de determinismo absoluto."""
    jaristas = [
        EstadoCargaJarista(
            "joao", "1001", "João Machado", por_faixa={"VERDE": 14, "AMARELA": 3, "VERMELHA": 1},
            total_aberto=18, hitl_pendente=6,
        ),
        EstadoCargaJarista(
            "leandro", "1002", "Leandro Silva", por_faixa={"VERDE": 8, "AMARELA": 1, "VERMELHA": 1},
            total_aberto=10, hitl_pendente=3,
        ),
        EstadoCargaJarista(
            "priscila", "1003", "Priscila Costa", por_faixa={"VERDE": 4, "AMARELA": 1},
            total_aberto=5, hitl_pendente=1,
        ),
        EstadoCargaJarista(
            "tatiane", "1004", "Tatiane Carrilho", por_faixa={"VERDE": 9, "AMARELA": 2, "VERMELHA": 1},
            total_aberto=12, hitl_pendente=4,
        ),
        EstadoCargaJarista("jair", "1005", "Jair Oliveira", por_faixa={}, total_aberto=0, hitl_pendente=0),
        EstadoCargaJarista.de_carga_db(
            CargaJarista(
                login="carlos", por_faixa={"VERDE": 5, "AMARELA": 1, "VERMELHA": 1},
                total_aberto=7, hitl_pendente=2,
            ),
            id_usuario="1006",
            nome="Carlos Relator",
        ),
    ]

    qtd_hitl = round(total_lote * pct_hitl)
    qtd_auto = total_lote - qtd_hitl
    base_data = date(2026, 1, 1)
    elegiveis: list[CandidatoDistribuicao] = []

    for i in range(qtd_auto):
        classe = "hipotese_esgotada" if i % 5 != 0 else "prescricao"
        enc = "publicar_intempestivo" if classe == "hipotese_esgotada" else "encaminhar_git"
        elegiveis.append(
            CandidatoDistribuicao(
                processo_id=f"auto-{i:04d}",
                numero_processo_sei=f"000351.{i + 1:06d}/2026-00",
                id_procedimento_sei=str(20000 + i),
                faixa_operacional="VERDE",
                classe_predita=classe,
                encaminhamento=enc,
                data_autuacao=base_data + timedelta(days=i % 45),
            )
        )

    hitl_tipos = [
        ("VERDE", "citran", "abrir_processo_citran"),
        ("VERDE", "erro_captura_imagem", "abrir_processo"),
        ("AMARELA", "hipotese_esgotada", "publicar_intempestivo"),
        ("VERMELHA", "nao_indicacao_condutor", "analise_manual"),
    ]
    for i in range(qtd_hitl):
        faixa, classe, enc = hitl_tipos[i % len(hitl_tipos)]
        elegiveis.append(
            CandidatoDistribuicao(
                processo_id=f"hitl-{i:04d}",
                numero_processo_sei=f"000351.{50000 + i:06d}/2026-99",
                id_procedimento_sei=str(50000 + i),
                faixa_operacional=faixa,
                classe_predita=classe,
                encaminhamento=enc,
                data_autuacao=base_data + timedelta(days=i % 30),
            )
        )

    plano_1 = propor_distribuicao_equitativa(elegiveis, jaristas)
    plano_2 = propor_distribuicao_equitativa(list(reversed(elegiveis)), list(reversed(jaristas)))

    assert plano_1 == plano_2
    assert plano_1.total_elegiveis == total_lote
    assert plano_1.total_alocados == total_lote
    assert plano_1.nao_alocados == 0

    # Antes havia forte assimetria; depois, diferença máxima <= 1 tanto em HITL quanto no total!
    assert plano_1.equilibrio_antes.hitl.diferenca == 6
    assert plano_1.equilibrio_antes.total.diferenca == 18
    assert plano_1.equilibrio_depois.hitl.diferenca <= 1
    assert plano_1.equilibrio_depois.total.diferenca <= 1

    # Todos os buckets ficaram equilibrados (<= 1)
    for bucket in (BUCKET_VERDE_AUTO, BUCKET_HITL_VERDE, BUCKET_AMARELA, BUCKET_VERMELHA):
        assert plano_1.equilibrio_depois.por_bucket[bucket].diferenca <= 1

    # Fila de cada jarista está estritamente ordenada por antiguidade
    for atrib in plano_1.atribuicoes:
        datas = [p.data_autuacao for p in atrib.processos if p.data_autuacao is not None]
        assert datas == sorted(datas)


def test_classificacao_buckets_separa_verde_auto_de_hitl_verde() -> None:
    """Confirma que classes Verdes fora de CLASSES_AUTO_PARECER entram em HITL_VERDE."""
    assert classificar_bucket_carga("VERDE", "hipotese_esgotada") == BUCKET_VERDE_AUTO
    assert classificar_bucket_carga("VERDE", "prescricao") == BUCKET_VERDE_AUTO
    for classe_hitl in (
        "citran",
        "erro_captura_imagem",
        "nao_indicacao_condutor",
        "roubo_furto_clonagem",
        "veiculo_especial",
    ):
        assert classificar_bucket_carga("VERDE", classe_hitl) == BUCKET_HITL_VERDE
    assert classificar_bucket_carga("AMARELA", "hipotese_esgotada") == BUCKET_AMARELA
    assert classificar_bucket_carga("VERMELHA", "prescricao") == BUCKET_VERMELHA


# ==============================================================================
# 2. RESOLUÇÃO DE MARCADORES (IMAGENS 1-2) E MODELOS FAVORITOS
# ==============================================================================


@pytest.mark.parametrize(
    ("usuario_idx", "sufixo", "nome_esperado"),
    [
        (0, "JULGADOS", "JOAO - JULGADOS"),
        (2, "GIT - PRESCRIÇÃO", "PRISCILA - GIT - PRESCRIÇÃO"),
        (0, "GIT", "JOAO - GIT"),
        (0, "ABRIR PROCESSO CITRAN", "JOAO - ABRIR PROCESSO CITRAN"),
        (1, "ABRIR PROCESSO RADAR", "LEANDRO - ABRIR PROCESSO RADAR"),
        (3, "JULGAR", "TATIANE - JULGAR"),
    ],
)
def test_resolver_marcadores_exatos_imagens_1_2(
    usuario_idx: int,
    sufixo: str,
    nome_esperado: str,
) -> None:
    """Valida resolução exata sem acento/caixa para todos os sufixos da JARI."""
    marcadores = _construir_catalogo_marcadores()
    res = resolver_marcador_unico(marcadores, USUARIOS_6_JARI[usuario_idx], sufixo=sufixo)
    assert res.ok is True
    assert res.marcador is not None
    assert res.marcador.nome == nome_esperado

    # Garante separação estrita entre "GIT - PRESCRIÇÃO" (prescricao) e "GIT" (roubo/especial)
    assert MAPA_ACAO_POR_CLASSE["prescricao"].sufixo_marcador == "GIT - PRESCRIÇÃO"
    assert MAPA_ACAO_POR_CLASSE["roubo_furto_clonagem"].sufixo_marcador == "GIT"
    assert MAPA_ACAO_POR_CLASSE["veiculo_especial"].sufixo_marcador == "GIT"


def test_resolver_marcador_falha_explicitamente_em_ausencia_inativo_ou_ambiguidade() -> None:
    """Nunca cria marcador nem escolhe por aproximação em caso de ausência ou ambiguidade."""
    joao = USUARIOS_6_JARI[0]
    marcadores_inativo = [
        MarcadorUnidadeSEI(id_marcador="1", nome="JOAO - JULGADOS", ativo=False),
        MarcadorUnidadeSEI(id_marcador="2", nome="JOAO - JULGADOS (ANTIGO)", ativo=True),
    ]
    res_ausente = resolver_marcador_unico(marcadores_inativo, joao, sufixo="JULGADOS")
    assert res_ausente.ok is False
    assert res_ausente.motivo == "inexistente"
    assert len(res_ausente.candidatos) == 2

    marcadores_ambiguos = [
        MarcadorUnidadeSEI(id_marcador="10", nome="JOAO - GIT - PRESCRIÇÃO", ativo=True),
        MarcadorUnidadeSEI(id_marcador="11", nome="João - GIT - PRESCRICAO", ativo=True),
    ]
    res_ambiguo = resolver_marcador_unico(marcadores_ambiguos, joao, sufixo="GIT - PRESCRIÇÃO")
    assert res_ambiguo.ok is False
    assert res_ambiguo.motivo == "ambiguo"
    assert len(res_ambiguo.candidatos) == 2

    serie_ok, _ = resolver_serie_parecer([SerieDocumentoSEI(id_serie="414", nome="Parecer")])
    assert serie_ok is not None
    assert serie_ok.id_serie == "414"
    serie_amb, msg_amb = resolver_serie_parecer(
        [SerieDocumentoSEI(id_serie="1", nome="Parecer"), SerieDocumentoSEI(id_serie="2", nome="PARECER")]
    )
    assert serie_amb is None
    assert "2 encontrado" in msg_amb


def test_resolver_protocolo_modelo_preserva_zeros_a_esquerda_e_bloqueia_ausencia() -> None:
    """Confirma leitura de HOMOLOGAR_MODELOS preservando zeros à esquerda e sem adivinhação."""
    joao = USUARIOS_6_JARI[0]
    tatiane = USUARIOS_6_JARI[3]

    proto_intemp, err1 = resolver_protocolo_modelo(
        MAPA_MODELOS_6_JARI,
        joao,
        classe_predita="hipotese_esgotada",
        encaminhamento="publicar_intempestivo",
    )
    assert err1 == ""
    assert proto_intemp == "0304913"

    proto_presc, err2 = resolver_protocolo_modelo(
        MAPA_MODELOS_6_JARI,
        tatiane,
        classe_predita="prescricao",
        encaminhamento="encaminhar_git",
    )
    assert err2 == ""
    assert proto_presc == "0307161"

    proto_faltante, err3 = resolver_protocolo_modelo(
        {"joao": {"publicar_intempestivo": "0304913"}},
        tatiane,
        classe_predita="hipotese_esgotada",
        encaminhamento="publicar_intempestivo",
    )
    assert proto_faltante is None
    assert "Sem Documento Modelo" in err3


# ==============================================================================
# 3. GATING DE CLASSES_AUTO_PARECER (VERDE_AUTO vs HITL_VERDE / AMARELA / VERMELHA)
# ==============================================================================


def test_gating_classes_auto_parecer_em_execucao_real() -> None:
    """hipotese_esgotada e prescricao Verdes geram parecer + marcador definitivo; demais só JULGAR."""
    assert decidir_acao_processo("VERDE", "hipotese_esgotada").modo_acao == MODO_ACAO_AUTO_PARECER
    assert decidir_acao_processo("VERDE", "prescricao").modo_acao == MODO_ACAO_AUTO_PARECER
    assert decidir_acao_processo("VERDE", "citran").modo_acao == MODO_ACAO_SOMENTE_JULGAR
    assert decidir_acao_processo("VERDE", "roubo_furto_clonagem").modo_acao == MODO_ACAO_SOMENTE_JULGAR
    assert decidir_acao_processo("AMARELA", "hipotese_esgotada").modo_acao == MODO_ACAO_SOMENTE_JULGAR
    assert decidir_acao_processo("VERMELHA", "prescricao").modo_acao == MODO_ACAO_SOMENTE_JULGAR

    # Quando roubo_furto_clonagem for habilitado explicitamente, usa GIT (e não GIT - PRESCRIÇÃO)
    dec_roubo = decidir_acao_processo(
        "VERDE",
        "roubo_furto_clonagem",
        classes_auto_parecer=CLASSES_AUTO_PARECER_PADRAO | {"roubo_furto_clonagem"},
    )
    assert dec_roubo.modo_acao == MODO_ACAO_AUTO_PARECER
    assert dec_roubo.sufixo_marcador == "GIT"

    candidatos = [
        CandidatoDistribuicao(
            "p-1", "2026-0001/JARI", "101", "VERDE", "hipotese_esgotada", "publicar_intempestivo", date(2026, 1, 1)
        ),
        CandidatoDistribuicao(
            "p-2", "2026-0002/JARI", "102", "VERDE", "prescricao", "encaminhar_git", date(2026, 1, 2)
        ),
        CandidatoDistribuicao(
            "p-3", "2026-0003/JARI", "103", "VERDE", "citran", "abrir_processo_citran", date(2026, 1, 3)
        ),
        CandidatoDistribuicao(
            "p-4", "2026-0004/JARI", "104", "AMARELA", "hipotese_esgotada", "publicar_intempestivo", date(2026, 1, 4)
        ),
        CandidatoDistribuicao(
            "p-5", "2026-0005/JARI", "105", "VERMELHA", "prescricao", "encaminhar_git", date(2026, 1, 5)
        ),
    ]
    plano = propor_distribuicao_equitativa(
        candidatos,
        [EstadoCargaJarista("joao", "1001", "João Machado")],
    )
    sei_fake = _ClienteSeiFakeInstrumentado(
        [_EstadoProcFake(id_procedimento=c.id_procedimento_sei, protocolo=c.numero_processo_sei) for c in candidatos]
    )
    repo_mem = _RepositorioMemoriaAcoes()

    res = executar_acoes_plano_sei(
        plano,
        sei_fake,  # type: ignore[arg-type]
        ConfigAcoesSEI(dry_run=False, mapa_modelos=MAPA_MODELOS_6_JARI, criar_bloco_assinatura=True),
        repositorio=repo_mem,
    )

    assert res.concluidos == 5
    por_id = {r.processo_id: r for r in res.resultados}

    assert por_id["p-1"].marcador_alvo_nome == "JOAO - JULGADOS"
    assert por_id["p-1"].id_documento_parecer is not None
    assert por_id["p-1"].protocolo_modelo == "0304913"

    assert por_id["p-2"].marcador_alvo_nome == "JOAO - GIT - PRESCRIÇÃO"
    assert por_id["p-2"].id_documento_parecer is not None
    assert por_id["p-2"].protocolo_modelo == "0304742"

    for pid in ("p-3", "p-4", "p-5"):
        assert por_id[pid].modo_acao == MODO_ACAO_SOMENTE_JULGAR
        assert por_id[pid].marcador_alvo_nome == "JOAO - JULGAR"
        assert por_id[pid].id_documento_parecer is None
        assert por_id[pid].etapa_parecer == "NAO_APLICAVEL"

    # Exatamente 2 pareceres criados (p-1 e p-2) e 5 atribuições + 5 marcadores
    assert len(sei_fake.chamadas_parecer) == 2
    assert len(sei_fake.chamadas_atribuir) == 5
    assert len(sei_fake.chamadas_marcador) == 5


# ==============================================================================
# 4. IDEMPOTÊNCIA E RECUPERAÇÃO DE FALHA PARCIAL NA ETAPA 3 (SEM DUPLICAR PARECER)
# ==============================================================================


def test_recuperacao_falha_parcial_etapa3_nao_repete_atribuicao_nem_duplica_parecer() -> None:  # noqa: PLR0915
    """Simula falha na Etapa 3 após Etapas 1 e 2; na retomada, aplica apenas o marcador pendente."""
    cand = CandidatoDistribuicao(
        processo_id=str(uuid.uuid4()),
        numero_processo_sei="2026-0100/JARI",
        id_procedimento_sei="90100",
        faixa_operacional="VERDE",
        classe_predita="hipotese_esgotada",
        encaminhamento="publicar_intempestivo",
        data_autuacao=date(2026, 2, 1),
    )
    plano = propor_distribuicao_equitativa([cand], [EstadoCargaJarista("joao", "1001", "João Machado")])
    sei_fake = _ClienteSeiFakeInstrumentado([_EstadoProcFake(id_procedimento="90100", protocolo="2026-0100/JARI")])
    sei_fake.falhar_em_marcador.add("2026-0100/JARI")
    repo_mem = _RepositorioMemoriaAcoes()
    cfg = ConfigAcoesSEI(
        dry_run=False,
        mapa_modelos=MAPA_MODELOS_6_JARI,
        atrasos_pos_atribuicao=(0.0, 0.0),
        criar_bloco_assinatura=True,
    )

    # Rodada 1: Etapas 1 e 2 passam, Etapa 3 (marcador) falha nas 3 tentativas protegidas com timeout
    res1 = executar_acoes_plano_sei(plano, sei_fake, cfg, repositorio=repo_mem)  # type: ignore[arg-type]
    assert res1.falhas_parciais == 1
    r1 = res1.resultados[0]
    assert r1.status == "FALHA_PARCIAL"
    assert r1.etapa_falha == "marcador"
    assert r1.etapa_atribuicao == "EXECUTADA"
    assert r1.etapa_parecer == "EXECUTADA"
    assert r1.etapa_marcador == "FALHOU"
    assert r1.id_documento_parecer is not None
    doc_criado_r1 = r1.id_documento_parecer
    # Migração 014: o parecer vai para o espelho mesmo com a Etapa 3 falhando; o tempo de cada etapa vem no resultado
    parecer_r1 = repo_mem.pareceres[cand.processo_id]
    assert parecer_r1["id_documento_parecer"] == doc_criado_r1
    assert set(r1.tempos_s) == {"atribuicao", "parecer", "bloco", "marcador"}
    assert r1.etapa_bloco == "EXECUTADA"
    assert r1.id_bloco_assinatura is not None
    assert sei_fake.blocos[r1.id_bloco_assinatura] == [doc_criado_r1]   # o parecer entrou no bloco antes do marcador
    assert repo_mem.blocos_espelho[cand.processo_id] == r1.id_bloco_assinatura
    assert all(t >= 0 for t in r1.tempos_s.values())
    assert len(sei_fake.chamadas_atribuir) == 1
    assert len(sei_fake.chamadas_parecer) == 1
    assert len(sei_fake.chamadas_marcador) == 3

    # Rodada 2 (retomada): Etapa 3 volta a responder -> Etapas 1 e 2 NÃO são repetidas!
    sei_fake.falhar_em_marcador.clear()
    res2 = executar_acoes_plano_sei(plano, sei_fake, cfg, repositorio=repo_mem)  # type: ignore[arg-type]
    assert res2.concluidos == 1
    r2 = res2.resultados[0]
    assert r2.status == "CONCLUIDO"
    assert r2.etapa_atribuicao == "REAPROVEITADA"
    assert r2.etapa_parecer == "REAPROVEITADA"
    assert r2.etapa_marcador == "EXECUTADA"
    assert r2.id_documento_parecer == doc_criado_r1
    # o retry não "rejuvenesce" o parecer
    assert repo_mem.pareceres[cand.processo_id]["parecer_criado_em"] == parecer_r1["parecer_criado_em"]
    assert set(r2.tempos_s) == {"marcador"}                                   # etapas reaproveitadas não contam tempo
    assert r2.etapa_bloco == "REAPROVEITADA"
    assert r2.id_bloco_assinatura == r1.id_bloco_assinatura
    assert len(sei_fake.blocos) == 1                                            # nenhum bloco novo no retry
    assert sei_fake.blocos[r1.id_bloco_assinatura] == [doc_criado_r1]           # e o parecer não entra duas vezes
    assert len(sei_fake.chamadas_atribuir) == 1  # ZERO chamadas extras na Etapa 1
    assert len(sei_fake.chamadas_parecer) == 1   # ZERO chamadas extras na Etapa 2
    assert len(sei_fake.chamadas_marcador) == 4  # Apenas 1 nova tentativa de marcador na retomada

    # Rodada 3 (reexecução após completo): idempotência total -> ZERO novas escritas no SEI
    res3 = executar_acoes_plano_sei(plano, sei_fake, cfg, repositorio=repo_mem)  # type: ignore[arg-type]
    assert res3.ignorados_guardrail == 1
    assert res3.resultados[0].motivo == "ja_homologado"
    assert len(sei_fake.chamadas_atribuir) == 1
    assert len(sei_fake.chamadas_parecer) == 1
    assert len(sei_fake.chamadas_marcador) == 4


# ==============================================================================
# 5. GUARDRAILS ANTI-SOBRESCRITA HUMANA, SIGILO E DRY-RUN
# ==============================================================================


def test_guardrails_anti_sobrescrita_humana_e_sigilo_abortam_sem_mutacao() -> None:
    """Processos sigilosos ou já atribuídos/marcados/com parecer humano não sofrem escrita no SEI."""
    candidatos = [
        CandidatoDistribuicao(
            "p-sig", "2026-0201/JARI", "201", "VERDE", "hipotese_esgotada", "publicar_intempestivo", date(2026, 1, 1)
        ),
        CandidatoDistribuicao(
            "p-atrib", "2026-0202/JARI", "202", "VERDE", "hipotese_esgotada", "publicar_intempestivo", date(2026, 1, 2)
        ),
        CandidatoDistribuicao(
            "p-marc", "2026-0203/JARI", "203", "VERDE", "hipotese_esgotada", "publicar_intempestivo", date(2026, 1, 3)
        ),
        CandidatoDistribuicao(
            "p-par", "2026-0204/JARI", "204", "VERDE", "hipotese_esgotada", "publicar_intempestivo", date(2026, 1, 4)
        ),
    ]
    plano = propor_distribuicao_equitativa(candidatos, [EstadoCargaJarista("joao", "1001", "João Machado")])
    sei_fake = _ClienteSeiFakeInstrumentado(
        [
            _EstadoProcFake("201", "2026-0201/JARI", nivel_acesso="sigiloso"),
            _EstadoProcFake(
                "202",
                "2026-0202/JARI",
                atribuido_id="1002",
                atribuido_sigla="leandro",
                atribuido_nome="Leandro Silva",
            ),
            _EstadoProcFake(
                "203",
                "2026-0203/JARI",
                andamentos=[
                    AndamentoMarcadorSEI(
                        id_andamento_marcador="a1",
                        id_marcador="101",
                        nome_marcador="JOAO - JULGAR",
                        ativo=True,
                    )
                ],
            ),
            _EstadoProcFake(
                "204",
                "2026-0204/JARI",
                documentos=[{"id_documento_sei": "doc-hum-1", "tipo": "Parecer", "cancelado": False}],
            ),
        ]
    )
    repo_mem = _RepositorioMemoriaAcoes()

    res = executar_acoes_plano_sei(
        plano,
        sei_fake,  # type: ignore[arg-type]
        ConfigAcoesSEI(dry_run=False, mapa_modelos=MAPA_MODELOS_6_JARI, criar_bloco_assinatura=True),
        repositorio=repo_mem,
    )

    assert res.concluidos == 0
    assert res.ignorados_guardrail == 4
    por_id = {r.processo_id: r for r in res.resultados}
    assert por_id["p-sig"].motivo == "processo_sigiloso"
    assert por_id["p-atrib"].motivo == "atribuido_humano_outro"
    assert por_id["p-marc"].motivo == "ja_marcado_no_sei"
    assert por_id["p-par"].motivo == "parecer_existente_no_sei"

    # ZERO mutações no SEI e ZERO eventos de escrita no banco; apenas espelho sincronizado com CONFERENCIA
    assert sei_fake.chamadas_atribuir == []
    assert sei_fake.chamadas_parecer == []
    assert sei_fake.chamadas_marcador == []
    assert repo_mem.eventos == []
    assert set(repo_mem.espelho) == {"p-sig", "p-atrib", "p-marc", "p-par"}
    assert all(obs.origem == "CONFERENCIA" for obs in repo_mem.espelho.values())
    assert repo_mem.espelho["p-atrib"].responsavel_login == "leandro"


def test_modo_dry_run_planeja_sem_disparar_mutacoes_no_sei_nem_no_banco() -> None:
    """dry_run=True valida tudo (distribuição, marcadores, modelos, guardrails) sem escrever nada."""
    candidatos = [
        CandidatoDistribuicao(
            "p-ok", "2026-0301/JARI", "301", "VERDE", "hipotese_esgotada", "publicar_intempestivo", date(2026, 1, 1)
        ),
        CandidatoDistribuicao(
            "p-hitl", "2026-0302/JARI", "302", "AMARELA", "citran", "abrir_processo_citran", date(2026, 1, 2)
        ),
        CandidatoDistribuicao(
            "p-sig", "2026-0303/JARI", "303", "VERDE", "prescricao", "encaminhar_git", date(2026, 1, 3)
        ),
    ]
    plano = propor_distribuicao_equitativa(candidatos, [EstadoCargaJarista("joao", "1001", "João Machado")])
    sei_fake = _ClienteSeiFakeInstrumentado(
        [
            _EstadoProcFake("301", "2026-0301/JARI"),
            _EstadoProcFake("302", "2026-0302/JARI"),
            _EstadoProcFake("303", "2026-0303/JARI", nivel_acesso="sigiloso"),
        ]
    )
    repo_mem = _RepositorioMemoriaAcoes()

    res = executar_acoes_plano_sei(
        plano,
        sei_fake,  # type: ignore[arg-type]
        ConfigAcoesSEI(dry_run=True, mapa_modelos=MAPA_MODELOS_6_JARI),
        repositorio=repo_mem,
    )

    assert res.dry_run is True
    assert res.planejados_dry_run == 2
    assert res.ignorados_guardrail == 1
    assert res.concluidos == 0
    assert sei_fake.chamadas_atribuir == []
    assert sei_fake.chamadas_parecer == []
    assert sei_fake.chamadas_marcador == []
    assert repo_mem.eventos == []
    assert repo_mem.espelho == {}


# ==============================================================================
# 6. INTEGRAÇÃO REAL COM POSTGRESQL (CHECKPOINT + CAIXA_STATUS + VIEW LOOKER)
# ==============================================================================


def _trocar_nome_banco(db_url: str, novo_banco: str) -> str:
    parsed = urlparse(db_url)
    return urlunparse(parsed._replace(path=f"/{novo_banco}"))


@pytest.fixture
def pg_temp_fase3() -> Any:
    """Cria banco temporário com migrações 001..013 para validar integração real com PostgreSQL."""
    base_url = resolver_banco_url(is_local=True)
    admin_url = _trocar_nome_banco(base_url, "postgres")
    db_name = f"smtr_fase3_test_{uuid.uuid4().hex[:10]}"
    try:
        conn = psycopg2.connect(admin_url, connect_timeout=3)
    except psycopg2.OperationalError as exc:
        pytest.skip(f"PostgreSQL local indisponível para integração Fase 3: {exc}")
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


def test_integracao_postgres_checkpoint_retomada_caixa_status_e_looker(pg_temp_fase3: str) -> None:
    """Valida gravação real em public.eventos, caixa.caixa_espelho, caixa_status e vw_metricas_triagem_looker."""
    p_auto_id = str(uuid.uuid4())
    p_hitl_id = str(uuid.uuid4())

    conn = psycopg2.connect(pg_temp_fase3)
    try:
        with conn, conn.cursor() as cur:
            for pid, num, id_sei, faixa, classe, enc in (
                (p_auto_id, "2026-0901/JARI", "901", "VERDE", "hipotese_esgotada", "publicar_intempestivo"),
                (p_hitl_id, "2026-0902/JARI", "902", "VERDE", "citran", "abrir_processo_citran"),
            ):
                cur.execute(
                    """
                    INSERT INTO public.processos_administrativos (
                        processo_id, numero_processo_sei, id_procedimento_sei, id_documento_sei,
                        numero_auto_infracao, data_autuacao, origem_lote
                    ) VALUES (%s, %s, %s, %s, 'AUTO_F3', '2026-03-01', 'MENSAL');
                    """,
                    (pid, num, id_sei, f"doc_{id_sei}"),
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
                        estagio2_executado, probabilidade_final, rota_execucao, faixa_operacional
                    ) VALUES (
                        %s, 'vertex/gemini-3.7-flash', 'v4_baseline', %s,
                        %s, %s, 'Justificativa teste', 1, 'Frase teste', 'FATO_DECLARADO',
                        0.9, 0.9, 1.0, 0.05, 0.9, 1.2, 0.0, 0.95,
                        0.96, ARRAY[%s], 1, FALSE, 0.96, 'N1_DIRETO', %s
                    );
                    """,
                    (pid, f"doc_{id_sei}", classe, enc, classe, faixa),
                )
    finally:
        conn.close()

    candidatos = [
        CandidatoDistribuicao(
            p_auto_id, "2026-0901/JARI", "901", "VERDE", "hipotese_esgotada", "publicar_intempestivo", date(2026, 3, 1)
        ),
        CandidatoDistribuicao(
            p_hitl_id, "2026-0902/JARI", "902", "VERDE", "citran", "abrir_processo_citran", date(2026, 3, 2)
        ),
    ]
    plano = propor_distribuicao_equitativa(candidatos, [EstadoCargaJarista("joao", "1001", "João Machado")])
    sei_fake = _ClienteSeiFakeInstrumentado(
        [_EstadoProcFake("901", "2026-0901/JARI"), _EstadoProcFake("902", "2026-0902/JARI")]
    )
    sei_fake.falhar_em_marcador.add("2026-0901/JARI")
    cfg = ConfigAcoesSEI(dry_run=False, mapa_modelos=MAPA_MODELOS_6_JARI, criar_bloco_assinatura=True)

    # Rodada 1: p_auto falha na Etapa 3 após criar parecer; p_hitl conclui com JOAO - JULGAR
    res1 = executar_acoes_plano_sei(plano, sei_fake, cfg, db_url=pg_temp_fase3)  # type: ignore[arg-type]
    assert res1.falhas_parciais == 1
    assert res1.concluidos == 1
    assert len(sei_fake.chamadas_parecer) == 1

    # Rodada 2: p_auto conclui apenas Etapa 3 (sem duplicar parecer); p_hitl é ignorado por já concluído
    sei_fake.falhar_em_marcador.clear()
    res2 = executar_acoes_plano_sei(plano, sei_fake, cfg, db_url=pg_temp_fase3)  # type: ignore[arg-type]
    assert res2.concluidos == 1
    assert res2.ignorados_guardrail == 1
    assert len(sei_fake.chamadas_parecer) == 1

    conn = psycopg2.connect(pg_temp_fase3)
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT processo_id::text, status_caixa, marcador_nome, espelho_origem,
                       homologado_completo, homologacao_origem, id_documento_parecer
                FROM caixa.vw_metricas_triagem_looker
                ORDER BY numero_processo_sei;
                """
            )
            linhas = cur.fetchall()
    finally:
        conn.close()

    assert len(linhas) == 2
    # p_auto: AGUARDANDO_ASSINATURA (parecer no bloco), homologado_completo=True, id_documento_parecer
    assert linhas[0][0] == p_auto_id
    assert linhas[0][1] == "AGUARDANDO_ASSINATURA"
    assert linhas[0][2] == "JOAO - JULGADOS"
    assert linhas[0][3] == "ESCRITA_PIPELINE"
    assert linhas[0][4] is True
    assert linhas[0][5] == "pipeline"
    assert linhas[0][6] is not None

    # p_hitl: AGUARDANDO_JARISTA (livre para revisão/homologação humana no MCP!), marcador JOAO - JULGAR
    assert linhas[1][0] == p_hitl_id
    assert linhas[1][1] == "AGUARDANDO_JARISTA"
    assert linhas[1][2] == "JOAO - JULGAR"
    assert linhas[1][3] == "ESCRITA_PIPELINE"
    assert linhas[1][4] is False
    assert linhas[1][6] is None


def test_mapeamento_4_jaristas_ativos_serie_despacho_e_cota_novos() -> None:
    """Valida mapa consolidado dos 4 jaristas ativos, série Despacho (override/SOAP) e cota_novos_por_jarista."""
    assert len(MAPA_CLASSE_ENCAMINHAMENTO) == 7
    assert MAPA_CLASSE_ENCAMINHAMENTO[("prescricao", "encaminhar_git")] == (
        "GIT - PRESCRIÇÃO",
        "encaminhar_git.prescricao",
    )

    mapa_7_relatores = {
        "joao": {
            "publicar_intempestivo": "0304913",
            "encaminhar_git": {"prescricao": "0304742", "padrao": "0305050"},
        },
        "tatiane": {
            "publicar_intempestivo": "0307182",
            "encaminhar_git": {"prescricao": "0307161", "padrao": "0307277"},
        },
        "priscila": {
            "publicar_intempestivo": "0303194",
            "encaminhar_git": {"prescricao": "0303325", "padrao": "0302078"},
        },
        "leandro": {
            "publicar_intempestivo": "0135601",
            "encaminhar_git": {
                "prescricao": {"protocolo": "3037983", "serie": "Despacho"},
                "padrao": {"protocolo": "2122936", "serie": "Despacho"},
            },
        },
        "andreza": {"publicar_intempestivo": "1315991"},
        "rachel": {"publicar_intempestivo": "0306316"},
        "jair": {"publicar_intempestivo": "0295020"},
    }

    u_leandro = UsuarioUnidadeSEI(id_usuario="100078492", sigla="02994119", nome="LEANDRO DOS SANTOS RODRIGUES")
    m_intemp, err1 = resolver_modelo_documento(
        mapa_7_relatores, u_leandro, classe_predita="hipotese_esgotada", encaminhamento="publicar_intempestivo"
    )
    m_presc, err2 = resolver_modelo_documento(
        mapa_7_relatores, u_leandro, classe_predita="prescricao", encaminhamento="encaminhar_git"
    )
    assert err1 == ""
    assert m_intemp is not None
    assert m_intemp.protocolo == "0135601"
    assert m_intemp.serie_explicita is None
    assert err2 == ""
    assert m_presc is not None
    assert m_presc.protocolo == "3037983"
    assert m_presc.serie_explicita == "Despacho"

    # Executa plano com Leandro recebendo prescrição (Despacho id_serie=5)
    u_priscila = UsuarioUnidadeSEI(id_usuario="100006285", sigla="02190577", nome="PRISCILA FERNANDES PEREIRA")
    cand_presc = CandidatoDistribuicao(
        "pid-presc", "000351.002966/2026-49", "3063249", "VERDE", "prescricao", "encaminhar_git", date(2026, 3, 1)
    )
    plano_leandro = propor_distribuicao_equitativa(
        [cand_presc], [EstadoCargaJarista(u_leandro.sigla, u_leandro.id_usuario, u_leandro.nome)]
    )
    sei_fake = _ClienteSeiFakeInstrumentado([_EstadoProcFake("3063249", "000351.002966/2026-49")])
    sei_fake._usuarios = [u_leandro, u_priscila]
    sei_fake._series = [
        SerieDocumentoSEI(id_serie="191", nome="Parecer"),
        SerieDocumentoSEI(id_serie="5", nome="Despacho"),
    ]
    sei_fake._marcadores = [
        MarcadorUnidadeSEI(id_marcador="2863", nome="LEANDRO - GIT - PRESCRIÇÃO", ativo=True),
        MarcadorUnidadeSEI(id_marcador="2884", nome="PRISCILA - JULGADOS", ativo=True),
    ]

    res = executar_acoes_plano_sei(
        plano_leandro,
        sei_fake,  # type: ignore[arg-type]
        ConfigAcoesSEI(dry_run=False, mapa_modelos=mapa_7_relatores),
    )
    assert res.concluidos == 1
    assert res.resultados[0].id_serie_documento == "5"
    assert res.resultados[0].nome_serie_documento == "Despacho"
    assert res.resultados[0].protocolo_modelo == "3037983"
    assert sei_fake.chamadas_parecer[0].id_serie == "5"

    # Valida cota_novos_por_jarista=10 com cargas prévias desiguais (26, 24, 1, 1) -> exatamente 10 novos cada!
    jaristas_4 = [
        EstadoCargaJarista("26235578", "100142718", "JOAO GABRIEL MACHADO", total_aberto=26, hitl_pendente=6),
        EstadoCargaJarista("26220216", "100002262", "TATIANE CARRILHO RIBEIRO", total_aberto=24, hitl_pendente=5),
        EstadoCargaJarista("02190577", "100006285", "PRISCILA FERNANDES PEREIRA", total_aberto=1, hitl_pendente=1),
        EstadoCargaJarista("02994119", "100078492", "LEANDRO DOS SANTOS RODRIGUES", total_aberto=1, hitl_pendente=1),
    ]
    cands_50 = [
        CandidatoDistribuicao(
            f"p-{i:02d}",
            f"000351.00{i:04d}/2026-00",
            f"900{i:02d}",
            "VERDE" if i < 40 else "VERMELHA",
            "hipotese_esgotada" if i < 40 else "citran",
            "publicar_intempestivo" if i < 40 else "analise_manual",
            date(2026, 3, 1),
        )
        for i in range(50)
    ]
    plano_40 = propor_distribuicao_equitativa(cands_50, jaristas_4, cota_novos_por_jarista=10)
    assert plano_40.total_alocados == 40
    assert [a.novos_total for a in plano_40.atribuicoes] == [10, 10, 10, 10]


def test_prechecagem_paralela_soap_rate_limiter_quarentena_e_reuso_conexao_pg(
    pg_temp_fase3: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Valida pré-checagem paralela SOAP sob RateLimiter, quarentena de nao_encontrado e reúso de conexão PG."""
    ids_processos = [
        (str(uuid.uuid4()), "2026-0911/JARI", "911"),
        (str(uuid.uuid4()), "2026-0912/JARI", "912"),
        (str(uuid.uuid4()), "2026-0913/JARI", "913"),
        (str(uuid.uuid4()), "2026-0914/JARI", "914"),
    ]
    conn = psycopg2.connect(pg_temp_fase3)
    try:
        with conn, conn.cursor() as cur:
            for pid, num, id_sei in ids_processos:
                cur.execute(
                    """
                    INSERT INTO public.processos_administrativos (
                        processo_id, numero_processo_sei, id_procedimento_sei, id_documento_sei,
                        numero_auto_infracao, data_autuacao, origem_lote
                    ) VALUES (%s, %s, %s, %s, 'AUTO_Q', '2026-03-01', 'MENSAL');
                    """,
                    (pid, num, id_sei, f"doc_{id_sei}"),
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
                        estagio2_executado, probabilidade_final, rota_execucao, faixa_operacional
                    ) VALUES (
                        %s, 'vertex/gemini-3.7-flash', 'v4_baseline', %s,
                        'hipotese_esgotada', 'publicar_intempestivo', 'Justificativa teste', 1,
                        'Frase teste', 'FATO_DECLARADO',
                        0.9, 0.9, 1.0, 0.05, 0.9, 1.2, 0.0, 0.95,
                        0.96, ARRAY['hipotese_esgotada'], 1, FALSE, 0.96, 'N1_DIRETO', 'VERDE'
                    );
                    """,
                    (pid, f"doc_{id_sei}"),
                )
    finally:
        conn.close()

    assert len(listar_processos_prontos_para_distribuir(pg_temp_fase3)) == 4

    candidatos = [
        CandidatoDistribuicao(
            pid, num, id_sei, "VERDE", "hipotese_esgotada", "publicar_intempestivo", date(2026, 3, 1)
        )
        for pid, num, id_sei in ids_processos
    ]
    plano = propor_distribuicao_equitativa(candidatos, [EstadoCargaJarista("joao", "1001", "João Machado")])

    limiter = RateLimiter(max_rps=100.0)
    lock_conc = threading.Lock()
    metricas_conc = {"em_voo": 0, "max_em_voo": 0, "chamadas_limiter": 0}

    class _SeiParaleloFake(_ClienteSeiFakeInstrumentado):
        soap_habilitado = True

        def consultar_procedimento_soap(self, protocolo_procedimento: str) -> ProcedimentoSoapSEI:
            limiter.aguardar()
            with lock_conc:
                metricas_conc["chamadas_limiter"] += 1
                metricas_conc["em_voo"] += 1
                metricas_conc["max_em_voo"] = max(metricas_conc["max_em_voo"], metricas_conc["em_voo"])
            try:
                time.sleep(0.03)
                if protocolo_procedimento == "2026-0914/JARI":
                    raise SeiSoapFaultError(
                        codigo="SOAP-ENV:Server",
                        texto="Processo [2026-0914/JARI] não encontrado.",
                        categoria="nao_encontrado",
                        operacao="consultarProcedimento",
                    )
                return super().consultar_procedimento_soap(protocolo_procedimento)
            finally:
                with lock_conc:
                    metricas_conc["em_voo"] -= 1

    sei_fake = _SeiParaleloFake(
        [
            _EstadoProcFake("911", "2026-0911/JARI"),
            _EstadoProcFake("912", "2026-0912/JARI"),
            _EstadoProcFake("913", "2026-0913/JARI"),
        ]
    )

    connect_orig = psycopg2.connect
    conexoes_abertas = {"total": 0}

    def connect_spy(*args: Any, **kwargs: Any) -> Any:
        conexoes_abertas["total"] += 1
        return connect_orig(*args, **kwargs)

    monkeypatch.setattr("pipelines.rj_smtr__triagem_recursos.helpers.acoes_sei.psycopg2.connect", connect_spy)

    cfg = ConfigAcoesSEI(
        dry_run=False,
        mapa_modelos=MAPA_MODELOS_6_JARI,
        max_workers_prechecagem_soap=4,
    )
    res = executar_acoes_plano_sei(plano, sei_fake, cfg, db_url=pg_temp_fase3)  # type: ignore[arg-type]

    assert 1 <= conexoes_abertas["total"] <= 5
    assert metricas_conc["chamadas_limiter"] == 4
    assert metricas_conc["max_em_voo"] >= 2
    assert res.concluidos == 3
    assert res.ignorados_guardrail == 1
    assert res.erros == 0

    por_num = {r.numero_processo_sei: r for r in res.resultados}
    assert por_num["2026-0914/JARI"].status == "IGNORADO_GUARDRAIL"
    assert por_num["2026-0914/JARI"].motivo == "processo_nao_encontrado_quarentena"

    # Confirma que 914 foi permanentemente removido da fila PRONTO_PARA_DISTRIBUIR e não entra em FALHA_PARCIAL
    assert listar_processos_prontos_para_distribuir(pg_temp_fase3) == []
    assert listar_falhas_parciais_pipeline(pg_temp_fase3) == []

    pid_914 = ids_processos[3][0]
    conn = connect_orig(pg_temp_fase3)
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT tipo, detalhes->>'quarentena', detalhes->>'motivo'
                FROM public.eventos
                WHERE processo_id = %s::uuid
                ORDER BY criado_em DESC
                LIMIT 1;
                """,
                (pid_914,),
            )
            ev = cur.fetchone()
            assert ev == ("NEGADO", "true", "nao_encontrado_sei")

            cur.execute(
                "SELECT na_caixa, origem FROM caixa.caixa_espelho WHERE processo_id = %s::uuid;",
                (pid_914,),
            )
            esp = cur.fetchone()
            assert esp == (False, "CONFERENCIA")
    finally:
        conn.close()


def test_circuit_breaker_acoes_sei_e_log_conciso_por_processo(caplog: pytest.LogCaptureFixture) -> None:
    """Interrompe ações SEI após 5 erros consecutivos e emite 1 linha resumida por processo."""
    candidatos = [
        CandidatoDistribuicao(
            f"p-{i}",
            f"2026-080{i}/JARI",
            f"80{i}",
            "VERDE",
            "hipotese_esgotada",
            "publicar_intempestivo",
            date(2026, 3, 1),
        )
        for i in range(8)
    ]
    plano = propor_distribuicao_equitativa(candidatos, [EstadoCargaJarista("joao", "1001", "João Machado")])
    sei_fake = _ClienteSeiFakeInstrumentado(
        [_EstadoProcFake(f"80{i}", f"2026-080{i}/JARI") for i in range(8)]
    )
    for i in range(1, 8):
        sei_fake.falhar_em_marcador.add(f"2026-080{i}/JARI")

    caplog.set_level(logging.INFO, logger="pipelines.rj_smtr__triagem_recursos")
    res = executar_acoes_plano_sei(
        plano,
        sei_fake,  # type: ignore[arg-type]
        ConfigAcoesSEI(
            dry_run=False,
            mapa_modelos=MAPA_MODELOS_6_JARI,
            max_falhas_consecutivas_sei=5,
            atrasos_pos_atribuicao=(0.0, 0.0),
        ),
    )

    assert res.circuit_breaker_acionado is True
    assert res.concluidos == 1
    assert res.falhas_parciais == 5
    assert res.total_planejados == 6  # parou após 1 ok + 5 falhas consecutivas (sem tentar p-6 e p-7)

    mensagens = [rec.getMessage() for rec in caplog.records]
    assert any(
        "SEI [CONCLUIDO] 2026-0800/JARI (id=800)" in m and "jarista=joao" in m and "marcador=JOAO - JULGADOS" in m
        for m in mensagens
    )
    assert any("CIRCUIT BREAKER SEI ACIONADO" in m for m in mensagens)


def test_validar_elegibilidade_jaristas_fail_fast_fernanda_priscila_e_espaco_duplo(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Exclui jaristas sem marcadores/modelos antes da distribuição e valida espaço duplo da Fernanda."""
    usuarios = [
        UsuarioUnidadeSEI(id_usuario="100094386", sigla="26235232", nome="FERNANDA SCOVINO MACHADO"),
        UsuarioUnidadeSEI(id_usuario="100142718", sigla="26235578", nome="JOAO GABRIEL MACHADO"),
        UsuarioUnidadeSEI(id_usuario="100006285", sigla="02190577", nome="PRISCILA FERNANDES PEREIRA"),
        UsuarioUnidadeSEI(id_usuario="100135982", sigla="03933330", nome="GABRIELA BELLUOMINI ALVES CRUZEIRO"),
    ]
    marcadores = [
        # Fernanda completa (inclusive com espaço duplo real do SEI em ABRIR PROCESSO RADAR)
        MarcadorUnidadeSEI(id_marcador="1105", nome="FERNANDA - JULGAR", ativo=True),
        MarcadorUnidadeSEI(id_marcador="2884", nome="FERNANDA - JULGADOS", ativo=True),
        MarcadorUnidadeSEI(id_marcador="2888", nome="FERNANDA - GIT - PRESCRIÇÃO", ativo=True),
        MarcadorUnidadeSEI(id_marcador="2885", nome="FERNANDA -  ABRIR PROCESSO RADAR", ativo=True),
        # João completo
        MarcadorUnidadeSEI(id_marcador="1109", nome="JOAO - JULGAR", ativo=True),
        MarcadorUnidadeSEI(id_marcador="2877", nome="JOAO - JULGADOS", ativo=True),
        MarcadorUnidadeSEI(id_marcador="2883", nome="JOAO - GIT - PRESCRIÇÃO", ativo=True),
        # Gabriela tem marcadores mas NÃO tem modelos em HOMOLOGAR_MODELOS
        MarcadorUnidadeSEI(id_marcador="9901", nome="GABRIELA - JULGAR", ativo=True),
        MarcadorUnidadeSEI(id_marcador="9902", nome="GABRIELA - JULGADOS", ativo=True),
        MarcadorUnidadeSEI(id_marcador="9903", nome="GABRIELA - GIT - PRESCRIÇÃO", ativo=True),
        # Priscila ficou sem nenhum marcador ativo (todos renomeados para FERNANDA)
    ]
    mapa_modelos = {
        "fernanda": {
            "publicar_intempestivo": "0306316",
            "encaminhar_git": {"prescricao": "0306369", "padrao": "0306096"},
            "abrir_processo_citran": "0306424",
            "abrir_processo": "0306476",
        },
        "joao": {
            "publicar_intempestivo": "0304913",
            "encaminhar_git": {"prescricao": "0304742", "padrao": "0305050"},
        },
    }

    caplog.set_level(logging.WARNING, logger="pipelines.rj_smtr__triagem_recursos")
    res = validar_elegibilidade_jaristas(
        ["26235232", "26235578", "02190577", "03933330", "99999999"],
        usuarios_sei=usuarios,
        marcadores_sei=marcadores,
        classes_auto_parecer=frozenset({"hipotese_esgotada", "prescricao"}),
        mapa_modelos=mapa_modelos,
        incluir_parecer_verdes=True,
    )

    assert res.aptos == ("26235232", "26235578")
    excl_por_login = {e.login: e for e in res.excluidos}
    assert set(excl_por_login) == {"02190577", "03933330", "99999999"}
    assert any("PRISCILA - JULGAR" in m for m in excl_por_login["02190577"].motivos)
    assert any("HOMOLOGAR_MODELOS" in m for m in excl_por_login["03933330"].motivos)
    assert any("listarUsuarios" in m for m in excl_por_login["99999999"].motivos)

    # Confirma também que o marcador com espaço duplo da Fernanda dá match exato
    res_radar = resolver_marcador_unico(marcadores, usuarios[0], sufixo="ABRIR PROCESSO RADAR")
    assert res_radar.ok is True
    assert res_radar.marcador is not None
    assert res_radar.marcador.id_marcador == "2885"

    # Quando incluir_parecer_verdes=False, Gabriela (que tem marcador JULGAR mas sem modelos) passa a ser apta
    res_so_julgar = validar_elegibilidade_jaristas(
        ["03933330", "02190577"],
        usuarios_sei=usuarios,
        marcadores_sei=marcadores,
        classes_auto_parecer=frozenset(),
        mapa_modelos={},
        incluir_parecer_verdes=False,
    )
    assert res_so_julgar.aptos == ("03933330",)
    assert [e.login for e in res_so_julgar.excluidos] == ["02190577"]


def test_water_filling_catch_up_duas_filas_hitl_e_verde_auto() -> None:
    """Valida equalização independente por water-filling nas filas HITL e VERDE_AUTO (cenário Fernanda)."""
    # Cenário A: João e Tatiane em 100 (50 HITL + 50 VERDE_AUTO) e Fernanda em 0; lote 100 (40 HITL + 60 AUTO)
    jaristas_a = [
        EstadoCargaJarista(
            "26235578", "100142718", "JOAO GABRIEL MACHADO",
            total_aberto=100, hitl_pendente=50, verde_auto_aberto=50,
        ),
        EstadoCargaJarista(
            "26220216", "100002262", "TATIANE CARRILHO RIBEIRO",
            total_aberto=100, hitl_pendente=50, verde_auto_aberto=50,
        ),
        EstadoCargaJarista(
            "26235232", "100094386", "FERNANDA SCOVINO MACHADO",
            total_aberto=0, hitl_pendente=0, verde_auto_aberto=0,
        ),
    ]
    cands_a: list[CandidatoDistribuicao] = [
        CandidatoDistribuicao(
            f"h-{i}", f"2026-10{i:02d}/JARI", f"10{i:02d}",
            "AMARELA", "prescricao", "encaminhar_git", date(2026, 3, 1),
        )
        for i in range(40)
    ] + [
        CandidatoDistribuicao(
            f"v-{i}", f"2026-20{i:02d}/JARI", f"20{i:02d}",
            "VERDE", "hipotese_esgotada", "publicar_intempestivo", date(2026, 3, 2),
        )
        for i in range(60)
    ]
    plano_a = propor_distribuicao_equitativa(cands_a, jaristas_a)
    por_login_a = {a.jarista.login: a for a in plano_a.atribuicoes}
    # Todos os 40 HITL vão para a Fernanda até empatar (0 -> 40 vs 50)
    assert por_login_a["26235232"].novos_hitl == 40
    assert por_login_a["26235578"].novos_hitl == 0
    assert por_login_a["26220216"].novos_hitl == 0
    # Em VERDE_AUTO, Fernanda absorve os 50 iniciais para empatar e desempata por menor total_atual -> 54 vs 3/3
    assert por_login_a["26235232"].novos_por_bucket.get(BUCKET_VERDE_AUTO, 0) >= 53
    assert por_login_a["26235232"].novos_total >= 93

    # Cenário B: Estoque real da unidade JARI (Fernanda 1 HITL/348 AUTO, Leandro 2/292, João 17/371, Tatiane 19/462)
    jaristas_b = [
        EstadoCargaJarista(
            "26235232", "100094386", "FERNANDA SCOVINO MACHADO",
            total_aberto=349, hitl_pendente=1, verde_auto_aberto=348,
        ),
        EstadoCargaJarista(
            "02994119", "100078492", "LEANDRO DOS SANTOS RODRIGUES",
            total_aberto=294, hitl_pendente=2, verde_auto_aberto=292,
        ),
        EstadoCargaJarista(
            "26235578", "100142718", "JOAO GABRIEL MACHADO",
            total_aberto=388, hitl_pendente=17, verde_auto_aberto=371,
        ),
        EstadoCargaJarista(
            "26220216", "100002262", "TATIANE CARRILHO RIBEIRO",
            total_aberto=481, hitl_pendente=19, verde_auto_aberto=462,
        ),
    ]
    cands_b: list[CandidatoDistribuicao] = [
        CandidatoDistribuicao(
            f"hb-{i}", f"2026-30{i:02d}/JARI", f"30{i:02d}",
            "VERMELHA", "nao_indicacao_condutor", "analise_manual", date(2026, 3, 1),
        )
        for i in range(30)
    ] + [
        CandidatoDistribuicao(
            f"vb-{i}", f"2026-40{i:02d}/JARI", f"40{i:02d}",
            "VERDE", "hipotese_esgotada", "publicar_intempestivo", date(2026, 3, 2),
        )
        for i in range(70)
    ]
    plano_b = propor_distribuicao_equitativa(cands_b, jaristas_b)
    por_login_b = {a.jarista.login: a for a in plano_b.atribuicoes}

    # Fila HITL (30 casos): apenas Fernanda (1->16) e Leandro (2->17) absorvem; João (17) e Tatiane (19) recebem 0!
    assert por_login_b["26235232"].novos_hitl == 15
    assert por_login_b["02994119"].novos_hitl == 15
    assert por_login_b["26235578"].novos_hitl == 0
    assert por_login_b["26220216"].novos_hitl == 0

    # Fila VERDE_AUTO (70 casos): Leandro (292->355) e Fernanda (348->355) empatam; João e Tatiane recebem 0!
    assert por_login_b["02994119"].novos_por_bucket.get(BUCKET_VERDE_AUTO, 0) == 63
    assert por_login_b["26235232"].novos_por_bucket.get(BUCKET_VERDE_AUTO, 0) == 7
    assert por_login_b["26235578"].novos_por_bucket.get(BUCKET_VERDE_AUTO, 0) == 0
    assert por_login_b["26220216"].novos_por_bucket.get(BUCKET_VERDE_AUTO, 0) == 0


def test_blindagem_pos_atribuicao_reaproveita_parecer_e_retenta_marcador() -> None:
    """Após atribuir, retenta parecer/marcador com conferência idempotente no SEI sem duplicar parecer."""
    cands = [
        CandidatoDistribuicao(
            "pb-1", "2026-0911/JARI", "911",
            "VERDE", "hipotese_esgotada", "publicar_intempestivo", date(2026, 3, 1),
        ),
        CandidatoDistribuicao(
            "pb-2", "2026-0912/JARI", "912",
            "AMARELA", "prescricao", "encaminhar_git", date(2026, 3, 2),
        ),
    ]
    plano = propor_distribuicao_equitativa(cands, [EstadoCargaJarista("joao", "1001", "João Machado")])
    sei_fake = _ClienteSeiFakeInstrumentado(
        [
            _EstadoProcFake(id_procedimento="911", protocolo="2026-0911/JARI"),
            _EstadoProcFake(id_procedimento="912", protocolo="2026-0912/JARI"),
        ]
    )
    repo_mem = _RepositorioMemoriaAcoes()

    # Caso 1 (pb-1): criar_parecer grava o doc no SEI mas estoura TimeoutError na volta HTTP 504!
    orig_criar = sei_fake.criar_parecer
    tent_par = {"n": 0}

    def criar_com_timeout_pos_gravacao(parecer: ParecerInput, *, modo_parecer: str | None = None) -> DocumentoCriadoSEI:
        tent_par["n"] += 1
        criado = orig_criar(parecer, modo_parecer=modo_parecer)
        if tent_par["n"] == 1:
            raise TimeoutError("HTTP 504 Gateway Timeout após gravação no SEI")
        return criado

    # Caso 2 (pb-2): definir_marcadores falha 2x com erro transitório e consegue na 3ª tentativa
    orig_marcar = sei_fake.definir_marcadores
    tent_marc = {"pb2": 0}

    def marcar_com_flaky(definicoes: list[DefinicaoMarcadorInput]) -> bool:
        if any(d.protocolo_procedimento == "2026-0912/JARI" for d in definicoes):
            tent_marc["pb2"] += 1
            if tent_marc["pb2"] <= 2:
                raise SeiSoapIndisponivel("HTTP 504 transitório ao marcar")
        return orig_marcar(definicoes)

    sei_fake.criar_parecer = criar_com_timeout_pos_gravacao  # type: ignore[method-assign]
    sei_fake.definir_marcadores = marcar_com_flaky  # type: ignore[method-assign]

    res = executar_acoes_plano_sei(
        plano,
        sei_fake,  # type: ignore[arg-type]
        ConfigAcoesSEI(
            dry_run=False,
            mapa_modelos=MAPA_MODELOS_6_JARI,
            max_tentativas_pos_atribuicao=3,
            atrasos_pos_atribuicao=(0.0, 0.0),
        ),
        repositorio=repo_mem,
    )

    assert res.concluidos == 2
    assert res.falhas_parciais == 0
    assert res.erros == 0
    # pb-1 chamou criar_parecer APENAS 1x: na 2ª tentativa detectou o parecer já salvo na árvore e reaproveitou!
    assert tent_par["n"] == 1
    assert len(sei_fake.chamadas_parecer) == 1
    # pb-2 tentou marcar 3x e concluiu na 3ª tentativa
    assert tent_marc["pb2"] == 3
    # Colunas da Migração 014 preenchidas no espelho de pb-1 e tempos_por_etapa presentes no resultado
    assert repo_mem.espelho["pb-1"].id_documento_parecer is not None
    assert repo_mem.espelho["pb-1"].protocolo_parecer is not None
    assert repo_mem.espelho["pb-1"].parecer_criado_em is not None
    assert set(res.tempos_por_etapa) == {"atribuicao", "parecer", "marcador"}


def test_execucao_paralela_4_workers_acoes_sei_conclui_todos_e_respeita_circuit_breaker() -> None:
    """Valida execução paralela em ondas com 4 workers nas ações SEI (sucesso total e circuit breaker)."""
    estados = [_EstadoProcFake(id_procedimento=f"7{i:03d}", protocolo=f"2026-7{i:03d}/JARI") for i in range(12)]
    cands = [
        CandidatoDistribuicao(
            f"pw-{i}",
            f"2026-7{i:03d}/JARI",
            f"7{i:03d}",
            "VERDE",
            "hipotese_esgotada",
            "publicar_intempestivo",
            date(2026, 3, 1),
        )
        for i in range(12)
    ]
    plano = propor_distribuicao_equitativa(
        cands,
        [
            EstadoCargaJarista("joao", "1001", "João Machado"),
            EstadoCargaJarista("tatiane", "1004", "Tatiane Carrilho"),
        ],
    )
    sei_ok = _ClienteSeiFakeInstrumentado(estados)
    repo_ok = _RepositorioMemoriaAcoes()
    res_ok = executar_acoes_plano_sei(
        plano,
        sei_ok,  # type: ignore[arg-type]
        ConfigAcoesSEI(
            dry_run=False,
            mapa_modelos=MAPA_MODELOS_6_JARI,
            max_workers_acoes_sei=4,
            atrasos_pos_atribuicao=(0.0, 0.0),
        ),
        repositorio=repo_ok,
    )
    assert res_ok.concluidos == 12
    assert res_ok.falhas_parciais == 0
    assert res_ok.erros == 0
    assert res_ok.circuit_breaker_acionado is False
    assert len(repo_ok.espelho) == 12

    # Cenário com falhas consecutivas em onda paralela -> aciona circuit breaker após 5 falhas
    estados_fail = [_EstadoProcFake(id_procedimento=f"8{i:03d}", protocolo=f"2026-8{i:03d}/JARI") for i in range(20)]
    cands_fail = [
        CandidatoDistribuicao(
            f"pf-{i}",
            f"2026-8{i:03d}/JARI",
            f"8{i:03d}",
            "AMARELA",
            "prescricao",
            "encaminhar_git",
            date(2026, 3, 1),
        )
        for i in range(20)
    ]
    plano_fail = propor_distribuicao_equitativa(cands_fail, [EstadoCargaJarista("joao", "1001", "João Machado")])
    sei_fail = _ClienteSeiFakeInstrumentado(estados_fail)
    for i in range(20):
        sei_fail.falhar_em_marcador.add(f"2026-8{i:03d}/JARI")
    res_fail = executar_acoes_plano_sei(
        plano_fail,
        sei_fail,  # type: ignore[arg-type]
        ConfigAcoesSEI(
            dry_run=False,
            mapa_modelos=MAPA_MODELOS_6_JARI,
            max_workers_acoes_sei=4,
            max_falhas_consecutivas_sei=5,
            atrasos_pos_atribuicao=(0.0, 0.0),
        ),
    )
    assert res_fail.circuit_breaker_acionado is True
    assert res_fail.total_planejados < 20


def test_blindagem_etapa1_timeout_pos_gravacao_retry_e_conflito_humano() -> None:
    """Valida blindagem da Etapa 1: reaproveita pós-504, retenta livre e aborta em conflito concorrente."""
    cands = [
        CandidatoDistribuicao(
            "e1-1", "2026-1001/JARI", "1001", "VERDE", "hipotese_esgotada", "publicar_intempestivo", date(2026, 3, 1)
        ),
        CandidatoDistribuicao(
            "e1-2", "2026-1002/JARI", "1002", "AMARELA", "prescricao", "encaminhar_git", date(2026, 3, 2)
        ),
        CandidatoDistribuicao(
            "e1-3", "2026-1003/JARI", "1003", "AMARELA", "prescricao", "encaminhar_git", date(2026, 3, 3)
        ),
    ]
    plano = propor_distribuicao_equitativa(cands, [EstadoCargaJarista("joao", "1001", "João Machado")])
    sei_fake = _ClienteSeiFakeInstrumentado(
        [
            _EstadoProcFake(id_procedimento="1001", protocolo="2026-1001/JARI"),
            _EstadoProcFake(id_procedimento="1002", protocolo="2026-1002/JARI"),
            _EstadoProcFake(id_procedimento="1003", protocolo="2026-1003/JARI"),
        ]
    )
    repo_mem = _RepositorioMemoriaAcoes()
    orig_atrib = sei_fake.atribuir_processo
    tentativas = {"1001": 0, "1002": 0, "1003": 0}

    def atrib_custom(protocolo: str, id_usuario: str) -> bool:
        if protocolo == "2026-1001/JARI":
            tentativas["1001"] += 1
            orig_atrib(protocolo, id_usuario)  # SEI efetivou!
            raise TimeoutError("HTTP 504 Gateway Timeout após atribuição no SEI")
        if protocolo == "2026-1002/JARI":
            tentativas["1002"] += 1
            if tentativas["1002"] == 1:
                raise TimeoutError("HTTP 504 transitório (processo ainda livre)")
            return orig_atrib(protocolo, id_usuario)
        if protocolo == "2026-1003/JARI":
            tentativas["1003"] += 1
            # Outro humano pegou o processo durante o timeout!
            sei_fake._por_protocolo["2026-1003/JARI"].atribuido_id = "1004"
            sei_fake._por_protocolo["2026-1003/JARI"].atribuido_sigla = "tatiane"
            sei_fake._por_protocolo["2026-1003/JARI"].atribuido_nome = "Tatiane Carrilho"
            raise TimeoutError("HTTP 504 durante disputa concorrente")
        return orig_atrib(protocolo, id_usuario)

    sei_fake.atribuir_processo = atrib_custom  # type: ignore[method-assign]

    res = executar_acoes_plano_sei(
        plano,
        sei_fake,  # type: ignore[arg-type]
        ConfigAcoesSEI(
            dry_run=False,
            mapa_modelos=MAPA_MODELOS_6_JARI,
            max_workers_acoes_sei=1,
            max_tentativas_atribuicao=3,
            atrasos_atribuicao=(0.0, 0.0),
            atrasos_pos_atribuicao=(0.0, 0.0),
        ),
        repositorio=repo_mem,
    )

    por_id = {r.processo_id: r for r in res.resultados}
    # e1-1: atribuiu 1x, 504, conferência SOAP confirmou -> reaproveitou e concluiu parecer + marcador!
    assert por_id["e1-1"].status == "CONCLUIDO"
    assert tentativas["1001"] == 1
    assert por_id["e1-1"].etapa_parecer == "EXECUTADA"
    assert por_id["e1-1"].etapa_marcador == "EXECUTADA"
    # e1-2: 504 livre -> retentou na 2ª tentativa e concluiu marcador JULGAR!
    assert por_id["e1-2"].status == "CONCLUIDO"
    assert tentativas["1002"] == 2
    assert por_id["e1-2"].etapa_marcador == "EXECUTADA"
    # e1-3: 504 + outro humano pegou -> abortou sem sobrescrever e gravou CONFERENCIA p/ Tatiane!
    assert por_id["e1-3"].status == "IGNORADO_GUARDRAIL"
    assert por_id["e1-3"].motivo == "atribuido_humano_outro"
    assert tentativas["1003"] == 1
    assert repo_mem.espelho["e1-3"].origem == "CONFERENCIA"
    assert repo_mem.espelho["e1-3"].responsavel_login == "tatiane"


def test_fluxo_hitl_pula_listar_documentos_enquanto_verde_auto_verifica() -> None:
    """Com default verificar_parecer_em_todos=False, HITL não chama GET /documento/listar."""
    cands = [
        CandidatoDistribuicao(
            "hitl-1", "2026-2001/JARI", "2001", "AMARELA", "prescricao", "encaminhar_git", date(2026, 3, 1)
        ),
        CandidatoDistribuicao(
            "auto-1", "2026-2002/JARI", "2002", "VERDE", "hipotese_esgotada", "publicar_intempestivo", date(2026, 3, 2)
        ),
    ]
    plano = propor_distribuicao_equitativa(cands, [EstadoCargaJarista("joao", "1001", "João Machado")])
    sei_fake = _ClienteSeiFakeInstrumentado(
        [
            _EstadoProcFake(id_procedimento="2001", protocolo="2026-2001/JARI"),
            _EstadoProcFake(id_procedimento="2002", protocolo="2026-2002/JARI"),
        ]
    )
    listados: list[str] = []
    orig_listar = sei_fake.listar_documentos_processo

    def listar_spy(id_proc: str, **kwargs: Any) -> list[dict[str, Any]]:
        listados.append(str(id_proc))
        return orig_listar(id_proc, **kwargs)

    sei_fake.listar_documentos_processo = listar_spy  # type: ignore[method-assign]

    res = executar_acoes_plano_sei(
        plano,
        sei_fake,  # type: ignore[arg-type]
        ConfigAcoesSEI(dry_run=False, mapa_modelos=MAPA_MODELOS_6_JARI, max_workers_acoes_sei=1),
        repositorio=_RepositorioMemoriaAcoes(),
    )
    assert res.concluidos == 2
    assert listados == ["2002"]  # apenas VERDE_AUTO consultou /documento/listar; HITL pulou!


def test_duas_fases_soap_e_alocacao_dinamica_jit_compensam_conferencia_e_erro() -> None:
    """Fase A sincroniza CONFERENCIA e Fase B JIT compensa falha na Etapa 1 mantendo equilíbrio <= 1."""
    # 2 processos já pertencem a Tatiane no SEI (CONFERENCIA) + 5 livres (1 vai falhar permanentemente na Etapa 1)
    estados = [
        _EstadoProcFake(
            id_procedimento="3001",
            protocolo="2026-3001/JARI",
            atribuido_id="1004",
            atribuido_sigla="tatiane",
            atribuido_nome="Tatiane Carrilho",
            andamentos=[
                AndamentoMarcadorSEI(
                    id_andamento_marcador="a1",
                    id_marcador="401",
                    nome_marcador="TATIANE - JULGADOS",
                    ativo=True,
                )
            ],
        ),
        _EstadoProcFake(
            id_procedimento="3002",
            protocolo="2026-3002/JARI",
            atribuido_id="1004",
            atribuido_sigla="tatiane",
            atribuido_nome="Tatiane Carrilho",
            andamentos=[
                AndamentoMarcadorSEI(
                    id_andamento_marcador="a2",
                    id_marcador="401",
                    nome_marcador="TATIANE - JULGADOS",
                    ativo=True,
                )
            ],
        ),
        *[_EstadoProcFake(id_procedimento=f"300{i}", protocolo=f"2026-300{i}/JARI") for i in range(3, 8)],
    ]
    cands = [
        CandidatoDistribuicao(
            f"jit-{i}",
            f"2026-300{i}/JARI",
            f"300{i}",
            "VERDE",
            "hipotese_esgotada",
            "publicar_intempestivo",
            date(2026, 3, i),
        ).com_bucket()
        for i in range(1, 8)
    ]
    sei_fake = _ClienteSeiFakeInstrumentado(estados)
    repo_mem = _RepositorioMemoriaAcoes()
    cfg = ConfigAcoesSEI(
        dry_run=False,
        mapa_modelos=MAPA_MODELOS_6_JARI,
        max_workers_prechecagem_soap=4,
        max_workers_acoes_sei=3,
        atrasos_atribuicao=(0.0, 0.0),
        atrasos_pos_atribuicao=(0.0, 0.0),
    )

    # Fase A: saneamento paralelo SOAP separa 2 CONFERENCIA (Tatiane) e 5 livres
    livres, snaps, obs_conf, res_a, t_san = sanear_candidatos_soap(
        cands,
        sei_fake,  # type: ignore[arg-type]
        cfg,
        repositorio=repo_mem,
    )
    assert len(livres) == 5
    assert len(obs_conf) == 2
    assert len(res_a) == 2
    assert repo_mem.espelho["jit-1"].origem == "CONFERENCIA"
    assert repo_mem.espelho["jit-2"].origem == "CONFERENCIA"

    # Estoque pós-Fase A: Tatiane já tem 2 VERDE_AUTO; João tem 0
    jaristas_pos_a = (
        EstadoCargaJarista("joao", "1001", "João Machado", total_aberto=0, verde_auto_aberto=0),
        EstadoCargaJarista("tatiane", "1004", "Tatiane Carrilho", total_aberto=2, verde_auto_aberto=2),
    )
    pool = PoolSaneadoDistribuicao(
        jaristas=jaristas_pos_a,
        retomadas=(),
        candidatos_livres=tuple(livres),
        snapshots_soap=snaps,
        eventos_por_proc={},
        resultados_fase_a=tuple(res_a),
        classes_auto_parecer=cfg.classes_auto_parecer,
        total_inspecionados=len(cands),
        tempo_saneamento_s=t_san,
    )

    # Simula erro permanente (ValueError -> sem retry) na Etapa 1 para jit-3: reserva JIT deve ser liberada!
    orig_atrib = sei_fake.atribuir_processo

    def atrib_falha_jit3(protocolo: str, id_usuario: str) -> bool:
        if protocolo == "2026-3003/JARI":
            raise ValueError("HTTP 400 Bad Request simulado na Etapa 1")
        return orig_atrib(protocolo, id_usuario)

    sei_fake.atribuir_processo = atrib_falha_jit3  # type: ignore[method-assign]

    plano_efetivo, res_b = executar_acoes_dinamicas_sei(
        pool,
        sei_fake,  # type: ignore[arg-type]
        cfg,
        repositorio=repo_mem,
    )
    # Dos 5 livres: 1 falhou na Etapa 1 (jit-3) e 4 concluíram; João ganhou +3 e Tatiane +1 -> 3 vs 3 (dif=0)!
    assert res_b.concluidos == 4
    assert res_b.erros == 1
    assert res_b.ignorados_guardrail == 2
    assert plano_efetivo.equilibrio_depois.total.por_jarista == {"joao": 3, "tatiane": 3}
    assert plano_efetivo.equilibrio_depois.total.diferenca == 0
    assert "saneamento_soap" in res_b.tempos_por_etapa


# ==============================================================================
# BLOCO DE ASSINATURA: UM POR JARISTA POR RODADA, ENTRE O PARECER E O MARCADOR
# ==============================================================================


def _candidatos_verdes(qtd: int, inicio: int = 1) -> list[CandidatoDistribuicao]:
    return [
        CandidatoDistribuicao(
            f"b-{i}",
            f"2026-{i:04d}/JARI",
            str(500 + i),
            "VERDE",
            "hipotese_esgotada",
            "publicar_intempestivo",
            date(2026, 2, 1 + i % 28),
        )
        for i in range(inicio, inicio + qtd)
    ]


def test_bloco_um_por_jarista_por_rodada_com_todos_os_pareceres() -> None:
    candidatos = _candidatos_verdes(4)
    plano = propor_distribuicao_equitativa(
        candidatos,
        [EstadoCargaJarista("joao", "1001", "João Machado"), EstadoCargaJarista("maria", "1002", "Maria")],
    )
    sei_fake = _ClienteSeiFakeInstrumentado(
        [_EstadoProcFake(id_procedimento=c.id_procedimento_sei, protocolo=c.numero_processo_sei) for c in candidatos]
    )
    repo_mem = _RepositorioMemoriaAcoes()
    res = executar_acoes_plano_sei(
        plano,
        sei_fake,  # type: ignore[arg-type]
        ConfigAcoesSEI(dry_run=False, mapa_modelos=MAPA_MODELOS_6_JARI, criar_bloco_assinatura=True),
        repositorio=repo_mem,
    )

    assert res.concluidos == 4
    blocos_por_jarista: dict[str, set[str]] = {}
    for r in res.resultados:
        assert r.etapa_bloco == "EXECUTADA"
        assert r.id_documento_parecer in sei_fake.blocos[r.id_bloco_assinatura]
        blocos_por_jarista.setdefault(r.jarista_login, set()).add(r.id_bloco_assinatura)
    assert set(blocos_por_jarista) == {"joao", "maria"}
    assert all(len(ids) == 1 for ids in blocos_por_jarista.values())       # um bloco por jarista
    assert len(sei_fake.blocos) == 2
    assert sorted(len(docs) for docs in sei_fake.blocos.values()) == [2, 2]
    assert all(d.startswith("Triagem automática ") for d in sei_fake.descricoes_bloco.values())

    completos = [
        e for e in repo_mem.eventos if e["tipo"] == "HOMOLOGADO" and e["detalhes"].get("estado") == "completo"
    ]
    assert len(completos) == 4
    assert all(e["detalhes"]["id_bloco"] for e in completos)                   # caixa_status: AGUARDANDO_ASSINATURA
    assert all(e["detalhes"]["etapas"]["bloco"] == "EXECUTADA" for e in completos)


def test_falha_no_bloco_nao_aplica_marcador_e_retry_so_inclui_no_bloco() -> None:
    candidatos = _candidatos_verdes(1, inicio=20)
    cand = candidatos[0]
    plano = propor_distribuicao_equitativa(candidatos, [EstadoCargaJarista("joao", "1001", "João Machado")])
    sei_fake = _ClienteSeiFakeInstrumentado(
        [_EstadoProcFake(id_procedimento=cand.id_procedimento_sei, protocolo=cand.numero_processo_sei)]
    )
    repo_mem = _RepositorioMemoriaAcoes()
    cfg = ConfigAcoesSEI(dry_run=False, mapa_modelos=MAPA_MODELOS_6_JARI, criar_bloco_assinatura=True)
    sei_fake.falhar_em_bloco.add("600001")  # o primeiro parecer criado pelo fake

    r1 = executar_acoes_plano_sei(plano, sei_fake, cfg, repositorio=repo_mem).resultados[0]  # type: ignore[arg-type]
    assert r1.status == "FALHA_PARCIAL"
    assert r1.etapa_falha == "bloco"
    assert r1.etapa_parecer == "EXECUTADA"
    assert r1.etapa_bloco == "FALHOU"
    assert r1.etapa_marcador == "NAO_EXECUTADA"
    assert sei_fake.chamadas_marcador == []                                      # sem bloco, sem marcador de destino
    assert cand.processo_id not in repo_mem.blocos_espelho

    sei_fake.falhar_em_bloco.clear()
    r2 = executar_acoes_plano_sei(plano, sei_fake, cfg, repositorio=repo_mem).resultados[0]  # type: ignore[arg-type]
    assert r2.status == "CONCLUIDO"
    assert r2.etapa_parecer == "REAPROVEITADA"
    assert r2.etapa_bloco == "EXECUTADA"
    assert len(sei_fake.chamadas_parecer) == 1                                   # o parecer não é duplicado
    assert sei_fake.blocos[r2.id_bloco_assinatura] == ["600001"]
    assert repo_mem.blocos_espelho[cand.processo_id] == r2.id_bloco_assinatura
    assert len(sei_fake.chamadas_marcador) == 1


def test_bloco_desligado_volta_ao_parecer_sem_bloco() -> None:
    candidatos = _candidatos_verdes(1, inicio=30)
    plano = propor_distribuicao_equitativa(candidatos, [EstadoCargaJarista("joao", "1001", "João Machado")])
    sei_fake = _ClienteSeiFakeInstrumentado(
        [_EstadoProcFake(id_procedimento=c.id_procedimento_sei, protocolo=c.numero_processo_sei) for c in candidatos]
    )
    res = executar_acoes_plano_sei(
        plano,
        sei_fake,  # type: ignore[arg-type]
        ConfigAcoesSEI(dry_run=False, mapa_modelos=MAPA_MODELOS_6_JARI, criar_bloco_assinatura=False),
        repositorio=_RepositorioMemoriaAcoes(),
    )
    r = res.resultados[0]
    assert r.status == "CONCLUIDO"
    assert r.etapa_bloco == "NAO_APLICAVEL"
    assert r.id_bloco_assinatura is None
    assert sei_fake.blocos == {}


def test_dry_run_planeja_o_bloco_sem_criar() -> None:
    candidatos = _candidatos_verdes(1, inicio=40)
    plano = propor_distribuicao_equitativa(candidatos, [EstadoCargaJarista("joao", "1001", "João Machado")])
    sei_fake = _ClienteSeiFakeInstrumentado(
        [_EstadoProcFake(id_procedimento=c.id_procedimento_sei, protocolo=c.numero_processo_sei) for c in candidatos]
    )
    res = executar_acoes_plano_sei(
        plano,
        sei_fake,  # type: ignore[arg-type]
        ConfigAcoesSEI(dry_run=True, mapa_modelos=MAPA_MODELOS_6_JARI, criar_bloco_assinatura=True),
    )
    assert res.resultados[0].etapa_bloco == "PLANEJADA"
    assert sei_fake.blocos == {}


def test_marcador_com_nome_composto_vale_o_comeco_mais_longo_do_nome() -> None:
    paulo = UsuarioUnidadeSEI(id_usuario="9", sigla="03316064", nome="Paulo Cesar Guimaraes Santos")

    def marcador(id_marcador: str, nome: str, ativo: bool = True) -> MarcadorUnidadeSEI:
        return MarcadorUnidadeSEI(id_marcador=id_marcador, nome=nome, ativo=ativo)

    composto = [marcador("1", "PAULO CESAR - JULGAR"), marcador("2", "PAULO CESAR  - JULGADOS")]
    res = resolver_marcador_unico(composto, paulo)
    assert res.marcador is not None
    assert res.marcador.id_marcador == "1"
    assert resolver_marcador_unico(composto, paulo, sufixo="JULGADOS").marcador.id_marcador == "2"

    # o mais longo ganha do primeiro nome; o inativo não conta
    dois = [*composto, marcador("3", "PAULO - JULGAR")]
    assert resolver_marcador_unico(dois, paulo).marcador.id_marcador == "1"
    inativo = [marcador("1", "PAULO CESAR - JULGAR", ativo=False), marcador("3", "PAULO - JULGAR")]
    assert resolver_marcador_unico(inativo, paulo).marcador.id_marcador == "3"

    # palavra do meio do nome não é começo do nome
    assert not resolver_marcador_unico([marcador("4", "CESAR - JULGAR")], paulo).ok
