"""Constantes operacionais, parâmetros de calibração e resolução de ambiente da pipeline SMTR.

Descrição Técnica & Arquitetura:
Centraliza os pontos de corte estatísticos (limiares de confiança de 0.85 e 0.50),
pesos Bayesianos de consenso e divergência, nomes canônicos de tabelas do PostgreSQL,
caminhos de diretórios locais (PDFs, prompts e artefatos de calibração) e a função
de resolução dinâmica da URL de conexão do banco de dados (local vs. Cloud SQL).

Fluxo de Dependências:
- Consumidores Diretos:
  * `flow.py`, `tasks.py`: importação de limiares operacionais e nomes de modelos.
  * `helpers/triage.py`, `helpers/router.py`: importação de `LIMIAR_ALTA`, `LIMIAR_BAIXA`,
    `FaixaOperacional`, `RotaExecucao` e ganhos Bayesianos.
  * `helpers/db_repository.py`: importação de nomes de tabelas e enums de status da fila.
  * `helpers/storage.py`, `helpers/artifacts.py`: importação de caminhos locais do workspace.
- Dependências Diretas:
  * Módulo folha de constantes de sistema (sem dependências de outros submódulos da pipeline).
"""

from enum import Enum
from pathlib import Path

from iplanrio.pipelines_utils.env import getenv_or_action

PIPELINE_DIR = Path(__file__).resolve().parent
MIN_QUOTED_ENV_LEN = 2


def obter_env(chave: str, default: str | None = None) -> str | None:
    """Resolve variável de ambiente via getenv_or_action com ou sem prefixo SMTR_TRIAGEM__."""
    if not chave.startswith("SMTR_TRIAGEM__"):
        nomes = [
            f"SMTR_TRIAGEM__{chave}",
            f"SMTR_TRIAGEM_{chave}",
            chave,
            f"SMTR_TRIAGEM__SMTR_TRIAGEM__{chave}",
        ]
    else:
        sem_prefixo = chave.replace("SMTR_TRIAGEM__", "")
        nomes = [
            chave,
            f"SMTR_TRIAGEM__{chave}",
            sem_prefixo,
            f"SMTR_TRIAGEM_{sem_prefixo}",
        ]
    for nome in nomes:
        bruto = getenv_or_action(nome, action="ignore")
        if bruto is None:
            continue
        limpo = bruto.strip()
        if len(limpo) >= MIN_QUOTED_ENV_LEN and limpo[0] == limpo[-1] and limpo[0] in ('"', "'"):
            limpo = limpo[1:-1].strip()
        if limpo:
            return limpo
    return default


# ==============================================================================
# BANCO DE DADOS
# ==============================================================================
DB_URL_LOCAL = (
    obter_env(
        "DB_URL_LOCAL",
        "postgresql://postgres:postgres@localhost:5432/smtr_triagem",
    )
    or "postgresql://postgres:postgres@localhost:5432/smtr_triagem"
)
DB_URL_CLOUD = obter_env("DATABASE_URL") or obter_env("DB_URL_CLOUD")

TABELA_PROCESSOS = "processos_administrativos"
TABELA_PREDICOES = "predicoes_pipeline"
TABELA_FILA = "fila_trabalho"
TABELA_AUDITORIA = "trilha_auditoria_juridica"
TABELA_CALIBRACAO = "configuracoes_calibracao"
TABELA_PAPEIS = "public.papeis"
TABELA_REVISOES = "public.revisoes"
TABELA_EVENTOS = "public.eventos"
VIEW_PREDICAO_ATUAL = "public.predicao_atual"
TABELA_CAIXA_ESPELHO = "caixa.caixa_espelho"
TABELA_CAIXA_SINCRONIZACOES = "caixa.sincronizacoes"
TABELA_CAIXA_RESUMO = "caixa.caixa_resumo"
TABELA_EXECUCOES_PIPELINE = "caixa.execucoes_pipeline"
TABELA_EXECUCOES_PIPELINE_ERROS = "caixa.execucoes_pipeline_erros"
VIEW_CAIXA_STATUS = "caixa.caixa_status"
VIEW_METRICAS_LOOKER = "caixa.vw_metricas_triagem_looker"
TABELA_EXECUCOES_PIPELINE = "caixa.execucoes_pipeline"

ESTADOS_EXECUCAO_PIPELINE_VALIDOS: tuple[str, ...] = (
    "EM_ANDAMENTO",
    "CONCLUIDA",
    "ERRO",
    "INTERROMPIDA",
)

ORIGENS_ESPELHO_VALIDAS: tuple[str, ...] = (
    "SYNC",
    "CARONA",
    "CONFERENCIA",
    "ESCRITA_MCP",
    "ESCRITA_PIPELINE",
)
TIPOS_EVENTO_VALIDOS: tuple[str, ...] = (
    "LISTOU_CAIXA",
    "ABRIU_PROCESSO",
    "VIU_DOCUMENTO",
    "REVISOU",
    "NEGADO",
    "DISTRIBUIDO",
    "REDISTRIBUIDO",
    "HOMOLOGADO",
)
CLASSES_HITL_VERDE_PADRAO: frozenset[str] = frozenset(
    {
        "citran",
        "erro_captura_imagem",
        "nao_indicacao_condutor",
    }
)
CLASSES_AUTO_PARECER_PADRAO: frozenset[str] = frozenset(
    {
        "hipotese_esgotada",
        "prescricao",
    }
)


# ==============================================================================
# STORAGE E CAMINHOS
# ==============================================================================
DEFAULT_ENVIRONMENT = (obter_env("ENVIRONMENT", "staging") or "staging").lower()

LOCAL_PDFS_DIR = PIPELINE_DIR / "pdfs"
LOCAL_ARTIFACTS_DIR = PIPELINE_DIR / "artifacts"
PROMPTS_DIR = PIPELINE_DIR / "prompts"
QUERIES_DIR = PIPELINE_DIR / "queries"

# ==============================================================================
# MODELO E GATEWAY
# ==============================================================================
LLM_PROVIDER = (obter_env("LLM_PROVIDER", "openai") or "openai").lower()
VERTEX_LLM_MODEL = obter_env("LLM_MODEL", "vertex/gemini-3.7-flash") or "vertex/gemini-3.7-flash"
VERSAO_PROMPT_PADRAO = obter_env("VERSAO_PROMPT", "v4_baseline") or "v4_baseline"

# ==============================================================================
# PARÂMETROS DE CORTE
# ==============================================================================
LIMIAR_ALTA: float = float(obter_env("LIMIAR_ALTA_CONFIANCA", "0.85") or "0.85")
LIMIAR_BAIXA: float = float(obter_env("LIMIAR_BAIXA_CONFIANCA", "0.50") or "0.50")
LIMIAR_FAIXA_AMARELA_PISO: float = 0.50
LIMIAR_DISPERSAO_COT_MAX: float = float(obter_env("LIMIAR_DISPERSAO_COT_MAX", "0.50") or "0.50")
MAX_PAGINAS_PDF: int = int(obter_env("MAX_PAGINAS_PDF_SMART_WINDOW", "20") or "20")
MAX_WORKERS_PIPELINE: int = int(obter_env("MAX_WORKERS_PIPELINE", "10") or "10")
MAX_DOWNLOADS_SEI_SIMULTANEOS: int = int(obter_env("MAX_DOWNLOADS_SEI_SIMULTANEOS", "4") or "4")
MAX_REST_WRITES_SEI: int = int(obter_env("SEI_MAX_REST_WRITES", "2") or "2")
MAX_WORKERS_ACOES_SEI: int = int(obter_env("MAX_WORKERS_ACOES_SEI", "3") or "3")
MAX_WORKERS_PRECHECAGEM_SOAP: int = int(obter_env("MAX_WORKERS_PRECHECAGEM_SOAP", "6") or "6")
MAX_RPS_SOAP_PADRAO: float = float(obter_env("SEI_SOAP_MAX_RPS", "2.0") or "2.0")
# Etapa do bloco de assinatura (desligada por padrão desde a daily de 02/12/2026: MCP/API cria parecer e bloco).
CRIAR_BLOCO_ASSINATURA: bool = (obter_env("CRIAR_BLOCO_ASSINATURA", "false") or "false").strip().lower() in (
    "1",
    "true",
    "s",
    "sim",
)
NIVEL_ACESSO_PARECER_PADRAO: str = (
    obter_env("HOMOLOGAR_NIVEL_ACESSO") or obter_env("NIVEL_ACESSO_PARECER") or "1"
).strip()
HIPOTESE_LEGAL_PARECER_PADRAO: str = (
    obter_env("HOMOLOGAR_HIPOTESE_LEGAL") or obter_env("HIPOTESE_LEGAL_PARECER") or "4"
).strip()

BETA_CONSENSO: float = 1.5
BETA_DIVERGENCIA: float = 2.0
ALPHA_CONFORMAL: float = 0.05
EPSILON_CRC: float = 0.02


# ==============================================================================
# TAXONOMIA E ENUMS
# ==============================================================================
class TaxonomiaRecurso(str, Enum):
    """Classes formais do Goldenset de Recursos."""

    CITRAN = "citran"
    ROUBO_FURTO_CLONAGEM = "roubo_furto_clonagem"
    ERRO_CAPTURA_IMAGEM = "erro_captura_imagem"
    VEICULO_ESPECIAL = "veiculo_especial"
    NAO_INDICACAO_CONDUTOR = "nao_indicacao_condutor"
    PRESCRICAO = "prescricao"
    HIPOTESE_ESGOTADA = "hipotese_esgotada"


TODAS_HIPOTESES: list[str] = [h.value for h in TaxonomiaRecurso]


class FaixaOperacional(str, Enum):
    """Faixas de encaminhamento para a triagem automatizada."""

    VERDE = "VERDE"
    AMARELA = "AMARELA"
    VERMELHA = "VERMELHA"


class RotaExecucao(str, Enum):
    """Rotas de roteamento adaptativo da inferência."""

    N1_DIRETO = "N1_DIRETO"
    N2_CONSENSO = "N2_CONSENSO"
    HITL_BAIXA_CONFIANCA = "HITL_BAIXA_CONFIANCA"
    HITL_DIVERGENCIA_DUPLA = "HITL_DIVERGENCIA_DUPLA"
    N1_ARQUIVO_AUSENTE = "N1_ARQUIVO_AUSENTE"


class StatusProcessamento(str, Enum):
    """Status operacional da fila de triagem."""

    PENDENTE_IA = "PENDENTE_IA"
    PROCESSANDO_IA = "PROCESSANDO_IA"
    CONCLUIDO_IA = "CONCLUIDO_IA"
    ERRO_PROCESSAMENTO = "ERRO_PROCESSAMENTO"


FEATURES_MODELO_PRODUCAO: list[str] = [
    "fuzz_ratio",
    "token_containment",
    "exact_match",
    "adversarial_density",
    "sim_centroid_pred",
    "mahalanobis_dist",
    "is_manuscrito",
    "tesseract_mean_conf",
]


def resolver_banco_url(is_local: bool = False) -> str:
    """Retorna a URL do PostgreSQL local ou do Cloud SQL conforme o modo.

    :param is_local: Se True, retorna DB_URL_LOCAL; caso contrário, exige URL do Cloud SQL.
    :returns: String de conexão com o banco de dados PostgreSQL.
    :raises RuntimeError: Quando em modo cloud/staging sem DATABASE_URL ou DB_URL_CLOUD configurada.
    """
    if is_local:
        return obter_env("DB_URL_LOCAL") or DB_URL_LOCAL
    cloud_url = obter_env("DATABASE_URL") or obter_env("DB_URL_CLOUD")
    if not cloud_url:
        raise RuntimeError(
            "URL do Cloud SQL ausente (defina SMTR_TRIAGEM__DATABASE_URL, DATABASE_URL ou DB_URL_CLOUD)."
        )
    return cloud_url
