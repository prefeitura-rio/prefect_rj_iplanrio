"""Local execution entrypoint for rj_smtr__triagem_recursos pipeline.

Runs the triage and SEI distribution flow locally without triggering deployments.
Adheres to Styleguide Section 4.1 & 6.4 (no ``if __name__ == '__main__':`` in ``flow.py``).
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path

SCRIPT_DIR = Path(__file__).resolve().parent
PIPELINE_DIR = SCRIPT_DIR.parent
REPO_ROOT = PIPELINE_DIR.parent.parent

if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))


def _carregar_ambiente_local() -> None:
    """Carrega ``.env`` e ativa modo efêmero do Prefect apenas durante execução CLI."""
    try:
        from dotenv import find_dotenv, load_dotenv  # noqa: PLC0415

        load_dotenv(find_dotenv(usecwd=True))
    except ImportError:
        pass
    if not os.getenv("PREFECT_API_URL"):
        os.environ["PREFECT_SERVER_ALLOW_EPHEMERAL_MODE"] = "true"


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    """Parse command line arguments for local execution."""
    parser = argparse.ArgumentParser(
        description="Executa o flow de triagem e distribuição SEI da SMTR localmente ou integrado ao SEI."
    )
    parser.add_argument(
        "--local",
        action="store_true",
        default=True,
        help="Executa em modo local com PostgreSQL local.",
    )
    parser.add_argument(
        "--cloud",
        action="store_false",
        dest="local",
        help="Executa em modo nuvem (Cloud SQL).",
    )
    parser.add_argument(
        "--fonte-pdf",
        default="local",
        choices=["local", "sei"],
        help="Origem dos PDFs: 'local' (pasta pdfs/) ou 'sei' (download em memória).",
    )
    parser.add_argument(
        "--modo",
        default="INCREMENTAL",
        choices=["INCREMENTAL", "PASSIVO", "DISTRIBUIR_TRIADOS"],
        help="Modo de carga da pipeline.",
    )
    parser.add_argument(
        "--limite",
        type=int,
        default=5,
        help="Quantidade máxima de processos no lote.",
    )
    parser.add_argument(
        "--reasoning",
        default="medium",
        choices=["high", "medium", "low", "off"],
        help="Nível de raciocínio da LLM.",
    )
    parser.add_argument(
        "--modelo-llm",
        default=None,
        help="Sobrescrita opcional do identificador do modelo LLM no Bifrost (ex.: vertex/gemini-3.7-flash).",
    )
    parser.add_argument(
        "--executar-n2",
        action="store_true",
        default=True,
        help="Habilita execução de N=2 na faixa de incerteza moderada.",
    )
    parser.add_argument(
        "--aplicar-acoes-sei",
        action="store_true",
        default=False,
        help="Habilita a etapa de distribuição justa e ações no SEI (mantém dry-run salvo se --executar-escrita-sei).",
    )
    parser.add_argument(
        "--executar-escrita-sei",
        action="store_true",
        default=False,
        help="Desliga o dry-run e grava efetivamente atribuições, pareceres e marcadores no SEI.",
    )
    parser.add_argument(
        "--apenas-distribuicao",
        action="store_true",
        default=False,
        help="Pula a inferência LLM e distribui apenas processos já em PRONTO_PARA_DISTRIBUIR no banco.",
    )
    parser.add_argument(
        "--sem-parecer-verdes",
        action="store_true",
        default=False,
        help="Desabilita inserção automática de parecer nos Verdes (aplica apenas '<NOME> - JULGAR').",
    )
    parser.add_argument(
        "--classes-auto-parecer",
        default=None,
        help=(
            "Lista opcional de classes separadas por vírgula habilitadas para auto-parecer "
            "(ex.: hipotese_esgotada,prescricao)."
        ),
    )
    parser.add_argument(
        "--max-rps-soap",
        type=float,
        default=2.0,
        help="Limite máximo de requisições por segundo na API SOAP v5.0 (padrão: 2.0).",
    )
    parser.add_argument(
        "--max-downloads-sei",
        type=int,
        default=4,
        help="Máximo de downloads REST simultâneos no mod-wssei (padrão: 4).",
    )
    parser.add_argument(
        "--max-rest-writes-sei",
        type=int,
        default=2,
        help="Máximo de escritas REST simultâneas no mod-wssei (padrão: 2).",
    )
    parser.add_argument(
        "--max-workers-acoes-sei",
        type=int,
        default=3,
        help="Workers simultâneos na Fase B de ações SEI (padrão: 3).",
    )
    parser.add_argument(
        "--max-workers-prechecagem-soap",
        type=int,
        default=6,
        help="Workers paralelos na Fase A de saneamento SOAP (padrão: 6).",
    )
    parser.add_argument(
        "--cota-por-jarista",
        type=int,
        default=None,
        help="Teto opcional de processos abertos (carga atual + novos) por jarista.",
    )
    parser.add_argument(
        "--data-inicio",
        default=None,
        help="Data inicial de autuação para filtro (YYYY-MM-DD ou DD/MM/AAAA).",
    )
    parser.add_argument(
        "--data-fim",
        default=None,
        help="Data final de autuação para filtro (YYYY-MM-DD ou DD/MM/AAAA).",
    )
    parser.add_argument(
        "--pagina-inicial-sei",
        type=int,
        default=None,
        help="Página inicial opcional na varredura reversa do SEI.",
    )
    parser.add_argument(
        "--ordem-mais-recentes",
        action="store_true",
        default=False,
        help="Varre a caixa do SEI dos mais recentes para os mais antigos (padrão: mais antigos primeiro).",
    )
    parser.add_argument(
        "--incluir-atribuidos",
        action="store_true",
        default=False,
        help="Inclui processos já atribuídos no SEI na descoberta (padrão: apenas não atribuídos).",
    )
    parser.add_argument(
        "--incluir-marcados",
        action="store_true",
        default=False,
        help="Inclui processos que já possuem marcador no SEI na descoberta (padrão: ignora marcados).",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> None:
    """Execute flow with parsed CLI arguments."""
    _carregar_ambiente_local()
    from pipelines.rj_smtr__triagem_recursos.flow import rj_smtr__triagem_recursos  # noqa: PLC0415

    args = parse_args(argv)
    classes_lista = (
        [c.strip() for c in args.classes_auto_parecer.split(",") if c.strip()]
        if args.classes_auto_parecer
        else None
    )
    kwargs_flow: dict[str, object] = {
        "is_local": args.local,
        "fonte_pdf": args.fonte_pdf,
        "modo_execucao": args.modo,
        "limite_lote": args.limite,
        "reasoning_effort": args.reasoning,
        "executar_n2": args.executar_n2,
        "data_inicio": args.data_inicio,
        "data_fim": args.data_fim,
        "pagina_inicial_sei": args.pagina_inicial_sei,
        "ordem_mais_antigos": not args.ordem_mais_recentes,
        "apenas_nao_atribuidos": not args.incluir_atribuidos,
        "ignorar_com_marcador": not args.incluir_marcados,
        "apenas_distribuicao": args.apenas_distribuicao,
        "aplicar_acoes_sei": args.aplicar_acoes_sei or args.apenas_distribuicao,
        "dry_run_acoes_sei": not args.executar_escrita_sei,
        "incluir_parecer_verdes": not args.sem_parecer_verdes,
        "classes_auto_parecer": classes_lista,
        "max_rps_soap": args.max_rps_soap,
        "max_downloads_sei": args.max_downloads_sei,
        "max_rest_writes_sei": args.max_rest_writes_sei,
        "max_workers_acoes_sei": args.max_workers_acoes_sei,
        "max_workers_prechecagem_soap": args.max_workers_prechecagem_soap,
        "cota_por_jarista": args.cota_por_jarista,
    }
    if args.modelo_llm:
        kwargs_flow["modelo_llm"] = args.modelo_llm
    sumario = rj_smtr__triagem_recursos(**kwargs_flow)
    if isinstance(sumario, dict):
        resumo_cli = {k: v for k, v in sumario.items() if k != "detalhes"}
        print(json.dumps(resumo_cli, ensure_ascii=False, indent=2, default=str))


if __name__ == "__main__":
    main()
