"""Aplica migrações SQL (001-012 do MCP + 013+ da pipeline) no PostgreSQL local.

Preserva integralmente os dados das tabelas da pipeline (`processos_administrativos`,
`predicoes_pipeline`, `fila_trabalho`, `configuracoes_calibracao`) ao atualizar bancos
locais criados com o DDL legado anterior ao `mcp-triagem-smtr`, e suporta também
inicialização limpa em bancos vazios.
"""

from __future__ import annotations

import argparse
import re
import sys
from pathlib import Path

import psycopg2
from dotenv import load_dotenv

REPO_ROOT = Path(__file__).resolve().parents[3]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from pipelines.rj_smtr__triagem_recursos.constants import PIPELINE_DIR, resolver_banco_url  # noqa: E402
from pipelines.rj_smtr__triagem_recursos.helpers import garantir_nivel_logs_pipeline  # noqa: E402
from prefect_rj_iplanrio.logging import get_logger  # noqa: E402

logger = get_logger(__name__)

PADRAO_MIGRACAO = re.compile(r"^(\d{3})_[a-z0-9_]+\.sql$")
DIR_MIGRACOES_MCP_PADRAO = PIPELINE_DIR / "mcp-triagem-smtr" / "db" / "migrations"
DIR_MIGRACOES_PIPELINE_PADRAO = PIPELINE_DIR / "queries" / "migrations"


def listar_migracoes_combinadas(diretorios: list[Path]) -> list[tuple[int, Path]]:
    """Lista e ordena arquivos ``NNN_nome.sql`` a partir de um ou mais diretórios.

    :param diretorios: Diretórios contendo arquivos SQL numerados.
    :returns: Lista ordenada de pares ``(versao, caminho_arquivo)``.
    :raises ValueError: Se houver nome inválido ou número de migração duplicado.
    """
    achadas: dict[int, Path] = {}
    for diretorio in diretorios:
        if not diretorio.exists():
            continue
        vistas_no_dir: dict[int, Path] = {}
        for arq in sorted(diretorio.glob("*.sql")):
            match = PADRAO_MIGRACAO.match(arq.name)
            if not match:
                raise ValueError(f"Nome de migração inválido: {arq.name} (esperado NNN_nome.sql)")
            versao = int(match.group(1))
            if versao in vistas_no_dir:
                raise ValueError(
                    f"Migração duplicada {versao:03d}: {vistas_no_dir[versao]} e {arq}"
                )
            vistas_no_dir[versao] = arq
            achadas[versao] = arq
    return sorted(achadas.items(), key=lambda item: item[0])


def migrar_esquema_legado_mcp_se_necessario(cursor: psycopg2.extensions.cursor) -> bool:
    """Detecta e converte tabelas legadas de dev (`papeis`/`revisoes`/`eventos`) para o contrato 002+.

    Preserva intactas todas as tabelas da pipeline e salva eventual histórico legado de
    ``eventos`` em ``public.eventos_legado_backup`` antes de recriar os objetos do MCP.

    :param cursor: Cursor psycopg2 dentro de transação ativa.
    :returns: ``True`` se houve adaptação de esquema legado; ``False`` caso contrário.
    """
    cursor.execute(
        """
        SELECT column_name
        FROM information_schema.columns
        WHERE table_schema = 'public' AND table_name = 'eventos';
        """
    )
    cols_eventos = {row[0] for row in cursor.fetchall()}
    eh_legado = "tipo_evento" in cols_eventos and "tipo" not in cols_eventos
    if not eh_legado:
        return False

    logger.warning(
        "Detectado esquema legado em `eventos`/`papeis`/`revisoes`. "
        "Preservando tabelas da pipeline e adaptando objetos MCP para migrações 002+."
    )
    cursor.execute("SELECT COUNT(*) FROM public.eventos;")
    qtd_legado = int(cursor.fetchone()[0])
    if qtd_legado > 0:
        cursor.execute("SELECT to_regclass('public.eventos_legado_backup');")
        if cursor.fetchone()[0] is None:
            cursor.execute(
                """
                CREATE TABLE public.eventos_legado_backup
                AS TABLE public.eventos;
                """
            )
            logger.info(
                "Backup de %d registro(s) legado(s) gravado em public.eventos_legado_backup.",
                qtd_legado,
            )

    cursor.execute("DROP VIEW IF EXISTS public.predicao_atual;")
    cursor.execute("DROP TABLE IF EXISTS public.revisoes;")
    cursor.execute("DROP TABLE IF EXISTS public.eventos;")
    cursor.execute("DROP TABLE IF EXISTS public.papeis;")
    cursor.execute(
        """
        CREATE INDEX IF NOT EXISTS idx_predicoes_processo_executado
        ON public.predicoes_pipeline (processo_id, executado_em DESC);
        """
    )
    return True


def aplicar_migracoes(
    db_url: str,
    diretorios: list[Path],
    *,
    a_partir_de: int = 1,
    ambiente: str | None = None,
) -> list[str]:
    """Aplica migrações SQL pendentes de forma transacional e idempotente.

    :param db_url: URL de conexão PostgreSQL com privilégio de dono do schema.
    :param diretorios: Diretórios de migrações SQL ordenadas por prefixo numérico.
    :param a_partir_de: Versão mínima a aplicar (use ``2`` quando 001 já existir).
    :param ambiente: Valor opcional para ``app.ambiente`` (ex.: ``dev``, ``staging``).
    :returns: Lista com os nomes dos arquivos de migração aplicados nesta execução.
    """
    migracoes = listar_migracoes_combinadas(diretorios)
    aplicadas: list[str] = []

    conn = psycopg2.connect(db_url)
    try:
        with conn:
            with conn.cursor() as cur:
                if ambiente:
                    cur.execute("SELECT set_config('app.ambiente', %s, false);", (ambiente,))
                cur.execute(
                    """
                    CREATE TABLE IF NOT EXISTS public.schema_migrations (
                        versao INTEGER PRIMARY KEY,
                        arquivo TEXT NOT NULL,
                        aplicada_em TIMESTAMPTZ NOT NULL DEFAULT now()
                    );
                    """
                )
                cur.execute("SELECT versao FROM public.schema_migrations;")
                feitas = {int(row[0]) for row in cur.fetchall()}

                if not feitas:
                    adaptou_legado = migrar_esquema_legado_mcp_se_necessario(cur)
                    cur.execute("SELECT to_regclass('public.processos_administrativos');")
                    pipeline_ja_existe = cur.fetchone()[0] is not None
                    if adaptou_legado or pipeline_ja_existe:
                        cur.execute(
                            """
                            INSERT INTO public.schema_migrations (versao, arquivo)
                            VALUES (1, '001_pipeline_schema.sql')
                            ON CONFLICT (versao) DO NOTHING;
                            """
                        )
                        feitas.add(1)

        for versao, arquivo in migracoes:
            if versao < a_partir_de or versao in feitas:
                continue
            sql = arquivo.read_text(encoding="utf-8")
            with conn:
                with conn.cursor() as cur:
                    if ambiente:
                        cur.execute("SELECT set_config('app.ambiente', %s, false);", (ambiente,))
                    cur.execute(sql)
                    cur.execute(
                        """
                        INSERT INTO public.schema_migrations (versao, arquivo)
                        VALUES (%s, %s);
                        """,
                        (versao, arquivo.name),
                    )
            aplicadas.append(arquivo.name)
            logger.info("Migração aplicada com sucesso: %s", arquivo.name)
    finally:
        conn.close()

    return aplicadas


def main(argv: list[str] | None = None) -> int:
    """Executa a migração do banco PostgreSQL local via linha de comando.

    :param argv: Argumentos opcionais de linha de comando.
    :returns: Código de saída do processo (0 em sucesso).
    """
    garantir_nivel_logs_pipeline()
    for env_path in (PIPELINE_DIR / ".env", Path(".env")):
        if env_path.exists():
            load_dotenv(env_path, override=False)

    parser = argparse.ArgumentParser(description="Aplica migrações 001-013 no PostgreSQL local.")
    parser.add_argument(
        "--db-url",
        default=None,
        help="URL PostgreSQL de destino (padrão: resolver_banco_url(is_local=True)).",
    )
    parser.add_argument(
        "--mcp-dir",
        type=Path,
        default=DIR_MIGRACOES_MCP_PADRAO,
        help="Diretório de migrações do mcp-triagem-smtr.",
    )
    parser.add_argument(
        "--pipeline-dir",
        type=Path,
        default=DIR_MIGRACOES_PIPELINE_PADRAO,
        help="Diretório de migrações da pipeline.",
    )
    parser.add_argument(
        "--a-partir-de",
        type=int,
        default=1,
        help="Versão mínima da migração a aplicar (padrão: 1).",
    )
    parser.add_argument(
        "--ambiente",
        default=None,
        help="Valor de app.ambiente (ex.: dev, staging).",
    )
    args = parser.parse_args(argv)

    db_url = args.db_url or resolver_banco_url(is_local=True)
    aplicadas = aplicar_migracoes(
        db_url=db_url,
        diretorios=[args.mcp_dir, args.pipeline_dir],
        a_partir_de=args.a_partir_de,
        ambiente=args.ambiente,
    )
    if aplicadas:
        logger.info("Total de migrações aplicadas: %d (%s)", len(aplicadas), ", ".join(aplicadas))
    else:
        logger.info("Nenhuma migração pendente.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
