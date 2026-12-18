"""
Flow rj_crm__anonimiza_conversas: troca os dados pessoais das mensagens de WhatsApp por
etiquetas ([NOME], [CPF], [ENDERECO]...) para o painel do WhatsApp mostrar a conversa a
quem não tem acesso ao dado pessoal (dashboard-whatsapp/docs/dados-pessoais.md).

Execução normal (a cada 15 minutos): mensagens da chatbot das últimas `horas` horas ainda
sem texto anonimizado na versão atual do anonimizador, até `limite`, mais recentes
primeiro; passa pelo anonimizador (BERTimbau + regras, anonimizador.py) e grava em
`destino` via tmp + MERGE. As marts do painel fazem left join pelo id_mensagem na rodada
seguinte do dbt.

Carga do histórico (ou reprocessamento depois de subir VERSAO_ANONIMIZADOR): `data_inicio`
e `data_fim` (AAAA-MM-DD) no lugar da janela em horas e `ate_acabar=True`, que repete o
lote até não sobrar mensagem no período. Rodada fora do cluster (Raspberry Pi), porque
leva dias; uma execução por vez na mesma `destino_tmp`.
"""

from prefect import flow

from pipelines.rj_crm__anonimiza_conversas import constants as c
from pipelines.rj_crm__anonimiza_conversas.tasks import (
    anonimiza_task,
    cria_tabelas_task,
    extrai_mensagens_task,
    grava_task,
)


@flow(log_prints=True)
def rj_crm__anonimiza_conversas(  # noqa: PLR0913, PLR0917
    projeto: str = c.PROJETO,
    origem: str = c.ORIGEM,
    destino: str = c.DESTINO,
    destino_tmp: str = c.DESTINO_TMP,
    horas: int = c.HORAS,
    limite: int = c.LIMITE,
    data_inicio: str | None = None,
    data_fim: str | None = None,
    ate_acabar: bool = False,
) -> None:
    cria_tabelas_task(projeto, destino, destino_tmp)
    while True:
        mensagens = extrai_mensagens_task(
            projeto=projeto,
            origem=origem,
            destino=destino,
            versao=c.VERSAO_ANONIMIZADOR,
            limite=limite,
            horas=horas,
            data_inicio=data_inicio,
            data_fim=data_fim,
        )
        if not mensagens:
            break
        linhas = anonimiza_task(mensagens, c.MODELO, c.REVISAO_MODELO, c.VERSAO_ANONIMIZADOR)
        grava_task(projeto, linhas, destino, destino_tmp)
        if not ate_acabar:
            break
