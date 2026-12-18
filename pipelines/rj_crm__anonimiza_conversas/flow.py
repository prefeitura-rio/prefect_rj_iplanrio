"""
Flow rj_crm__anonimiza_conversas: troca os dados pessoais das mensagens de WhatsApp por
etiquetas ([NOME], [CPF], [ENDERECO]...) para o painel do WhatsApp mostrar a conversa a
quem não tem acesso ao dado pessoal (dashboard-whatsapp/docs/dados-pessoais.md).

Execução normal (a cada 15 minutos): mensagens da chatbot das últimas `horas` horas ainda
sem texto anonimizado na versão atual do anonimizador, até `limite`, mais recentes
primeiro; passa pelo anonimizador (BERTimbau + regras, anonimizador.py) e grava em
`destino` via tmp + MERGE. As marts do painel fazem left join pelo id_mensagem na rodada
seguinte do dbt.

Carga do histórico (ou reprocessamento depois de subir VERSAO_ANONIMIZADOR): uma execução
avulsa do próprio deployment de produção, com `data_inicio` (AAAA-MM-DD), sem `data_fim`,
e `ate_acabar=True`, que repete o lote até vir um menor que `limite`. Mais recentes
primeiro, então as mensagens novas entram no lote seguinte. Enquanto ela roda, as
execuções de 15 minutos são canceladas (concurrency_limit) e voltam quando ela termina.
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
        # lote menor que o limite: a fila acabou. Sem isso, com mensagens novas chegando
        # o tempo todo, a carga do histórico sem data_fim não terminaria
        if not ate_acabar or len(mensagens) < limite:
            break
