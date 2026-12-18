-- Lote da tmp para a tabela final. Reprocessar (versão nova do anonimizador) troca o
-- texto da mensagem; mensagem nova entra. @data_minima (a menor data_particao do lote)
-- poda as partições lidas do destino.
merge `$destino` as destino
using `$tmp` as lote
on
    destino.id_mensagem = lote.id_mensagem
    and destino.data_particao = lote.data_particao
    and destino.data_particao >= @data_minima
when matched
then
    update set
        mensagem_texto_anonimizado = lote.mensagem_texto_anonimizado,
        versao_anonimizador = lote.versao_anonimizador,
        processamento_datahora = lote.processamento_datahora
when not matched
then
    insert (
        id_mensagem,
        data_particao,
        mensagem_texto_anonimizado,
        versao_anonimizador,
        processamento_datahora
    )
    values (
        lote.id_mensagem,
        lote.data_particao,
        lote.mensagem_texto_anonimizado,
        lote.versao_anonimizador,
        lote.processamento_datahora
    )
