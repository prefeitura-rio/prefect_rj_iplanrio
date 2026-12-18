-- Texto anonimizado de cada mensagem da chatbot, lido pelas marts do painel do WhatsApp
-- (left join pelo id_mensagem). A tmp recebe o lote de cada execução antes do MERGE.
create table if not exists `$destino` (
    id_mensagem string not null,
    data_particao date not null,
    mensagem_texto_anonimizado string,
    versao_anonimizador string not null,
    processamento_datahora timestamp not null
)
partition by data_particao
cluster by id_mensagem
options (
    description = 'Mensagens de WhatsApp com os dados pessoais trocados por etiquetas ([NOME], [CPF]...), pela pipeline rj_crm__anonimiza_conversas (BERTimbau + regras).'
);

create table if not exists `$tmp` (
    id_mensagem string not null,
    data_particao date not null,
    mensagem_texto_anonimizado string,
    versao_anonimizador string not null,
    processamento_datahora timestamp not null
);
