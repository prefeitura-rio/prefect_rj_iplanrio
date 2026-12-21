-- Mensagens da chatbot ainda sem texto anonimizado na versão atual do anonimizador, mais
-- recentes primeiro: se sobrar para o próximo lote, sobra o mais antigo. Ficam de fora:
-- - cliques de botão e de lista do cidadão (o texto vem do modelo da mensagem);
-- - HSM da Salesforce: o painel mostra o modelo com cada campo trocado por [nome_do_campo]
-- (macro anonimiza_template_whatsapp do dbt). Eram ~80% do volume.
-- No HSM da WeTalkie, que não tem o modelo, o texto renderizado.
--
-- Período: das últimas @horas horas (execução normal) ou de @data_inicio a @data_fim
-- (carga do histórico), por mensagem_datahora, que está no horário de São Paulo.
declare inicio datetime default coalesce(
    datetime(@data_inicio),
    datetime_sub(current_datetime('America/Sao_Paulo'), interval @horas hour)
);
declare fim datetime default coalesce(
    datetime(date_add(@data_fim, interval 1 day)), datetime '9999-12-31'
);

with
    feitas as (
        select id_mensagem
        from `$destino`
        where data_particao >= date(inicio) and versao_anonimizador = @versao
    ),

    mensagens as (
        select
            id_mensagem,
            data_particao,
            mensagem_datahora,
            if(
                hsm.indicador,
                coalesce(mensagem_texto_renderizado, mensagem_texto),
                mensagem_texto
            ) as texto,
            coalesce(contato.contato_nome, contato.contato_nome_usuario) as contato_nome
        from `$origem`
        where
            data_particao between date(inicio) and date(fim)
            and mensagem_datahora >= inicio
            and mensagem_datahora < fim
            and id_mensagem is not null
            and not (
                fonte in ('CUSTOMER', 'AI_AGENT_CIDADAO')
                and lower(mensagem_tipo) in ('button', 'interactive')
            )
            -- hsm.indicador é nulo nas mensagens do cidadão e do agente da Salesforce: sem o
            -- coalesce, a condição inteira vira nula e o where descartava essas mensagens
            and not (coalesce(hsm.indicador, false) and plataforma_origem = 'SALESFORCE')
        qualify
            row_number() over (
                partition by id_mensagem order by data_processamento desc
            )
            = 1
    )

select mensagens.id_mensagem, mensagens.data_particao, texto, contato_nome
from mensagens
left join feitas using (id_mensagem)
where feitas.id_mensagem is null and trim(coalesce(texto, '')) != ''
order by mensagem_datahora desc
limit @limite
