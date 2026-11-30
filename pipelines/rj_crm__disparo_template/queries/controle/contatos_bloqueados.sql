-- Contatos que o disparo não pode atingir, lidos antes de cada disparo do flow.
-- Uma linha por bloqueio: telefone, cpf, motivo e quando o bloqueio começou.
-- Fica em queries/controle/ porque não é query de campanha: é regra do próprio flow.
--
-- - optout: o telefone respondeu "parar" ou "parar de receber" a um HSM
--   (crm_whatsapp.telefone_optout). Vale para qualquer CPF: cpf NULL.
-- - nao_pertence: a última confirmação do telefone diz que ele não é da pessoa
--   (brutos_salesforce.telefone_pertencimento). Vale só para o par telefone + cpf.
-- - quarentena: o último HSM do telefone nos últimos $quarentena_dias dias falhou com
--   um dos códigos de $quarentena_codigos (lido da rmi_conversas.chatbot). Vale para
--   qualquer CPF: cpf NULL. Só entra com $incluir_quarentena = true, a flag
--   filter_failed_phones do flow. O código padrão é 131026 (mensagem não
--   entregável: o número não tem WhatsApp, a versão é antiga ou os termos não foram
--   aceitos). 130472 e 131049 (a Meta segurou o marketing para o usuário) são
--   temporários e só valem para marketing: se entrarem, com janela curta. Erros de
--   template ou de plataforma (132xxx, SF-xxxx) não são do telefone e não entram.
--
-- Parâmetros (string.Template, via load_query):
--   $incluir_quarentena  true | false
--   $quarentena_dias     inteiro, ex.: 90
--   $quarentena_codigos  lista SQL de strings, ex.: '131026', '130472'
--
-- Telefones de teste da equipe (brutos_salesforce_staging.telefones_teste, planilha
-- do Google) passam por cima dos três bloqueios: saem com telefone_teste_indicador =
-- true, e o flow descarta essas linhas antes de aplicar o bloqueio (e registra
-- quantas). O "parar" deles continua na chatbot e no painel. A comparação é só pelos
-- dígitos, para tolerar espaço, traço ou parênteses na planilha. Os filtros antigos
-- do flow (mesma campanha no intervalo, já recebeu hoje, dedup) continuam valendo.
-- Se a planilha não puder ser lida, a consulta falha e o disparo não sai.
--
-- Telefone nas três fontes: 55 + DDD + número, só dígitos, como o flow envia.
with
    telefones_teste as (
        select distinct regexp_replace(telefone, r'[^0-9]', '') as telefone
        from `rj-crm-registry.brutos_salesforce_staging.telefones_teste`
        where telefone is not null
    ),

    optout as (
        select
            telefone_numero_completo as telefone,
            cast(null as string) as cpf,
            'optout' as motivo,
            primeiro_parar_datahora as bloqueio_datahora
        from `rj-crm-registry.crm_whatsapp.telefone_optout`
    ),

    nao_pertence as (
        select
            telefone_numero_completo as telefone,
            cpf,
            'nao_pertence' as motivo,
            pertencimento_atual_datahora as bloqueio_datahora
        from `rj-crm-registry.brutos_salesforce.telefone_pertencimento`
        where pertencimento_atual_tipo = 'NAO_PERTENCE' and cpf is not null
    ),

    -- último HSM de cada telefone na janela (enviado ou com falha): se ele foi
    -- entregue depois da falha, o telefone sai da quarentena
    ultimo_hsm as (
        select
            contato.contato_telefone as telefone,
            coalesce(
                indicador_falha and falha_codigo in ($quarentena_codigos), false
            ) as falha_quarentena_indicador,
            coalesce(falha_datahora, envio_datahora) as hsm_datahora
        from `rj-crm-registry.rmi_conversas.chatbot`
        where
            $incluir_quarentena
            and data_particao >= date_sub(
                current_date('America/Sao_Paulo'), interval $quarentena_dias day
            )
            and fonte = 'HSM'
            and (indicador_enviada or indicador_falha)
            and contato.contato_telefone is not null
        qualify
            row_number() over (
                partition by contato.contato_telefone
                order by coalesce(falha_datahora, envio_datahora) desc
            )
            = 1
    ),

    quarentena as (
        select
            telefone,
            cast(null as string) as cpf,
            'quarentena' as motivo,
            timestamp(hsm_datahora, 'America/Sao_Paulo') as bloqueio_datahora
        from ultimo_hsm
        where falha_quarentena_indicador
    ),

    bloqueios as (
        select *
        from optout
        union all
        select *
        from nao_pertence
        union all
        select *
        from quarentena
    )

select
    b.telefone,
    b.cpf,
    b.motivo,
    b.bloqueio_datahora,
    t.telefone is not null as telefone_teste_indicador
from bloqueios as b
left join telefones_teste as t on t.telefone = b.telefone
