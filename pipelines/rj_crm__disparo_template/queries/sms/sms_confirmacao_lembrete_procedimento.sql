with
  parametros as (
    select current_date('America/Sao_Paulo') as hoje
  ),

  rmi as (
    -- Telefone principal do RMI, só para quem passa nos filtros obrigatórios
    select
      cpf,
      `rj-crm-registry.udf.VALIDATE_AND_FORMAT_PHONE`(concat(
        ifnull(pf.telefone.principal.ddi, '55'),
        pf.telefone.principal.ddd,
        pf.telefone.principal.valor
      )) as telefone_rmi
    from `rj-rmi.rmi_dados_mestres.pessoa_fisica` pf
    where pf.menor_idade is false
      and pf.obito.indicador is false
      and pf.telefone.principal.estrategia_envio in ('ENVIAR', 'TESTAR')
      and pf.telefone.principal.ddd is not null
  ),

  agendamentos_base as (
    -- Agendamentos dos próximos 60 dias; a CTE etapas decide quem recebe hoje
    select
      a.id_solicitacao,
      a.cns_paciente,
      a.procedimento_whatsapp,
      a.data_agendamento,
      a.hora_agendamento,
      a.data_autorizacao,
      a.data_hora_agendamento,
      a.cnes_unidade,
      a.local,
      a.endereco,
      a.id_agendamento,
      date_diff(a.data_agendamento, p.hoje, day) as dias_para_atendimento
    from `rj-sms.projeto_whatsapp.agendamentos_sisreg_v2` as a
    cross join parametros as p
    where a.cnes_unidade in (
        '2970643', '2970619', '2970627',
        '2280299', '2270242', '2270714', '6023983', '2277328', '2280183', '2270250',
        '2288346', '6873960', '9079939', '2291274', '4325508', '8205590', '5440203',
        '7027397', '2269953', '2277298', '2708426', '9057706', '4030990', '6028233',
        '6023975', '2277301'
      )
      and a.enviar_whatsapp
      and a.data_agendamento between date_add(p.hoje, interval 1 day)
        and date_add(p.hoje, interval 60 day)
    qualify row_number() over (
      partition by a.id_agendamento
      order by a.data_autorizacao desc, a.data_hora_agendamento desc
    ) = 1
  ),

  etapas as (
    -- Régua: confirmação aos 60 dias, segunda confirmação aos 30 e lembrete aos 7.
    -- Recém-autorizado (autorizado ontem; a query roda todo dia) recebe a mensagem já, mas só se
    -- sobrarem 7 dias ou mais até a próxima notificação da régua (aos 30 dias se faltam mais de 30,
    -- senão aos 7 dias). Com menos folga ele espera a notificação normal, para não receber
    -- mensagens em dias seguidos (ex.: 8 e 7 dias antes).
    select
      a.*,
      case
        when a.data_autorizacao = date_sub(p.hoje, interval 1 day)
          and a.dias_para_atendimento between 1 and 7 then 'LEMBRETE'
        when a.data_autorizacao = date_sub(p.hoje, interval 1 day)
          and (
            a.dias_para_atendimento between 14 and 30
            or a.dias_para_atendimento between 37 and 59
          ) then 'PRIMEIRA_CONFIRMACAO'
        when a.dias_para_atendimento = 60 then 'PRIMEIRA_CONFIRMACAO'
        when a.dias_para_atendimento = 30 then 'SEGUNDA_CONFIRMACAO'
        when a.dias_para_atendimento = 7 then 'LEMBRETE'
      end as etapa_regua
    from agendamentos_base as a
    cross join parametros as p
  ),

  paciente_por_cns as (
    select
      trim(cast(cns as string)) as cns,
      lpad(regexp_replace(cast(h.cpf as string), r'\D', ''), 11, '0') as cpf,
      h.dados.obito_indicador as obito_indicador,
      nullif(trim(h.dados.nome_social), '') as nome_social
    from `rj-sms.saude_historico_clinico.paciente` as h
    cross join unnest(h.cns) as cns
    where h.cpf is not null
    qualify row_number() over (
      partition by trim(cast(cns as string))
      order by h.metadados.processed_at desc
    ) = 1
  ),

  paciente_sisreg as (
    -- Nome e nascimento do paciente no SISREG (um registro por CNS)
    select
      trim(cast(p.cns as string)) as cns,
      p.nome as nome_sisreg,
      p.nascimento_data
    from `rj-sms.intermediario_regulacao.paciente_sisreg` as p
    qualify row_number() over (
      partition by trim(cast(p.cns as string))
      order by p.nome
    ) = 1
  ),

  pacientes as (
    select
      a.*,
      h.cpf,
      coalesce(h.nome_social, s.nome_sisreg) as nome,
      s.nascimento_data
    from etapas as a
    inner join paciente_por_cns as h
      on trim(a.cns_paciente) = h.cns
    left join paciente_sisreg as s
      on trim(a.cns_paciente) = s.cns
    cross join parametros as p
    where a.etapa_regua is not null
      and coalesce(h.obito_indicador, false) is false
      -- maior de 18 anos; sem data de nascimento o paciente fica de fora
      and date_add(s.nascimento_data, interval 18 year) <= p.hoje
  ),

  cpfs_pacientes as (
    select distinct cpf
    from pacientes
    where cpf is not null
  ),

  telefones_distintos as (
    -- Telefones de saúde do paciente (não invalidados), um por CPF e número
    select
      c.cpf,
      `rj-crm-registry.udf.VALIDATE_AND_FORMAT_PHONE`(tel.telefone_formatado) as telefone,
      safe_cast(tel.data_ultima_atualizacao_cadastral as timestamp) as data_atualizacao
    from `rj-sms.projeto_whatsapp.telefones_validos` as t
    cross join unnest(t.telefones) as tel
    inner join cpfs_pacientes as c
      on c.cpf = lpad(trim(t.cpf), 11, '0')
    where tel.telefone_formatado is not null
      and tel.status.flag_numero_invalidado is false
    qualify row_number() over (
      partition by c.cpf, tel.telefone_formatado
      order by safe_cast(tel.data_ultima_atualizacao_cadastral as timestamp) desc
    ) = 1
  ),

  telefone_saude as (
    -- Telefone de saúde mais recente por CPF (telefone asc desempata datas iguais,
    -- para a escolha ser a mesma em toda execução)
    select
      cpf,
      telefone as telefone_saude
    from telefones_distintos
    where telefone is not null
    qualify row_number() over (
      partition by cpf
      order by data_atualizacao desc, telefone asc
    ) = 1
  ),

  saude as (
    select
      cpf,
      nome as nome_sobrenome,
      -- Nome do procedimento para o paciente (de-para da SMS, não expõe o diagnóstico)
      procedimento_whatsapp as tipo_atendimento,
      format_date('%d/%m/%Y', data_agendamento) as data,
      format_time('%H:%M', hora_agendamento) as horario,
      concat(local, " - ", endereco) as unidade,
      id_agendamento,
      id_solicitacao,
      concat(
        case
          -- Locais femininos ("na"): qualquer nome com Clínica/Policlínica (palavra inteira) + nomes que COMEÇAM com
          -- Maternidade, UPA, Santa Casa, Fiocruz, etc. Os demais (Hospital, Centro, Instituto, Capsi, Deamb, PADI...) ficam "no".
          -- Nomes de local sem palavra feminina conhecida caem em "no" por padrão — revisar ao surgir novo local.
          when regexp_contains(
            local,
            r'(?i)\b(poli)?cl[ií]nica\b|^(maternidade|mater|upa|santa casa|coordenadoria|coord|fiocruz|acao crista|afip|amic|apae|asav|eurj|famad|agora tem|life imagem|pro matre|ufrj faculdade|clin e cir)\b'
          ) then 'na '
          else 'no '
        end,
        local
      ) as no_equipamento,
      -- Lembrete: dias até o atendimento. Confirmações: dias até a próxima notificação da régua
      -- (aos 30 dias se faltam mais de 30, senão aos 7 dias).
      case
        when etapa_regua = 'LEMBRETE' then
          concat(dias_para_atendimento, if(dias_para_atendimento = 1, ' dia.', ' dias.'))
        else
          concat(
            if(dias_para_atendimento > 30, dias_para_atendimento - 30, dias_para_atendimento - 7),
            if(
              if(dias_para_atendimento > 30, dias_para_atendimento - 30, dias_para_atendimento - 7) = 1,
              ' dia',
              ' dias'
            ),
            ' pra confirmar novamente sua presença.'
          )
      end as janela_confirmacao,
      dias_para_atendimento
    from pacientes as p
  )

select
  s.cpf,
  -- Prioridade: telefone de saúde, RMI
  coalesce(t.telefone_saude, rmi.telefone_rmi) as telefone,
  `rj-crm-registry.udf.FORMAT_NAME`(s.nome_sobrenome, TRUE) as nome_sobrenome,
  s.tipo_atendimento as tipo_atendimento,
  cast(s.data as string) as data,
  cast(s.horario as string) as horario,
  s.unidade as unidade,
  s.id_agendamento,
  s.id_solicitacao,
  s.no_equipamento,
  s.janela_confirmacao,
  s.dias_para_atendimento
from saude as s
left join telefone_saude as t
  on t.cpf = s.cpf
left join rmi
  on rmi.cpf = s.cpf
where coalesce(t.telefone_saude, rmi.telefone_rmi) is not null
  and s.nome_sobrenome is not null
