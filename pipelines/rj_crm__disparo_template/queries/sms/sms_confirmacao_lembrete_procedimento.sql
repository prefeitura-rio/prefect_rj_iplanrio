with rmi as (
  -- Telefone principal do RMI, só para quem passa nos filtros obrigatórios
  select
    pf.cpf,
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

base as (
  -- A coluna dias_para_atendimento da tabela é fixa (calculada no dia em que ela foi criada).
  -- Recalcula em relação à data de execução: dias entre hoje e a data do agendamento.
  select
    * except (dias_para_atendimento),
    date_diff(
      coalesce(
        safe_cast(data as date),
        safe.parse_date('%d/%m/%Y', cast(data as string))
      ),
      current_date('America/Sao_Paulo'),
      day
    ) as dias_para_atendimento
  from `rj-sms.projeto_whatsapp.disparo_whatsapp_supercentro_20261130`
),

saude as (
  -- Dados de saúde: agendamentos com telefone da base
  select
    lpad(regexp_replace(trim(cast(cpf as string)), r'\D', ''), 11, '0') as cpf,
    `rj-crm-registry.udf.VALIDATE_AND_FORMAT_PHONE`(telefone) as telefone_saude,
    nome as nome_sobrenome,
    procedimento as tipo_atendimento,
    data,
    hora as horario,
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
    case
      when dias_para_atendimento = 7 then '7 dias'
      when dias_para_atendimento = 30 then '23 dias pra confirmar novamente sua presença.'
      when dias_para_atendimento = 60 then '30 dias pra confirmar novamente sua presença.'
    end as janela_confirmacao
  from base
  where
    cpf is not null
    and dias_para_atendimento in (7, 30, 60)
)

select
  s.cpf,
  -- Prioridade: telefone da base de saúde, RMI
  coalesce(s.telefone_saude, rmi.telefone_rmi) as telefone,
  s.nome_sobrenome,
  s.tipo_atendimento,
  s.data,
  s.horario,
  s.unidade,
  s.id_agendamento,
  s.id_solicitacao,
  s.no_equipamento,
  s.janela_confirmacao
from saude s
left join rmi
  on rmi.cpf = s.cpf
where coalesce(s.telefone_saude, rmi.telefone_rmi) is not null
