with
  parametros as (
    select
      current_date('America/Sao_Paulo') as hoje,
      date_sub(current_date('America/Sao_Paulo'), interval 1 day) as ontem
  ),

  rmi as (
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

  unidades_cadastro as (
    select
      lpad(cast(id_cnes as string), 7, '0') as cnes,
      nome_acentuado as nome,
      esfera = 'MUNICIPAL - PÚBLICO' as sms
    from `rj-sms.projeto_whatsapp.estabelecimento`
    qualify row_number() over (
      partition by lpad(cast(id_cnes as string), 7, '0')
      order by ativa desc
    ) = 1
  ),

  de_para_procedimentos as (
    select
      upper(trim(regexp_replace(regexp_replace(normalize(procedimento_original, nfd), r'\pM', ''), r'\s+', ' '))) as chave,
      enviar_whatsapp
    from `rj-sms.projeto_whatsapp.whatsapp_de_para_procedimentos`
  ),

  marcacoes_ontem as (
    select m.*
    from `rj-sms.intermediario_regulacao.marcacao_sisreg` as m
    cross join parametros as p
    where date(m.marcacao.datahora) = p.ontem
    qualify row_number() over (
      partition by m.marcacao.id
      order by m._extracted_at desc
    ) = 1
  ),

  atendimentos_realizados as (
    select
      m.solicitacao.id as id_solicitacao,
      m.marcacao.id as id_marcacao,
      concat(m.solicitacao.id, m.marcacao.id) as id_agendamento,
      trim(m.paciente_cns) as cns_paciente,
      lpad(regexp_replace(m.paciente_cpf, r'\D', ''), 11, '0') as cpf_sisreg,
      m.marcacao.datahora as data_hora_atendimento,
      lpad(m.execucao.unidade_id_cnes, 7, '0') as cnes_unidade,
      regexp_replace(
        regexp_replace(
          regexp_replace(
            regexp_replace(
              coalesce(
                u.nome,
                regexp_replace(
                  regexp_replace(upper(trim(m.execucao.unidade_nome)), r'^(SMS|SES RJ|MS)\s+', ''),
                  r'\s+AP\s*\d+$', ''
                )
              ),
              r'^CF\s', 'CLÍNICA DA FAMÍLIA '
            ),
            r'^CMS\s', 'CENTRO MUNICIPAL DE SAÚDE '
          ),
          r'^CMR\s', 'CENTRO MUNICIPAL DE REABILITAÇÃO '
        ),
        r'^CSE\s', 'CENTRO DE SAÚDE ESCOLA '
      ) as nome_unidade
    from marcacoes_ontem as m
    left join unidades_cadastro as u
      on u.cnes = lpad(m.execucao.unidade_id_cnes, 7, '0')
    left join de_para_procedimentos as dp
      on dp.chave = upper(trim(regexp_replace(regexp_replace(normalize(m.procedimento.descricao, nfd), r'\pM', ''), r'\s+', ' ')))
    where m.marcacao.flag_executada = 'sim'
      and coalesce(m.marcacao.flag_falta_registrada, 'nao') != 'sim'
      and m.cancelamento.datahora is null
      and (
        starts_with(m.procedimento.sigtap_id, '02')
        or regexp_contains(upper(m.procedimento.descricao), r'CONSULTA')
      )
      and coalesce(dp.enviar_whatsapp, true)
      and coalesce(u.sms, starts_with(upper(trim(m.execucao.unidade_nome)), 'SMS '), false)
  ),

  unidades_formatadas as (
    select
      e.*,
      (
        select string_agg(
          case
            when o > 0 and upper(w) in ('DE','DA','DO','DOS','DAS','E','POR') then lower(w)
            when upper(w) in ('RJ','UFRJ','UERJ','IPPMG','INCA','II','III','IV','IASERJ','PADI','UPA','24H','CAPS','CAPSI','DEAMB','CER','IFF','INI','IOC','IECAC','IEDE','IPUB','PAM','AME','CEDTEA','CEPOA','IBAP','AFIP','TDN','CADEG','4ID','IJ','S/N') then upper(w)
            else initcap(w)
          end,
          ' ' order by o
        )
        from unnest(split(e.nome_unidade, ' ')) as w with offset as o
        where w != ''
      ) as unidade
    from atendimentos_realizados as e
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
      e.*,
      coalesce(h.cpf, e.cpf_sisreg) as cpf,
      coalesce(h.nome_social, s.nome_sisreg) as nome_paciente
    from unidades_formatadas as e
    left join paciente_por_cns as h
      on h.cns = e.cns_paciente
    left join paciente_sisreg as s
      on s.cns = e.cns_paciente
    cross join parametros as p
    where coalesce(h.cpf, e.cpf_sisreg) is not null
      and coalesce(h.cpf, e.cpf_sisreg) != '00000000000'
      and coalesce(h.obito_indicador, false) is false
      and date_add(s.nascimento_data, interval 18 year) <= p.hoje
      and e.unidade is not null
    qualify row_number() over (
      partition by coalesce(h.cpf, e.cpf_sisreg)
      order by e.data_hora_atendimento desc, e.id_marcacao desc
    ) = 1
  ),

  telefones_distintos as (
    select
      c.cpf,
      `rj-crm-registry.udf.VALIDATE_AND_FORMAT_PHONE`(tel.telefone_formatado) as telefone,
      safe_cast(tel.data_ultima_atualizacao_cadastral as timestamp) as data_atualizacao
    from `rj-sms.projeto_whatsapp.telefones_validos` as t
    cross join unnest(t.telefones) as tel
    inner join pacientes as c
      on c.cpf = lpad(trim(t.cpf), 11, '0')
    where tel.telefone_formatado is not null
      and tel.status.flag_numero_invalidado is false
    qualify row_number() over (
      partition by c.cpf, tel.telefone_formatado
      order by safe_cast(tel.data_ultima_atualizacao_cadastral as timestamp) desc
    ) = 1
  ),

  telefone_saude as (
    select
      cpf,
      telefone as telefone_saude
    from telefones_distintos
    where telefone is not null
    qualify row_number() over (
      partition by cpf
      order by data_atualizacao desc, telefone asc
    ) = 1
  )

select
  p.cpf,
  coalesce(t.telefone_saude, rmi.telefone_rmi) as telefone,
  `rj-crm-registry.udf.FORMAT_NAME`(p.nome_paciente, TRUE) as nome,
  p.unidade,
  concat(
    case
      when regexp_contains(
        p.unidade,
        r'(?i)\b(poli)?cl[ií]nica\b|^(maternidade|mater|upa|santa casa|coordenadoria|coord|fiocruz|acao crista|afip|amic|apae|asav|eurj|famad|agora tem|life imagem|pro matre|ufrj faculdade|clin e cir)\b'
      ) then 'na '
      else 'no '
    end,
    p.unidade
  ) as no_equipamento,
  format_date('%d/%m/%Y', date(p.data_hora_atendimento)) as data_atendimento,
  p.id_agendamento,
  p.id_solicitacao,
  p.id_marcacao,
  p.cnes_unidade
from pacientes as p
left join telefone_saude as t
  on t.cpf = p.cpf
left join rmi
  on rmi.cpf = p.cpf
where coalesce(t.telefone_saude, rmi.telefone_rmi) is not null
  and p.nome_paciente is not null
