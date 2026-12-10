with  rmi_telefones AS ( -- Responsáveis no RMI
    SELECT
        nome,
        cpf,
        telefone.principal.ddi,
        telefone.principal.ddd,
        telefone.principal.valor,
        `rj-crm-registry`.udf.VALIDATE_AND_FORMAT_PHONE(
              CONCAT(
                  IFNULL(telefone.principal.ddi, '55'), 
                IFNULL(telefone.principal.ddd, '21'), 
                telefone.principal.valor)
        ) AS telefone_formatado,
        telefone.principal.estrategia_envio
    FROM `rj-rmi.rmi_dados_mestres.pessoa_fisica`
    WHERE menor_idade IS FALSE
        AND obito.indicador IS FALSE
        AND telefone.principal.tipo = 'CELULAR'
        AND telefone.principal.estrategia_envio IN ('ENVIAR', 'TESTAR')
    ),
    base as ( -- Recorte de toda a populaçao do RMI de crianças
        select
            p.nome,
            p.cpf,
            p.assistencia_social.cadunico.id_membro_familia,
            p.nascimento.data as nascimento_data,
            DATE_DIFF(current_date(),p.nascimento.data,YEAR) as idade,
            p.mae.cpf as cpf_mae,
            p.documentos,
            date_add(p.nascimento.data, interval 6 year) as fim_infancia,
            CASE 
                WHEN telefone.principal.estrategia_envio IN ('ENVIAR', 'TESTAR', 'EVITAR') 
                THEN `rj-crm-registry`.udf.VALIDATE_AND_FORMAT_PHONE(
                      CONCAT(
                          IFNULL(p.telefone.principal.ddi, '55'), 
                        IFNULL(p.telefone.principal.ddd, '21'), 
                        p.telefone.principal.valor)
                    )
                ELSE null
            END AS telefone_formatado_alvo
        from `rj-rmi.rmi_dados_mestres.pessoa_fisica` p
        where obito.indicador IS FALSE
        and current_date() < date_add(p.nascimento.data, interval 6 year)
    ),
    cns_to_cpf as ( -- De para do RMI para enriquecimento da base de vacinas
        select distinct cns,cpf 
        from base, unnest(base.documentos.cns) as cns
    ),
    regra_vacina_penta_3a_dose as ( -- Recorte de todos os eventos de 3a dose de vacina
        select 
            if(paciente_cpf is null, cns_to_cpf.cpf,paciente_cpf) as cpf, 
            paciente_cns as cns, 
            vacina_aplicacao_data,
            vacina_nome, 
            vacina_dose , 
            vacina_registro_tipo,
            'Vacina - Pentavalente - D3' as tipo_evento
        from `rj-sms.registro_vacinal.vacinacao`
        left join cns_to_cpf 
            on cns_to_cpf.cns = paciente_cns
        where (
              vacina_nome in ('vacina hexa (dtpa/hepb/vip/hib)',
            'vacina penta (dtp/hepb/hib)',
            'vacina penta acelular (dtpa/vip/hib)')
        and vacina_dose = '3ª Dose'
        and COALESCE(vacina_registro_tipo, '') != 'Não aplicada' 

        )
    ),
    protocolo_status as ( -- Aplicação do protocolo vacinal
        select
            b.cpf,
            countif(ev.tipo_evento = 'Vacina - Pentavalente - D3')
            >= 1 as ok_vacina_d3_infancia,

            case
                -- Crianças com menos de 7 meses ainda estão no prazo de vacinação
                when current_date() < date_add(b.nascimento_data, interval 7 MONTH)
                then 'regular'

                -- Após 1 ano, se há registro da D3 em qualquer momento da infância, a
                -- criança é considerada regular
                when countif(ev.tipo_evento = 'Vacina - Pentavalente - D3') >= 1
                then 'regular'

                else 'irregular'
            end as status

        from base b
        left join
            regra_vacina_penta_3a_dose ev
            on ev.cpf = b.cpf
            and date(ev.vacina_aplicacao_data) between b.nascimento_data and b.fim_infancia

        group by b.cpf, b.nascimento_data
    ),

    final as (
          select
            base.nome as nome_crianca,
            idade,
            MD5(base.cpf) as cpf,
            id_membro_familia,
            base.cpf_mae as cpf_mae,
            rmi_telefones.nome as nome_do_responsavel,
            COALESCE(rmi_telefones.telefone_formatado,base.telefone_formatado_alvo) as telefone,
            COUNT(*) OVER (PARTITION BY COALESCE(rmi_telefones.telefone_formatado,base.telefone_formatado_alvo)) AS qtd_ocorrencias_telefone,
            'SMS' as protocolo_secretaria,
            ps.status as status,
            'sms_vacinacao_pentavalente' as protocolo_id,
            'Criança com 3ª dose da vacina pentavalente no 1 ano' as protocolo_descricao,
        from base
        left join protocolo_status ps using (cpf)
        left join rmi_telefones on rmi_telefones.cpf = base.cpf_mae
        where ps.status = 'irregular'
        
    )

select *
from final
where telefone is not null
and nome_crianca is not null and cpf is not null
and qtd_ocorrencias_telefone<11