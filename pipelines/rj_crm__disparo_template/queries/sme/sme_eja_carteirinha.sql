-- Público da EJA para o aviso sobre a carteirinha digital no pref.rio.
with
    estudantes_rmi as (
        select
            lpad(cast(p.cpf as string), 11, '0') as cpf,
            nullif(trim(p.nome_social), '') as nome_social,
            nullif(trim(p.nome), '') as nome,
            `rj-crm-registry.udf.VALIDATE_AND_FORMAT_PHONE`(
                concat(
                    ifnull(p.telefone.principal.ddi, '55'),
                    ifnull(p.telefone.principal.ddd, '21'),
                    p.telefone.principal.valor
                )
            ) as telefone,
            p.telefone.principal.estrategia_envio as telefone_estrategia_envio
        from `rj-rmi.rmi_dados_mestres.pessoa_fisica` as p
        where
            p.cpf not in ('', '0', '00000000000')
            and p.menor_idade = false
            and p.obito.indicador = false
            and (p.nome_social is not null or p.nome is not null)
            and p.telefone.principal.tipo = 'CELULAR'
            and p.telefone.principal.estrategia_envio in ('ENVIAR', 'TESTAR')
            and not coalesce(p.telefone.principal.indicador_optout, false)
            and not coalesce(p.telefone.principal.indicador_quarentena, false)
    ),
    dados_disparo as (
        select
            r.cpf,
            r.telefone,
            r.telefone_estrategia_envio,
            e.id_cre,
            e.id_inep,
            e.id_escola as escola_id,
            e.id_designacao,
            e.nome as nome_escola,
            t.grupamento,
            t.id_escola as id_escola_turma,
            a.alu_id as id_aluno,
            a.matricula,
            a.nome,
            coalesce(nullif(trim(a.nomesocial), ''), r.nome_social) as nome_social,
            `rj-crm-registry.udf.FORMAT_NAME`(
                coalesce(nullif(trim(a.nomesocial), ''), r.nome_social, nullif(trim(a.nome), ''), r.nome),
                false
            ) as nome_aluno
        from `rj-sme.gestao_escolar.vw_bi_aluno` as a
        inner join estudantes_rmi as r
            on r.cpf = lpad(
                regexp_extract(
                    regexp_replace(trim(cast(a.cpf as string)), r'[.-]', ''), r'^[0-9]{1,11}$'
                ),
                11,
                '0'
            )
        left join `rj-sme.gestao_escolar.turma` as t on a.tur_id = t.id_turma
        left join `rj-sme.educacao_basica.escola` as e on t.id_escola = e.id_escola
        where
            a.situacao = 'Ativo'
            and r.telefone is not null
            and coalesce(r.nome_social, r.nome) is not null
            and a.grupamento in ('EJA I - Bloco 1', 'EJA I - Bloco 2', 'EJA II - Bloco 1', 'EJA II - Bloco 2')
    )
    
SELECT
    cpf,
    -- nome_aluno AS nome_completo,
    REGEXP_REPLACE(TRIM(nome_aluno), r'^(\S+)(?:\s+\S+)*\s+(\S+)$', r'\1 \2') AS nome_sobrenome,
    telefone,
    grupamento,
    id_aluno
FROM dados_disparo