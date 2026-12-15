-- Tutores (CPF + celular) de animais microchipados que moram perto do ponto de referência.
-- "Perto" = endereço do SisBicho (centroide do CEP) OU endereço do RMI dentro do raio.
-- Localização RMI: lat/lon validado (bairro oficial até 500 m, ou centroide do CEP até 3 km);
--                  se reprovado ou ausente, usa o centroide do CEP.
-- Filtros RMI iguais aos da pgm_divida_ativa_cobranca, restritos a ENVIAR/TESTAR.
with
    -- ===================== PARÂMETROS =====================
    parametros as (
        select
            4000 as raio_metros,
            500 as tolerancia_bairro_metros,  -- lat/lon até X m do polígono do bairro informado
            3000 as tolerancia_cep_metros  -- lat/lon até X m do centroide do CEP informado
    ),

    praca as (
        select
            st_geogpoint(
                -- -43.4508184035931, -23.016013775645895  -- Praça Augusto Ruschi - Recreio dos Bandeirantes
                -43.34637299999999, -22.945381899694816 -- Supermercado Rede Economia Estrada do Gabinal, nº 433 - Freguesia
            ) as geo_praca
            
    ),

    -- ===================== TUTORES DA TABELA PET =====================
    tutores_pet as (
        select
            p.cpf,
            count(distinct pet.id_animal) as qtd_animais_microchipados,
            string_agg(distinct pet.animal_nome, ', ') as animais_nomes
        from `rj-rmi.rmi_dados_mestres.pet` as p, unnest(p.pet) as pet
        where pet.microchip_numero is not null and trim(pet.microchip_numero) != ''
        and pet.especie_nome in ("CANINA", "FELINA")
        group by p.cpf
    ),

    -- ===================== REFERÊNCIAS GEOGRÁFICAS =====================
    -- Centroide do CEP
    geo_cep as (
        select
            regexp_replace(cep, r'\D', '') as cep,
            st_geogpoint(avg(longitude), avg(latitude)) as geo
        from `rj-iplanrio.brutos_dados_mestres.numero_porta`
        where latitude is not null and longitude is not null
        group by 1
    ),

    -- Polígono do bairro oficial, com nome normalizado (sem acento, maiúsculo,
    -- sem "IMPERIAL DE " e sem sufixo entre parênteses, ex.: Freguesia (Ilha))
    geo_bairro as (
        select chave_bairro, st_union_agg(geometry) as geo
        from
            (
                select
                    regexp_replace(
                        replace(
                            upper(regexp_replace(normalize(trim(nome), nfd), r'\pM', '')),
                            'IMPERIAL DE ',
                            ''
                        ),
                        r' \(.*\)$',
                        ''
                    ) as chave_bairro,
                    geometry
                from `rj-iplanrio.brutos_dados_mestres.bairro`
            )
        group by 1
    ),

    -- ===================== RMI: CELULARES VÁLIDOS =====================
    -- mesmos filtros da pgm_divida_ativa_cobranca (celulares_validos), só ENVIAR/TESTAR,
    -- e apenas CPFs que existem na tabela pet
    rmi_validos as (
        select
            pf.cpf,
            coalesce(if(pf.nome_social = '', null, pf.nome_social), pf.nome) as nome,
            `rj-crm-registry.udf.VALIDATE_AND_FORMAT_PHONE`(
                concat(
                    ifnull(pf.telefone.principal.ddi, '55'),
                    pf.telefone.principal.ddd,
                    pf.telefone.principal.valor
                )
            ) as celular_disparo,
            st_geogpoint(
                safe_cast(pf.endereco.principal.longitude as float64),
                safe_cast(pf.endereco.principal.latitude as float64)
            ) as geo_latlon,
            upper(
                regexp_replace(normalize(trim(pf.endereco.principal.bairro), nfd), r'\pM', '')
            ) as chave_bairro,
            lpad(regexp_replace(pf.endereco.principal.cep, r'\D', ''), 8, '0') as cep_norm,
            pf.endereco.principal.logradouro as rmi_logradouro,
            pf.endereco.principal.numero as rmi_numero,
            pf.endereco.principal.bairro as rmi_bairro,
            pf.endereco.principal.cep as rmi_cep
        from `rj-rmi.rmi_dados_mestres.pessoa_fisica` as pf
        inner join tutores_pet as tp on tp.cpf = pf.cpf
        where
            pf.telefone.principal.estrategia_envio in ('ENVIAR', 'TESTAR')
            and pf.menor_idade is false
            and pf.obito.indicador is false
    ),

    -- ===================== RMI: VALIDAÇÃO DO LAT/LON =====================
    rmi_validacao as (
        select
            rv.*,
            gc.geo as geo_cep_rmi,
            round(st_distance(rv.geo_latlon, gb.geo)) as distancia_latlon_bairro_metros,
            round(st_distance(rv.geo_latlon, gc.geo)) as distancia_latlon_cep_metros,
            case
                when rv.geo_latlon is null
                then null
                when gb.geo is not null
                then
                    if(
                        st_dwithin(rv.geo_latlon, gb.geo, pa.tolerancia_bairro_metros),
                        'BAIRRO',
                        'REPROVADO'
                    )
                when gc.geo is not null
                then
                    if(
                        st_dwithin(rv.geo_latlon, gc.geo, pa.tolerancia_cep_metros),
                        'CEP',
                        'REPROVADO'
                    )
                else 'SEM_VALIDACAO'
            end as validacao_latlon
        from rmi_validos as rv
        left join geo_bairro as gb on gb.chave_bairro = rv.chave_bairro
        left join geo_cep as gc on gc.cep = rv.cep_norm
        cross join parametros as pa
    ),

    rmi_geo as (
        select
            *,
            -- lat/lon aprovado (ou sem como validar) > centroide do CEP
            if(
                validacao_latlon in ('BAIRRO', 'CEP', 'SEM_VALIDACAO'), geo_latlon, geo_cep_rmi
            ) as geo_rmi,
            case
                when validacao_latlon in ('BAIRRO', 'CEP', 'SEM_VALIDACAO')
                then 'LATLON'
                when geo_cep_rmi is not null
                then 'CEP'
            end as precisao_rmi
        from rmi_validacao
    ),

    -- ===================== SISBICHO: CENTROIDE DO CEP =====================
    -- um CPF pode ter mais de um id_proprietario no SisBicho; fica o endereço mais próximo
    sisbicho_geo as (
        select
            pr.cpf_numero as cpf,
            array_agg(
                struct(
                    pr.logradouro_nome as logradouro,
                    pr.numero_porta as numero,
                    pr.bairro_nome as bairro,
                    pr.cep_numero as cep,
                    gc.geo as geo
                )
                order by st_distance(gc.geo, pc_ref.geo_praca)
                limit 1
            )[offset(0)] as end_sisbicho
        from `rj-iplanrio.brutos_sisbicho.proprietario` as pr
        inner join rmi_validos as rv on rv.cpf = pr.cpf_numero
        inner join
            geo_cep as gc on gc.cep = lpad(regexp_replace(pr.cep_numero, r'\D', ''), 8, '0')
        cross join praca as pc_ref
        group by pr.cpf_numero
    ),

    -- ===================== DISTÂNCIAS =====================
    distancias as (
        select
            rg.*,
            sg.end_sisbicho,
            round(st_distance(sg.end_sisbicho.geo, pr.geo_praca)) as distancia_sisbicho_metros,
            round(st_distance(rg.geo_rmi, pr.geo_praca)) as distancia_rmi_metros,
            pa.raio_metros
        from rmi_geo as rg
        left join sisbicho_geo as sg on sg.cpf = rg.cpf
        cross join praca as pr
        cross join parametros as pa
    )

-- ===================== RESULTADO: 1 LINHA POR CPF =====================
select
    d.cpf,
    d.celular_disparo as telefone,
    INITCAP(
            IF(
                ARRAY_LENGTH(SPLIT(d.nome, ' ')) > 1,
                CONCAT(
                    SPLIT(d.nome, ' ')[SAFE_OFFSET(0)], ' ',
                    SPLIT(d.nome, ' ')[SAFE_OFFSET(ARRAY_LENGTH(SPLIT(d.nome, ' ')) - 1)]
                ),
                d.nome
            )
        ) AS nome_sobrenome,
    'Programa Animal Cidadão' as projeto,
    'vacinação antirrábica e microchipagem pra cães e gatos' as descricao,
    '12/12 (sab)' as data,
    '09h às 12h' as horario,
    'Supermercado Rede Economia Estrada do Gabinal, nº 433 - Freguesia' as local,
    -- tp.qtd_animais_microchipados,
    -- tp.animais_nomes,
    -- case
    --     when d.distancia_sisbicho_metros <= d.raio_metros
    --         and d.distancia_rmi_metros <= d.raio_metros
    --     then 'AMBOS'
    --     when d.distancia_sisbicho_metros <= d.raio_metros
    --     then 'SISBICHO'
    --     else 'RMI'
    -- end as origem_localizacao,
    -- d.distancia_sisbicho_metros,
    -- d.distancia_rmi_metros,
    -- d.precisao_rmi,
    -- d.validacao_latlon,
    -- d.distancia_latlon_bairro_metros,
    -- d.distancia_latlon_cep_metros,
    -- d.end_sisbicho.logradouro as sisbicho_logradouro,
    -- d.end_sisbicho.numero as sisbicho_numero,
    -- d.end_sisbicho.bairro as sisbicho_bairro,
    -- d.end_sisbicho.cep as sisbicho_cep,
    -- d.rmi_logradouro,
    -- d.rmi_numero,
    -- d.rmi_bairro,
    -- d.rmi_cep
from distancias as d
inner join tutores_pet as tp on tp.cpf = d.cpf
where
    d.celular_disparo is not null
    and (
        d.distancia_sisbicho_metros <= d.raio_metros
        or d.distancia_rmi_metros <= d.raio_metros
    )
-- order by rmi_bairro
-- least(
--     coalesce(d.distancia_sisbicho_metros, 1e12),
--     coalesce(d.distancia_rmi_metros, 1e12)
-- )
