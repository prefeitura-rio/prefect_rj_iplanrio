with
    -- journey_key que já receberam a pesquisa de desembarque
    ja_disparados as (
        select distinct
            coalesce(
                json_value(hsm_variaveis_json, '$.journey_key'),
                -- `data` com NaN não vira JSON: tenta direto no texto
                regexp_extract(data, r'"journey_key"\s*:\s*"([^"]+)"')
            ) as journey_key
        from `rj-crm-registry.brutos_salesforce.disparos_efetuados`
        where
            date(disparo_datahora) >= date_sub(current_date(), interval 7 day)
            and starts_with(lower(campanha_nome), 'smtr_pesquisa_desembarque_')
    )

select
    v.data,
    v.journey_key,
    `rj-crm-registry.udf.VALIDATE_AND_FORMAT_PHONE`(v.telefone) as telefone,
    `rj-crm-registry.udf.FORMAT_NAME`(v.nome, false) as nome_do_cidadao,
    v.turno as turno_do_embarque,
    v.parada_a,
    v.parada_b,
    v.parada_c,
    v.parada_d,
    v.link_imagem as url_da_imagem,
    v.local_embarque as local_de_embarque,
    null as local_de_desembarque
from `rj-smtr.mit_ipea_project.view_journey_image` as v
left join ja_disparados as d using (journey_key)
where v.data = current_date("America/Sao_Paulo") and d.journey_key is null
