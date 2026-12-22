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
    v.cpf,
    v.data,
    v.journey_key,
    `rj-crm-registry.udf.VALIDATE_AND_FORMAT_PHONE`(v.telefone) as telefone,
    `rj-crm-registry.udf.FORMAT_NAME`(v.nome, true) as nome,
    `rj-crm-registry.udf.FORMAT_NAME`(v.nome, false) as nome_completo,
    v.turno,
    v.parada_a,
    v.parada_b,
    v.parada_c,
    v.parada_d,
    v.link_imagem,
    v.local_embarque
from `rj-smtr.mit_ipea_project.view_journey_image` as v
left join ja_disparados as d using (journey_key)
where v.data = current_date("America/Sao_Paulo") and d.journey_key is null
