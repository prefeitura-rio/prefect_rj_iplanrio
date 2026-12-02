-- TESTE - SMS - Confirmação / lembrete de procedimento (Supercentro)
-- Pega 1 linha de cada janela (dias_para_atendimento = 7, 30 e 60; menor id_agendamento) da query de produção
-- (sms_confirmacao_lembrete_procedimento.sql) e troca cpf, telefone e nome pelos contatos de teste.
-- Os demais campos (procedimento, data, horário, unidade, ids) são dos agendamentos reais.
WITH
  producao AS (
  select
  cpf,
  `rj-crm-registry.udf.VALIDATE_AND_FORMAT_PHONE`(telefone) as telefone,
  nome as nome_sobrenome,
  procedimento as tipo_atendimento,
  data,
  hora as horario,
  concat(local, " - ", endereco) as unidade,
  id_agendamento,
  id_solicitacao,
  dias_para_atendimento,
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
    end as janela_confirmacao,
    row_number() over (partition by cpf, id_agendamento order by dias_para_atendimento) as ranking
from `rj-sms.projeto_whatsapp.disparo_whatsapp_supercentro_20261130`
where
  cpf is not null
  and `rj-crm-registry.udf.VALIDATE_AND_FORMAT_PHONE`(telefone) is not null
  and dias_para_atendimento in (7, 30, 60)
  ),

  primeiras_linhas AS (
    SELECT
      * EXCEPT (telefone, dias_para_atendimento),
      CASE dias_para_atendimento
        WHEN 7 THEN 1
        WHEN 30 THEN 2
        WHEN 60 THEN 3
      END AS linha
    FROM producao
    QUALIFY ROW_NUMBER() OVER (PARTITION BY dias_para_atendimento ORDER BY id_agendamento) = 1
  ),

  contatos_teste AS (
    SELECT * FROM UNNEST([
      STRUCT(1 AS linha, '5511984677798' AS telefone, '00000000350' AS cpf, 'patricia' AS nome),
      STRUCT(2 AS linha, '5521980375732' AS telefone, '00000000349' AS cpf, 'rodolpho' AS nome),
      STRUCT(3 AS linha, '5521989190512' AS telefone, '00000000032' AS cpf, 'maria salesforce' AS nome)
    ])
  )

SELECT
  t.cpf,
  t.telefone,
  `rj-crm-registry.udf.FORMAT_NAME`(t.nome, TRUE) AS nome_sobrenome,
  p.tipo_atendimento,
  p.data,
  p.horario,
  p.unidade,
  p.id_agendamento,
  p.id_solicitacao,
  p.no_equipamento,
  p.janela_confirmacao
FROM primeiras_linhas AS p
INNER JOIN contatos_teste AS t
  ON t.linha = p.linha
