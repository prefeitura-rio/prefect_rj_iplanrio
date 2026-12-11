SELECT usuario_sei
FROM $tabela_papeis
WHERE papel = 'JARISTA'
  AND ativo = TRUE
ORDER BY usuario_sei;
