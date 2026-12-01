-- Persiste protocolo_documento_sei em processos já cadastrados sem alterar predições.
UPDATE $tabela_processos
SET protocolo_documento_sei = COALESCE(NULLIF(btrim(%s), ''), protocolo_documento_sei)
WHERE (protocolo_documento_sei IS NULL OR btrim(protocolo_documento_sei) = '')
  AND (
    (%s::uuid IS NOT NULL AND processo_id = %s::uuid)
    OR (%s IS NOT NULL AND id_procedimento_sei = %s)
    OR (%s IS NOT NULL AND numero_processo_sei = %s)
  );
