SELECT
    ev.processo_id::text AS processo_id,
    ev.tipo,
    ev.usuario_sei,
    ev.detalhes,
    ev.criado_em
FROM $tabela_eventos ev
WHERE ev.processo_id = ANY(%s::uuid[])
  AND ev.tipo IN ('DISTRIBUIDO', 'REDISTRIBUIDO', 'HOMOLOGADO', 'REVISOU')
ORDER BY ev.processo_id, ev.criado_em DESC, ev.evento_id DESC;
