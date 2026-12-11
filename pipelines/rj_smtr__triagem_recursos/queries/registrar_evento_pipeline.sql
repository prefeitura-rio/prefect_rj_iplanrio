INSERT INTO $tabela_eventos (
    processo_id,
    usuario_sei,
    tipo,
    detalhes
)
VALUES (%s, %s, %s, %s::jsonb)
RETURNING evento_id::text, criado_em;
