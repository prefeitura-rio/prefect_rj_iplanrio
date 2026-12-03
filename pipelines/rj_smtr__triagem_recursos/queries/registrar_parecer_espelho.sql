{# Migração 014: grava no espelho o parecer criado pela pipeline. Só mexe nas colunas do parecer:
   responsável, marcador e observado_em continuam com quem os leu. parecer_criado_em guarda a PRIMEIRA vez. #}
INSERT INTO $tabela_caixa_espelho AS e (
    processo_id,
    id_procedimento_sei,
    na_caixa,
    observado_em,
    origem,
    id_documento_parecer,
    protocolo_parecer,
    parecer_criado_em,
    atualizado_em
)
VALUES (%s, %s, TRUE, %s, 'ESCRITA_PIPELINE', %s, %s, %s, CURRENT_TIMESTAMP)
ON CONFLICT (processo_id) DO UPDATE SET
    id_documento_parecer = EXCLUDED.id_documento_parecer,
    protocolo_parecer    = COALESCE(EXCLUDED.protocolo_parecer, e.protocolo_parecer),
    parecer_criado_em    = CASE
                               WHEN e.id_documento_parecer IS DISTINCT FROM EXCLUDED.id_documento_parecer
                                   THEN EXCLUDED.parecer_criado_em
                               ELSE COALESCE(e.parecer_criado_em, EXCLUDED.parecer_criado_em)
                           END,
    atualizado_em        = CURRENT_TIMESTAMP
RETURNING processo_id::text;
