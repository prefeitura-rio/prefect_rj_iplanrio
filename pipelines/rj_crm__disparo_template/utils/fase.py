# -*- coding: utf-8 -*-
"""
Linha estável de log com a fase atual do disparo.

Formato: ``[fase] <nome> chave=valor ...``. Quem acompanha o flow pelos logs
(ex.: sistema-whatsapp) lê só essas linhas, então o nome e as chaves não devem
mudar quando o texto das outras mensagens mudar.

Fases: query, filtrando, esperando_envio, enviando_lote, lote_enviado,
esperando_proximo_lote, esperando_retentativa, esperando_confirmacao,
conferindo_entrega, fim.
"""

from typing import Any


def fase(nome: str, **dados: Any) -> str:
    """Imprime e devolve a linha ``[fase] nome chave=valor``. Valores sem espaço."""
    partes = [f"[fase] {nome}"]
    for chave, valor in dados.items():
        if isinstance(valor, bool):
            valor = "sim" if valor else "nao"
        partes.append(f"{chave}={str(valor).replace(' ', '_')}")
    linha = " ".join(partes)
    print(linha)
    return linha
