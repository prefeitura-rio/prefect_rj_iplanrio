# -*- coding: utf-8 -*-
"""
Bloqueio de contatos antes do disparo: opt-out, não pertence e quarentena.

As fontes estão em queries/controle/contatos_bloqueados.sql. Aqui fica a regra de
aplicação: o telefone bloqueado dá lugar ao próximo número permitido da lista
'others', e a pessoa só sai do disparo quando não sobra nenhum.
"""

import re
from typing import Any, Dict, List, Optional, Tuple

import pandas as pd
from iplanrio.pipelines_utils.logging import log  # pylint: disable=E0611, E0401
from prefect import task  # pylint: disable=E0611, E0401

from pipelines.rj_crm__disparo_template.constants import QUERIES_ANCHOR  # pylint: disable=E0611, E0401
from pipelines.rj_crm__disparo_template.utils.tasks import download_data_from_bigquery  # pylint: disable=E0611, E0401
from prefect_rj_iplanrio.sql import load_query

# Quando o mesmo telefone tem mais de um motivo, o registro fica com o mais forte.
PRIORIDADE_MOTIVO = {"optout": 0, "nao_pertence": 1, "quarentena": 2}

QUARENTENA_CODIGOS_PADRAO = ["131026"]

COLUNAS_RETIRADOS = [
    "cpf",
    "telefone",
    "motivo",
    "bloqueio_datahora",
    "telefone_principal_indicador",
    "cpf_sem_disparo",
]

_CODIGO_VALIDO = re.compile(r"^[A-Za-z0-9-]+$")


def montar_parametros_quarentena(
    include_quarantine: bool,
    quarantine_days: int,
    quarantine_failure_codes: Optional[List[str]],
) -> Dict[str, str]:
    """
    Monta os parâmetros da consulta controle/contatos_bloqueados.

    :param include_quarantine: Se a quarentena entra no bloqueio (flag
        filter_failed_phones do flow).
    :param quarantine_days: Janela da quarentena em dias.
    :param quarantine_failure_codes: Códigos de falha que põem o telefone em
        quarentena. None usa QUARENTENA_CODIGOS_PADRAO.
    :returns: Dicionário para o load_query, com a lista de códigos já em SQL.
    :raises ValueError: Se a janela não for um inteiro positivo, se a lista de
        códigos estiver vazia ou se algum código tiver caractere fora de letra,
        número e hífen (a lista entra no SQL como texto).
    """
    codigos = QUARENTENA_CODIGOS_PADRAO if quarantine_failure_codes is None else quarantine_failure_codes
    if isinstance(quarantine_days, bool) or not isinstance(quarantine_days, int) or quarantine_days <= 0:
        raise ValueError(f"quarantine_days precisa ser um inteiro positivo, recebeu {quarantine_days!r}")
    if not codigos:
        raise ValueError("quarantine_failure_codes não pode ser vazia")
    invalidos = [c for c in codigos if not _CODIGO_VALIDO.match(str(c))]
    if invalidos:
        raise ValueError(f"códigos de falha inválidos em quarantine_failure_codes: {invalidos}")
    return {
        "incluir_quarentena": "true" if include_quarantine else "false",
        "quarentena_dias": str(quarantine_days),
        "quarentena_codigos": ", ".join(f"'{c}'" for c in codigos),
    }


def _como_lista(valor: Any) -> List[str]:
    """Normaliza a coluna 'others' (lista, array do BigQuery, None ou NaN) em lista de str."""
    if valor is None:
        return []
    if hasattr(valor, "tolist"):
        valor = valor.tolist()
    if isinstance(valor, (list, tuple)):
        return [str(v) for v in valor if v is not None and str(v).strip() not in ("", "nan", "None")]
    return []


def _cpf_canonico(valor: Any) -> Optional[str]:
    """
    CPF na forma canônica do queries-rj-crm-registry (macro cpf_canonico):
    lpad(replace(cast(cpf as string), '.', ''), 11, '0').

    É a forma do CPF da telefone_pertencimento (contato.cpf da chatbot), e o par
    (cpf, telefone) do "não pertence" só casa se os dois lados estiverem nela: CPF
    devolvido como número pela query perde o zero à esquerda (01234567890 vira
    1234567890). Como na macro, 00000000000 é marcador de ausência e vira None.
    Diferença única: o ".0" de um CPF lido como float sai antes de tirar os pontos,
    senão 1234567890.0 viraria 12345678900.
    """
    if valor is None or (not isinstance(valor, str) and pd.isna(valor)):
        return None
    texto = str(valor).strip()
    if texto.endswith(".0"):
        texto = texto[:-2]
    canonico = texto.replace(".", "").rjust(11, "0")
    return None if canonico == "00000000000" else canonico


def _escolher(atual: Optional[Tuple[str, Any]], novo: Tuple[str, Any]) -> Tuple[str, Any]:
    """Fica com o motivo de maior prioridade entre dois bloqueios do mesmo contato."""
    if atual is None or PRIORIDADE_MOTIVO[novo[0]] < PRIORIDADE_MOTIVO[atual[0]]:
        return novo
    return atual


def _indexar_bloqueados(
    bloqueados: pd.DataFrame,
) -> Tuple[Dict[str, Tuple[str, Any]], Dict[Tuple[str, str], Tuple[str, Any]]]:
    """Separa os bloqueios por telefone (cpf NULL) e por par (cpf, telefone)."""
    por_telefone: Dict[str, Tuple[str, Any]] = {}
    por_par: Dict[Tuple[str, str], Tuple[str, Any]] = {}
    for b in bloqueados.to_dict("records"):
        bloqueio = (b["motivo"], b.get("bloqueio_datahora"))
        telefone = str(b["telefone"])
        cpf = _cpf_canonico(b.get("cpf"))
        if cpf is None:
            por_telefone[telefone] = _escolher(por_telefone.get(telefone), bloqueio)
        else:
            chave = (cpf, telefone)
            por_par[chave] = _escolher(por_par.get(chave), bloqueio)
    return por_telefone, por_par


def _candidatos(linha: Dict[str, Any], tem_others: bool) -> List[str]:
    """Telefone principal e depois 'others', sem vazios nem repetidos, na ordem."""
    principal = linha.get("telefone")
    todos = [] if principal is None or pd.isna(principal) else [str(principal)]
    if tem_others:
        todos += _como_lista(linha.get("others"))
    return list(dict.fromkeys(todos))


def aplicar_bloqueios(df: pd.DataFrame, bloqueados: pd.DataFrame) -> Tuple[pd.DataFrame, pd.DataFrame]:
    """
    Tira do disparo os telefones bloqueados, trocando pelo próximo número permitido.

    Os candidatos de cada linha são o telefone principal e, depois, a lista 'others'
    (quando a coluna existe). O primeiro candidato permitido vira o telefone, e os
    permitidos seguintes ficam em 'others', na mesma ordem, para as retentativas. O
    bloqueio com cpf NULL vale para qualquer CPF; com cpf, só para aquele par.

    :param df: DataFrame do disparo, com as colunas 'cpf' e 'telefone' e,
        opcionalmente, 'others'.
    :param bloqueados: Resultado de controle/contatos_bloqueados (telefone, cpf,
        motivo, bloqueio_datahora).
    :returns: O DataFrame do disparo sem os bloqueados (as linhas sem nenhum número
        permitido saem) e um DataFrame com um registro por telefone retirado, nas
        colunas de COLUNAS_RETIRADOS.
    """
    retirados_vazio = pd.DataFrame(columns=COLUNAS_RETIRADOS)
    if df is None or df.empty or bloqueados is None or bloqueados.empty:
        return df, retirados_vazio

    por_telefone, por_par = _indexar_bloqueados(bloqueados)
    tem_others = "others" in df.columns
    linhas: List[Dict[str, Any]] = []
    retirados: List[Dict[str, Any]] = []
    for linha in df.to_dict("records"):
        cpf = _cpf_canonico(linha.get("cpf"))
        candidatos = _candidatos(linha, tem_others)

        permitidos: List[str] = []
        retirados_linha: List[Dict[str, Any]] = []
        for posicao, telefone in enumerate(candidatos):
            bloqueio = por_telefone.get(telefone)
            if (cpf, telefone) in por_par:
                bloqueio = _escolher(bloqueio, por_par[(cpf, telefone)])
            if bloqueio is None:
                permitidos.append(telefone)
            else:
                retirados_linha.append(
                    {
                        "cpf": linha.get("cpf"),
                        "telefone": telefone,
                        "motivo": bloqueio[0],
                        "bloqueio_datahora": bloqueio[1],
                        "telefone_principal_indicador": posicao == 0,
                    }
                )

        for retirado in retirados_linha:
            retirado["cpf_sem_disparo"] = not permitidos
        retirados.extend(retirados_linha)

        if permitidos:
            linha["telefone"] = permitidos[0]
            if tem_others:
                linha["others"] = permitidos[1:]
            linhas.append(linha)

    return (
        pd.DataFrame(linhas, columns=df.columns),
        pd.DataFrame(retirados, columns=COLUNAS_RETIRADOS) if retirados else retirados_vazio,
    )


@task
def get_blocked_contacts(
    billing_project_id: str,
    include_quarantine: bool,
    quarantine_days: int,
    quarantine_failure_codes: Optional[List[str]],
) -> pd.DataFrame:
    """
    Busca no BigQuery os contatos bloqueados (controle/contatos_bloqueados.sql).

    Falha em vez de seguir sem bloqueio: sem a lista, o disparo poderia atingir quem
    pediu para parar.

    :param billing_project_id: Projeto de cobrança do BigQuery.
    :param include_quarantine: Se a quarentena entra no bloqueio.
    :param quarantine_days: Janela da quarentena em dias.
    :param quarantine_failure_codes: Códigos de falha da quarentena (None = padrão).
    :returns: DataFrame com telefone, cpf, motivo e bloqueio_datahora.
    :raises ValueError: Se os parâmetros da quarentena forem inválidos.
    """
    parametros = montar_parametros_quarentena(include_quarantine, quarantine_days, quarantine_failure_codes)
    query = load_query(QUERIES_ANCHOR, "controle/contatos_bloqueados", **parametros)
    log(f"Buscando contatos bloqueados (quarentena: {parametros}).")
    bloqueados = download_data_from_bigquery(
        query=query,
        billing_project_id=billing_project_id,
        bucket_name=billing_project_id,
    )
    resumo = bloqueados["motivo"].value_counts().to_dict() if not bloqueados.empty else {}
    log(f"Contatos bloqueados por motivo: {resumo}")
    return bloqueados


@task
def filter_blocked_contacts(df: pd.DataFrame, blocked_contacts_df: pd.DataFrame) -> Tuple[pd.DataFrame, pd.DataFrame]:
    """
    Aplica os bloqueios ao DataFrame do disparo (ver aplicar_bloqueios) e registra o resumo.

    :param df: DataFrame do disparo.
    :param blocked_contacts_df: Resultado de get_blocked_contacts.
    :returns: O DataFrame filtrado e o DataFrame de telefones retirados.
    """
    antes = 0 if df is None else len(df)
    filtrado, retirados = aplicar_bloqueios(df, blocked_contacts_df)
    if not retirados.empty:
        por_motivo = retirados["motivo"].value_counts().to_dict()
        sem_disparo = retirados.loc[retirados["cpf_sem_disparo"], "cpf"].nunique()
        trocados = retirados.loc[
            retirados["telefone_principal_indicador"] & ~retirados["cpf_sem_disparo"], "cpf"
        ].nunique()
        log(
            f"🔒 Bloqueio: {len(retirados)} telefone(s) retirado(s) {por_motivo}; "
            f"{sem_disparo} pessoa(s) sem nenhum número permitido saíram do disparo; "
            f"{trocados} pessoa(s) passaram para outro número. Linhas: {antes} → {len(filtrado)}."
        )
    else:
        log("🔒 Bloqueio: nenhum contato do disparo está bloqueado.")
    return filtrado, retirados
