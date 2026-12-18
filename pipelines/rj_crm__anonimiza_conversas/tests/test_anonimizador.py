"""Regras do anonimizador. Só texto inventado: nenhum nome, número ou endereço real.

O modelo é trocado por um detector falso que marca os trechos pedidos, para testar as regras
sem torch. O teste com o BERTimbau de verdade só roda se o modelo estiver no cache local.
"""

import pytest

from pipelines.rj_crm__anonimiza_conversas.constants import MODELO, REVISAO_MODELO
from pipelines.rj_crm__anonimiza_conversas import anonimizador as a


class DetectorFalso:
    """Marca cada ocorrência dos trechos dados, como o pipeline do transformers faria."""

    def __init__(self, marcas: dict[str, str] | None = None):
        self.marcas = marcas or {}

    def __call__(self, pedaco: str) -> list[dict]:
        achados = []
        for trecho, rotulo in self.marcas.items():
            inicio = pedaco.find(trecho)
            while inicio >= 0:
                achados.append({"start": inicio, "end": inicio + len(trecho), "entity_group": rotulo})
                inicio = pedaco.find(trecho, inicio + 1)
        return achados


def anon(texto: str, marcas: dict[str, str] | None = None, contato: str | None = None) -> str:
    return a.anonimizar(DetectorFalso(marcas), texto, contato)


# Regras que trocam


@pytest.mark.parametrize(
    "texto, esperado",
    [
        ("CDA 00/111111/2000-00 (débito 1)", "CDA [CDA] (débito 1)"),
        ("Consultar inscrição imobiliária 0000000-0", "Consultar inscrição imobiliária [INSCRICAO]"),
        ("Guia de pagamento 11111111111", "Guia de pagamento [GUIA]"),
        ("no CPF/CNPJ ***.111.222-**:", "no CPF/CNPJ [CPF]:"),
        ("veículo de placa AAA1A11, autos", "veículo de placa [PLACA], autos"),
        ("Execução Fiscal 0000000-00.0000.0.00.0000", "Execução Fiscal [PROCESSO]"),
    ],
)
def test_documentos(texto, esperado):
    assert anon(texto) == esperado


def test_inscricao_sem_numero_e_datas_ficam():
    texto = "A inscrição de 01 a 04/12/2026 é pelo site."
    assert anon(texto) == texto


def test_protocolo_rio_nao_vira_placa_nem_numero():
    texto = "O protocolo é RIO-2000-00000000 e RIO-11111111-0."
    assert anon(texto) == texto


@pytest.mark.parametrize(
    "texto, esperado",
    [
        ("Moro na Rua Inventada, 123, bairro", "Moro na [ENDERECO], bairro"),
        ("R: Travessa de Teste, 45 e corte", "[ENDERECO] e corte"),
        ("Rua Inventada - Nº 12 - Centro", "[ENDERECO] - Centro"),
        ("rua da Fantasia n 9 CEP 20000000..", "[ENDERECO].."),
        ("Rua Imaginária 10\nApt 302. Blc. 4a\n20000000 Rio", "[ENDERECO] Rio"),
        ("Cep 20000000", "[ENDERECO]"),
        ("CEP: 20000-000", "[ENDERECO]"),
    ],
)
def test_endereco(texto, esperado):
    assert anon(texto) == esperado


def test_endereco_sem_numero_fica():
    texto = "Fica na Rua M, com Rua C, s/n."
    assert anon(texto) == texto


def test_email_pessoal_troca_e_publico_fica():
    assert anon("minha chave pix\nfulano.teste123@exemplo.com") == "minha chave pix\n[EMAIL]"
    texto = "Escreva para atendimento@prefeitura.rio ou suporte@rio.rj.gov.br."
    assert anon(texto) == texto


@pytest.mark.parametrize(
    "texto, esperado",
    [
        ("meu chip 2100000000 para", "meu chip [NUMERO] para"),
        ("número 1.111.111-1", "número [NUMERO]"),
        ("Tel. 21 90000 0000", "Tel. [NUMERO]"),
    ],
)
def test_numero_solto(texto, esperado):
    assert anon(texto) == esperado


@pytest.mark.parametrize(
    "texto",
    [
        "Total: R$ 1.234.567,89 · Vencimento 30/12/2026",
        "Consulta dia 18-12-2026 às 14:10, antecipada para 26.11.2026",
        "Pelo WhatsApp https://wa.me/5521900000000 ou https://exemplo.com/?id=12345678",
    ],
)
def test_numero_que_fica(texto):
    assert anon(texto) == texto


def test_nome_do_contato_inteiro_e_primeiro_nome():
    texto = "Oi, Fulana de Teste! Tudo bem, fulana?"
    assert anon(texto, contato="Fulana de Teste") == "Oi, [NOME]! Tudo bem, [NOME]?"


def test_nome_do_contato_respeita_o_publico():
    texto = "Leve a caderneta à Clínica da Família."
    assert anon(texto, contato="Família Inventada") == texto


def test_sem_nome_do_contato():
    assert anon("Bom dia", contato=None) == "Bom dia"
    assert anon("Bom dia", contato=float("nan")) == "Bom dia"


# Ajustes no que o modelo acha


def test_subpalavra_vira_palavra_inteira():
    assert anon("Escola de Vilhena,", {"hena": "NOME"}) == "Escola de [NOME],"


def test_nome_se_estende_ao_sobrenome():
    assert anon("Tia Fulana Beltrana💜", {"Fulana": "NOME"}) == "Tia [NOME]💜"
    assert anon("escritório Fulana Beltrana Advocacia e", {"Fulana": "NOME"}) == "escritório [NOME] e"


def test_nome_nao_atravessa_espaco_duplo_nem_pontuacao():
    assert anon("Nome: FULANA BELTRANA  Não consta", {"FULANA BELTRANA": "NOME"}) == "Nome: [NOME]  Não consta"
    assert anon("Oi, Fulana! Aqui", {"Fulana": "NOME"}) == "Oi, [NOME]! Aqui"


def test_letra_estilizada():
    assert anon("𝗺𝗲 𝗰𝗵𝗮𝗺𝗼 𝗙𝘂𝗹𝗮𝗻𝗮", {"Fulana": "NOME"}) == "me chamo [NOME]"


# Regras que impedem troca


@pytest.mark.parametrize(
    "texto, marca",
    [
        ("Oi! Sou a Pref Rio. Posso ajudar?", "Pref Rio"),
        ("Ligue para (21) 3460-1746.", "(21) 3460-1746"),
        ("Abra o aplicativo Jaé.", "Jaé"),
        ("Acesse https://www.matricula.rio.", "matricula"),
        ("CMS Dr Beltrano Inventado de Tal, Endereço", "Beltrano Inventado de Tal"),
        ("Creche Municipal Fulana Beltrana Dias, Rua", "Beltrana Dias"),
        ("leve à Clínica da Família pra equipe", "Família"),
        ("Hospital da Mulher.. FULANA BELTRANA ver", "FULANA BELTRANA"),
    ],
)
def test_publico_nao_troca(texto, marca):
    assert anon(texto, {marca: "NOME"}) == texto


def test_termo_de_unidade_exige_maiuscula_no_nome():
    # "em" minúsculo não é E.M. (Escola Municipal): o nome depois dele troca
    texto = "Você entrou em contato com o escritório Fulana"
    assert anon(texto, {"Fulana": "NOME"}) == "Você entrou em contato com o escritório [NOME]"


# Mecânica


def test_texto_longo_e_cortado_em_pedacos_com_posicao_certa():
    texto = ("palavra " * 200) + "fim com Fulana"
    assert len(texto) > a.MAX_PEDACO
    assert anon(texto, {"Fulana": "NOME"}).endswith("fim com [NOME]")


def test_etiquetas_iguais_seguidas_viram_uma():
    assert anon("Fulana Beltrana", {"Fulana": "NOME", "Beltrana": "NOME"}) == "[NOME]"


# Modelo de verdade, só com o modelo já no cache


def test_bertimbau_acha_nome():
    pytest.importorskip("transformers")
    try:
        detector = a.carregar_detector(MODELO, REVISAO_MODELO)
    except OSError:
        pytest.skip("modelo fora do cache local")
    assert a.anonimizar(detector, "Não sou o Fulano Beltrano, número errado.") == "Não sou o [NOME], número errado."
