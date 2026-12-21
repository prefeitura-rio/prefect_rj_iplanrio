"""
Anonimizador de texto livre das conversas de WhatsApp: BERTimbau + regras.

O modelo acha os nomes (e também CPF, telefone e e-mail). As regras cuidam do que ele não
pega e impedem que troque o que é público. Cada dado vira uma etiqueta: [NOME], [CPF],
[TELEFONE], [EMAIL], [CHAVE], [ENDERECO], [CDA], [INSCRICAO], [GUIA], [PLACA], [PROCESSO],
[NUMERO]. Nenhuma regra usa dado pessoal: só formatos e nomes públicos.

Regras que trocam:
  - nome do contato da conversa;
  - CDA, inscrição (com número logo depois da palavra), guia de pagamento e CPF já
    mascarado pelo agente (***.745.058-**);
  - placa de veículo e número de processo judicial (CNJ);
  - endereço com número, com complemento e CEP, inclusive o de unidade pública;
  - e-mail que não é de domínio público;
  - qualquer sequência de 7+ dígitos, menos data, valor em R$ e protocolo RIO-.

Ajustes no que o modelo acha:
  - letra estilizada do WhatsApp (negrito/itálico "matemático") vira letra comum antes de tudo;
  - subpalavra vira palavra inteira ("Vil[NOME]" -> "[NOME]");
  - nome se estende às palavras com maiúscula logo depois ("Ana" -> "Ana Rúbia").

Regras que impedem troca (valem para o modelo e para o nome do contato):
  - Pref Rio, Prefeitura (do Rio), 1746, (21) 3460-1746, Jaé;
  - e-mail de prefeitura.rio, rio.rj.gov.br e gov.br;
  - tudo dentro de link;
  - termos de unidade pública (CMS, CF, Clínica da Família, Escola/Creche Municipal, E.M.,
    CRAS...) e o nome com maiúscula logo depois deles.
"""

import re
import unicodedata
from collections.abc import Callable

from transformers import pipeline

# Detector = pipeline("token-classification", aggregation_strategy="simple") do transformers:
# recebe um texto e devolve dicts com "start", "end" e "entity_group".
Detector = Callable[[str], list[dict]]
Trecho = tuple[int, int, str]

# Caracteres por pedaço mandado ao modelo: com URL e emoji, 1500 passava dos 512 tokens do BERT.
MAX_PEDACO = 700
# Limite do BERT, com [CLS] e [SEP]. Pontuação, dígitos e símbolos viram um token cada, então 700
# caracteres podem passar disso (599 tokens derrubaram a carga do histórico em 19/12/2026): o pedaço
# que não cabe é dividido de novo até caber.
MAX_TOKENS = 512

# Letras "matemáticas" do Unicode, usadas para negrito e itálico no WhatsApp.
LETRAS_ESTILIZADAS = range(0x1D400, 0x1D800)
# Sequência de dígitos a partir da qual um número solto é trocado.
MIN_DIGITOS_NUMERO = 7
# Primeiro nome do contato mais curto que isso não é procurado sozinho ("Li", "Jo").
MIN_LETRAS_PRIMEIRO_NOME = 3

TROCA = [
    (re.compile(r"\b\d{2}/\d{6}/\d{4}-\d{2}\b"), "CDA"),
    (
        re.compile(r"(?i)inscri[çc][ãa]o(?:\s+imobili[áa]ria)?(?:\s+(?:n[º°o.]?|número))?\s*:?\s*(\d[\d.\-/]{4,}\d)"),
        "INSCRICAO",
    ),
    (re.compile(r"(?i)guia(?:\s+de\s+pagamento)?(?:\s+n[º°o.]?)?\s*:?\s*(\d{8,})"), "GUIA"),
    (re.compile(r"\*{3}\.\d{3}\.\d{3}-\*{2}"), "CPF"),
    (re.compile(r"\b(?!RIO)[A-Z]{3}-?\d[A-Z0-9]\d{2}\b"), "PLACA"),
    (re.compile(r"\b\d{7}-\d{2}\.\d{4}\.\d\.\d{2}\.\d{4}\b"), "PROCESSO"),
    (
        re.compile(
            r"(?i)(?<!\w)(?:rua|r[.:]|avenida|av[.n]?|estrada|estr\.|travessa|tv\.|pra[çc]a|p[çc]a\.?"
            r"|alameda|largo|rodovia|ladeira|beco|servid[ãa]o)"
            r"\s+(?:[^\W\d_][\w'.ºª-]*\s*){1,7},?\s*(?:-\s*)?(?:n[º°o.]?\s*|ñ\s*|número\s*)?\d{1,5}[a-z]?\b"
            r"(?:[\s,.-]*(?:apt[o.]?|ap\.?|bloco|blc?\.?|casa|sala|lote|lt\.?|quadra|qd\.?|cjto|conjunto)"
            r"\.?\s*[\w-]+)*"
            r"(?:[\s\S]{0,40}?\b\d{5}-?\d{3}\b)?"
        ),
        "ENDERECO",
    ),
    (re.compile(r"(?i)\bcep\s*:?\s*\d{5}-?\d{3}\b|\b\d{5}-\d{3}\b"), "ENDERECO"),
    (re.compile(r"[\w.+-]+@[\w-]+(?:\.[\w-]+)*"), "EMAIL"),
]

NUMERO = re.compile(r"(?<![\w@/])\+?\(?\d[\d \t.()-]{5,}\d(?![\w@/])")
NAO_NUMERO = re.compile(r"(?i)(?:R\$|RIO-)\s*$")
DATA = re.compile(r"\d{1,2}[.-]\d{1,2}[.-]\d{2,4}")

# Só espaço simples: com espaço duplo ou quebra de linha, a palavra seguinte já é outra coisa.
CONTINUA_NOME = re.compile(r"(?: (?:d[aeo]s? )?[A-ZÀ-Ú][\wÀ-ú'-]*){1,3}")

TERMOS_UNIDADE = (
    r"(?:(?-i:\bE\.\s?M\.|\bEM\b)"
    r"|\b(?i:CMS|CF|Clínica\s+da\s+Família|Centro\s+Municipal\s+de\s+Saúde|Policlínica|UPA|CAPS|"
    r"Hospital(?:\s+Municipal)?|Maternidade|Super\s*Centro\s+Carioca|"
    r"Escola(?:\s+Municipal)?|Creche(?:\s+Municipal)?|EDI|Espaço\s+de\s+Desenvolvimento\s+Infantil|"
    r"CIEP|Colégio|CRE|CRAS|CREAS|Centro\s+POP)\b)"
)
PUBLICO = re.compile(
    r"(?i)https?://\S+|\bwww\.\S+|\b[\w-]+\.rio(?:/\S*)?"
    r"|[\w.+-]+@(?:[\w-]+\.)*(?:prefeitura\.rio|rio\.rj\.gov\.br|gov\.br)\b"
    r"|\bPref(?:eitura)?(?:\s+(?:do\s+|da\s+Cidade\s+do\s+)?Rio(?:\s+de\s+Janeiro)?)?\b"
    r"|\(?\b21\)?\s*3460-1746\b|\b1746\b|\bJa[ée]\b|" + TERMOS_UNIDADE
)
# Termo de unidade seguido de até 4 palavras com maiúscula, no fim do trecho antes do nome.
UNIDADE = re.compile(
    TERMOS_UNIDADE
    + r"(?:\s+(?i:Dr|Dra|Prof|Profa|Professora?|Padre|Dom)\.?)?"
    + r"(?:\s+(?:d[aeo]s?\s+)?[A-ZÀ-Ú][\wÀ-ú'.-]*){0,4}\s*$"
)


def carregar_detector(modelo: str, revisao: str) -> Detector:
    """Pipeline de NER do transformers, em CPU."""
    return pipeline("token-classification", model=modelo, revision=revisao, aggregation_strategy="simple", device=-1)


def normalizar(texto: str) -> str:
    """Letra estilizada (negrito ou itálico do Unicode) vira a letra comum; o resto fica igual."""
    return "".join(unicodedata.normalize("NFKC", c) if ord(c) in LETRAS_ESTILIZADAS else c for c in texto)


def pedacos(texto: str):
    """Fatias de até MAX_PEDACO caracteres, cortadas em quebra de linha ou espaço."""
    inicio = 0
    while inicio < len(texto):
        fim = min(len(texto), inicio + MAX_PEDACO)
        if fim < len(texto):
            quebra = max(texto.rfind("\n", inicio, fim), texto.rfind(" ", inicio, fim))
            if quebra > inicio:
                fim = quebra + 1
        yield inicio, texto[inicio:fim]
        inicio = fim


def cabe_no_modelo(detector: Detector, pedaco: str) -> bool:
    """Se o pedaço tem no máximo MAX_TOKENS tokens. Detector sem tokenizer (o falso dos testes) aceita tudo."""
    tokenizer = getattr(detector, "tokenizer", None)
    if tokenizer is None:
        return True
    return len(tokenizer(pedaco)["input_ids"]) <= MAX_TOKENS


def pedacos_que_cabem(detector: Detector, inicio: int, pedaco: str):
    """O pedaço como veio, ou dividido ao meio (em espaço ou quebra de linha, se houver) até caber."""
    if len(pedaco) <= 1 or cabe_no_modelo(detector, pedaco):
        yield inicio, pedaco
        return
    meio = len(pedaco) // 2
    quebra = max(pedaco.rfind("\n", 0, meio), pedaco.rfind(" ", 0, meio))
    corte = quebra + 1 if quebra > 0 else meio
    yield from pedacos_que_cabem(detector, inicio, pedaco[:corte])
    yield from pedacos_que_cabem(detector, inicio + corte, pedaco[corte:])


def trechos_modelo(detector: Detector, texto: str) -> list[Trecho]:
    achados = []
    trechos = (p for i, pedaco in pedacos(texto) for p in pedacos_que_cabem(detector, i, pedaco))
    for inicio, pedaco in trechos:
        for e in detector(pedaco):
            s, f = e["start"] + inicio, e["end"] + inicio
            while s > 0 and texto[s - 1].isalnum():
                s -= 1
            while f < len(texto) and texto[f].isalnum():
                f += 1
            achados.append((s, f, e["entity_group"]))
    return achados


def trechos_regras(texto: str, contato_nome: str | None) -> list[Trecho]:
    achados = []
    for padrao, rotulo in TROCA:
        for m in padrao.finditer(texto):
            g = 1 if m.groups() else 0
            achados.append((m.start(g), m.end(g), rotulo))
    for m in NUMERO.finditer(texto):
        digitos = sum(c.isdigit() for c in m.group())
        if (
            digitos >= MIN_DIGITOS_NUMERO
            and not DATA.fullmatch(m.group().strip())
            and not NAO_NUMERO.search(texto[max(0, m.start() - 6) : m.start()])
        ):
            achados.append((m.start(), m.end(), "NUMERO"))
    if isinstance(contato_nome, str) and contato_nome.strip():
        nome = contato_nome.strip()
        primeiro = [p for p in nome.split() if len(p) >= MIN_LETRAS_PRIMEIRO_NOME][:1]
        for parte in sorted({nome, *primeiro}, key=len, reverse=True):
            for m in re.finditer(rf"(?i)(?<!\w){re.escape(parte)}(?!\w)", texto):
                achados.append((m.start(), m.end(), "NOME"))
    return achados


def estender_nome(texto: str, inicio: int, fim: int, rotulo: str) -> Trecho:
    if rotulo == "NOME" and (m := CONTINUA_NOME.match(texto, fim)):
        fim = m.end()
    return inicio, fim, rotulo


def publico(texto: str, inicio: int, fim: int, rotulo: str, protegidos: list[tuple[int, int]]) -> bool:
    if any(inicio < f and s < fim for s, f in protegidos):
        return True
    antes = texto[max(0, inicio - 80) : inicio].rsplit("\n", 1)[-1]
    return rotulo == "NOME" and bool(UNIDADE.search(antes))


def aplicar(texto: str, trechos: list[Trecho]) -> str:
    """Troca cada trecho pela etiqueta; na sobreposição vale o que começa antes (e o maior)."""
    saida, cursor = [], 0
    for inicio, fim, rotulo in sorted(trechos, key=lambda t: (t[0], -t[1])):
        if inicio < cursor:
            continue
        saida += [texto[cursor:inicio], f"[{rotulo}]"]
        cursor = fim
    saida.append(texto[cursor:])
    return re.sub(r"(\[[A-Z_]+\])(?:\s*\1)+", r"\1", "".join(saida))


def anonimizar(detector: Detector, texto: str, contato_nome: str | None = None) -> str:
    texto = normalizar(texto)
    protegidos = [m.span() for m in PUBLICO.finditer(texto)]
    trechos = [estender_nome(texto, *t) for t in trechos_modelo(detector, texto) + trechos_regras(texto, contato_nome)]
    return aplicar(texto, [t for t in trechos if not publico(texto, *t, protegidos)])
