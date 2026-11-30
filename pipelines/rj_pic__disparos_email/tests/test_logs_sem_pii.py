"""Nenhum dado pessoal do destinatário (nome, e-mail, dados dos alunos) nos logs do disparo.

Dados sintéticos; BigQuery e a API do Data Relay são trocados por dublês, sem rede.
"""

import json
import logging
from collections.abc import Iterator

import pytest
import requests

from pipelines.rj_pic__disparos_email import engine, flow, tasks

NOME = "Fulana Sintetica Testelandia"
EMAIL = "fulana.sintetica.xyz@exemplo-sintetico.test"
NOME_ALUNO = "Beltrano Aluno Ficticio"
OUTRO_EMAIL = "ciclano.sintetico.qwe@exemplo-sintetico.test"

PROIBIDOS = [
    NOME,
    "Fulana",
    "Testelandia",
    EMAIL,
    "fulana.sintetica.xyz",
    "exemplo-sintetico.test",
    NOME_ALUNO,
    "Beltrano",
    OUTRO_EMAIL,
    "ciclano.sintetico.qwe",
]


class _Captura(logging.Handler):
    def __init__(self) -> None:
        super().__init__(level=logging.DEBUG)
        self.linhas: list[str] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.linhas.append(record.getMessage())
        if record.exc_info and record.exc_info[1] is not None:
            self.linhas.append(str(record.exc_info[1]))


@pytest.fixture
def logs() -> Iterator[_Captura]:
    """Captura tudo o que passa pelo logging, inclusive loggers que não propagam (o antigo `success`)."""
    captura = _Captura()
    alvos = [logging.getLogger(), logging.getLogger("success")]
    niveis = [alvo.level for alvo in alvos]
    for alvo in alvos:
        alvo.addHandler(captura)
        alvo.setLevel(logging.DEBUG)
    yield captura
    for alvo, nivel in zip(alvos, niveis, strict=True):
        alvo.removeHandler(captura)
        alvo.setLevel(nivel)


@pytest.fixture(autouse=True)
def sem_espera(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(engine, "DATA_RELAY_API_KEY", "chave-sintetica")
    monkeypatch.setattr(engine, "DATA_RELAY_URL", "https://relay.invalid/data/mailman")
    monkeypatch.setattr(engine, "THROTTLE_DELAY", 0)
    monkeypatch.setattr(engine, "RETRY_DELAY", 0)
    monkeypatch.setattr(engine.time, "sleep", lambda _segundos: None)


class _Resposta:
    def __init__(self, status: int, corpo: dict) -> None:
        self.status_code = status
        self._corpo = corpo
        # Corpo que ecoa o destinatário, como a API faz em erro de validação.
        self.text = json.dumps(corpo)

    def json(self) -> dict:
        return self._corpo

    def raise_for_status(self) -> None:
        if self.status_code >= 400:  # noqa: PLR2004
            raise requests.exceptions.HTTPError(f"{self.status_code} Client Error", response=self)


def _post_ok(*_args, **_kwargs) -> _Resposta:
    return _Resposta(200, {"success": True})


def _post_recusado(*_args, json: dict, **_kwargs) -> _Resposta:
    return _Resposta(400, {"detail": f"invalid address {json['to_addresses'][0]}"})


def _post_sem_sucesso(*_args, json: dict, **_kwargs) -> _Resposta:
    return _Resposta(200, {"success": False, "to": json["to_addresses"][0]})


def _post_timeout(*_args, **_kwargs) -> _Resposta:
    raise requests.exceptions.Timeout(f"timeout sending to {EMAIL}")


def _linha(dados: str | None = None) -> dict[str, str]:
    if dados is None:
        dados = json.dumps([{"nome_aluno": NOME_ALUNO, "escola": "Escola Ficticia"}])
    return {
        "recipiente_email": EMAIL,
        "recipiente_nome": NOME,
        "dados": dados,
        "data_atualizacao": "2026-11-30",
    }


def _texto(capsys: pytest.CaptureFixture[str], logs: _Captura) -> str:
    saida = capsys.readouterr()
    return "\n".join([saida.out, saida.err, *logs.linhas])


def _sem_pii(texto: str) -> None:
    vazados = [termo for termo in PROIBIDOS if termo.lower() in texto.lower()]
    assert not vazados, f"dado pessoal no log: {vazados}"


@pytest.mark.parametrize(
    ("post", "esperado"),
    [
        (_post_ok, True),
        (_post_recusado, False),
        (_post_sem_sucesso, False),
        (_post_timeout, False),
    ],
)
def test_envio_nao_loga_nome_nem_email(monkeypatch, capsys, logs, post, esperado):
    enviados: list[dict] = []

    def _post(*args, **kwargs):
        enviados.append(kwargs["json"])
        return post(*args, **kwargs)

    monkeypatch.setattr(engine.requests, "post", _post)

    resultado = tasks.process_email_task.fn(
        row=_linha(), template_path="ignorado", email_subject="Assunto", idx=1, total=1
    )

    assert resultado is esperado
    # O envio continua indo para o destinatário certo, com o nome no corpo.
    assert enviados
    assert enviados[0]["to_addresses"] == [EMAIL]
    assert NOME in enviados[0]["body"]
    texto = _texto(capsys, logs)
    assert "[1/1]" in texto
    _sem_pii(texto)


def test_dados_invalidos_nao_logam_o_conteudo(monkeypatch, capsys, logs):
    monkeypatch.setattr(engine.requests, "post", _post_ok)

    resultado = tasks.process_email_task.fn(
        row=_linha(dados=f"{{nao e json nem python: {NOME_ALUNO} {OUTRO_EMAIL}"),
        template_path="ignorado",
        email_subject="Assunto",
        idx=2,
        total=3,
    )

    assert resultado is True
    _sem_pii(_texto(capsys, logs))


def test_erro_inesperado_nao_loga_o_email(monkeypatch, capsys, logs):
    def _quebra(*_args, **_kwargs):
        raise RuntimeError(f"falha ao montar o envio de {EMAIL} para {NOME}")

    monkeypatch.setattr(tasks.TemplateEngine, "render", _quebra)

    resultado = tasks.process_email_task.fn(
        row=_linha(), template_path="ignorado", email_subject="Assunto", idx=1, total=1
    )

    assert resultado is False
    texto = _texto(capsys, logs)
    assert "RuntimeError" in texto
    _sem_pii(texto)


class _Linha(dict):
    pass


class _ClienteBigQuery:
    consultas: list[str] = []  # noqa: RUF012

    def __init__(self, project: str) -> None:
        self.project = project

    def query(self, consulta: str) -> "_ClienteBigQuery":
        _ClienteBigQuery.consultas.append(consulta)
        return self

    def result(self) -> list[_Linha]:
        return [_Linha(_linha()), _Linha({**_linha(), "recipiente_email": OUTRO_EMAIL})]


def test_query_com_filtro_nao_loga_os_emails(monkeypatch, capsys, logs):
    _ClienteBigQuery.consultas = []
    monkeypatch.setattr(tasks, "FILTER_EMAILS", f"{EMAIL}, {OUTRO_EMAIL}")
    monkeypatch.setattr(tasks.bigquery, "Client", _ClienteBigQuery)

    linhas = tasks.read_bigquery_task.fn(project_id="projeto", dataset_id="dataset", table_id="tabela")

    assert len(linhas) == 2  # noqa: PLR2004
    # O filtro continua na consulta; só não aparece no log.
    assert EMAIL in _ClienteBigQuery.consultas[0]
    assert OUTRO_EMAIL in _ClienteBigQuery.consultas[0]
    _sem_pii(_texto(capsys, logs))


def test_flow_inteiro_nao_loga_dado_pessoal(monkeypatch, capsys, logs):
    _ClienteBigQuery.consultas = []
    chamadas = {"n": 0}

    def _post(*args, **kwargs):
        chamadas["n"] += 1
        return _post_ok() if chamadas["n"] == 1 else _post_recusado(*args, **kwargs)

    monkeypatch.setattr(tasks, "FILTER_EMAILS", f"{EMAIL},{OUTRO_EMAIL}")
    monkeypatch.setattr(tasks.bigquery, "Client", _ClienteBigQuery)
    monkeypatch.setattr(engine.requests, "post", _post)
    monkeypatch.setattr(flow, "inject_bd_credentials_task", lambda **_kwargs: None)
    monkeypatch.setattr(flow, "read_bigquery_task", tasks.read_bigquery_task.fn)
    monkeypatch.setattr(flow, "process_email_task", tasks.process_email_task.fn)
    monkeypatch.setattr(flow, "BIGQUERY_PROJECT_ID", "projeto")
    monkeypatch.setattr(flow, "BIGQUERY_DATASET_ID", "dataset")
    monkeypatch.setattr(flow, "BIGQUERY_TABLE_ID", "tabela")

    flow.rj_pic__disparos_email.fn(email_subject="Assunto")

    texto = _texto(capsys, logs)
    assert "Sucessos: 1" in texto
    assert "Falhas: 1" in texto
    _sem_pii(texto)
