FROM ghcr.io/prefeitura-rio/prefect_rj_iplanrio:latest

LABEL org.opencontainers.image.source=https://github.com/prefeitura-rio/prefect_rj_iplanrio

WORKDIR /opt/prefect/prefect_rj_iplanrio

COPY ./pyproject.toml ./uv.lock /opt/prefect/prefect_rj_iplanrio/
COPY ./src ./src/

COPY ./pipelines/rj_crm__anonimiza_conversas ./pipelines/rj_crm__anonimiza_conversas/

RUN uv sync --package rj_crm__anonimiza_conversas

# Modelo baixado no build, na revisão fixada em constants.py: o flow não depende do
# HuggingFace em runtime nem baixa o modelo a cada execução.
ENV HF_HOME=/opt/hf_cache
RUN uv run --package rj_crm__anonimiza_conversas python -c \
    "from pipelines.rj_crm__anonimiza_conversas.constants import MODELO, REVISAO_MODELO; from pipelines.rj_crm__anonimiza_conversas.anonimizador import carregar_detector; carregar_detector(MODELO, REVISAO_MODELO)"
# Depois do download, runtime offline: se o modelo não estiver no cache, falha na hora.
ENV HF_HUB_OFFLINE=1
