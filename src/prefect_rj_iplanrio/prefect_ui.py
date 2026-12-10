"""Link clicável de um flow run na UI do Prefect.

O ``flow_run.ui_url`` do Prefect sai com o endereço interno do cluster
(``http://prefect-server.prefect-server.svc.cluster.local:4200/flow-runs/...``),
que não abre fora dele. Aqui o link é montado com o endereço público da UI::

    from prefect_rj_iplanrio.prefect_ui import flow_run_url

    mensagem = f"🔗 **Link:** {flow_run_url() or 'URL indisponível'}"
"""

import os

from prefect.runtime import flow_run as prefect_flow_run

# Endereço público da UI do Prefect (o mesmo dos workflows de deploy em .github/).
# Não é segredo: sem acesso à tailnet o link não abre. PREFECT_PUBLIC_URL no job
# sobrescreve, para trocar de domínio sem deploy.
PREFECT_PUBLIC_URL_PADRAO = "https://prefect.squirrel-regulus.ts.net"


def flow_run_url(flow_run_id: str | None = None) -> str | None:
    """Monta o link do flow run na UI pública do Prefect, já na aba de logs.

    :param flow_run_id: Id do flow run. Sem ele, usa o do run em execução.
    :returns: ``{base}/v2/runs/flow-run/{id}?tab=Logs``, ou ``None`` fora de um
        flow run (sem id).
    """
    run_id = flow_run_id or prefect_flow_run.id
    if not run_id:
        return None
    base = (os.getenv("PREFECT_PUBLIC_URL") or PREFECT_PUBLIC_URL_PADRAO).rstrip("/")
    return f"{base}/v2/runs/flow-run/{run_id}?tab=Logs"
