"""Registra os deployments, cria a automation de runs sem heartbeat e põe a
primeira carga na fila.

Roda no serviço deploy, na mesma imagem do worker: o caminho registrado
(/opt/pipeline) tem que ser o mesmo que o worker enxerga. Rodar de novo só
atualiza os deployments; a automation só é recriada se a definição mudou.
"""

from datetime import timedelta
from pathlib import Path

from prefect import flow
from prefect.automations import Automation
from prefect.client.schemas.objects import StateType
from prefect.deployments import run_deployment
from prefect.events.actions import ChangeFlowRunState
from prefect.events.schemas.automations import EventTrigger, Posture
from prefect.events.schemas.events import ResourceSpecification
from prefect.schedules import Cron

from cripto.config import FUSO

POOL = "cripto"
CODIGO = str(Path(__file__).parent)
AUTOMATION_ZUMBI = "run-sem-heartbeat-vira-crashed"


def automation_de_run_zumbi() -> Automation:
    """Se o worker morre no meio de um run, ninguém avisa o servidor e o run
    fica Running para sempre, segurando a única vaga do pool. O run manda um
    heartbeat a cada 30 s (PREFECT_FLOWS_HEARTBEAT_FREQUENCY no compose); sem
    heartbeat nem estado final por 90 s, esta automation marca o run como
    Crashed e a fila volta a andar."""
    return Automation(
        name=AUTOMATION_ZUMBI,
        description="Marca como Crashed o flow run que parou de mandar heartbeat (worker morto).",
        trigger=EventTrigger(
            after={"prefect.flow-run.heartbeat"},
            expect={
                "prefect.flow-run.heartbeat",
                "prefect.flow-run.Completed",
                "prefect.flow-run.Failed",
                "prefect.flow-run.Cancelled",
                "prefect.flow-run.Crashed",
            },
            match=ResourceSpecification({"prefect.resource.id": ["prefect.flow-run.*"]}),
            for_each={"prefect.resource.id"},
            posture=Posture.Proactive,
            threshold=1,
            within=timedelta(seconds=90),
        ),
        actions=[ChangeFlowRunState(
            state=StateType.CRASHED,
            message="Run sem heartbeat por 90 s: o processo que o executava morreu.",
        )],
    )


def garantir_automation_de_run_zumbi() -> str:
    """Cria a automation, ou a mantém se já existe igual.

    Recriar sem necessidade seria um bug: a automation esquece os heartbeats
    que já viu, e o deploy roda de novo a cada "docker compose up" ou "start
    worker", justamente quando um worker pode ter acabado de morrer."""
    nova = automation_de_run_zumbi()
    try:
        existente = Automation.read(name=AUTOMATION_ZUMBI)
    except ValueError:
        existente = None

    if existente is not None:
        igual = (existente.trigger.model_dump() == nova.trigger.model_dump()
                 and existente.actions == nova.actions)
        if igual:
            return "já existia, mantida"
        existente.delete()
        nova.create()
        return "definição mudou, recriada"
    nova.create()
    return "criada"


if __name__ == "__main__":
    flow.from_source(source=CODIGO, entrypoint="flows/pipeline.py:pipeline_cripto").deploy(
        name="a-cada-15-min",
        work_pool_name=POOL,
        schedule=Cron("*/15 * * * *", timezone=FUSO),
        tags=["cripto", "medalhao"],
        description="Coleta as velas de 1 h na Binance e atualiza Bronze, Silver, Gold e alertas.",
    )

    flow.from_source(source=CODIGO, entrypoint="flows/reprocessamento.py:reprocessamento").deploy(
        name="sob-demanda",
        work_pool_name=POOL,
        tags=["cripto", "medalhao"],
        description="Reconstrói Silver e Gold a partir da Bronze, sem chamar a API.",
    )

    situacao_automation = garantir_automation_de_run_zumbi()

    # primeira carga sem esperar o próximo */15; timeout=0 só enfileira
    execucao = run_deployment("pipeline-cripto/a-cada-15-min", timeout=0)
    print("Deployments: pipeline-cripto/a-cada-15-min (*/15 min, America/Sao_Paulo) "
          "e reprocessamento/sob-demanda")
    print(f"Automation {AUTOMATION_ZUMBI} ({situacao_automation}): run sem heartbeat por 90 s vira Crashed")
    print(f"Primeira carga na fila: {execucao.name}")
    print("UI: http://localhost:4200")
