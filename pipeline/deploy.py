"""Registra os deployments e põe a primeira carga na fila.

Roda no serviço deploy, na mesma imagem do worker: o caminho registrado
(/opt/pipeline) tem que ser o mesmo que o worker enxerga. Rodar de novo só
atualiza os deployments.
"""

from pathlib import Path

from prefect import flow
from prefect.deployments import run_deployment
from prefect.schedules import Cron

from cripto.config import FUSO

POOL = "cripto"
CODIGO = str(Path(__file__).parent)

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

    # primeira carga sem esperar o próximo */15; timeout=0 só enfileira
    execucao = run_deployment("pipeline-cripto/a-cada-15-min", timeout=0)
    print("Deployments: pipeline-cripto/a-cada-15-min (*/15 min, America/Sao_Paulo) "
          "e reprocessamento/sob-demanda")
    print(f"Primeira carga na fila: {execucao.name}")
    print("UI: http://localhost:4200")
