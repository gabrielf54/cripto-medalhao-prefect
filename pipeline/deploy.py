"""Registra os deployments no Prefect server e dispara a primeira carga.

Roda no serviço "deploy" do docker-compose, dentro da mesma imagem do worker,
para o caminho do código registrado (/opt/pipeline) ser o mesmo que o worker
enxerga. Pode rodar de novo: os deployments são atualizados, não duplicados.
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

    # Primeira carga logo após subir, sem esperar o próximo horário do agendamento.
    # timeout=0: só coloca na fila; quem executa é o worker.
    execucao = run_deployment("pipeline-cripto/a-cada-15-min", timeout=0)
    print("Deployments: pipeline-cripto/a-cada-15-min (*/15 min, America/Sao_Paulo) "
          "e reprocessamento/sob-demanda")
    print(f"Primeira carga na fila: {execucao.name}")
    print("UI: http://localhost:4200")
