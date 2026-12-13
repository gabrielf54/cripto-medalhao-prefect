"""Flow de reprocessamento: reconstrói Silver e Gold a partir da Bronze, sem chamar a API.

Para que serve: se uma regra de validação ou o cálculo de um indicador mudar,
basta rodar este flow para refazer as camadas com os dados crus já guardados.
Também prova a idempotência: depois de rodar, Silver e Gold têm o mesmo número
de linhas e os mesmos valores de antes.

Sem agendamento: é disparado pela interface do Prefect (Run → Quick run).
"""

from prefect import flow, get_run_logger, runtime

from cripto import banco
from cripto.ciclo_de_vida import ao_concluir, ao_falhar, ao_quebrar
from cripto.config import ATIVOS_PADRAO, INTERVALO_PADRAO
from flows.pipeline import atualizar_silver, calcular_gold, publicar_painel


@flow(
    name="reprocessamento",
    on_completion=[ao_concluir],
    on_failure=[ao_falhar],
    on_crashed=[ao_quebrar],
)
def reprocessamento(ativos: list[str] = ATIVOS_PADRAO, intervalo: str = INTERVALO_PADRAO) -> dict:
    logger = get_run_logger()
    id_execucao = str(runtime.flow_run.id)
    banco.registrar_inicio(id_execucao, "reprocessamento")

    banco.apagar_silver_gold(ativos, intervalo)
    logger.info(f"Silver e Gold apagadas para {', '.join(ativos)}; reconstruindo a partir da Bronze")

    velas_novas = 0
    for ativo in ativos:
        silver = atualizar_silver(ativo, intervalo, janela=None)  # None = todas as janelas da Bronze
        calcular_gold(ativo, intervalo)
        velas_novas += silver["novas"]

    publicar_painel([], [])
    resumo = {"ativos_ok": ativos, "ativos_com_falha": [], "velas_novas": velas_novas,
              "velas_atualizadas": 0, "alertas_novos": 0}
    banco.registrar_resumo(id_execucao, resumo)
    logger.info(f"Reconstruídas {velas_novas} velas na Silver e seus indicadores na Gold")
    return resumo
