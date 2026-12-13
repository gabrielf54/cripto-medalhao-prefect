"""Refaz Silver e Gold a partir da Bronze, sem chamar a API. Uso: depois de mudar
uma validação ou um indicador. Sem agendamento (deployment reprocessamento/sob-demanda).

Se falhar no meio, Silver e Gold ficam incompletas; basta rodar de novo.
"""

from prefect import flow, get_run_logger

from cripto import banco
from cripto.ciclo_de_vida import ao_concluir, ao_falhar, ao_quebrar
from cripto.config import ATIVOS_PADRAO, INTERVALO_PADRAO
from flows.pipeline import (
    atualizar_silver,
    calcular_gold,
    publicar_painel,
    registrar_inicio,
    registrar_resumo,
)


@flow(
    name="reprocessamento",
    on_completion=[ao_concluir],
    on_failure=[ao_falhar],
    on_crashed=[ao_quebrar],
)
def reprocessamento(ativos: list[str] = ATIVOS_PADRAO, intervalo: str = INTERVALO_PADRAO) -> dict:
    logger = get_run_logger()
    registrar_inicio("reprocessamento")

    banco.apagar_silver_gold(ativos, intervalo)
    logger.info(f"Silver e Gold apagadas para {', '.join(ativos)}; reconstruindo a partir da Bronze")

    velas_novas = velas_atualizadas = 0
    for ativo in ativos:
        silver = atualizar_silver(ativo, intervalo, janela=None)  # None = todas as janelas da Bronze
        calcular_gold(ativo, intervalo)
        velas_novas += silver["novas"]
        velas_atualizadas += silver["atualizadas"]  # velas que fecharam numa coleta posterior

    publicar_painel([], [])
    resumo = {"ativos_ok": ativos, "ativos_com_falha": [], "velas_novas": velas_novas,
              "velas_atualizadas": velas_atualizadas, "alertas_novos": 0}
    registrar_resumo(resumo)
    logger.info(f"Reconstruídas {velas_novas} velas na Silver e seus indicadores na Gold")
    return resumo
