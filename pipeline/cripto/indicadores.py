"""Indicadores técnicos da camada Gold. Funções puras: recebem e devolvem DataFrame,
sem banco e sem Prefect, para poderem ser testadas sozinhas."""

import pandas as pd

PERIODO_MM_CURTA = 9
PERIODO_MM_LONGA = 21
PERIODO_RSI = 14
PERIODO_BOLLINGER = 20
DESVIOS_BOLLINGER = 2


def rsi(fechamento: pd.Series, periodo: int = PERIODO_RSI) -> pd.Series:
    """Índice de força relativa (RSI) de Wilder, de 0 a 100.

    Compara a média das altas com a média das quedas. Acima de 70 costuma ser
    lido como "subiu demais" (sobrecomprado); abaixo de 30, "caiu demais".
    A média de Wilder é uma média exponencial com peso 1/periodo.
    """
    variacao = fechamento.diff()
    ganhos = variacao.clip(lower=0)
    perdas = -variacao.clip(upper=0)
    media_ganhos = ganhos.ewm(alpha=1 / periodo, adjust=False, min_periods=periodo).mean()
    media_perdas = perdas.ewm(alpha=1 / periodo, adjust=False, min_periods=periodo).mean()

    valor = 100 - 100 / (1 + media_ganhos / media_perdas)
    # Sem nenhuma queda no período a divisão dá infinito: o RSI é 100.
    valor = valor.where(media_perdas != 0, 100.0)
    return valor.where(media_ganhos.notna())


def calcular_indicadores(velas: pd.DataFrame) -> pd.DataFrame:
    """Recebe as velas fechadas de um ativo (colunas aberto_em e fechamento) e
    devolve uma linha por vela com médias móveis, RSI e bandas de Bollinger.
    As primeiras velas ficam sem alguns indicadores (NaN): ainda não há histórico."""
    df = velas.sort_values("aberto_em").reset_index(drop=True).copy()
    fechamento = df["fechamento"].astype(float)

    df["mm_9"] = fechamento.rolling(PERIODO_MM_CURTA).mean()
    df["mm_21"] = fechamento.rolling(PERIODO_MM_LONGA).mean()
    df["rsi_14"] = rsi(fechamento).round(2)

    media = fechamento.rolling(PERIODO_BOLLINGER).mean()
    desvio = fechamento.rolling(PERIODO_BOLLINGER).std(ddof=0)
    df["bb_media"] = media
    df["bb_superior"] = media + DESVIOS_BOLLINGER * desvio
    df["bb_inferior"] = media - DESVIOS_BOLLINGER * desvio
    return df
