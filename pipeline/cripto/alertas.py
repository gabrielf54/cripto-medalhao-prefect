"""Regras de alerta. Funções puras, testadas em tests/test_alertas.py.

Cada regra olha a vela e a anterior e só dispara no momento em que a condição
começa (o "cruzamento"). Assim um ativo que passa 10 horas sobrecomprado gera
um alerta, não dez.
"""

from datetime import datetime
from zoneinfo import ZoneInfo

import pandas as pd

from cripto.config import FUSO, RSI_SOBRECOMPRA, RSI_SOBREVENDA


def _preco(valor: float) -> str:
    return f"R$ {valor:,.2f}".replace(",", "X").replace(".", ",").replace("X", ".")


def _regras(ativo: str, anterior: pd.Series, atual: pd.Series) -> list[tuple[str, float, str]]:
    """Devolve (tipo, valor, mensagem) de cada regra que disparou nesta vela."""
    disparos = []
    ativo = f"{ativo} (vela das {atual['aberto_em'].astimezone(ZoneInfo(FUSO)):%d/%m %H:%M})"

    def tem(*colunas):
        return all(pd.notna(anterior[c]) and pd.notna(atual[c]) for c in colunas)

    if tem("rsi_14"):
        if atual["rsi_14"] >= RSI_SOBRECOMPRA and anterior["rsi_14"] < RSI_SOBRECOMPRA:
            disparos.append(("RSI_SOBRECOMPRA", atual["rsi_14"],
                             f"{ativo}: RSI subiu para {atual['rsi_14']:.1f} (acima de {RSI_SOBRECOMPRA})"))
        if atual["rsi_14"] <= RSI_SOBREVENDA and anterior["rsi_14"] > RSI_SOBREVENDA:
            disparos.append(("RSI_SOBREVENDA", atual["rsi_14"],
                             f"{ativo}: RSI caiu para {atual['rsi_14']:.1f} (abaixo de {RSI_SOBREVENDA})"))

    if tem("mm_9", "mm_21"):
        if atual["mm_9"] > atual["mm_21"] and anterior["mm_9"] <= anterior["mm_21"]:
            disparos.append(("CRUZAMENTO_ALTA", atual["fechamento"],
                             f"{ativo}: média de 9 cruzou a de 21 para cima a {_preco(atual['fechamento'])}"))
        if atual["mm_9"] < atual["mm_21"] and anterior["mm_9"] >= anterior["mm_21"]:
            disparos.append(("CRUZAMENTO_BAIXA", atual["fechamento"],
                             f"{ativo}: média de 9 cruzou a de 21 para baixo a {_preco(atual['fechamento'])}"))

    if tem("bb_superior", "bb_inferior"):
        if atual["fechamento"] > atual["bb_superior"] and anterior["fechamento"] <= anterior["bb_superior"]:
            disparos.append(("ROMPEU_BANDA_SUPERIOR", atual["fechamento"],
                             f"{ativo}: fechou a {_preco(atual['fechamento'])}, acima da banda de Bollinger"))
        if atual["fechamento"] < atual["bb_inferior"] and anterior["fechamento"] >= anterior["bb_inferior"]:
            disparos.append(("ROMPEU_BANDA_INFERIOR", atual["fechamento"],
                             f"{ativo}: fechou a {_preco(atual['fechamento'])}, abaixo da banda de Bollinger"))

    return disparos


def avaliar(ativo: str, intervalo: str, indicadores: pd.DataFrame, desde: datetime) -> list[dict]:
    """Avalia as velas abertas a partir de `desde` e devolve os alertas encontrados."""
    df = indicadores.sort_values("aberto_em").reset_index(drop=True)
    for coluna in ("fechamento", "mm_9", "mm_21", "rsi_14", "bb_superior", "bb_inferior"):
        df[coluna] = df[coluna].astype(float)

    alertas = []
    for i in range(1, len(df)):
        atual = df.iloc[i]
        if atual["aberto_em"] < desde:
            continue
        for tipo, valor, mensagem in _regras(ativo, df.iloc[i - 1], atual):
            alertas.append({
                "ativo": ativo,
                "intervalo": intervalo,
                "aberto_em": atual["aberto_em"],
                "tipo": tipo,
                "valor": float(valor),
                "mensagem": mensagem,
            })
    return alertas
