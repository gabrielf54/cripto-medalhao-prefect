"""Testes das regras de alerta e da conversão das velas."""

from datetime import datetime, timedelta, timezone
from decimal import Decimal

import pandas as pd

from cripto.alertas import avaliar
from cripto.binance import converter_vela, vela_valida

INICIO = datetime(2026, 12, 1, tzinfo=timezone.utc)


def _linhas(*valores: dict) -> pd.DataFrame:
    base = {"fechamento": 100.0, "mm_9": 100.0, "mm_21": 100.0, "rsi_14": 50.0,
            "bb_superior": 110.0, "bb_inferior": 90.0}
    return pd.DataFrame([
        {"aberto_em": INICIO + timedelta(hours=i), **base, **v} for i, v in enumerate(valores)
    ])


def _tipos(df: pd.DataFrame, desde=INICIO) -> list[str]:
    return [a["tipo"] for a in avaliar("BTCBRL", "1h", df, desde)]


def test_rsi_dispara_so_quando_cruza_70():
    df = _linhas({"rsi_14": 65}, {"rsi_14": 72}, {"rsi_14": 75}, {"rsi_14": 71})
    assert _tipos(df) == ["RSI_SOBRECOMPRA"]  # uma vez, não três


def test_rsi_sobrevenda():
    assert _tipos(_linhas({"rsi_14": 35}, {"rsi_14": 28})) == ["RSI_SOBREVENDA"]


def test_cruzamento_das_medias():
    df = _linhas({"mm_9": 99, "mm_21": 100}, {"mm_9": 101, "mm_21": 100}, {"mm_9": 99, "mm_21": 100})
    assert _tipos(df) == ["CRUZAMENTO_ALTA", "CRUZAMENTO_BAIXA"]


def test_rompimento_das_bandas():
    df = _linhas({"fechamento": 105}, {"fechamento": 112}, {"fechamento": 95}, {"fechamento": 85})
    assert _tipos(df) == ["ROMPEU_BANDA_SUPERIOR", "ROMPEU_BANDA_INFERIOR"]


def test_sem_historico_nao_dispara():
    df = _linhas({"rsi_14": float("nan"), "mm_9": float("nan")}, {"rsi_14": 80, "mm_9": 120})
    assert _tipos(df) == []


def test_respeita_a_janela_de_avaliacao():
    df = _linhas({"rsi_14": 65}, {"rsi_14": 72})
    assert _tipos(df, desde=INICIO + timedelta(hours=5)) == []


def test_mensagem_em_reais():
    df = _linhas({"fechamento": 105}, {"fechamento": 112345.6, "bb_superior": 112000})
    assert "R$ 112.345,60" in avaliar("BTCBRL", "1h", df, INICIO)[0]["mensagem"]


KLINE = [1797166800000, "275429.00", "277255.00", "275057.00", "276185.00", "3.6",
         1797170399999, "993987.96", 1087, "1.26", "348571.67", "0"]


def test_converter_vela_da_api():
    fim_da_vela = datetime.fromtimestamp(1797170400, tz=timezone.utc)
    v = converter_vela("BTCBRL", "1h", KLINE, agora=fim_da_vela + timedelta(minutes=1))
    assert v["aberto_em"] == datetime.fromtimestamp(1797166800, tz=timezone.utc)
    assert v["fechado_em"] == fim_da_vela
    assert v["fechamento"] == Decimal("276185.00")
    assert v["negocios"] == 1087
    assert v["fechada"] is True
    assert vela_valida(v)


def test_vela_coletada_antes_do_fim_fica_aberta():
    agora = datetime.fromtimestamp(1797168000, tz=timezone.utc)  # no meio da hora
    assert converter_vela("BTCBRL", "1h", KLINE, agora)["fechada"] is False


def test_vela_incoerente_e_rejeitada():
    ruim = list(KLINE)
    ruim[2] = "1.00"  # máxima menor que a abertura
    assert not vela_valida(converter_vela("BTCBRL", "1h", ruim, INICIO))
