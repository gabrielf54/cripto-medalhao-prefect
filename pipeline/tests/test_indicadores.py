"""Testes dos indicadores da Gold. Rodar: docker compose run --rm --no-deps worker pytest -q"""

from datetime import datetime, timedelta, timezone

import pandas as pd
import pytest

from cripto.indicadores import calcular_indicadores, rsi


def _velas(precos: list[float]) -> pd.DataFrame:
    inicio = datetime(2026, 12, 1, tzinfo=timezone.utc)
    return pd.DataFrame({
        "aberto_em": [inicio + timedelta(hours=i) for i in range(len(precos))],
        "fechamento": precos,
    })


def test_media_movel_de_9_e_a_media_das_ultimas_9_velas():
    df = calcular_indicadores(_velas([float(p) for p in range(1, 31)]))
    assert pd.isna(df.loc[7, "mm_9"])           # 8 velas ainda não bastam
    assert df.loc[8, "mm_9"] == pytest.approx(5)  # média de 1..9
    assert df.loc[29, "mm_21"] == pytest.approx(sum(range(10, 31)) / 21)


def test_rsi_e_100_quando_so_sobe_e_0_quando_so_cai():
    assert rsi(pd.Series([float(p) for p in range(1, 31)])).iloc[-1] == pytest.approx(100)
    assert rsi(pd.Series([float(p) for p in range(30, 0, -1)])).iloc[-1] == pytest.approx(0)


def test_rsi_fica_vazio_ate_ter_14_variacoes():
    valores = rsi(pd.Series([float(p) for p in range(1, 31)]))
    assert valores.iloc[:14].isna().all()
    assert valores.iloc[14:].notna().all()


def test_rsi_de_serie_alternada_fica_perto_de_50():
    precos = [100.0 + (1 if i % 2 else -1) for i in range(200)]
    assert rsi(pd.Series(precos)).iloc[-1] == pytest.approx(50, abs=3)


def test_bandas_de_bollinger_cercam_a_media():
    precos = [100.0 + (i % 5) for i in range(40)]
    df = calcular_indicadores(_velas(precos))
    ultima = df.iloc[-1]
    assert ultima["bb_inferior"] < ultima["bb_media"] < ultima["bb_superior"]
    # Preço constante: desvio zero, as bandas encostam na média.
    constante = calcular_indicadores(_velas([50.0] * 25)).iloc[-1]
    assert constante["bb_superior"] == pytest.approx(50) == constante["bb_inferior"]


def test_calculo_e_deterministico():
    """Mesma entrada, mesmo resultado: base da idempotência da Gold."""
    precos = [100 + (i * 7) % 13 for i in range(60)]
    a = calcular_indicadores(_velas(precos))
    b = calcular_indicadores(_velas(precos))
    pd.testing.assert_frame_equal(a, b)
