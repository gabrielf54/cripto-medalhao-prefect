"""API pública da Binance (klines) e conversão da vela crua para a Silver.

Cada vela é uma lista de 12 posições: [abertura_ms, abertura, máxima, mínima,
fechamento, volume, fechamento_ms, volume_em_reais, negócios, ...], com os
preços em texto.
"""

from datetime import datetime, timezone
from decimal import Decimal

import requests

from cripto.config import BINANCE_URLS, TIMEOUT_HTTP_S


class ErroTemporario(Exception):
    """Rede, timeout, 418/429 ou 5xx: vale tentar de novo."""


class ErroPermanente(Exception):
    """Ex.: símbolo inválido (HTTP 400). Repetir não resolve."""


def buscar_velas(ativo: str, intervalo: str, limite: int) -> tuple[list[list], str]:
    """Devolve (velas, endereço que respondeu)."""
    ultimo_erro: Exception | None = None
    for base in BINANCE_URLS:
        try:
            resposta = requests.get(
                f"{base}/api/v3/klines",
                params={"symbol": ativo, "interval": intervalo, "limit": limite},
                timeout=TIMEOUT_HTTP_S,
            )
        except requests.RequestException as erro:
            ultimo_erro = ErroTemporario(f"{base}: {erro.__class__.__name__}: {erro}")
            continue

        if resposta.status_code == 200:
            return resposta.json(), base
        # 418 é o bloqueio temporário de IP que a Binance aplica depois de muitos 429
        if resposta.status_code in (418, 429) or resposta.status_code >= 500:
            ultimo_erro = ErroTemporario(f"{base}: HTTP {resposta.status_code}")
            continue
        raise ErroPermanente(f"{ativo}: HTTP {resposta.status_code} {resposta.text[:200]}")

    raise ultimo_erro


def _instante(ms: int) -> datetime:
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc)


def converter_vela(ativo: str, intervalo: str, k: list, agora: datetime) -> dict:
    """`agora` é o horário da coleta (da Bronze), não o do processamento."""
    fechamento_ms = int(k[6])
    return {
        "ativo": ativo,
        "intervalo": intervalo,
        "aberto_em": _instante(int(k[0])),
        "fechado_em": _instante(fechamento_ms + 1),  # a API manda o último milissegundo
        "abertura": Decimal(k[1]),
        "maxima": Decimal(k[2]),
        "minima": Decimal(k[3]),
        "fechamento": Decimal(k[4]),
        "volume": Decimal(k[5]),
        "negocios": int(k[8]),
        "fechada": _instante(fechamento_ms) < agora,
    }


def vela_valida(v: dict) -> bool:
    """Preços positivos e coerentes (máxima e mínima cercam abertura e fechamento)."""
    return (
        v["minima"] > 0
        and v["maxima"] >= max(v["abertura"], v["fechamento"])
        and v["minima"] <= min(v["abertura"], v["fechamento"])
        and v["volume"] >= 0
    )
