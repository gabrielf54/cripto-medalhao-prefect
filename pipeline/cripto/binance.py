"""Cliente da API pública da Binance (velas/klines) e conversão para a Silver.

A API não pede chave. Cada vela vem como uma lista de 12 posições:
[abertura_ms, abertura, máxima, mínima, fechamento, volume, fechamento_ms,
 volume_em_reais, negócios, ...]. Os preços vêm como texto.
"""

from datetime import datetime, timezone
from decimal import Decimal

import requests

from cripto.config import BINANCE_URLS, TIMEOUT_HTTP_S


class ErroTemporario(Exception):
    """Falha que pode passar sozinha: rede, timeout, limite de chamadas (429), erro 5xx.
    Só esse tipo de erro faz o Prefect tentar de novo."""


class ErroPermanente(Exception):
    """Falha que não passa tentando de novo, por exemplo um ativo que não existe (HTTP 400)."""


def buscar_velas(ativo: str, intervalo: str, limite: int) -> tuple[list[list], str]:
    """Devolve (velas, endereço que respondeu). Tenta cada endereço da Binance em ordem."""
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
        if resposta.status_code in (418, 429) or resposta.status_code >= 500:
            ultimo_erro = ErroTemporario(f"{base}: HTTP {resposta.status_code}")
            continue
        raise ErroPermanente(f"{ativo}: HTTP {resposta.status_code} {resposta.text[:200]}")

    raise ultimo_erro


def _instante(ms: int) -> datetime:
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc)


def converter_vela(ativo: str, intervalo: str, k: list, agora: datetime) -> dict:
    """Uma vela crua da API → um registro tipado da Silver."""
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
    """Regras de qualidade da Silver: preços positivos e coerentes entre si."""
    return (
        v["minima"] > 0
        and v["maxima"] >= max(v["abertura"], v["fechamento"])
        and v["minima"] <= min(v["abertura"], v["fechamento"])
        and v["volume"] >= 0
    )
