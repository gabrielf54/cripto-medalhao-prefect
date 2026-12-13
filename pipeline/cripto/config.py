"""Parâmetros do pipeline num lugar só."""

import os

FUSO = "America/Sao_Paulo"

# Pares negociados em reais na Binance.
ATIVOS_PADRAO = ["BTCBRL", "ETHBRL", "SOLBRL"]

# Velas (candles) de 1 hora; cada coleta traz as últimas 200 (pouco mais de 8 dias).
INTERVALO_PADRAO = "1h"
LIMITE_VELAS = 200

# A API de dados públicos da Binance tem dois endereços. Se o primeiro falhar,
# a coleta tenta o segundo antes de gastar uma nova tentativa (retry).
BINANCE_URLS = [
    "https://data-api.binance.vision",
    "https://api.binance.com",
]
TIMEOUT_HTTP_S = 10

# A janela da Bronze: execuções dentro dos mesmos 15 minutos gravam na mesma linha.
JANELA_BRONZE_MIN = 15

# Regras de alerta.
RSI_SOBRECOMPRA = 70
RSI_SOBREVENDA = 30
JANELA_ALERTAS_HORAS = 24  # só avalia velas fechadas nas últimas 24 h


def url_banco() -> str:
    return os.environ["DADOS_DB_URL"]


def topico_ntfy() -> str:
    return os.environ.get("NTFY_TOPICO", "").strip()
