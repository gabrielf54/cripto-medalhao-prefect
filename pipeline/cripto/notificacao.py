"""Envio para o ntfy.sh. O que já foi enviado é controlado por gold.alertas.notificado."""

import requests

from cripto.config import TIMEOUT_HTTP_S


def enviar_ntfy(topico: str, mensagem: str) -> None:
    resposta = requests.post(
        f"https://ntfy.sh/{topico}",
        data=mensagem.encode("utf-8"),
        headers={"Title": "Alerta cripto", "Tags": "chart_with_upwards_trend"},
        timeout=TIMEOUT_HTTP_S,
    )
    resposta.raise_for_status()
