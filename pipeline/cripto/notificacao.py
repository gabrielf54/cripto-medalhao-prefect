"""Envio de alerta para o celular pelo ntfy.sh (opcional, sem cadastro).

Funciona como uma caixa de saída: o alerta fica gravado com notificado = false
e só vira true depois que o envio deu certo. Se o ntfy cair, a próxima
execução manda os pendentes, e nenhum alerta sai duas vezes.
"""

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
