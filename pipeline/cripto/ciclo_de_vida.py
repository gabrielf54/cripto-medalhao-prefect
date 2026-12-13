"""Hooks de ciclo de vida dos flows e a regra de retry das tasks.

O Prefect chama os hooks quando o flow termina: on_completion (deu certo),
on_failure (terminou com erro) e on_crashed (o processo morreu no meio).
Eles fecham a linha da execução em controle.execucoes, para o histórico ficar
no banco mesmo que a interface do Prefect seja apagada.
"""

import psycopg

from cripto import banco
from cripto.binance import ErroTemporario


def _registrar(flow_run, estado: str, state) -> None:
    try:
        banco.registrar_fim(str(flow_run.id), estado, state.message)
    except Exception as erro:  # o hook não pode derrubar nada; só avisa
        print(f"Hook não conseguiu gravar o fim da execução: {erro}")


def ao_concluir(flow, flow_run, state) -> None:
    _registrar(flow_run, "sucesso", state)


def ao_falhar(flow, flow_run, state) -> None:
    _registrar(flow_run, "falha", state)


def ao_quebrar(flow, flow_run, state) -> None:
    _registrar(flow_run, "crash", state)


def tentar_de_novo_se_temporario(task, task_run, state) -> bool:
    """Decide se uma task com erro ganha nova tentativa. Só vale tentar de novo
    quando o erro pode passar sozinho (API instável, limite de chamadas, banco
    fora do ar por um instante). Ativo inexistente não passa: falha na hora."""
    try:
        state.result()
    except (ErroTemporario, psycopg.OperationalError):
        return True
    except Exception:
        return False
    return False
