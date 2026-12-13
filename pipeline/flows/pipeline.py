"""Flow principal: API da Binance → Bronze → Silver → Gold → alertas.

Roda a cada 15 minutos (agendamento em deploy.py). Para cada ativo:

  bronze: busca as velas na API e guarda a resposta crua    (em paralelo)
  silver: converte, valida e grava uma linha por vela        (depois da bronze do ativo)
  gold:   calcula médias móveis, RSI e Bollinger             (depois da silver do ativo)
  alertas: avalia as regras e grava os sinais novos          (depois da gold do ativo)

No fim, notifica os alertas pendentes e publica o painel como artifact.
Um ativo que falha não para os outros; o run termina como Failed para avisar.
"""

from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

from prefect import flow, get_run_logger, runtime, task
from prefect.artifacts import create_markdown_artifact, create_table_artifact
from prefect.events import emit_event
from prefect.futures import wait
from prefect.tasks import exponential_backoff

from cripto import banco
from cripto.alertas import avaliar
from cripto.binance import ErroTemporario, buscar_velas, converter_vela, vela_valida
from cripto.ciclo_de_vida import ao_concluir, ao_falhar, ao_quebrar, tentar_de_novo_se_temporario
from cripto.config import (
    ATIVOS_PADRAO,
    FUSO,
    INTERVALO_PADRAO,
    JANELA_ALERTAS_HORAS,
    JANELA_BRONZE_MIN,
    LIMITE_VELAS,
    topico_ntfy,
)
from cripto.indicadores import calcular_indicadores
from cripto.notificacao import enviar_ntfy


def janela_da_execucao() -> datetime:
    """Início da janela de 15 min do horário AGENDADO do run (em UTC).
    Um retry do mesmo run, ou um disparo manual nos mesmos 15 min, cai na
    mesma janela e sobrescreve a mesma linha da Bronze."""
    agendado = datetime.fromtimestamp(runtime.flow_run.scheduled_start_time.timestamp(), tz=timezone.utc)
    return agendado.replace(minute=agendado.minute - agendado.minute % JANELA_BRONZE_MIN,
                            second=0, microsecond=0)


# ---------------------------------------------------------------- Tasks

@task(
    name="bronze-coletar",
    task_run_name="bronze: {ativo}",
    retries=3,
    retry_delay_seconds=exponential_backoff(backoff_factor=3),  # espera 3 s, 6 s, 12 s
    retry_condition_fn=tentar_de_novo_se_temporario,
)
def coletar_bronze(ativo: str, intervalo: str, limite: int, janela: datetime, falhas_simuladas: int = 0) -> dict:
    logger = get_run_logger()
    tentativa = runtime.task_run.run_count
    if tentativa <= falhas_simuladas:
        # Para demonstrar a resiliência sem depender da API cair de verdade.
        raise ErroTemporario(f"{ativo}: falha simulada na tentativa {tentativa} (como um HTTP 503)")

    velas, fonte = buscar_velas(ativo, intervalo, limite)
    situacao = banco.gravar_bronze(ativo, intervalo, janela, velas, fonte, str(runtime.flow_run.id))
    logger.info(f"{ativo}: {len(velas)} velas de {fonte} na tentativa {tentativa}; "
                f"linha da Bronze {situacao} (janela {janela:%d/%m %H:%M} UTC)")
    return {"velas": len(velas), "bronze": situacao}


@task(name="silver-atualizar", task_run_name="silver: {ativo}", retries=2, retry_delay_seconds=5,
      retry_condition_fn=tentar_de_novo_se_temporario)
def atualizar_silver(ativo: str, intervalo: str, janela: datetime | None) -> dict:
    """Lê a Bronze (da janela, ou toda ela no reprocessamento), converte e grava as velas."""
    logger = get_run_logger()
    velas = []
    for coletado_em, cruas in banco.ler_bronze(ativo, intervalo, janela):
        # A vela é "fechada" se já tinha terminado quando foi coletada.
        velas += [converter_vela(ativo, intervalo, k, coletado_em) for k in cruas]

    validas = [v for v in velas if vela_valida(v)]
    rejeitadas = len(velas) - len(validas)
    if rejeitadas:
        logger.warning(f"{ativo}: {rejeitadas} velas rejeitadas pela validação")

    resultado = banco.gravar_velas(validas)
    logger.info(f"{ativo}: {resultado['novas']} novas, {resultado['atualizadas']} atualizadas, "
                f"{resultado['sem_mudanca']} sem mudança")
    return {**resultado, "rejeitadas": rejeitadas}


@task(name="gold-calcular", task_run_name="gold: {ativo}", retries=2, retry_delay_seconds=5,
      retry_condition_fn=tentar_de_novo_se_temporario)
def calcular_gold(ativo: str, intervalo: str) -> dict:
    logger = get_run_logger()
    velas = banco.ler_velas_fechadas(ativo, intervalo)
    resultado = banco.gravar_indicadores(ativo, intervalo, calcular_indicadores(velas))
    logger.info(f"{ativo}: indicadores de {len(velas)} velas fechadas; {resultado['novos']} novos, "
                f"{resultado['alterados']} alterados, {resultado['sem_mudanca']} sem mudança")
    return resultado


@task(name="alertas-avaliar", task_run_name="alertas: {ativo}", retries=2, retry_delay_seconds=5,
      retry_condition_fn=tentar_de_novo_se_temporario)
def avaliar_alertas(ativo: str, intervalo: str) -> list[dict]:
    logger = get_run_logger()
    desde = datetime.now(timezone.utc) - timedelta(hours=JANELA_ALERTAS_HORAS)
    encontrados = avaliar(ativo, intervalo, banco.ler_indicadores(ativo, intervalo), desde)
    novos = banco.gravar_alertas(encontrados, str(runtime.flow_run.id))

    for alerta in novos:
        logger.warning(f"ALERTA {alerta['mensagem']}")
        # Evento próprio: aparece no Event Feed da interface e pode disparar Automations.
        emit_event(
            event=f"cripto.alerta.{alerta['tipo'].lower()}",
            resource={"prefect.resource.id": f"cripto.ativo.{ativo}", "prefect.resource.name": ativo},
            payload={"mensagem": alerta["mensagem"], "valor": alerta["valor"]},
        )
    logger.info(f"{ativo}: {len(encontrados)} sinais nas últimas {JANELA_ALERTAS_HORAS} h; "
                f"{len(novos)} novos, {len(encontrados) - len(novos)} já estavam gravados")
    return novos


@task(name="notificar", retries=2, retry_delay_seconds=10)
def notificar() -> int:
    logger = get_run_logger()
    topico = topico_ntfy()
    if not topico:
        logger.info("NTFY_TOPICO vazio: os alertas ficam no banco e na interface do Prefect")
        return 0
    pendentes = banco.alertas_a_notificar(JANELA_ALERTAS_HORAS)
    for alerta in pendentes:
        enviar_ntfy(topico, alerta["mensagem"])
        banco.marcar_notificado(alerta["id"])
    logger.info(f"{len(pendentes)} alertas enviados ao ntfy")
    return len(pendentes)


def _br(valor) -> str:
    if valor is None:
        return "-"
    return f"{valor:,.2f}".replace(",", "X").replace(".", ",").replace("X", ".")


@task(name="publicar-painel")
def publicar_painel(novos_alertas: list[dict], com_falha: list[str]) -> None:
    """Artifact com a última leitura de cada ativo: aparece na aba Artifacts do run."""
    linhas = [
        "| Ativo | Vela (Brasília) | Fechamento (R$) | MM 9 | MM 21 | RSI 14 | Tendência | Leitura do RSI |",
        "|---|---|---:|---:|---:|---:|---|---|",
    ]
    for p in banco.painel():
        linhas.append(f"| {p['ativo']} | {p['vela_brt']:%d/%m %H:%M} | {_br(p['fechamento'])} | {_br(p['mm_9'])} "
                      f"| {_br(p['mm_21'])} | {_br(p['rsi_14'])} | {p['tendencia']} | {p['leitura_rsi']} |")
    texto = "# Painel cripto\n\n" + "\n".join(linhas)
    texto += f"\n\n**Alertas novos nesta execução:** {len(novos_alertas)}"
    if com_falha:
        texto += f"\n\n**Ativos com falha:** {', '.join(com_falha)}"
    create_markdown_artifact(key="painel-cripto", markdown=texto, description="Última leitura de cada ativo")

    if novos_alertas:
        create_table_artifact(
            key="alertas-novos",
            table=[{"ativo": a["ativo"], "tipo": a["tipo"], "mensagem": a["mensagem"],
                    "vela (Brasília)": a["aberto_em"].astimezone(ZoneInfo(FUSO)).strftime("%d/%m %H:%M")} for a in novos_alertas],
            description="Alertas criados nesta execução",
        )


# ---------------------------------------------------------------- Flow

@flow(
    name="pipeline-cripto",
    on_completion=[ao_concluir],
    on_failure=[ao_falhar],
    on_crashed=[ao_quebrar],
)
def pipeline_cripto(
    ativos: list[str] = ATIVOS_PADRAO,
    intervalo: str = INTERVALO_PADRAO,
    limite: int = LIMITE_VELAS,
    falhas_simuladas: int = 0,
) -> dict:
    logger = get_run_logger()
    id_execucao = str(runtime.flow_run.id)
    banco.registrar_inicio(id_execucao, "pipeline-cripto")
    janela = janela_da_execucao()
    logger.info(f"Ativos: {', '.join(ativos)} | velas de {intervalo} | janela da Bronze {janela:%d/%m %H:%M} UTC")

    # Cada ativo tem sua cadeia bronze → silver → gold → alertas. As cadeias
    # rodam em paralelo; dentro de uma cadeia, cada etapa espera a anterior.
    cadeias = {}
    for ativo in ativos:
        bronze = coletar_bronze.submit(ativo, intervalo, limite, janela, falhas_simuladas)
        silver = atualizar_silver.submit(ativo, intervalo, janela, wait_for=[bronze])
        gold = calcular_gold.submit(ativo, intervalo, wait_for=[silver])
        alertas = avaliar_alertas.submit(ativo, intervalo, wait_for=[gold])
        cadeias[ativo] = {"bronze": bronze, "silver": silver, "gold": gold, "alertas": alertas}
    wait([f for cadeia in cadeias.values() for f in cadeia.values()])

    ativos_ok, com_falha, novos_alertas = [], [], []
    velas_novas = velas_atualizadas = 0
    for ativo, cadeia in cadeias.items():
        etapa_com_erro = next((nome for nome, f in cadeia.items() if not f.state.is_completed()), None)
        if etapa_com_erro:
            com_falha.append(ativo)
            logger.error(f"{ativo}: parou na etapa {etapa_com_erro} ({cadeia[etapa_com_erro].state.message})")
            continue
        ativos_ok.append(ativo)
        silver = cadeia["silver"].result()
        velas_novas += silver["novas"]
        velas_atualizadas += silver["atualizadas"]
        novos_alertas += cadeia["alertas"].result()

    # Notificação é secundária: se o ntfy falhar, os alertas ficam pendentes
    # no banco e saem na próxima execução. O pipeline não falha por isso.
    estado_notificacao = notificar(return_state=True)
    if not estado_notificacao.is_completed():
        logger.warning(f"Notificação falhou; os alertas saem na próxima execução ({estado_notificacao.message})")

    if ativos_ok:
        publicar_painel(novos_alertas, com_falha)

    resumo = {
        "ativos_ok": ativos_ok,
        "ativos_com_falha": com_falha,
        "velas_novas": velas_novas,
        "velas_atualizadas": velas_atualizadas,
        "alertas_novos": len(novos_alertas),
    }
    banco.registrar_resumo(id_execucao, resumo)
    logger.info(f"Resumo: {resumo}")

    if not ativos_ok:
        raise RuntimeError(f"Nenhum ativo processado. Com falha: {', '.join(com_falha)}.")
    if com_falha:
        raise RuntimeError(f"Ativos com falha: {', '.join(com_falha)}. Os demais foram gravados.")
    return resumo


if __name__ == "__main__":
    pipeline_cripto()
