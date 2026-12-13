"""Leituras e upserts no dados-db.

RETURNING (xmax = 0) é true quando o INSERT criou a linha e false quando caiu
no DO UPDATE. Se o WHERE do DO UPDATE barrar a atualização, não volta linha.
"""

from datetime import datetime

import pandas as pd
import psycopg
from psycopg.types.json import Jsonb

from cripto.config import url_banco


def conectar() -> psycopg.Connection:
    return psycopg.connect(url_banco(), connect_timeout=10)


# --- Bronze

def gravar_bronze(ativo: str, intervalo: str, janela: datetime, velas: list[list],
                  fonte: str, flow_run_id: str, coletado_em: datetime) -> str:
    """Guarda a resposta crua da API. Mesma janela de 15 min = mesma linha.
    `coletado_em` é o instante da chamada à API, não o da gravação."""
    with conectar() as conexao:
        linha = conexao.execute(
            """
            INSERT INTO bronze.coleta_binance
                (ativo, intervalo, janela, payload, qtd_velas, fonte, flow_run_id, coletado_em)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (ativo, intervalo, janela) DO UPDATE SET
                payload = EXCLUDED.payload,
                qtd_velas = EXCLUDED.qtd_velas,
                fonte = EXCLUDED.fonte,
                flow_run_id = EXCLUDED.flow_run_id,
                coletado_em = EXCLUDED.coletado_em
            RETURNING (xmax = 0)
            """,
            (ativo, intervalo, janela, Jsonb(velas), len(velas), fonte, flow_run_id, coletado_em),
        ).fetchone()
    return "inserida" if linha[0] else "sobrescrita"


def ler_bronze(ativo: str, intervalo: str, janela: datetime | None = None) -> list[tuple[datetime, list]]:
    """(coletado_em, velas cruas) de uma janela. Sem janela, todas, da mais antiga
    para a mais nova: a mais nova tem que ser a última a passar pelo upsert."""
    filtro = "AND janela = %s" if janela is not None else ""
    parametros = (ativo, intervalo, janela) if janela is not None else (ativo, intervalo)
    with conectar() as conexao:
        return conexao.execute(
            f"""
            SELECT coletado_em, payload FROM bronze.coleta_binance
            WHERE ativo = %s AND intervalo = %s {filtro}
            ORDER BY janela
            """,
            parametros,
        ).fetchall()


# --- Silver

def gravar_velas(velas: list[dict]) -> dict:
    """Upsert das velas. Vela fechada não muda mais, então só a aberta é atualizada."""
    novas = atualizadas = 0
    with conectar() as conexao:
        for v in velas:
            linha = conexao.execute(
                """
                INSERT INTO silver.velas
                    (ativo, intervalo, aberto_em, fechado_em, abertura, maxima, minima,
                     fechamento, volume, negocios, fechada)
                VALUES (%(ativo)s, %(intervalo)s, %(aberto_em)s, %(fechado_em)s, %(abertura)s,
                        %(maxima)s, %(minima)s, %(fechamento)s, %(volume)s, %(negocios)s, %(fechada)s)
                ON CONFLICT (ativo, intervalo, aberto_em) DO UPDATE SET
                    maxima = EXCLUDED.maxima,
                    minima = EXCLUDED.minima,
                    fechamento = EXCLUDED.fechamento,
                    volume = EXCLUDED.volume,
                    negocios = EXCLUDED.negocios,
                    fechada = EXCLUDED.fechada,
                    atualizado_em = now()
                WHERE silver.velas.fechada = false
                RETURNING (xmax = 0)
                """,
                v,
            ).fetchone()
            if linha is None:
                continue  # já estava fechada: nada a mudar
            if linha[0]:
                novas += 1
            else:
                atualizadas += 1
    return {"novas": novas, "atualizadas": atualizadas, "sem_mudanca": len(velas) - novas - atualizadas}


def ler_velas_fechadas(ativo: str, intervalo: str) -> pd.DataFrame:
    with conectar() as conexao:
        linhas = conexao.execute(
            """
            SELECT aberto_em, fechamento FROM silver.velas
            WHERE ativo = %s AND intervalo = %s AND fechada
            ORDER BY aberto_em
            """,
            (ativo, intervalo),
        ).fetchall()
    return pd.DataFrame(linhas, columns=["aberto_em", "fechamento"])


def ler_indicadores(ativo: str, intervalo: str) -> pd.DataFrame:
    with conectar() as conexao:
        linhas = conexao.execute(
            """
            SELECT aberto_em, fechamento, mm_9, mm_21, rsi_14, bb_superior, bb_inferior
            FROM gold.indicadores WHERE ativo = %s AND intervalo = %s
            ORDER BY aberto_em
            """,
            (ativo, intervalo),
        ).fetchall()
    return pd.DataFrame(linhas, columns=["aberto_em", "fechamento", "mm_9", "mm_21",
                                         "rsi_14", "bb_superior", "bb_inferior"])


# --- Gold

COLUNAS_GOLD = ["fechamento", "mm_9", "mm_21", "rsi_14", "bb_media", "bb_superior", "bb_inferior"]


def gravar_indicadores(ativo: str, intervalo: str, df: pd.DataFrame) -> dict:
    """Upsert dos indicadores. Só reescreve a linha se algum valor mudou."""
    novos = alterados = 0
    with conectar() as conexao:
        for registro in df.to_dict("records"):
            valores = {c: (None if pd.isna(registro[c]) else round(float(registro[c]), 8)) for c in COLUNAS_GOLD}
            linha = conexao.execute(
                """
                INSERT INTO gold.indicadores
                    (ativo, intervalo, aberto_em, fechamento, mm_9, mm_21, rsi_14,
                     bb_media, bb_superior, bb_inferior)
                VALUES (%(ativo)s, %(intervalo)s, %(aberto_em)s, %(fechamento)s, %(mm_9)s, %(mm_21)s,
                        %(rsi_14)s, %(bb_media)s, %(bb_superior)s, %(bb_inferior)s)
                ON CONFLICT (ativo, intervalo, aberto_em) DO UPDATE SET
                    fechamento = EXCLUDED.fechamento,
                    mm_9 = EXCLUDED.mm_9,
                    mm_21 = EXCLUDED.mm_21,
                    rsi_14 = EXCLUDED.rsi_14,
                    bb_media = EXCLUDED.bb_media,
                    bb_superior = EXCLUDED.bb_superior,
                    bb_inferior = EXCLUDED.bb_inferior,
                    calculado_em = now()
                WHERE (gold.indicadores.fechamento, gold.indicadores.mm_9, gold.indicadores.mm_21,
                       gold.indicadores.rsi_14, gold.indicadores.bb_superior, gold.indicadores.bb_inferior)
                      IS DISTINCT FROM
                      (EXCLUDED.fechamento, EXCLUDED.mm_9, EXCLUDED.mm_21,
                       EXCLUDED.rsi_14, EXCLUDED.bb_superior, EXCLUDED.bb_inferior)
                RETURNING (xmax = 0)
                """,
                {"ativo": ativo, "intervalo": intervalo, "aberto_em": registro["aberto_em"], **valores},
            ).fetchone()
            if linha is None:
                continue
            if linha[0]:
                novos += 1
            else:
                alterados += 1
    return {"novos": novos, "alterados": alterados, "sem_mudanca": len(df) - novos - alterados}


def gravar_alertas(alertas: list[dict], flow_run_id: str) -> list[dict]:
    """Devolve só os alertas que entraram agora; repetido cai no DO NOTHING."""
    novos = []
    with conectar() as conexao:
        for a in alertas:
            linha = conexao.execute(
                """
                INSERT INTO gold.alertas (ativo, intervalo, aberto_em, tipo, valor, mensagem, flow_run_id)
                VALUES (%(ativo)s, %(intervalo)s, %(aberto_em)s, %(tipo)s, %(valor)s, %(mensagem)s, %(flow_run_id)s)
                ON CONFLICT (ativo, intervalo, aberto_em, tipo) DO NOTHING
                RETURNING id
                """,
                {**a, "flow_run_id": flow_run_id},
            ).fetchone()
            if linha is not None:
                novos.append({**a, "id": linha[0]})
    return novos


def alertas_a_notificar(horas: int) -> list[dict]:
    """Alertas ainda não enviados, inclusive os de runs em que o ntfy falhou."""
    with conectar() as conexao:
        linhas = conexao.execute(
            """
            SELECT id, mensagem FROM gold.alertas
            WHERE NOT notificado AND criado_em > now() - make_interval(hours => %s)
            ORDER BY id
            """,
            (horas,),
        ).fetchall()
    return [{"id": i, "mensagem": m} for i, m in linhas]


def marcar_notificado(id_alerta: int) -> None:
    with conectar() as conexao:
        conexao.execute("UPDATE gold.alertas SET notificado = true WHERE id = %s", (id_alerta,))


def painel() -> list[dict]:
    with conectar() as conexao:
        cursor = conexao.execute("SELECT * FROM gold.painel ORDER BY ativo")
        colunas = [c.name for c in cursor.description]
        return [dict(zip(colunas, linha)) for linha in cursor.fetchall()]


# --- Reprocessamento

def apagar_silver_gold(ativos: list[str], intervalo: str) -> None:
    """Os alertas não são apagados: eles registram o que já foi avisado."""
    with conectar() as conexao:
        conexao.execute("DELETE FROM gold.indicadores WHERE ativo = ANY(%s) AND intervalo = %s", (ativos, intervalo))
        conexao.execute("DELETE FROM silver.velas WHERE ativo = ANY(%s) AND intervalo = %s", (ativos, intervalo))


# --- Controle

def registrar_inicio(flow_run_id: str, flow: str) -> int:
    """Abre a linha do run e fecha as que ficaram 'rodando' para trás.

    O pool roda um flow por vez, então qualquer outra linha 'rodando' é de um
    run que morreu sem rodar o hook (worker ou banco caiu no meio). Devolve
    quantas linhas foram fechadas assim."""
    with conectar() as conexao:
        orfas = conexao.execute(
            """
            UPDATE controle.execucoes SET
                estado = 'crash', fim = now(),
                mensagem = 'Interrompido sem chegar ao fim; fechado pela execução seguinte'
            WHERE estado = 'rodando' AND flow_run_id <> %s
            """,
            (flow_run_id,),
        ).rowcount
        conexao.execute(
            """
            INSERT INTO controle.execucoes (flow_run_id, flow) VALUES (%s, %s)
            ON CONFLICT (flow_run_id) DO UPDATE SET estado = 'rodando', inicio = now(), fim = NULL
            """,
            (flow_run_id, flow),
        )
    return orfas


def registrar_resumo(flow_run_id: str, resumo: dict) -> None:
    with conectar() as conexao:
        conexao.execute(
            """
            UPDATE controle.execucoes SET
                ativos_ok = %(ativos_ok)s, ativos_com_falha = %(ativos_com_falha)s,
                velas_novas = %(velas_novas)s, velas_atualizadas = %(velas_atualizadas)s,
                alertas_novos = %(alertas_novos)s
            WHERE flow_run_id = %(flow_run_id)s
            """,
            {**resumo, "flow_run_id": flow_run_id},
        )


def registrar_fim(flow_run_id: str, estado: str, mensagem: str | None) -> None:
    with conectar() as conexao:
        conexao.execute(
            "UPDATE controle.execucoes SET estado = %s, fim = now(), mensagem = %s WHERE flow_run_id = %s",
            (estado, mensagem, flow_run_id),
        )
