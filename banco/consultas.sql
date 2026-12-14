-- Consultas para acompanhar o pipeline. Rodar:
--   docker compose exec dados-db psql -U cripto -d cripto -f /banco/consultas.sql

-- sem paginador: a saída inteira vai direto para o terminal, sem parar em --More--
\pset pager off

\echo '== Linhas em cada camada'
SELECT
    (SELECT count(*) FROM bronze.coleta_binance) AS bronze_coletas,
    (SELECT count(*) FROM silver.velas)          AS silver_velas,
    (SELECT count(*) FROM silver.velas WHERE NOT fechada) AS silver_velas_abertas,
    (SELECT count(*) FROM gold.indicadores)      AS gold_indicadores,
    (SELECT count(*) FROM gold.alertas)          AS gold_alertas;

-- Chave repetida não tem como aparecer: a PK de cada tabela barra. A prova de
-- idempotência é outra: rodar o pipeline de novo não reescreve o que já era
-- definitivo. Rode esta consulta, dispare uma execução e rode de novo.
\echo '== Prova de idempotência: rode antes e depois de uma nova execução'
\echo '   Na mesma hora, tudo igual: linhas, última escrita e assinatura (hash dos valores).'
\echo '   Numa hora nova, entra 1 vela fechada por ativo na Silver e na Gold.'
SELECT 'silver: velas fechadas' AS camada, count(*) AS linhas,
       max(atualizado_em) AT TIME ZONE 'America/Sao_Paulo' AS ultima_escrita,
       left(md5(string_agg(concat_ws('|', ativo, aberto_em, abertura, maxima, minima, fechamento, volume),
                           ',' ORDER BY ativo, aberto_em)), 12) AS assinatura
FROM silver.velas WHERE fechada
UNION ALL
SELECT 'gold: indicadores', count(*), max(calculado_em) AT TIME ZONE 'America/Sao_Paulo',
       left(md5(string_agg(concat_ws('|', ativo, aberto_em, fechamento, mm_9, mm_21, rsi_14, bb_superior, bb_inferior),
                           ',' ORDER BY ativo, aberto_em)), 12)
FROM gold.indicadores
UNION ALL
SELECT 'gold: alertas', count(*), max(criado_em) AT TIME ZONE 'America/Sao_Paulo',
       left(md5(string_agg(concat_ws('|', ativo, aberto_em, tipo), ',' ORDER BY id)), 12)
FROM gold.alertas;

\echo '== Painel (camada Gold): última leitura de cada ativo'
SELECT * FROM gold.painel;

\echo '== Últimos alertas'
SELECT ativo, tipo, aberto_em AT TIME ZONE 'America/Sao_Paulo' AS vela_brt, mensagem, notificado
FROM gold.alertas ORDER BY aberto_em DESC, id DESC LIMIT 10;

\echo '== Bronze: o que cada coleta trouxe'
SELECT ativo, janela AT TIME ZONE 'America/Sao_Paulo' AS janela_brt, qtd_velas, fonte,
       coletado_em AT TIME ZONE 'America/Sao_Paulo' AS coletado_brt
FROM bronze.coleta_binance ORDER BY janela DESC, ativo LIMIT 9;

\echo '== Execuções registradas pelos hooks de ciclo de vida'
SELECT flow, estado,
       inicio AT TIME ZONE 'America/Sao_Paulo' AS inicio_brt,
       round(extract(epoch FROM fim - inicio)::numeric, 1) AS segundos,
       ativos_ok, ativos_com_falha, velas_novas, velas_atualizadas, alertas_novos
FROM controle.execucoes ORDER BY inicio DESC LIMIT 10;
