-- Consultas para acompanhar o pipeline. Rodar:
--   docker compose exec dados-db psql -U cripto -d cripto -f /banco/consultas.sql

\echo '== Linhas em cada camada'
SELECT
    (SELECT count(*) FROM bronze.coleta_binance) AS bronze_coletas,
    (SELECT count(*) FROM silver.velas)          AS silver_velas,
    (SELECT count(*) FROM silver.velas WHERE NOT fechada) AS silver_velas_abertas,
    (SELECT count(*) FROM gold.indicadores)      AS gold_indicadores,
    (SELECT count(*) FROM gold.alertas)          AS gold_alertas;

\echo '== Prova de idempotência: nenhuma chave repetida em nenhuma camada (tudo deve dar 0)'
SELECT
    (SELECT count(*) - count(DISTINCT (ativo, intervalo, janela))    FROM bronze.coleta_binance) AS bronze_repetidas,
    (SELECT count(*) - count(DISTINCT (ativo, intervalo, aberto_em)) FROM silver.velas)          AS silver_repetidas,
    (SELECT count(*) - count(DISTINCT (ativo, intervalo, aberto_em)) FROM gold.indicadores)      AS gold_repetidas,
    (SELECT count(*) - count(DISTINCT (ativo, intervalo, aberto_em, tipo)) FROM gold.alertas)    AS alertas_repetidos;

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
