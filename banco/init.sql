-- Esquema do banco do pipeline. O Postgres roda este arquivo uma vez, quando
-- o volume dados_cripto é criado. Para recriar: docker compose down -v.
--
-- Cada camada tem uma chave natural. É ela que garante a idempotência: rodar
-- o pipeline de novo atualiza a mesma linha em vez de criar outra.

CREATE SCHEMA bronze;
CREATE SCHEMA silver;
CREATE SCHEMA gold;
CREATE SCHEMA controle;

-- BRONZE: a resposta da API exatamente como chegou, uma por ativo e por janela
-- de 15 minutos. Serve de prova do que a fonte devolveu e permite reconstruir
-- Silver e Gold sem chamar a API de novo (flow "reprocessamento").
CREATE TABLE bronze.coleta_binance (
    ativo        text        NOT NULL,
    intervalo    text        NOT NULL,
    janela       timestamptz NOT NULL,  -- início da janela de 15 min da execução
    payload      jsonb       NOT NULL,  -- lista de velas (klines), sem tratamento
    qtd_velas    integer     NOT NULL,
    fonte        text        NOT NULL,  -- qual endereço da Binance respondeu
    flow_run_id  uuid        NOT NULL,
    coletado_em  timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (ativo, intervalo, janela)
);

-- SILVER: uma linha por vela (candle), com tipos certos e validada.
-- A vela da hora corrente ainda está aberta (fechada = false) e muda a cada
-- coleta; uma vela fechada não muda mais.
CREATE TABLE silver.velas (
    ativo          text          NOT NULL,
    intervalo      text          NOT NULL,
    aberto_em      timestamptz   NOT NULL,
    fechado_em     timestamptz   NOT NULL,
    abertura       numeric(20,8) NOT NULL,
    maxima         numeric(20,8) NOT NULL,
    minima         numeric(20,8) NOT NULL,
    fechamento     numeric(20,8) NOT NULL,
    volume         numeric(28,8) NOT NULL,
    negocios       integer       NOT NULL,
    fechada        boolean       NOT NULL,
    atualizado_em  timestamptz   NOT NULL DEFAULT now(),
    PRIMARY KEY (ativo, intervalo, aberto_em),
    CHECK (maxima >= minima),
    CHECK (volume >= 0)
);

-- GOLD: indicadores técnicos calculados sobre as velas fechadas.
CREATE TABLE gold.indicadores (
    ativo         text          NOT NULL,
    intervalo     text          NOT NULL,
    aberto_em     timestamptz   NOT NULL,
    fechamento    numeric(20,8) NOT NULL,
    mm_9          numeric(20,8),  -- média móvel de 9 velas
    mm_21         numeric(20,8),  -- média móvel de 21 velas
    rsi_14        numeric(6,2),   -- índice de força relativa (0 a 100)
    bb_media      numeric(20,8),  -- bandas de Bollinger (20 velas, 2 desvios)
    bb_superior   numeric(20,8),
    bb_inferior   numeric(20,8),
    calculado_em  timestamptz   NOT NULL DEFAULT now(),
    PRIMARY KEY (ativo, intervalo, aberto_em)
);

-- GOLD: sinais disparados. A chave única impede o mesmo alerta duas vezes,
-- mesmo que o pipeline rode várias vezes sobre a mesma vela.
CREATE TABLE gold.alertas (
    id           bigserial     PRIMARY KEY,
    ativo        text          NOT NULL,
    intervalo    text          NOT NULL,
    aberto_em    timestamptz   NOT NULL,
    tipo         text          NOT NULL,
    valor        numeric(20,8),
    mensagem     text          NOT NULL,
    flow_run_id  uuid          NOT NULL,
    criado_em    timestamptz   NOT NULL DEFAULT now(),
    notificado   boolean       NOT NULL DEFAULT false,
    UNIQUE (ativo, intervalo, aberto_em, tipo)
);

-- GOLD: a última leitura de cada ativo, pronta para consumo.
CREATE VIEW gold.painel AS
SELECT DISTINCT ON (ativo, intervalo)
    ativo,
    intervalo,
    aberto_em AT TIME ZONE 'America/Sao_Paulo' AS vela_brt,
    round(fechamento, 2) AS fechamento,
    round(mm_9, 2)       AS mm_9,
    round(mm_21, 2)      AS mm_21,
    rsi_14,
    round(bb_inferior, 2) AS bb_inferior,
    round(bb_superior, 2) AS bb_superior,
    CASE WHEN mm_9 > mm_21 THEN 'alta' ELSE 'baixa' END AS tendencia,
    CASE WHEN rsi_14 >= 70 THEN 'sobrecomprado'
         WHEN rsi_14 <= 30 THEN 'sobrevendido'
         ELSE 'neutro' END AS leitura_rsi
FROM gold.indicadores
ORDER BY ativo, intervalo, aberto_em DESC;

-- CONTROLE: uma linha por execução, preenchida pelos hooks de ciclo de vida
-- do flow (on_completion, on_failure, on_crashed).
CREATE TABLE controle.execucoes (
    flow_run_id        uuid        PRIMARY KEY,
    flow               text        NOT NULL,
    inicio             timestamptz NOT NULL DEFAULT now(),
    fim                timestamptz,
    estado             text        NOT NULL DEFAULT 'rodando'
                       CHECK (estado IN ('rodando', 'sucesso', 'falha', 'crash')),
    ativos_ok          text[],
    ativos_com_falha   text[],
    velas_novas        integer,
    velas_atualizadas  integer,
    alertas_novos      integer,
    mensagem           text
);
