-- Roda uma vez, quando o volume dados_cripto é criado (recriar: docker compose down -v).
-- A PK de cada tabela é a chave natural usada nos upserts.

CREATE SCHEMA bronze;
CREATE SCHEMA silver;
CREATE SCHEMA gold;
CREATE SCHEMA controle;

-- BRONZE: resposta crua da API, uma linha por ativo e janela de 15 min.
-- É dela que o flow reprocessamento reconstrói Silver e Gold.
CREATE TABLE bronze.coleta_binance (
    ativo        text        NOT NULL,
    intervalo    text        NOT NULL,
    janela       timestamptz NOT NULL,  -- início da janela de 15 min da execução
    payload      jsonb       NOT NULL,  -- lista de velas (klines), sem tratamento
    qtd_velas    integer     NOT NULL,
    fonte        text        NOT NULL,  -- qual endereço da Binance respondeu
    flow_run_id  uuid        NOT NULL,
    coletado_em  timestamptz NOT NULL DEFAULT now(),  -- instante da chamada à API
    PRIMARY KEY (ativo, intervalo, janela)
);

-- SILVER: uma linha por vela. A da hora corrente fica com fechada = false e
-- é atualizada a cada coleta até fechar.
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

-- GOLD: sinais disparados; o UNIQUE segura o mesmo sinal na mesma vela.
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
    CASE WHEN mm_9 > mm_21 THEN 'alta'
         WHEN mm_9 < mm_21 THEN 'baixa' END AS tendencia,  -- vazio sem histórico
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
