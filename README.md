# Pipeline de cotações de criptomoedas: arquitetura medalhão com Prefect

Trabalho final da disciplina **Orquestração de Workflows** (pós-graduação em Engenharia de IA e MLOps, PUC Minas).

O pipeline coleta, a cada 15 minutos, as cotações de Bitcoin, Ethereum e Solana em reais na API pública da Binance. Ele guarda os dados em três camadas (Bronze, Silver e Gold), calcula indicadores técnicos e gera alertas quando um sinal aparece. Tudo roda no Docker com um comando e é orquestrado pelo Prefect.

> 🎥 **Vídeo de apresentação:** _link a preencher_ (YouTube não listado)

---

## 1. O problema

Quem acompanha criptomoedas costuma olhar o gráfico a toda hora para não perder um movimento importante. Esse acompanhamento manual tem três problemas:

- **Não tem histórico confiável.** O que se viu na tela não fica guardado, e não dá para conferir depois por que um sinal apareceu.
- **Depende de alguém olhando.** O mercado de cripto funciona 24 horas por dia, 7 dias por semana.
- **Os indicadores são calculados de cabeça ou em planilha,** sem garantia de que a conta é sempre a mesma.

Este pipeline resolve isso. Ele busca as cotações sozinho, guarda o dado bruto e o dado tratado, calcula os indicadores sempre do mesmo jeito e registra cada alerta uma única vez, com o horário da vela que o gerou. Se a API falhar, ele tenta de novo. Se rodar duas vezes, não duplica nada.

## 2. Arquitetura

```mermaid
flowchart LR
    API["API pública da Binance<br/>velas de 1 h<br/>BTC, ETH, SOL em BRL"]

    subgraph Prefect["Orquestração (Prefect)"]
        direction TB
        AG["Agendamento<br/>a cada 15 min"] --> FL["flow pipeline-cripto"]
    end

    subgraph DB["Postgres do pipeline (dados-db)"]
        direction LR
        B[("bronze.coleta_binance<br/>resposta crua")]
        S[("silver.velas<br/>tipada e validada")]
        G[("gold.indicadores<br/>MM 9/21, RSI, Bollinger")]
        A[("gold.alertas")]
        B --> S --> G --> A
    end

    API -->|"1. coleta com retry"| B
    FL -.->|orquestra| B & S & G & A
    A -->|"opcional"| N["ntfy.sh<br/>notificação no celular"]
    FL -->|"artifacts, logs, eventos"| UI["Interface do Prefect<br/>localhost:4200"]
```

### As camadas

| Camada | Tabela | O que guarda | Chave (garante a idempotência) |
|---|---|---|---|
| **Bronze** | `bronze.coleta_binance` | A resposta da API exatamente como chegou (JSON), uma por ativo a cada janela de 15 min | `(ativo, intervalo, janela)` |
| **Silver** | `silver.velas` | Uma linha por vela, com tipos numéricos, validada (máxima ≥ mínima, preço > 0) e marcada como aberta ou fechada | `(ativo, intervalo, aberto_em)` |
| **Gold** | `gold.indicadores` | Médias móveis de 9 e 21 velas, RSI de 14 e bandas de Bollinger (20 velas, 2 desvios), só sobre velas fechadas | `(ativo, intervalo, aberto_em)` |
| **Gold** | `gold.alertas` | Sinais disparados: RSI cruzou 70 ou 30, médias se cruzaram, preço rompeu uma banda | `(ativo, intervalo, aberto_em, tipo)` |
| **Gold** | `gold.painel` (view) | A última leitura de cada ativo, pronta para consumo | — |
| Controle | `controle.execucoes` | Uma linha por execução, preenchida pelos hooks de ciclo de vida | `flow_run_id` |

### O flow `pipeline-cripto`

Cada ativo tem a sua própria cadeia de tasks. As cadeias rodam **em paralelo** e, dentro de uma cadeia, cada etapa **espera a anterior** (`wait_for`):

```
bronze: BTCBRL ─► silver: BTCBRL ─► gold: BTCBRL ─► alertas: BTCBRL ─┐
bronze: ETHBRL ─► silver: ETHBRL ─► gold: ETHBRL ─► alertas: ETHBRL ─┼─► notificar ─► publicar-painel
bronze: SOLBRL ─► silver: SOLBRL ─► gold: SOLBRL ─► alertas: SOLBRL ─┘
```

Se a coleta de um ativo falhar, as etapas seguintes **daquele ativo** não rodam (ficam como `NotReady`), mas os outros ativos seguem normalmente. No fim, o run termina como `Failed` para chamar a atenção, com os ativos saudáveis já gravados.

Há também um segundo flow, **`reprocessamento`**, que reconstrói Silver e Gold a partir da Bronze sem chamar a API (ver seção 6).

### Os containers

| Serviço | Imagem | Papel |
|---|---|---|
| `prefect-db` | postgres:16-alpine | Metadados do Prefect (deployments, runs, logs) |
| `prefect-server` | prefecthq/prefect:3.7.6 | API e interface web na porta 4200 |
| `dados-db` | postgres:16-alpine | Dados do pipeline (bronze, silver, gold, controle), porta 5433 |
| `deploy` | imagem do pipeline | Roda uma vez: cria o work pool, registra os deployments e dispara a primeira carga |
| `worker` | imagem do pipeline | Pega as execuções da fila do work pool `cripto` e as executa |

## 3. Ferramentas e por que foram escolhidas

| Ferramenta | Por quê |
|---|---|
| **Prefect 3** | O pipeline é Python puro: cada etapa é uma função com `@task`, sem DSL nem operador. O Prefect dá de graça retries com espera progressiva, a condição de retry (só tenta de novo quando faz sentido), hooks de ciclo de vida, artifacts e eventos. A interface mostra cada tentativa, o que ajuda a provar a resiliência. |
| **Binance (API pública)** | Não pede cadastro nem chave, funciona 24/7 e tem pares em reais. Tem dois endereços públicos, o que permite um fallback. |
| **PostgreSQL** | O `INSERT ... ON CONFLICT` (upsert) torna a idempotência simples e verificável. O `jsonb` guarda a resposta crua na Bronze. Os schemas separam as camadas no mesmo banco. |
| **pandas** | Médias móveis, RSI e Bollinger ficam em poucas linhas legíveis (`rolling`, `ewm`). |
| **Docker Compose** | Sobe os cinco serviços com um comando, na ordem certa, usando `depends_on` com healthcheck. |
| **ntfy.sh** (opcional) | Notificação no celular sem cadastro, ligada por uma variável de ambiente. |

## 4. Como executar do zero

Pré-requisito: **Docker** com Docker Compose (Docker Desktop no Windows ou Mac). As portas **4200** e **5433** precisam estar livres.

```bash
git clone https://github.com/gabrielf54/cripto-medalhao-prefect.git
cd cripto-medalhao-prefect
docker compose up -d --build
```

Só isso. Não precisa criar `.env`: todas as variáveis têm valor padrão. Em cerca de 1 minuto:

1. Os dois bancos e o Prefect server sobem e ficam *healthy*.
2. O serviço `deploy` cria o work pool, registra os deployments e coloca a primeira carga na fila. Depois ele sai com código 0.
3. O `worker` executa a primeira carga. Depois disso, o agendamento roda o pipeline a cada 15 minutos.

Para acompanhar:

```bash
docker compose ps                 # deploy "Exited (0)", os outros "Up"
docker compose logs -f worker     # logs das execuções em tempo real
```

**Interface do Prefect:** http://localhost:4200, em *Runs* (execuções), *Deployments* (agendamento) e *Artifacts* (painel e alertas).

**Dados de cada camada:**

```bash
docker compose exec dados-db psql -U cripto -d cripto -f /banco/consultas.sql
```

> No Git Bash do Windows, coloque `MSYS_NO_PATHCONV=1` antes do comando para o caminho `/banco/...` não ser convertido.

**Testes automatizados** (indicadores, regras de alerta e conversão das velas):

```bash
docker compose run --rm --no-deps worker pytest -q
```

**Desligar:** `docker compose down` mantém os dados; `docker compose down -v` apaga tudo para começar do zero.

**Notificação no celular (opcional):** instale o app [ntfy](https://ntfy.sh) e assine um tópico com um nome difícil de adivinhar. Depois copie `.env.example` para `.env`, coloque o nome do tópico em `NTFY_TOPICO` e rode `docker compose up -d` de novo.

## 5. Como cada requisito do trabalho é atendido

| Requisito | Onde está |
|---|---|
| **Agendamento** | Deployment `pipeline-cripto/a-cada-15-min` com `Cron("*/15 * * * *", timezone="America/Sao_Paulo")`, registrado em `pipeline/deploy.py` |
| **Resiliência** | `retries=3` com espera progressiva (3 s, 6 s, 12 s) na coleta. `retry_condition_fn` só tenta de novo em erro temporário (rede, timeout, HTTP 429/5xx, banco fora do ar) e falha na hora em erro permanente (ativo inexistente). Fallback entre os dois endereços da Binance. Falha de um ativo não para os outros. Hooks `on_completion`, `on_failure` e `on_crashed` registram cada execução. |
| **Idempotência** | Upsert pela chave natural em todas as camadas. Vela fechada nunca é reescrita. Gold só regrava se algum valor mudou. Alerta tem chave única. Notificação é uma caixa de saída (`notificado`). Ver seção 6. |
| **Modularidade** | Uma task por etapa e por ativo. Regras puras (`indicadores.py`, `alertas.py`) separadas do acesso ao banco (`banco.py`) e da API (`binance.py`), testadas sem Prefect nem banco. |
| **Persistência** | Postgres `dados-db`, com os schemas `bronze`, `silver`, `gold` e `controle` |
| **Observabilidade** | Interface do Prefect: runs, grafo de tasks, cada tentativa e logs. Artifact `painel-cripto` (tabela com a última leitura) e `alertas-novos`. Eventos `cripto.alerta.*` no Event Feed. Tabela `controle.execucoes` com o histórico no próprio banco. |
| **Dockerizado** | `docker compose up -d --build` sobe tudo, incluindo o registro dos deployments |

## 6. Demonstrações

As demonstrações abaixo são as mesmas do vídeo. Todas podem ser feitas pela interface (*Deployments → pipeline-cripto → Run → Custom run*, alterando os parâmetros) ou pelo terminal.

### Idempotência: rodar de novo não duplica

```bash
docker compose exec worker prefect deployment run pipeline-cripto/a-cada-15-min
```

Na primeira carga, o log mostra `200 novas` na Silver e `199 novos` na Gold por ativo. Rodando de novo:

```
bronze: linha da Bronze sobrescrita (janela 13/12 14:45 UTC)
silver: 0 novas, 1 atualizadas, 199 sem mudança     ← só a vela da hora corrente, ainda aberta
gold:   0 novos, 0 alterados, 199 sem mudança
alertas: 4 sinais nas últimas 24 h; 0 novos, 4 já estavam gravados
```

A consulta "Prova de idempotência" do `consultas.sql` conta as chaves repetidas em cada camada. O resultado tem que ser zero.

### Resiliência: a API falha e o pipeline se recupera

O parâmetro `falhas_simuladas` faz a coleta falhar nas primeiras N tentativas, como se a API devolvesse HTTP 503:

```bash
# falha 2 vezes e se recupera na 3ª tentativa: run Completed
docker compose exec worker prefect deployment run pipeline-cripto/a-cada-15-min --param falhas_simuladas=2

# falha mais vezes que o limite de retries: run Failed, hook on_failure registra
docker compose exec worker prefect deployment run pipeline-cripto/a-cada-15-min --param falhas_simuladas=5
```

Na interface, a task `bronze: BTCBRL` mostra `Retry 1/3 will start 3 second(s) from now`, depois `Retry 2/3 ... 6 second(s)`, e por fim `200 velas ... na tentativa 3`.

**Erro permanente não gasta retry.** Com um ativo que não existe, a coleta falha na hora (HTTP 400), as etapas seguintes daquele ativo ficam `NotReady` e o BTC é gravado normalmente:

```bash
docker compose exec worker prefect deployment run pipeline-cripto/a-cada-15-min --params '{"ativos": ["BTCBRL", "XXXBRL"]}'
```

### Reprocessamento: a Bronze reconstrói tudo

```bash
docker compose exec worker prefect deployment run reprocessamento/sob-demanda
```

O flow apaga Silver e Gold e as reconstrói só com o que está na Bronze, sem chamar a API. O número de linhas e os valores voltam iguais. É assim que se aplicaria uma mudança numa regra de validação ou num indicador.

## 7. Decisões técnicas

**Por que Prefect e não Airflow.** O pipeline é pequeno, escrito em Python, e o que importa nele é a resiliência de cada chamada à API. No Prefect, retry, condição de retry, espera progressiva e hooks são parâmetros do decorador da função. O fluxo é dinâmico: uma cadeia por ativo, montada a partir do parâmetro `ativos`, sem precisar declarar uma DAG fixa. O Airflow resolveria o mesmo problema, mas com mais infraestrutura (scheduler, webserver, triggerer e, para paralelismo, Celery com Redis), e faz mais sentido quando há muitos pipelines e equipes diferentes. Aqui o Prefect entrega a mesma observabilidade com cinco containers leves.

**Por que a arquitetura medalhão.** Separar o dado bruto (Bronze) do tratado (Silver) e do pronto para consumo (Gold) permite **reprocessar sem depender da fonte**. Se o cálculo do RSI mudar, o flow `reprocessamento` refaz Silver e Gold a partir da Bronze. A Bronze também é a prova do que a API devolveu em cada momento.

**Estratégia de idempotência, camada por camada.**
- *Bronze:* a chave é a janela de 15 minutos do horário **agendado** do run, não o horário real. Um retry do mesmo run, ou um disparo manual na mesma janela, sobrescreve a mesma linha. A Bronze cresce no máximo 3 linhas a cada 15 minutos, e não a cada clique.
- *Silver:* a chave é a vela (ativo + horário de abertura). A API sempre devolve a vela da hora corrente ainda aberta, com o preço mudando. O upsert só atualiza a vela que ainda está aberta (`WHERE fechada = false`). Vela fechada é imutável. Uma vela é considerada "fechada" comparando o fim dela com o **horário da coleta** guardado na Bronze, e não com o horário do processamento. Isso evita marcar como fechada uma vela coletada um segundo antes de a hora virar.
- *Gold:* recalcula os indicadores de todo o histórico de velas fechadas, mas só regrava a linha se algum valor mudou (`IS DISTINCT FROM`). Por isso o log consegue mostrar "0 alterados".
- *Alertas:* a chave única `(ativo, intervalo, vela, tipo)` com `ON CONFLICT DO NOTHING` garante que o mesmo sinal nunca é registrado duas vezes, por mais que o pipeline rode.
- *Notificação:* o alerta só é marcado como `notificado` depois que o envio deu certo. Se o ntfy estiver fora do ar, a próxima execução envia os pendentes. Nenhum alerta é perdido e nenhum sai duas vezes.

**Alerta só no cruzamento.** As regras comparam a vela com a anterior e disparam quando a condição **começa** (o RSI passou de 69 para 72), e não enquanto ela dura. Um ativo que passa 10 horas sobrecomprado gera um alerta, e não dez.

**Retry só quando faz sentido.** Tentar de novo um HTTP 400 (ativo inexistente) só atrasa a falha. A `retry_condition_fn` separa `ErroTemporario` (rede, 429, 5xx, banco indisponível) de `ErroPermanente`. Antes de gastar uma tentativa, a coleta ainda tenta o segundo endereço da Binance.

**Falha parcial termina como Failed.** Se só um ativo falha, os outros são gravados, mas o run fica vermelho na interface. Um run verde com um ativo faltando passaria despercebido.

**Um flow por vez no work pool.** O pool `cripto` tem limite de concorrência 1. Assim o pipeline agendado e o reprocessamento nunca escrevem nas mesmas tabelas ao mesmo tempo.

**Dois bancos.** O Postgres do Prefect guarda metadados do orquestrador. O `dados-db` guarda dados de negócio. Apagar ou atualizar o Prefect não mexe nos dados, e o histórico de execuções fica também em `controle.execucoes`.

**Código dentro da imagem.** O worker executa o código que está na imagem (`/opt/pipeline`), e o serviço `deploy` registra os deployments a partir da mesma imagem. Assim, o que foi registrado é exatamente o que roda. Mudou o código, refaça o build.

## 8. Estrutura do repositório

```
├── docker-compose.yml          # os 5 serviços
├── .env.example                # variáveis opcionais (senhas, tópico do ntfy)
├── banco/
│   ├── init.sql                # schemas e tabelas das camadas
│   └── consultas.sql           # consultas para acompanhar e provar a idempotência
└── pipeline/
    ├── Dockerfile              # imagem do worker e do deploy
    ├── requirements.txt
    ├── deploy.py               # registra os deployments e dispara a primeira carga
    ├── flows/
    │   ├── pipeline.py         # flow principal: tasks bronze, silver, gold, alertas
    │   └── reprocessamento.py  # reconstrói Silver e Gold a partir da Bronze
    ├── cripto/
    │   ├── config.py           # ativos, intervalo, limites das regras
    │   ├── binance.py          # cliente da API, conversão e validação das velas
    │   ├── banco.py            # todas as leituras e upserts
    │   ├── indicadores.py      # médias móveis, RSI, Bollinger (funções puras)
    │   ├── alertas.py          # regras de alerta (funções puras)
    │   ├── ciclo_de_vida.py    # hooks e a condição de retry
    │   └── notificacao.py      # envio ao ntfy.sh
    └── tests/                  # 16 testes (pytest)
```

## 9. Limitações e próximos passos

- Os indicadores servem para estudo e não são recomendação de investimento.
- A API pública tem limite de chamadas por minuto. Com 3 ativos a cada 15 minutos, o uso fica muito abaixo do limite. Para dezenas de ativos, valeria um limite de concorrência por tag no Prefect.
- A Gold recalcula todo o histórico do ativo a cada execução. Isso é simples e correto para alguns milhares de velas. Para anos de histórico, valeria calcular só a janela final.
- Próximos passos possíveis: um painel no Metabase ou no Grafana sobre `gold.painel`; uma Automation do Prefect reagindo aos eventos `cripto.alerta.*`; mais ativos e intervalos (15 min, 4 h).
