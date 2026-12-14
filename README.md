# cripto-medalhao-prefect

Pipeline de cotações de Bitcoin, Ethereum e Solana em reais, com camadas Bronze, Silver e Gold no Postgres e orquestração no Prefect 3.

Trabalho final de Orquestração de Workflows (pós em Engenharia de IA e MLOps, PUC Minas).

🎥 **Vídeo de apresentação:** _link a preencher_ (YouTube, não listado)

## O problema

Acompanhar cripto pelo app da corretora resolve o preço do momento, mas deixa três buracos:

- não sobra histórico do que aconteceu, então não dá para conferir depois por que um sinal apareceu;
- alguém precisa estar olhando, e o mercado não fecha de madrugada nem no fim de semana;
- indicador calculado à mão ou em planilha sai cada vez de um jeito.

O pipeline faz esse acompanhamento sozinho. A cada 15 minutos ele busca na API pública da Binance as velas de 1 hora dos três ativos, guarda a resposta crua, trata os dados, calcula médias móveis, RSI e bandas de Bollinger e grava um alerta quando aparece um sinal. Cada alerta fica registrado uma vez só, junto com o horário da vela que o gerou. Se quiser, o alerta também chega no celular pelo ntfy.

### Por que esse tema

O pipeline financeiro estava entre as sugestões do enunciado, e o formato (API externa → Prefect → Postgres) era parecido com o da Atividade 03, que eu já tinha feito. O que me fez ficar com ele foi que cripto força os requisitos da disciplina a aparecerem de verdade. A API é pública e funciona 24 horas, então dá para ver o agendamento rodando a qualquer hora, inclusive no fim de semana. A vela da hora corrente muda a cada coleta, o que obriga a decidir o que ainda pode ser atualizado e o que já é definitivo, e isso é o centro da idempotência aqui. E API externa falha de vez em quando, o que dá motivo real para o retry e para separar erro temporário de erro permanente.

## Arquitetura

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

    API -->|"coleta com retry"| B
    FL -.->|orquestra| B & S & G & A
    A -->|"opcional"| N["ntfy.sh<br/>notificação no celular"]
    FL -->|"artifacts, logs, eventos"| UI["Interface do Prefect<br/>localhost:4200"]
```

### Camadas

| Camada | Tabela | Conteúdo | Chave do upsert |
|---|---|---|---|
| Bronze | `bronze.coleta_binance` | JSON da API sem tratamento, uma linha por ativo a cada janela de 15 min | `(ativo, intervalo, janela)` |
| Silver | `silver.velas` | Uma linha por vela, com tipos numéricos, validada (máxima ≥ mínima, preço > 0) e marcada como aberta ou fechada | `(ativo, intervalo, aberto_em)` |
| Gold | `gold.indicadores` | Médias móveis de 9 e 21 velas, RSI de 14 e Bollinger (20 velas, 2 desvios), calculados só sobre velas fechadas | `(ativo, intervalo, aberto_em)` |
| Gold | `gold.alertas` | Sinais: RSI cruzou 70 ou 30, médias se cruzaram, preço fechou fora de uma banda | `(ativo, intervalo, aberto_em, tipo)` |
| Gold | `gold.painel` (view) | Última leitura de cada ativo | — |
| Controle | `controle.execucoes` | Uma linha por run, fechada pelos hooks de ciclo de vida | `flow_run_id` |

### O flow `pipeline-cripto`

Cada ativo ganha a sua cadeia de tasks. As três cadeias rodam em paralelo (`.submit()`), e dentro de cada uma a etapa seguinte espera a anterior (`wait_for`):

```
bronze: BTCBRL ─► silver: BTCBRL ─► gold: BTCBRL ─► alertas: BTCBRL ─┐
bronze: ETHBRL ─► silver: ETHBRL ─► gold: ETHBRL ─► alertas: ETHBRL ─┼─► notificar ─► publicar-painel
bronze: SOLBRL ─► silver: SOLBRL ─► gold: SOLBRL ─► alertas: SOLBRL ─┘
```

Antes e depois das cadeias, as tasks `controle-inicio` e `controle-resumo` abrem e fecham a linha do run em `controle.execucoes`.

Quando a coleta de um ativo falha, as etapas seguintes dele ficam `NotReady` e os outros ativos seguem. O run termina `Failed` mesmo assim, com os ativos saudáveis já gravados (explico o motivo nas decisões).

Existe ainda o flow `reprocessamento`, que reconstrói Silver e Gold a partir da Bronze sem chamar a API.

### Containers

- `prefect-db` (postgres:16-alpine): metadados do Prefect.
- `prefect-server` (prefecthq/prefect:3.7.6-python3.12): API e interface na porta 4200.
- `dados-db` (postgres:16-alpine): os dados do pipeline, exposto na porta 5433.
- `deploy` (imagem do pipeline): roda uma vez e sai. Cria o work pool, registra os deployments, cria a automation que marca como Crashed o run cujo worker morreu e põe a primeira carga na fila.
- `worker` (imagem do pipeline): executa os runs da fila do pool `cripto`.

## Ferramentas

O orquestrador é o **Prefect 3**; a comparação com o Airflow está nas decisões técnicas. Os dados ficam no **PostgreSQL**: o `INSERT ... ON CONFLICT` resolve a idempotência direto no banco, o `jsonb` guarda a resposta crua da Bronze e cada camada vira um schema. Os indicadores saem do **pandas** (`rolling` e `ewm`), em poucas linhas fáceis de conferir contra a definição.

A fonte é a **API pública da Binance**, que não pede cadastro nem chave, tem pares em reais e oferece dois endereços, o que deu para aproveitar como fallback. O **Docker Compose** sobe os cinco serviços na ordem certa com `depends_on` e healthcheck. O **ntfy.sh** é opcional e manda a notificação para o celular sem precisar criar conta.

## Como rodar do zero

Precisa do Docker com Compose (no Windows ou Mac, o Docker Desktop) e das portas 4200 e 5433 livres.

```bash
git clone https://github.com/gabrielf54/cripto-medalhao-prefect.git
cd cripto-medalhao-prefect
docker compose up -d --build
```

O `.env` é opcional, porque todas as variáveis têm valor padrão. Com as imagens já baixadas, em mais ou menos um minuto os bancos e o Prefect server ficam *healthy*, o `deploy` registra tudo e sai com código 0, e o `worker` executa a primeira carga. A partir daí o agendamento roda a cada 15 minutos. Na primeira vez, baixar as imagens e montar a do pipeline leva alguns minutos a mais.

```bash
docker compose ps -a              # deploy "Exited (0)", os outros "Up"
docker compose logs -f worker     # logs dos runs
```

Na interface (http://localhost:4200), os runs ficam em *Runs*, o agendamento em *Deployments* e o painel na aba *Artifacts* de cada run.

Para ver o que tem em cada camada:

```bash
docker compose exec dados-db psql -U cripto -d cripto -f /banco/consultas.sql
```

> No Git Bash do Windows, coloque `MSYS_NO_PATHCONV=1` antes do comando. Sem isso, o Git Bash converte `/banco/...` num caminho do Windows e o psql não acha o arquivo.

Testes (indicadores, regras de alerta e conversão das velas):

```bash
docker compose run --rm --no-deps worker pytest -q
```

Para desligar, `docker compose down` mantém os dados e `docker compose down -v` apaga tudo.

**Alerta no celular (opcional):** instale o app [ntfy](https://ntfy.sh), assine um tópico com nome difícil de adivinhar, copie `.env.example` para `.env`, preencha `NTFY_TOPICO` e rode `docker compose up -d` de novo.

## Requisitos do trabalho

| Requisito | Onde está |
|---|---|
| Agendamento | Deployment `pipeline-cripto/a-cada-15-min`, com `Cron("*/15 * * * *", timezone="America/Sao_Paulo")` em `pipeline/deploy.py` |
| Resiliência | `retries=3` na coleta, com espera de 3, 6 e 12 s; `retry_condition_fn` que só repete erro temporário (rede, timeout, HTTP 429/5xx, banco fora do ar); fallback entre os dois endereços da Binance; um ativo com falha não para os outros; hooks `on_completion`, `on_failure` e `on_crashed`; heartbeat a cada 30 s e automation `run-sem-heartbeat-vira-crashed`, que destrava a fila quando o worker morre no meio de um run |
| Idempotência | Upsert pela chave natural em todas as camadas, vela fechada imutável, Gold que só regrava valor alterado, alerta com chave única, notificação controlada por `notificado` |
| Modularidade | Uma task por etapa e por ativo; regras puras (`indicadores.py`, `alertas.py`) separadas do banco (`banco.py`) e da API (`binance.py`) e testadas sem Prefect nem banco |
| Persistência | Postgres `dados-db`, schemas `bronze`, `silver`, `gold` e `controle` |
| Observabilidade | Interface do Prefect (runs, grafo, tentativas, logs, Automations), artifacts `painel-cripto` e `alertas-novos`, eventos `cripto.alerta.*` no Event Feed e o histórico em `controle.execucoes` |
| Docker | `docker compose up -d --build` sobe tudo, inclusive o registro dos deployments |

## Demonstrações

São as mesmas do vídeo. Dá para fazer pela interface (*Deployments → pipeline-cripto → Run → Custom run*, mudando os parâmetros) ou pelo terminal.

### Idempotência

```bash
docker compose exec worker prefect deployment run pipeline-cripto/a-cada-15-min
```

Na primeira carga, cada ativo grava 200 velas na Silver e 199 linhas na Gold (a vela da hora corrente ainda está aberta e fica fora da Gold). Rodando de novo:

```
bronze: linha da Bronze sobrescrita (janela 13/12 14:45 UTC)
silver: 0 novas, 1 atualizadas, 199 sem mudança     ← só a vela aberta
gold:   0 novos, 0 alterados, 199 sem mudança
alertas: 4 sinais nas últimas 24 h; 0 novos, 4 já estavam gravados
```

Contar chaves repetidas não provaria nada, porque a chave primária de cada tabela já impede repetição. A consulta "Prova de idempotência" do `consultas.sql` mostra, para as velas fechadas, os indicadores e os alertas, o número de linhas, o horário da última escrita e um hash dos valores. Rode antes e depois de disparar o pipeline: na mesma hora, as três colunas voltam iguais, ou seja, nenhuma linha definitiva foi reescrita. Numa hora nova, entra uma vela fechada por ativo.

### Resiliência

O parâmetro `falhas_simuladas` faz a coleta falhar nas N primeiras tentativas com o mesmo erro de um HTTP 503:

```bash
# falha 2 vezes, passa na 3ª: run Completed
docker compose exec worker prefect deployment run pipeline-cripto/a-cada-15-min --param falhas_simuladas=2

# falha mais vezes que o limite: run Failed, e o hook on_failure registra
docker compose exec worker prefect deployment run pipeline-cripto/a-cada-15-min --param falhas_simuladas=5
```

Na interface, a task `bronze: BTCBRL` mostra `Retry 1/3 will start 3 second(s) from now`, depois `Retry 2/3 ... 6 second(s)` e por fim `200 velas ... na tentativa 3`.

Erro permanente não gasta retry. Com um símbolo que não existe, a coleta falha na primeira tentativa (HTTP 400), as etapas seguintes daquele ativo ficam `NotReady` e o BTC é gravado normalmente:

```bash
docker compose exec worker prefect deployment run pipeline-cripto/a-cada-15-min --params '{"ativos": ["BTCBRL", "XXXBRL"]}'
```

> No Windows PowerShell 5.1, as aspas do JSON se perdem e o Prefect responde `Failed to parse JSON`. Use o PowerShell 7, o Git Bash ou a interface (*Custom run*, campo `ativos`).

Worker que morre no meio de um run. O run com `falhas_simuladas=3` leva uns 20 s por causa das esperas do retry, tempo de sobra para derrubar o worker:

```bash
docker compose exec worker prefect deployment run pipeline-cripto/a-cada-15-min --param falhas_simuladas=3
# com o run em Running na interface:
docker compose kill worker
docker compose start worker
```

O `start worker` roda o `deploy` de novo (o worker depende dele), e o `deploy` põe uma carga na fila. O run morto fica `Running` por cerca de 90 s e vira `Crashed` com a mensagem "Run sem heartbeat por 90 s". Nesse meio-tempo o run novo fica `Late`, esperando a vaga do pool, e roda assim que ela é liberada. Ele também fecha como `crash` a linha que o run morto deixou em `controle.execucoes`.

### Reprocessamento

```bash
docker compose exec worker prefect deployment run reprocessamento/sob-demanda
```

O flow apaga Silver e Gold e refaz as duas só com o que está na Bronze. As contagens e os valores voltam iguais aos de antes.

## Decisões técnicas

### Prefect em vez de Airflow

Escolhi o Prefect porque o pipeline é pequeno, todo em Python, e a parte delicada é a chamada à API. No Prefect, retry, condição de retry, espera progressiva e hooks são parâmetros do decorador, e o flow é montado em tempo de execução: uma cadeia para cada ativo da lista `ativos`, sem DAG fixa. O Airflow resolveria o problema também, só que com mais peças: scheduler, interface web e banco de metadados próprios, e, para distribuir a execução entre várias máquinas, Celery com Redis. Ele compensa quando há muitos pipelines e equipes. Para um pipeline só, cinco containers leves bastam.

### Medalhão

Guardar o dado cru separado do tratado é o que permite reprocessar sem depender da fonte. Se eu mudar o cálculo do RSI amanhã, o flow `reprocessamento` refaz Silver e Gold com o que já está na Bronze. A Bronze também serve de registro do que a API devolveu em cada coleta.

### Idempotência em cada camada

- **Bronze:** a chave usa a janela de 15 minutos do horário *agendado* do run. Um retry, ou um disparo manual dentro da mesma janela, sobrescreve a mesma linha. Com isso a Bronze cresce no máximo 3 linhas a cada 15 minutos, por mais que alguém clique em *Run*.
- **Silver:** a chave é a vela (ativo e horário de abertura). A API sempre devolve a vela da hora corrente ainda aberta, com o preço mudando, então o upsert só atualiza vela com `fechada = false`. Para decidir se uma vela fechou, o código compara o fim dela com o horário da coleta guardado na Bronze, anotado antes da chamada à API. Comparar com a hora do processamento marcaria como fechada, no reprocessamento, uma vela que foi coletada aberta.
- **Gold:** recalcula os indicadores de todas as velas fechadas, mas só regrava a linha quando algum valor mudou (`IS DISTINCT FROM`). É por isso que o log mostra "0 alterados".
- **Alertas:** a chave `(ativo, intervalo, vela, tipo)` com `ON CONFLICT DO NOTHING` impede gravar o mesmo sinal duas vezes.
- **Notificação:** o alerta só vira `notificado = true` depois que o ntfy respondeu. Se o ntfy cair, os pendentes saem no run seguinte. A entrega é "pelo menos uma vez": se o envio der certo e a gravação do `notificado` falhar logo depois, aquele alerta sai de novo no próximo run. Para um aviso no celular, prefiro repetir a perder.

### Alerta só no cruzamento

As regras comparam a vela com a anterior e disparam quando a condição começa, como no RSI que passa de 69 para 72. Um ativo que passa dez horas sobrecomprado gera um alerta só.

### Retry só quando adianta

Repetir um HTTP 400 (símbolo inválido) só atrasa a falha. A `retry_condition_fn` separa `ErroTemporario` (rede, 418/429, 5xx, banco indisponível) de `ErroPermanente`. Antes de gastar uma tentativa, a coleta ainda tenta o segundo endereço da Binance.

### Falha parcial termina como Failed

Se um ativo falha, os outros são gravados, mas o run fica vermelho na interface. Um run verde com um ativo faltando passaria despercebido.

### Um flow por vez

O pool `cripto` tem limite de concorrência 1, para o pipeline agendado e o reprocessamento nunca escreverem nas mesmas tabelas ao mesmo tempo.

### Worker que morre no meio do run

Os hooks rodam dentro do processo do run. Se o worker morre, ninguém avisa o servidor, e o run fica `Running` para sempre. Com o pool limitado a um flow por vez, esse run ocupa a única vaga, e todos os seguintes, inclusive os agendados, ficam parados. Testei e foi o que aconteceu.

A correção usa o heartbeat do Prefect. Cada run manda um evento `prefect.flow-run.heartbeat` a cada 30 s (`PREFECT_FLOWS_HEARTBEAT_FREQUENCY` no compose). A automation `run-sem-heartbeat-vira-crashed`, criada pelo `deploy.py`, espera depois de cada heartbeat outro heartbeat ou um estado final. Se nenhum dos dois chega em 90 s, ela muda o run para `Crashed`, e a fila volta a andar sozinha.

O `deploy.py` roda de novo a cada `docker compose up` ou `start worker`, então ele só recria a automation quando a definição mudou. Recriá-la sempre faria ela esquecer os heartbeats que já tinha visto, justamente quando o worker acabou de morrer.

Como o hook `on_crashed` não roda com o processo morto, a linha do run em `controle.execucoes` ficaria `rodando`. Por isso a task `controle-inicio` fecha como `crash` qualquer outra linha `rodando` que encontrar. Com um flow por vez, essa linha só pode ser de um run que morreu.

### Dois bancos

O Postgres do Prefect guarda os metadados do orquestrador e o `dados-db` guarda os dados. Dá para apagar ou atualizar o Prefect sem mexer nos dados, e o histórico de execuções também fica em `controle.execucoes`.

### Código dentro da imagem

O worker executa o código que está na imagem (`/opt/pipeline`), e o `deploy` registra os deployments a partir da mesma imagem. O que foi registrado é o que roda. A contrapartida: mudou o código, precisa refazer o build.

## Estrutura do repositório

```
├── docker-compose.yml          # os 5 serviços
├── .env.example                # variáveis opcionais (senhas, tópico do ntfy)
├── banco/
│   ├── init.sql                # schemas e tabelas
│   └── consultas.sql           # consultas de acompanhamento e prova de idempotência
└── pipeline/
    ├── Dockerfile              # imagem do worker e do deploy
    ├── requirements.txt
    ├── deploy.py               # registra os deployments e dispara a primeira carga
    ├── flows/
    │   ├── pipeline.py         # flow principal
    │   └── reprocessamento.py  # reconstrói Silver e Gold a partir da Bronze
    ├── cripto/
    │   ├── config.py           # ativos, intervalo, limites das regras
    │   ├── binance.py          # cliente da API, conversão e validação das velas
    │   ├── banco.py            # leituras e upserts
    │   ├── indicadores.py      # médias móveis, RSI, Bollinger
    │   ├── alertas.py          # regras de alerta
    │   ├── ciclo_de_vida.py    # hooks e condição de retry
    │   ├── notificacao.py      # envio ao ntfy.sh
    │   └── formato.py          # números no formato brasileiro
    └── tests/                  # 16 testes (pytest)
```

## Limitações

- Os indicadores são para estudo, não recomendação de investimento.
- A API pública tem limite de chamadas por minuto. Três ativos a cada 15 minutos ficam muito abaixo dele. Com dezenas de ativos, valeria um limite de concorrência por tag no Prefect.
- A Gold recalcula todo o histórico do ativo a cada run. Para alguns milhares de velas isso é rápido; com anos de histórico, o certo seria calcular só a janela final.
- O retry cobre quedas curtas do banco: a coleta aguenta uns 20 s (esperas de 3, 6 e 12 s), e as etapas que só usam o banco, uns 10 s (2 tentativas a cada 5 s). Uma queda maior faz o run terminar `Failed`, e o próximo agendado refaz o trabalho sem duplicar nada.
- Um run cujo worker morreu leva até 90 s para virar `Crashed` e liberar a fila, e a linha dele em `controle.execucoes` só é fechada pela execução seguinte.
- O reprocessamento apaga Silver e Gold antes de reconstruir, sem transação única. Se ele falhar no meio, as duas camadas ficam incompletas até rodar de novo (a Bronze continua intacta, então é só disparar outra vez).
- Próximos passos que eu faria: um painel no Metabase ou no Grafana sobre `gold.painel`, uma Automation do Prefect reagindo aos eventos `cripto.alerta.*` e outros intervalos de vela (15 min, 4 h).
