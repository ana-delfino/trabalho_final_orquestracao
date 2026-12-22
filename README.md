# 🌾 Crédito rural e safra

Pipeline que cruza o crédito rural do Banco Central com a produção agrícola do IBGE, por município, para mostrar onde o financiamento se concentra e onde ele está pesado para o que a terra produz.

**Vídeo de apresentação:** [Youtube](https://youtu.be/OXLp1-zpuqc)

## Sumário

- [🌾 Crédito rural e safra](#-crédito-rural-e-safra)
  - [Sumário](#sumário)
  - [O problema](#o-problema)
  - [Arquitetura](#arquitetura)
  - [Estrutura](#estrutura)
  - [Ferramentas](#ferramentas)
  - [Como executar](#como-executar)
  - [Como verificar](#como-verificar)
    - [Testes automatizados](#testes-automatizados)
    - [Reprocessar uma única safra](#reprocessar-uma-única-safra)
  - [Indicadores](#indicadores)
      - [Observações](#observações)
  - [Requisitos mínimos](#requisitos-mínimos)
    - [Agendamento ou trigger](#agendamento-ou-trigger)
    - [Resiliência](#resiliência)
    - [Idempotência](#idempotência)
    - [Modularidade](#modularidade)
    - [Persistência](#persistência)
    - [Observabilidade](#observabilidade)
  - [Decisões técnicas](#decisões-técnicas)

## O problema

O Banco Central publica quanto crédito cada município tomou. O IBGE publica quanto cada município produziu. Separados, os dados não respondem a perguntas como:

- Em quais municípios o crédito é alto em relação ao valor da colheita?
- Onde isso acontece junto com queda de produtividade?
- Quanto do crédito de cada cultura está concentrado em poucos municípios?

O pipeline junta as duas fontes por **safra, município e cultura** (soja, milho, café, algodão, arroz e trigo), a partir da safra 2023/2024. Na safra 2024/2025 são R$ 102 bilhões em crédito de custeio, e 99,7% desse valor casou com um município produtor.

## Arquitetura

```mermaid
flowchart LR
    sicor[Banco Central<br/>SICOR] --> b1
    pam[IBGE<br/>PAM] --> b2

    subgraph airflow [Orquestrado pelo Airflow]
        subgraph bronze [Bronze: Parquet]
            b1[crédito por<br/>safra e mês]
            b2[produção<br/>por ano]
        end
        subgraph silver [Silver: PostgreSQL]
            s1[custeio]
            s2[pam]
        end
        subgraph gold [Gold: PostgreSQL]
            g[crédito e produção<br/>por safra]
            v[indicadores e<br/>concentração]
        end
        b1 --> s1 --> g
        b2 --> s2 --> g
        g --> v
    end
```

| Camada | O que faz |
|---|---|
| **Bronze** | Guarda a resposta das APIs sem alterar, em Parquet particionado por safra e mês (crédito) ou por ano (produção) |
| **Silver** | Filtra as culturas, padroniza nomes e códigos, valida cada campo e grava só o que mudou |
| **Gold** | Cruza crédito e produção e confere se os totais batem. As *views* calculam os indicadores |
| **Ops** | Métricas de cada carga, alertas e versão dos dados usados |

| DAG | Quando roda | O que faz |
|---|---|---|
| `credito_rural_historico` | Uma execução por safra encerrada | Carrega as safras desde 2023/2024 (*catchup*) |
| `credito_rural_semanal` | Segunda-feira, 6h | Atualiza as safras atual e anterior. Se o IBGE corrigir um ano antigo, refaz só a safra afetada |

## Estrutura

```
├── docker-compose.yml
├── docker/         imagem do Airflow e criação do banco
├── dags/           as duas DAGs e as tarefas compartilhadas
├── src/credito/    coleta, limpeza, cruzamento e tabelas
└── tests/          testes automatizados
```

## Ferramentas

| Ferramenta | Por que foi escolhida |
|---|---|
| **Airflow 2.10** | Cada execução tem um período, e aqui esse período é a safra: carregar o histórico e refazer uma safra são recursos nativos. O Prefect atenderia, mas esse controle teria de ser programado |
| **LocalExecutor** | O volume cabe em uma máquina; Celery traria Redis e workers sem benefício |
| **Parquet** | Compacto e fácil de substituir por partição |
| **PostgreSQL** | Aceita várias tarefas gravando ao mesmo tempo. O DuckDB, considerado no início, só permite um processo gravando por vez |

## Como executar

Requisitos: Docker com Compose, cerca de 3 GB de memória livre e internet. Não é preciso cadastro nem chave de API.

```bash
docker compose up -d --build
```

**Não é preciso clicar em nada.** As DAGs começam sozinhas, e a carga completa leva cerca de 5 minutos. Pode demorar mais se a API do Banco Central estiver instável.

| Serviço | Endereço | Acesso |
|---|---|---|
| Airflow | http://localhost:8080 | `admin` / `admin` |
| PostgreSQL | `localhost:5434`, banco `agro` | `airflow` / `airflow` |

Se uma porta estiver ocupada: `AIRFLOW_PORT=8090 POSTGRES_PORT=5440 docker compose up -d`.

**Subir do zero.** Se o projeto já rodou antes nesta máquina, apague os volumes (dados, Parquet e logs) e suba de novo, para conferir que tudo funciona a partir do repositório:

```bash
docker compose down -v
docker compose up -d --build
```

**Parar:** `docker compose down`. Para apagar também os dados: `docker compose down -v`.

## Como verificar

Com o projeto no ar, acompanhe as execuções em http://localhost:8080. Espere as DAGs terminarem (cerca de 5 minutos) antes de rodar as consultas abaixo.

**1. Alertas.** Falhas, novas tentativas e retificações do IBGE, gravadas pelos callbacks:

```bash
docker compose exec postgres psql -U airflow -d agro -c "SELECT tipo, mensagem, criado_em FROM ops.alertas ORDER BY criado_em DESC LIMIT 5"
```

A consulta pode voltar vazia se nenhuma tarefa falhou. Para ver um alerta, dispare a DAG `credito_rural_semanal` com `simular_falha` marcado (*Trigger DAG w/ config*).

**2. Métricas das cargas.** Linhas novas, alteradas e removidas em cada partição e, na gold, o total de crédito e quanto dele casou com a PAM:

```bash
docker compose exec postgres psql -U airflow -d agro -c "SELECT etapa, particao, metricas FROM ops.cargas ORDER BY registrado_em DESC LIMIT 10"
```

Ao reexecutar uma safra, as cargas da silver mostram `novos`, `alterados` e `removidos` em zero quando a fonte não mudou: nada é duplicado.

**3. Concentração do crédito por cultura:**

```bash
docker compose exec postgres psql -U airflow -d agro -c "SELECT * FROM gold.vw_concentracao"
```

**4. Municípios de maior risco na safra 2024/2025.** O significado de cada coluna está em [Indicadores](#indicadores):

```bash
docker compose exec postgres psql -U airflow -d agro -c "SELECT uf, municipio, cultura, valor_financiado, alavancagem_pct, variacao_produtividade_pct FROM gold.vw_indicadores WHERE safra = '2024/2025' AND risco = 'alto' ORDER BY valor_financiado DESC LIMIT 10"
```

### Testes automatizados

```bash
docker compose exec airflow-scheduler python -m pytest -p no:cacheprovider /opt/airflow/tests
```

### Reprocessar uma única safra

Cada execução da DAG histórica **é** uma safra. No Airflow, abra `credito_rural_historico`, selecione a execução da safra e clique em **Clear**. Ou, para a 2024/2025:

```bash
docker compose exec airflow-scheduler airflow tasks clear credito_rural_historico -s 2024-07-01 -e 2025-06-30 -y
```

As outras safras não são tocadas.

## Indicadores

| Indicador | Cálculo |
|---|---|
| `credito_por_ha` | Crédito ÷ área plantada |
| `alavancagem_pct` | Crédito ÷ valor da produção |
| `area_coberta_pct` | Área financiada ÷ área plantada |
| `variacao_produtividade_pct` | Produtividade em relação à média dos 3 anos anteriores |
| `risco` | **alto**: alavancagem entre as 25% maiores da cultura na safra **e** produtividade 10% ou mais abaixo da média. **atenção**: só uma das duas. Lavouras com menos de 100 ha não são avaliadas |
| `hhi` e `fatia_10_maiores_pct` | Concentração do crédito entre municípios (HHI de 0 a 10.000) |

#### Observações

- **O risco é um sinal, não inadimplência.** As fontes não informam atrasos de pagamento. Os limites (25% e 10%) são escolhas deste projeto.
- **Safras provisórias.** O IBGE publicou até 2025. As safras 2025/2026 e 2026/2027 usam a produção de 2025 e aparecem com `provisorio = true`. A 2026/2027 ainda está em andamento.
- **Área coberta pode passar de 100%.** A mesma área pode ter mais de um contrato.
- **Valores extremos.** Quando a colheita quase se perde, a alavancagem dispara. Prefira a mediana à média.

## Requisitos mínimos

Onde cada requisito do enunciado aparece no código:

### Agendamento ou trigger

- `credito_rural_historico` roda no dia 1º de julho, uma vez por safra (`schedule="0 0 1 7 *"`), com `catchup=True` para carregar sozinha as safras passadas: [dags/credito_rural_historico.py](dags/credito_rural_historico.py#L13-L22).
- `credito_rural_semanal` roda toda segunda às 6h (`schedule="0 6 * * 1"`): [dags/credito_rural_semanal.py](dags/credito_rural_semanal.py#L13-L25).
- As DAGs já nascem ativas (`AIRFLOW__CORE__DAGS_ARE_PAUSED_AT_CREATION: "false"`), por isso não é preciso clicar em nada: [docker-compose.yml](docker-compose.yml).

### Resiliência

- **Retry com espera crescente:** 4 tentativas, *backoff* exponencial e tempo limite por tarefa, em `PADRAO`: [dags/comum.py](dags/comum.py#L13-L22). O download do Banco Central tem 6 tentativas.
- **Callbacks de ciclo de vida:** `on_failure_callback` e `on_retry_callback` gravam cada falha e cada nova tentativa em `ops.alertas`: [src/credito/alertas.py](src/credito/alertas.py).
- **Sem retry para dado inválido:** o decorador `sem_retry_se_invalido` transforma `DadoInvalido` em `AirflowFailException`, que falha na hora: [dags/comum.py](dags/comum.py#L29-L39).
- **Proteção da API:** o *pool* `api_banco_central` limita a 2 consultas simultâneas ([dags/comum.py](dags/comum.py#L57)), criado no [docker-compose.yml](docker-compose.yml) pelo `airflow-init`.
- **Falha simulada:** o parâmetro `simular_falha` da DAG semanal derruba a 1ª tentativa de um download para mostrar o retry: [dags/credito_rural_semanal.py](dags/credito_rural_semanal.py#L21-L22).
- **Validações que desfazem a carga:** se a gold não bater com a silver ou menos de 90% do crédito casar com a PAM, a transação é desfeita e a versão anterior continua valendo: [src/credito/gold.py](src/credito/gold.py#L46-L60).
- **Contêineres:** *healthcheck* e `restart: unless-stopped` no Postgres, no webserver e no scheduler: [docker-compose.yml](docker-compose.yml).

### Idempotência

- **Bronze:** cada partição é um arquivo único, sobrescrito por troca atômica (grava num temporário e renomeia): [src/credito/bronze.py](src/credito/bronze.py).
- **Silver:** `sincronizar` deixa a partição (mês ou ano) igual ao dado novo, inserindo, alterando e removendo só o que mudou, sem duplicar: [src/credito/db.py](src/credito/db.py#L36-L58). As chaves primárias estão em [src/credito/schema.sql](src/credito/schema.sql).
- **Gold:** a safra é apagada e remontada na mesma transação: [src/credito/gold.py](src/credito/gold.py#L17-L65).
- **Concorrência:** uma trava (`pg_advisory_xact_lock`) por partição impede que duas execuções gravem a mesma safra ou o mesmo mês ao mesmo tempo: [src/credito/db.py](src/credito/db.py#L13-L28).
- **Registros de controle:** `ops.cargas`, `ops.alertas` e `ops.pam_versoes` usam `ON CONFLICT ... DO UPDATE`: [src/credito/db.py](src/credito/db.py#L61-L73).
- **Reprocessamento:** limpar (*Clear*) a execução de uma safra refaz só aquela safra (ver [Reprocessar uma única safra](#reprocessar-uma-única-safra)).

### Modularidade

- As DAGs só descrevem o fluxo: [dags/credito_rural_historico.py](dags/credito_rural_historico.py) e [dags/credito_rural_semanal.py](dags/credito_rural_semanal.py).
- As tarefas usadas pelas duas DAGs, agrupadas em `task_group` por fonte e com *dynamic task mapping* (uma tarefa por mês ou por ano), ficam em [dags/comum.py](dags/comum.py).
- A lógica fica no pacote [src/credito/](src/credito/), um módulo por responsabilidade:

| Módulo | Responsabilidade |
|---|---|
| [sicor.py](src/credito/sicor.py) | Coleta e limpeza do crédito (Banco Central) |
| [ibge.py](src/credito/ibge.py) | Coleta e limpeza da produção e dos municípios (IBGE) |
| [bronze.py](src/credito/bronze.py) | Gravação em Parquet |
| [gold.py](src/credito/gold.py) | Cruzamento e validações da gold |
| [db.py](src/credito/db.py) | Transações, sincronização e registro das cargas |
| [safra.py](src/credito/safra.py) | Calendário agrícola |
| [alertas.py](src/credito/alertas.py) | Callbacks de falha e retry |
| [config.py](src/credito/config.py) | Endereços, culturas e limites |

- As funções de limpeza e calendário são testadas isoladamente em [tests/test_pipeline.py](tests/test_pipeline.py), que também confere se as DAGs carregam sem erro.

### Persistência

- **Bronze:** Parquet no volume `bronze`, particionado por safra/mês e por ano: [src/credito/bronze.py](src/credito/bronze.py).
- **Silver, gold e ops:** tabelas e *views* no PostgreSQL, banco `agro`, definidas em [src/credito/schema.sql](src/credito/schema.sql) e criadas pela tarefa `preparar` ([dags/comum.py](dags/comum.py)). O banco `agro` é criado por [docker/postgres/init.sql](docker/postgres/init.sql).
- Os dados sobrevivem a `docker compose down` (volumes `postgres-data` e `bronze` no [docker-compose.yml](docker-compose.yml)).

### Observabilidade

- **UI do Airflow** (http://localhost:8080): estado de cada execução e tarefa, logs e tentativas. Cada tarefa mapeada aparece com o nome do mês, do ano ou da safra (`map_index_template`) em [dags/comum.py](dags/comum.py), e cada DAG tem documentação própria (`doc_md`).
- **`ops.cargas`:** métricas de cada carga (linhas novas, alteradas e removidas, total de crédito, % casado com a PAM), gravadas por `registrar_carga` em [src/credito/db.py](src/credito/db.py#L61-L66).
- **`ops.alertas`:** falhas, novas tentativas e retificações do IBGE, gravadas por [src/credito/alertas.py](src/credito/alertas.py) e [src/credito/ibge.py](src/credito/ibge.py).
- **`ops.pam_versoes` e `ops.gold_versoes`:** qual versão da PAM cada safra da gold usou.
- **Logs** no volume `airflow-logs`, e *healthchecks* do scheduler e do webserver no [docker-compose.yml](docker-compose.yml).

As consultas para ver essas tabelas estão em [Como verificar](#como-verificar).

## Decisões técnicas

- **Por que limitar as consultas ao Banco Central?** Com 6 simultâneas, a API devolvia muitos erros 500. Um *pool* de 2, que vale para as duas DAGs juntas, reduziu bastante as falhas.
- **Por que sincronizar em vez de só inserir?** O Banco Central corrige meses passados. A carga insere, altera e remove o que mudou. Se for apagar mais de 20% de um mês, é cancelada.
- **Como o pipeline percebe uma retificação do IBGE?** Cada ano tem uma assinatura (*hash*), e a gold registra qual usou. Se diferem, a safra é refeita. Como a comparação é com a gold, uma execução que falhe no meio não perde a mudança.
- **Por que dado inválido não tem retry?** Tentar de novo não conserta um dado errado, então a tarefa falha na hora. O retry fica para falhas de rede e da API.
- **Por que validações próprias, e não Great Expectations?** São poucas regras, e as principais (o total da silver é igual ao da gold, 90% do crédito casa com a PAM) precisam rodar dentro da transação, para desfazer tudo se falharem.
- **Por que só custeio?** É a única linha da API com município, cultura e código IBGE juntos, e é a ligada ao plantio.
- **Como a safra casa com o ano do IBGE?** A safra 2024/2025 (julho a junho) é comparada com a produção de 2025, ano da colheita.

**Fontes:** [SICOR, Banco Central](https://olinda.bcb.gov.br/olinda/servico/SICOR/versao/v2/aplicacao) e [PAM, IBGE (tabela 5457)](https://sidra.ibge.gov.br/tabela/5457).
