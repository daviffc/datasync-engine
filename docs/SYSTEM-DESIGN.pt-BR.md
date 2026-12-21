# datasync-engine: system design (pt-BR)

Documento de estudo. Explica o projeto de ponta a ponta: o que cada parte faz, por que foi feita
assim, o que foi descartado e onde estão os limites. Os nomes de classes, tabelas e endpoints
estão em inglês, iguais ao código.

---

## 1. O problema

Empresas têm dados espalhados em APIs de SaaS (CRM, ERP, e-commerce), planilhas exportadas e
bancos operacionais, e querem tudo num lugar só para análise. Copiar tudo a cada hora é caro e
lento. Copiar só o que mudou é rápido, mas traz os problemas difíceis:

- a API devolve 429 (rate limit), dá timeout ou cai no meio da paginação;
- o processo morre no meio de um run: o que já foi gravado? de onde recomeçar?
- chega um registro malformado: ele derruba o run inteiro?
- a fonte ganha um campo novo: a tabela de destino quebra?
- dois runs do mesmo pipeline rodam ao mesmo tempo e se atropelam.

O datasync-engine é um motor de ETL incremental que resolve esses pontos para três tipos de origem
(API REST, CSV, PostgreSQL) e um destino (PostgreSQL). É o mesmo tipo de problema que uma empresa
como a Etleap resolve em escala.

**Em uma frase:** pipelines declarados em YAML leem de uma origem, transformam e fazem upsert no
PostgreSQL. Um watermark gravado na mesma transação dos dados garante que cada run mova só o que
mudou, sobreviva a falhas e seja idempotente.

---

## 2. Arquitetura

```mermaid
flowchart TB
    subgraph API["Camada HTTP (Spring MVC)"]
        PC["PipelineController<br/>POST/GET /api/pipelines"]
        RC["RunController<br/>POST /api/pipelines/{name}/runs"]
        DC["DeadLetterController"]
        ACT["Actuator<br/>health, metrics, prometheus"]
    end

    subgraph EXEC["Execução"]
        RS["RunService<br/>cria o run e manda para o pool"]
        SCH["PipelineScheduler<br/>cron"]
        POOL["syncExecutor<br/>ThreadPoolTaskExecutor (4)"]
    end

    subgraph ENGINE["Motor"]
        SE["SyncEngine"]
        SF["SourceFactory"]
        SRC["RestSource / CsvSource / PostgresSource"]
        TR["RecordTransformer"]
        DST["PostgresDestination"]
    end

    subgraph DB["PostgreSQL do motor"]
        T1[("datasync.pipelines")]
        T2[("datasync.runs")]
        T3[("datasync.sync_state")]
        T4[("datasync.dead_letters")]
        T5[("analytics.* tabelas de destino")]
    end

    PC --> T1
    RC --> RS
    SCH --> RS
    RS --> T2
    RS --> POOL --> SE
    SE --> SF --> SRC
    SE --> TR
    SE --> DST --> T5
    SE --> T3
    SE --> T4
    DC --> T4
```

### Pacotes

| Pacote | Responsabilidade |
|--------|------------------|
| `pipeline.definition` | Modelo declarativo (records e sealed interfaces), parser YAML/JSON e validação |
| `pipeline` | Persistência e API de pipelines, seed a partir de arquivos |
| `source` | Interface `Source` e os conectores `rest`, `csv`, `postgres` |
| `transform` | Compila as regras declaradas em funções e aplica por registro |
| `destination` | Criação de tabela, evolução de schema, upsert, isolamento de linhas ruins |
| `sync` | `SyncEngine` (orquestra um run) e o watermark (`sync_state`) |
| `run` | Histórico de runs, disparo manual e por cron, métricas, recuperação no startup |
| `deadletter` | Gravação e leitura dos registros rejeitados |
| `core` | Tipos lógicos (`FieldType`), conversão e comparação de valores, JSON |

A regra de dependência é: `run` → `sync` → (`source`, `transform`, `destination`) → `core`.
Os conectores não conhecem o motor, e o motor só conhece a interface `Source`.

---

## 3. Fluxo de um run de sincronização, ponta a ponta

```mermaid
sequenceDiagram
    participant C as Cliente (curl / cron)
    participant RS as RunService
    participant DB as PostgreSQL
    participant SE as SyncEngine
    participant S as Source
    participant T as RecordTransformer
    participant D as PostgresDestination

    C->>RS: POST /api/pipelines/customers-api/runs
    RS->>DB: INSERT runs (status RUNNING)
    Note over DB: índice único parcial:<br/>2º RUNNING do mesmo pipeline falha (409)
    RS-->>C: 202 Accepted + Location /api/runs/{id}
    RS->>SE: sync(pipeline, runId) em outra thread
    SE->>DB: SELECT watermark FROM sync_state
    SE->>S: read(cursor >= watermark)
    loop cada lote (página da API, N linhas do CSV, fetch do JDBC)
        S-->>SE: SourceBatch(records, rejected)
        SE->>SE: janela incremental: descarta < watermark, rejeita cursor nulo
        SE->>T: apply(records)
        T-->>SE: transformados, filtrados, rejeitados
        SE->>D: (DDL em conexão própria, se precisar)
        rect rgb(235, 245, 255)
            Note over SE,DB: UMA transação
            SE->>D: upsert em lotes (INSERT ... ON CONFLICT)
            SE->>DB: INSERT dead_letters
            SE->>DB: UPSERT sync_state (se a origem é ordenada)
        end
    end
    SE->>DB: UPSERT sync_state (se a origem não é ordenada)
    RS->>DB: UPDATE runs SET status SUCCEEDED, contadores, duração
```

Passo a passo, usando o pipeline `customers-api` da demo:

1. **Disparo.** `POST /api/pipelines/customers-api/runs` ou o tick do cron. O `RunService` busca o
   pipeline e insere uma linha em `datasync.runs` com `status = 'RUNNING'`. Se já existe um run
   ativo desse pipeline, o índice único parcial rejeita o insert e a API responde **409**.
2. **Execução assíncrona.** O run vai para um pool de 4 threads (`syncExecutor`) e a API devolve
   **202** na hora com o id do run. Quem chamou acompanha por `GET /api/runs/{id}`.
3. **Watermark.** O `SyncEngine` lê o watermark em `sync_state`. Se o `cursorField` do pipeline
   mudou desde a última vez, ignora o valor guardado e começa do zero.
4. **Leitura.** O `SourceFactory` cria o conector pelo tipo (`switch` com pattern matching sobre a
   sealed interface). O `RestSource` pede a primeira página, segue o `next_cursor`, recebe um
   **429 com `Retry-After: 1`**, espera 1 s e tenta de novo. Cada página vira um `SourceBatch`.
5. **Janela incremental.** Registros com cursor menor que o watermark são descartados
   (`rowsSkipped`). Registro sem cursor (a cliente fictícia "Elisa" não tem `updated_at`) vai
   para a dead-letter com o motivo `cursor field 'updated_at' is missing or null`.
6. **Transformações.** Na ordem declarada: `rename fullName → full_name`, `cast updated_at →
   timestamp`, `default country = BR`, `derive display_name`. Um registro que falha em alguma
   regra é rejeitado com o número e o tipo da regra.
7. **Destino.** Se a tabela não existe, é criada com os tipos inferidos. Se apareceu campo novo,
   vira `ALTER TABLE ADD COLUMN`. Esse DDL roda numa conexão separada (seção 5, decisão 9).
8. **Commit do lote.** Numa única transação: upsert das linhas, insert dos rejeitados em
   `dead_letters` e, se a origem for ordenada pelo cursor, o novo watermark.
9. **Fim.** Para origens não ordenadas (REST, CSV), o watermark é gravado uma vez, no final. O run
   vira `SUCCEEDED` com os contadores, e as métricas do Micrometer são incrementadas. Se qualquer
   passo lançar exceção, o run vira `FAILED` com o tipo e a mensagem do erro.

Resultado real desse run no smoke test do CI: `rowsRead 5, rowsLoaded 4, rowsRejected 1`,
`durationMs 1276`, quase tudo vindo da espera de 1 s pedida pelo `Retry-After`.

---

## 4. Modelo de dados

```mermaid
erDiagram
    pipelines ||--o{ runs : "tem"
    pipelines ||--o| sync_state : "tem"
    pipelines ||--o{ dead_letters : "tem"
    runs ||--o{ dead_letters : "gerou"

    pipelines {
        bigserial id
        varchar name "unique"
        jsonb definition "YAML validado, salvo como JSON"
    }
    runs {
        bigserial id
        varchar pipeline_name
        varchar trigger_type "MANUAL ou SCHEDULED"
        varchar status "RUNNING, SUCCEEDED, FAILED"
        bigint rows_read
        bigint rows_loaded
        bigint rows_rejected
        text watermark
        text error
    }
    sync_state {
        varchar pipeline_name "PK"
        text cursor_field
        text watermark
    }
    dead_letters {
        bigserial id
        varchar pipeline_name
        bigint run_id
        varchar stage "SOURCE, TRANSFORM, LOAD"
        text reason
        jsonb payload
    }
```

- As tabelas do motor ficam no schema `datasync` e são versionadas pelo **Flyway** (`V1` a `V4`).
- As tabelas de destino (`analytics.customers` etc.) são criadas em tempo de execução pelo
  próprio motor, porque as colunas dependem dos dados.
- O índice que garante um run ativo por pipeline:
  `create unique index ... on datasync.runs (pipeline_name) where status = 'RUNNING'`.

---

## 5. Tecnologias e como foram usadas

| Tecnologia | Para que serve | Como foi usada aqui |
|------------|----------------|---------------------|
| **Java 21** | Linguagem | `record` para tudo que é dado (definições, resultados), `sealed interface` + `switch` com pattern matching para escolher conector, transformação e destino (o compilador avisa se faltar um caso), `java.net.http.HttpClient` para o REST |
| **Spring Boot 3.5** | Framework da aplicação | Web (API REST), Validation, JDBC, Actuator. Injeção de dependência por construtor, sem `@Autowired` em campo no código de produção |
| **Spring JDBC** (`JdbcClient`, `JdbcTemplate`) | Acesso a banco sem ORM | Todas as consultas do motor, upsert em lote, DDL, savepoints, cursor do lado do servidor |
| **PostgreSQL 16** | Banco do motor e destino | Estado (pipelines, runs, watermark, dead letters) e tabelas de destino. Recursos usados: `ON CONFLICT`, `jsonb`, índice único parcial, DDL transacional, `format_type` |
| **Flyway** | Migrações versionadas | Cria o schema `datasync` e as 4 tabelas do motor no startup |
| **Jackson** (+ YAML) | (De)serialização | Polimorfismo por `@JsonTypeInfo(property = "type")` nas sealed interfaces; parser estrito (`FAIL_ON_UNKNOWN_PROPERTIES`); decimais como `BigDecimal` |
| **Bean Validation** (Hibernate Validator) | Validação declarativa | `@NotBlank`, `@Pattern` nos identificadores SQL, `@AssertTrue` para regras entre campos ("incremental exige cursorField"), validador customizado `@ValidCron` |
| **Apache Commons CSV** | Parser de CSV | Lida com aspas, delimitador dentro do campo e quebra de linha (RFC 4180) |
| **Micrometer + Prometheus** | Métricas | Contadores de linhas por pipeline, timer de duração por status, gauge de runs ativos, contador de ticks de cron pulados |
| **Spring Boot Actuator** | Operação | `/actuator/health` (com probes de liveness/readiness), `/actuator/metrics`, `/actuator/prometheus` |
| **JUnit 5 + AssertJ** | Testes | 117 testes no CI |
| **Testcontainers** | PostgreSQL real nos testes | Um container compartilhado pelo contexto Spring (`@ServiceConnection`); o teste do `PostgresSource` sobe outro container como banco de origem |
| **WireMock** | API HTTP falsa | Testes do `RestSource` (paginação, 429, `Retry-After`, timeout, 5xx) e a API fake da demo, com um 429 de propósito |
| **Awaitility** | Esperar algo assíncrono | Testes de runs em background e do cron |
| **Maven Wrapper** | Build reproduzível | `./mvnw` baixa a versão fixa do Maven (3.9.11) |
| **Docker multi-stage** | Imagem da aplicação | Estágio de build com JDK e estágio final só com JRE, rodando como usuário não-root |
| **Docker Compose** | Demo local | PostgreSQL + WireMock + motor, com 3 pipelines de exemplo e dados fictícios |
| **GitHub Actions** | CI | Job 1: `./mvnw -B verify`. Job 2: sobe o compose e roda `demo/smoke-test.sh` contra a stack real |
| **Dependabot** | Atualizações | Maven, GitHub Actions e Docker, ignorando versões maiores do Spring Boot e do JDK |

---

## 6. Decisões, alternativas descartadas, prós e contras

### 1. JDBC puro ou JPA/Hibernate?

| | JDBC (escolhido) | JPA |
|---|---|---|
| Prós | Controle total do SQL: `ON CONFLICT`, DDL, savepoints, fetch size. Sem custo de persistence context por linha. Tabelas descobertas em tempo de execução são naturais | Menos SQL para escrever em CRUD de domínio. Mapeamento de relações, lazy loading, cache |
| Contras | SQL e mapeamento à mão. Segurança de identificadores (validar e pôr entre aspas) é responsabilidade nossa | Entidades precisam existir em tempo de compilação. Para tabelas dinâmicas acabaria em native query, e o dirty checking gasta memória em carga em massa |

**Por quê:** o motor é um carregador em lote de tabelas que ele mesmo cria. Não tem modelo de
domínio rico com relações, que é onde JPA brilha.

### 2. Upsert ou delete + insert?

| | Upsert `ON CONFLICT` (escolhido) | Delete + insert / truncate + reload |
|---|---|---|
| Prós | Idempotente: repetir o mesmo lote dá o mesmo resultado. Leitores nunca veem a tabela vazia. Escreve só o que chegou | Simples. Remove também o que sumiu da origem |
| Contras | Exige chave primária. Duplicatas da mesma chave dentro de um lote precisam ser colapsadas antes (o PostgreSQL não atualiza a mesma linha duas vezes num comando) | Janela em que os dados somem. Mais escrita e mais churn de índice. Se cair entre o delete e o insert, perde dados, a não ser que tudo esteja numa transação gigante |

### 3. Watermark ou CDC (change data capture)?

| | Watermark por coluna cursor (escolhido) | CDC (replicação lógica, Debezium) |
|---|---|---|
| Prós | Funciona com qualquer origem que tenha `updated_at` ou id crescente: API, CSV, banco. Não precisa de privilégio especial nem de slot de replicação | Vê deletes e todas as versões intermediárias. Latência baixa |
| Contras | Não vê deletes. Se a origem altera a linha sem mexer no cursor, a mudança passa despercebida | Só para bancos. Precisa de slot, privilégio de replicação e infraestrutura extra (Kafka, conectores). A maioria das APIs SaaS só oferece `updated_since` |

### 4. SQL (PostgreSQL) ou NoSQL para o estado e o destino?

| | PostgreSQL (escolhido) | NoSQL (MongoDB, DynamoDB) |
|---|---|---|
| Prós | Transações ACID entre tabelas: dados, dead letters e watermark no mesmo commit. Índice único parcial resolve a concorrência de runs. `jsonb` cobre o que é semiestruturado. É o destino que analistas consultam com SQL | Schema flexível. Escala horizontal mais simples |
| Contras | Escala vertical antes de precisar de sharding. Schema rígido (resolvido com a evolução aditiva) | Transação multi-documento é limitada ou cara. Garantir "watermark nunca à frente dos dados" vira problema da aplicação |

### 5. Watermark na mesma transação ou num lugar separado?

| | Mesma transação (escolhido) | Estado separado (arquivo, Redis, outro banco) |
|---|---|---|
| Prós | Impossível o watermark avançar sem os dados. Uma queda nunca perde linhas | Destino e estado independentes, e o destino pode ser qualquer coisa |
| Contras | O destino precisa ser o próprio banco do motor | Dois commits: cair entre "watermark gravado" e "dados gravados" perde dados para sempre |

### 6. Watermark inclusivo (`>=`) ou exclusivo (`>`)?

`>=` relê as linhas que têm exatamente o valor da fronteira, e o upsert absorve a repetição. Com
`>`, uma linha que ganhou o mesmo `updated_at` da última carregada, mas foi gravada na origem
depois da leitura anterior, seria pulada para sempre. É a escolha entre "às vezes leio duas
vezes" (inofensivo) e "às vezes perco" (inaceitável).

### 7. Commit do watermark por lote ou por run?

- **Origem ordenada pelo cursor** (PostgreSQL, com `ORDER BY`): commit por lote. Se cair no lote 3
  de 4, os lotes 1 e 2 estão salvos e o próximo run continua dali. O teste
  `orderedSourceResumesFromTheLastCommittedBatchAfterAFailure` simula exatamente isso.
- **Origem não ordenada** (REST, CSV): o lote 1 pode ter um cursor maior que o lote 2. Avançar o
  watermark cedo pularia registros. Então as linhas são salvas por lote, mas o watermark só no
  final. Se cair, o próximo run relê desde o watermark anterior e o upsert resolve.

### 8. Linha ruim: falhar o lote ou isolar a linha?

Escolhido: isolar. O lote roda sob um savepoint. Se falhar, volta ao savepoint e reexecuta linha
por linha, cada uma com o seu savepoint. Só erros de dado (SQLSTATE classe 22) e de restrição
(classe 23) viram dead letter. Erro estrutural (falta a constraint de unicidade, falta permissão)
falha o run, senão todas as linhas iriam silenciosamente para a dead-letter.

- **Descartado, falhar o lote inteiro:** um registro ruim travaria o pipeline para sempre.
- **Descartado, sempre linha a linha:** uma ida e volta ao banco por linha, bem mais lento.

### 9. DDL dentro da transação do lote ou separado? (decisão que mudou por causa de um bug)

A primeira versão fazia `CREATE SCHEMA IF NOT EXISTS` dentro da transação do lote. O smoke test do
CI sobe os 3 pipelines da demo ao mesmo tempo, e numa execução dois deles criaram o schema
`analytics` juntos: um falhou com violação de `pg_namespace_nspname_index`. **No PostgreSQL, `IF NOT
EXISTS` não é seguro contra sessões concorrentes.** A primeira tentativa de correção, um advisory
lock, não bastou no teste de regressão. A versão final roda o DDL numa conexão própria em
autocommit. Cada comando é uma transação nova, que enxerga o que a outra sessão já commitou. Se
mesmo assim perder a corrida (`23505`, `42P06`, `42P07`, `42701`), relê o catálogo e segue, com até
5 tentativas. É seguro commitar o DDL separado porque ele é aditivo: uma tabela vazia ou uma coluna
nula a mais não muda nada para quem lê. O teste
`concurrentPipelinesCanCreateTablesInTheSameNewSchema` cria o mesmo schema a partir de 4 threads,
5 vezes.

### 10. Evolução de schema aditiva ou retipar colunas?

Campo novo vira `ADD COLUMN`. Coluna nunca é removida nem muda de tipo: um valor que não cabe na
coluna existente vai para a dead-letter. Retipar automaticamente (por exemplo `bigint` virar
`text` porque chegou uma string) mudaria o contrato da tabela para todo mundo que a consome, por
causa de um único registro ruim.

### 11. Um run ativo por pipeline: índice único parcial, lock em memória ou advisory lock?

| | Índice único parcial (escolhido) | Lock em memória (`synchronized`, mapa) | `pg_advisory_lock` |
|---|---|---|---|
| Prós | Decidido pelo banco: vale entre threads e entre instâncias. Deixa histórico | Simples | Também vale entre instâncias |
| Contras | Se o processo morre, sobra um `RUNNING` (resolvido pelo `RunRecovery` no startup) | Não sobrevive a restart e não vale com 2 instâncias | Preso a uma sessão aberta durante o run inteiro, e não deixa histórico |

### 12. Cliente HTTP e retry: JDK `HttpClient` + loop próprio, ou WebClient + Resilience4j?

O workload é sequencial e bloqueante (página após página). O WebClient traria o stack reativo
inteiro sem ganho. O Resilience4j seria uma dependência grande para uma política só. O loop de
retry tem uns 40 linhas, entende `Retry-After` em segundos e em data HTTP (com teto de 15 min) e
é 100% coberto por testes com WireMock. A espera passa por uma interface `Sleeper`, então os
testes verificam os tempos sem dormir de verdade.

### 13. Testes: Testcontainers ou H2?

H2 em "modo PostgreSQL" não implementa `ON CONFLICT DO UPDATE` com a mesma semântica, nem índice
único parcial, `jsonb`, `format_type` ou cursor do lado do servidor, que são justamente o que está
sendo testado. Testcontainers custa alguns segundos para subir o container, mas testa o
comportamento real.

### 14. Definições: YAML estrito guardado como JSONB, ou modelo relacional?

Um modelo relacional com uma tabela por tipo de conector exigiria uma migração a cada conector
novo. A definição é validada inteira (Bean Validation) antes de ser salva e guardada como `jsonb`.
O parser rejeita chave desconhecida: um erro de digitação como `curosrField` vira erro 400, em vez
de desligar o modo incremental em silêncio. Senhas nunca entram na definição: `passwordRef` e
`${VAR}` nos headers apontam para variáveis de ambiente.

### 15. Execução: pool de threads próprio ou fila externa (Kafka, SQS)?

Um `ThreadPoolTaskExecutor` limitado (4 threads, fila de 100) resolve para uma instância e deixa a
API responder 202 na hora. Fila externa daria distribuição entre máquinas e reentrega, mas é mais
um sistema para operar. A fronteira está limpa (`RunService` → executor), então trocar depois não
mexe no motor.

---

## 7. Garantias

- **Leitura at-least-once:** um registro pode ser lido mais de uma vez (fronteira do watermark,
  run retomado).
- **Efeito exactly-once na tabela de destino:** como a escrita é upsert por chave primária,
  reler não duplica nem corrompe.
- **Watermark nunca à frente dos dados:** commit atômico.
- **Nenhum registro some em silêncio:** ou chega ao destino, ou é filtrado (contado em
  `rowsFiltered`), ou fica abaixo do watermark (`rowsSkipped`), ou vai para a dead-letter com o
  motivo (`rowsRejected`).

---

## 8. Limites conhecidos

1. **Deletes não são propagados.** O watermark só enxerga inserções e atualizações.
2. **Um único destino**, e ele precisa ser o próprio banco do motor. É isso que permite o
   watermark transacional.
3. **Evolução de schema só aditiva.** Mudança de tipo na origem gera dead letters, não migração.
4. **Uma instância.** O `RunRecovery` marca como `FAILED` todos os `RUNNING` no startup, e cada
   instância teria o seu cron. Com duas instâncias, a recuperação de uma mataria os runs da outra.
   O índice único evitaria run duplicado, mas os ticks extras seriam contados como pulados.
5. **Origens não ordenadas releem tudo** a cada run (o CSV é lido inteiro; a API só filtra se
   aceitar o `incrementalParam`).
6. **Inferência de tipo pela amostra:** se a amostra do CSV mistura número e texto, a coluna vira
   `TEXT`.
7. **API sem autenticação.**
8. **Campo ausente vira `NULL`** no upsert: se a API omite um campo num registro, aquela coluna é
   zerada naquela linha.

---

## 9. Como apresentar em 2 minutos

> "Construí um motor de ETL incremental em Java 21 e Spring Boot. Os pipelines são declarados em
> YAML, leem de uma API REST, de um CSV ou de um PostgreSQL, aplicam transformações e fazem upsert
> num PostgreSQL. O ponto central é a confiabilidade. O conector REST trata paginação, timeouts,
> 429 com Retry-After e backoff exponencial. Cada lote é gravado numa transação que contém os
> dados, os registros rejeitados e o watermark, então o watermark nunca fica à frente dos dados:
> se o processo cai, o próximo run continua do último lote confirmado, e o upsert torna a releitura
> inofensiva. Linhas ruins são isoladas com savepoints e vão para uma dead-letter com o motivo, em
> vez de derrubar o run. Um índice único parcial garante um run ativo por pipeline. Tem métricas
> Micrometer, 117 testes com Testcontainers e WireMock, e um smoke test no CI que sobe tudo com
> docker-compose. Esse smoke test, aliás, achou uma condição de corrida real no DDL concorrente,
> que eu corrigi e cobri com um teste de regressão."

---

## 10. Perguntas de entrevista (com resposta)

**1. Por que gravar o watermark na mesma transação dos dados? O que acontece se não fizer isso?**
Com dois commits separados existem duas ordens de falha. Se o watermark for gravado antes e o
processo cair, as linhas daquele lote nunca mais são lidas: perda de dados permanente. Se os
dados forem gravados antes, o lote é relido, o que é inofensivo com upsert. Com um commit só, a
primeira situação deixa de existir. O preço é o destino ter que ser o mesmo banco do estado.

**2. Por que `>=` no watermark e não `>`? Isso não duplica dados?**
Relê, mas não duplica: o destino faz upsert por chave primária, então reler a mesma linha só a
reescreve. Com `>`, uma linha com o mesmo valor de cursor da última carregada, gravada na origem
depois da leitura anterior, seria pulada para sempre. Melhor ler duas vezes do que perder.

**3. O processo morreu no meio de um run. O que acontece?**
O run fica `RUNNING` no banco. No próximo startup, o `RunRecovery` o marca como `FAILED` e libera o
pipeline. Os lotes já commitados estão consistentes com o watermark. Para origem ordenada, o
próximo run continua do último lote. Para não ordenada, relê desde o watermark anterior. Em
nenhum caso há duplicata, por causa do upsert. Isso é coberto por um teste que injeta a falha
antes do 3º lote.

**4. Como você garante que o mesmo pipeline não rode duas vezes ao mesmo tempo?**
Com um índice único parcial: `unique (pipeline_name) where status = 'RUNNING'`. Iniciar um run é
um insert. O segundo insert viola o índice, e a API responde 409. Como quem decide é o banco, vale
entre threads e entre instâncias, sem lock em memória. Se o cron dispara enquanto o run anterior
ainda roda, o tick é pulado e contado numa métrica, não enfileirado.

**5. Como você trata rate limit e falhas na API de origem?**
O conector repete em erro de I/O, timeout, 408, 429 e 5xx, com backoff exponencial
(`inicial × multiplicador^(n-1)`, com teto). Se a resposta traz `Retry-After`, em segundos ou como
data HTTP, ele espera o que o servidor pediu (até 15 min). Outros 4xx e JSON inválido falham na
hora, porque repetir não resolve. Tudo testado com WireMock, inclusive a sequência 503 → 502 → 200
e os tempos de espera.

**6. Por que JDBC e não JPA?**
As tabelas de destino só existem em tempo de execução e o trabalho é em lote: upsert com
`ON CONFLICT`, DDL, savepoints, cursor do lado do servidor. Com JPA tudo isso seria native query,
e o persistence context gastaria memória por linha. JPA vale a pena em domínio rico com relações,
que não é o caso aqui.

**7. Chegou um campo novo da origem. E se o tipo de um campo mudar?**
Campo novo vira `ALTER TABLE ADD COLUMN` com o tipo inferido. Mudança de tipo não altera a coluna:
o valor que não cabe vai para a dead-letter com um motivo como
`column 'balance': cannot convert 'a lot' to DECIMAL`. Retipar sozinho mudaria o contrato da tabela
para todos os consumidores por causa de um registro.

**8. Um lote de 500 linhas tem 1 linha que viola uma constraint. O que acontece?**
O lote roda sob um savepoint. O `executeBatch` falha, o motor volta ao savepoint e reexecuta linha
por linha, cada uma com o seu savepoint. As 499 entram, e a ruim vai para a dead-letter com a
mensagem do banco. Só erros de dado (classe 22) e de restrição (classe 23) são tratados assim.
Erro estrutural falha o run, para não mandar tudo para a dead-letter em silêncio.

**9. Qual bug real você encontrou e como resolveu?**
O smoke test do CI sobe 3 pipelines ao mesmo tempo, e dois tentaram criar o schema `analytics`
juntos. No PostgreSQL, `CREATE SCHEMA IF NOT EXISTS` não é seguro contra concorrência, e um deles
violou o índice único do catálogo. Primeiro escrevi um teste que reproduz o problema (4 threads, 5
rodadas). Um advisory lock não bastou. A solução final roda o DDL numa conexão separada em
autocommit, para cada comando ver o que as outras sessões já commitaram, e relê o catálogo quando
perde a corrida. Como o DDL é aditivo, commitá-lo separado não traz risco.

**10. O que você mudaria para rodar em produção com várias instâncias e mais volume?**
(a) Coordenação: trocar o "marca todos os RUNNING como FAILED" por um heartbeat por run e
reivindicação de runs com `SELECT ... FOR UPDATE SKIP LOCKED`, e eleger um líder para o cron. (b)
Deletes: soft delete vindo da origem ou reconciliação periódica por chave. (c) Mais destinos (S3 em
Parquet, um data warehouse), o que exigiria um outro mecanismo de estado idempotente, já que não
haveria transação compartilhada. (d) Autenticação na API. (e) Fila externa se precisar distribuir
runs entre máquinas.
