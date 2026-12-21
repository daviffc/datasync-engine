# datasync-engine

[![CI](https://github.com/daviffc/datasync-engine/actions/workflows/ci.yml/badge.svg)](https://github.com/daviffc/datasync-engine/actions/workflows/ci.yml)
![Java 21](https://img.shields.io/badge/Java-21-blue) ![Spring Boot 3.5](https://img.shields.io/badge/Spring%20Boot-3.5-green) ![License: MIT](https://img.shields.io/badge/license-MIT-lightgrey)

An incremental ETL / data synchronization engine in Java 21 and Spring Boot 3. Pipelines are
declared in YAML, read from a **REST API, CSV file or PostgreSQL table**, apply declarative
**transforms** and **upsert** into PostgreSQL. A **watermark committed in the same transaction as
the data** makes each run move only what changed, survive crashes and stay idempotent. Rows that
cannot be loaded go to a **dead-letter table** with the reason, not into a failed run.

```mermaid
flowchart LR
    API["REST API"] --> SRC
    CSV["CSV file"] --> SRC
    PGS[("PostgreSQL source")] --> SRC
    SRC["Source connectors<br/>pagination, retry, batching"] --> WIN["Incremental window<br/>cursor &gt;= watermark"]
    WIN --> TR["Transforms<br/>rename, cast, filter, derive"]
    TR --> DST["PostgreSQL destination<br/>create, alter, upsert"]
    subgraph TX["one transaction per batch"]
        TBL[("destination table")]
        DLQ[("dead_letters")]
        WM[("sync_state watermark")]
    end
    DST --> TBL
    DST --> DLQ
    DST --> WM
    TRG["HTTP trigger / cron"] --> RUN["Run service<br/>one active run per pipeline"]
    RUN --> SRC
    RUN --> MET["Micrometer / Actuator"]
```

## Run it

```bash
docker compose up --build        # PostgreSQL + fake paginated API + engine, with 3 fictitious pipelines
./demo/smoke-test.sh             # optional: waits for the first runs and prints what they did
```

Tests (`./mvnw -B verify`, JDK 21 + Docker for Testcontainers): 117 tests, all passing in CI.

## Example

Output of the [CI smoke test](.github/workflows/ci.yml) against the compose stack. The fake API
answers page 2 with `429 Retry-After: 1` once, and one customer has no `updated_at`:

```console
$ curl -s localhost:8080/api/pipelines/customers-api/runs?limit=1
[{"id":1,"pipelineName":"customers-api","trigger":"MANUAL","status":"SUCCEEDED",
  "startedAt":"2026-12-21T18:05:39.924703Z","finishedAt":"2026-12-21T18:05:41.200440Z","durationMs":1276,
  "rowsRead":5,"rowsLoaded":4,"rowsRejected":1,"rowsFiltered":0,"rowsSkipped":0,
  "watermark":"2026-03-02T15:45:00Z","error":null}]

$ curl -s localhost:8080/api/pipelines/orders-csv/dead-letters
[{"id":2,"runId":2,"stage":"SOURCE","reason":"row 7: row has 4 fields but the header has 6",...},
 {"id":1,"runId":2,"stage":"SOURCE","reason":"row 6: column 'total': cannot convert 'not-a-number' to DECIMAL",...}]
```

A pipeline (more in [`demo/pipelines`](demo/pipelines)):

```yaml
name: shop-products
source: {type: postgres, jdbcUrl: "jdbc:postgresql://postgres:5432/datasync", username: datasync,
         passwordRef: DEMO_SHOP_DB_PASSWORD, schema: demo_shop, table: products, batchSize: 2}
transforms:
  - {type: filter, field: active, op: eq, value: true}
destination: {type: postgres, schema: analytics, table: products, primaryKey: [id]}
sync: {mode: incremental, cursorField: updated_at}
schedule: {cron: "0 */2 * * * *"}
```

## Technical decisions

Full reasoning and rejected alternatives in [docs/decisions.md](docs/decisions.md).

- **JDBC, not JPA.** Tables and columns are only known at run time, and the work is set-based
  (batched `INSERT ... ON CONFLICT`, DDL, savepoints). An ORM would add mapping and a persistence
  context to work against.
- **Upsert by primary key**, not delete + insert. Loads are idempotent, so retries, boundary
  re-reads and resumed runs converge on the same rows without a window where data is missing.
- **Watermark, not CDC.** A `cursor >= watermark` query works against any API, file or table
  with an `updated_at`, with no replication slots or database privileges. The cost: deletes are
  not seen. The watermark commits with the batch it covers, so it is never ahead of the data.
- **Additive schema evolution.** New fields become `ALTER TABLE ADD COLUMN`. Values that no longer
  fit an existing column are dead-lettered instead of silently retyping or truncating the table.
  DDL is idempotent and survives concurrent pipelines racing to create the same schema.
- **One active run per pipeline** through a partial unique index, enforced by PostgreSQL, so it
  also holds across instances.

## Known limits

Deletes are not propagated. PostgreSQL is the only destination, and it must be the engine's own
database (that is what makes the watermark transactional). Schema evolution only adds columns.
Startup recovery and the cron scheduler assume a single engine instance. The API has no
authentication.

## Docs

[Pipeline definition](docs/pipeline-definition.md) · [Sources](docs/sources.md) ·
[Transforms](docs/transforms.md) · [Destination](docs/destination.md) ·
[Incremental sync](docs/incremental-sync.md) · [Runs, scheduling and metrics](docs/runs-and-scheduling.md) ·
[Decisions](docs/decisions.md) · [System design (pt-BR)](docs/SYSTEM-DESIGN.pt-BR.md) · [Roadmap](ROADMAP.md)

## License

[MIT](LICENSE) © 2026 Davi Coelho
