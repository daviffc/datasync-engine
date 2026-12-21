# datasync-engine

> 🚧 **Work in progress.** The MVP is being built module by module; see [ROADMAP.md](ROADMAP.md).

An incremental ETL / data synchronization engine written in Java 21 and Spring Boot 3.
Pipelines read from a source (REST API, CSV, PostgreSQL), apply declarative transforms and
load into PostgreSQL with idempotent upserts, keeping a watermark so each run only moves
what changed.

## Quickstart

Requirements: Docker with Compose.

```bash
docker compose up --build
```

This starts PostgreSQL, a fake paginated API (WireMock) and the engine. At startup the engine seeds
three example pipelines from [`demo/pipelines`](demo/pipelines) and runs each one once. All demo
data is fictitious. Then:

```bash
curl -s localhost:8080/api/pipelines/customers-api/runs?limit=1
curl -s -X POST localhost:8080/api/pipelines/shop-products/runs
curl -s localhost:8080/api/pipelines/orders-csv/dead-letters
```

`./demo/smoke-test.sh` waits for the seeded runs and prints their results, the loaded rows and
the metrics. CI runs it against the same compose stack.

## Pipelines

Pipelines are declared in YAML or JSON and managed through a REST API
(`POST/GET /api/pipelines`). See [docs/pipeline-definition.md](docs/pipeline-definition.md)
for the full format.

## Sources

Connectors implement a single `Source` interface and stream records in batches:

- **REST/JSON**: page, offset and cursor pagination, exponential backoff, `Retry-After` and timeouts.
- **CSV**: column type inference, invalid rows diverted to a dead-letter table.
- **PostgreSQL**: JDBC with a server-side cursor, incremental reads ordered by the cursor column.

See [docs/sources.md](docs/sources.md).

## Transforms

Rename, drop, cast, default values, filters and template-derived fields, declared in the pipeline
and applied in order. Records a rule cannot process are rejected with a reason instead of failing
the run. See [docs/transforms.md](docs/transforms.md).

## Destination

PostgreSQL tables are created from the inferred schema, gain columns when new fields appear, and
are loaded with batched `INSERT ... ON CONFLICT` upserts. Rows the database refuses are isolated
with savepoints and stored in a dead-letter table with the reason. See
[docs/destination.md](docs/destination.md).

## Incremental sync

Each pipeline keeps a watermark (the highest cursor value loaded). Every batch commits its rows,
its dead letters and the new watermark in one transaction, so a crash never leaves the watermark
ahead of the data. Runs resume from the last committed batch, and upserts make re-reads harmless.
See [docs/incremental-sync.md](docs/incremental-sync.md).

## Runs and scheduling

Runs are triggered by `POST /api/pipelines/{name}/runs` or by a cron schedule, and recorded with
status, row counters, duration and error. A partial unique index guarantees one active run per
pipeline. Micrometer metrics are exposed through Actuator, including Prometheus. See
[docs/runs-and-scheduling.md](docs/runs-and-scheduling.md).

## Build

Requirements: JDK 21 and Docker (integration tests start PostgreSQL with Testcontainers).
Maven is provided by the wrapper.

```bash
./mvnw -B verify
```

## License

[MIT](LICENSE)
