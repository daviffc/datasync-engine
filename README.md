# datasync-engine

> 🚧 **Work in progress.** The MVP is being built module by module; see [ROADMAP.md](ROADMAP.md).

An incremental ETL / data synchronization engine written in Java 21 and Spring Boot 3.
Pipelines read from a source (REST API, CSV, PostgreSQL), apply declarative transforms and
load into PostgreSQL with idempotent upserts, keeping a watermark so each run only moves
what changed.

## Pipelines

Pipelines are declared in YAML or JSON and managed through a REST API
(`POST/GET /api/pipelines`). See [docs/pipeline-definition.md](docs/pipeline-definition.md)
for the full format.

## Build

Requirements: JDK 21 and Docker (integration tests start PostgreSQL with Testcontainers).
Maven is provided by the wrapper.

```bash
./mvnw -B verify
```

## License

[MIT](LICENSE)
