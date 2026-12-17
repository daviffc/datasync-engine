# datasync-engine

> 🚧 **Work in progress.** The MVP is being built module by module; see [ROADMAP.md](ROADMAP.md).

An incremental ETL / data synchronization engine written in Java 21 and Spring Boot 3.
Pipelines read from a source (REST API, CSV, PostgreSQL), apply declarative transforms and
load into PostgreSQL with idempotent upserts, keeping a watermark so each run only moves
what changed.

## Build

Requirements: JDK 21. Maven is provided by the wrapper.

```bash
./mvnw -B verify
```

## License

[MIT](LICENSE)
