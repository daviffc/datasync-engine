# Roadmap

The MVP is built as ten self-contained modules. Each one lands on `main` through its own branch
with code, tests and documentation, and only after CI is green.

- [x] 1. Scaffold: Spring Boot 3 + Java 21, Maven Wrapper, CI (`./mvnw -B verify`), Dependabot
- [x] 2. Pipeline domain: YAML/JSON definitions, Bean Validation, PostgreSQL + Flyway, REST API
- [x] 3. Source connector API and REST/JSON source (pagination, retries, 429/Retry-After, timeouts)
- [x] 4. CSV source (type inference, invalid rows diverted) and PostgreSQL source (JDBC, batched cursor reads)
- [x] 5. Declarative transforms: rename, drop, cast, defaults, filters, derived fields
- [x] 6. PostgreSQL destination: auto table creation, schema evolution, batched upserts, dead-letter table
- [x] 7. Incremental sync: watermark committed with the data, resume after failure, idempotency
- [x] 8. Runs and scheduling: run history, manual and cron triggers, single active run, metrics
- [x] 9. Packaging: multi-stage Dockerfile, docker-compose demo with fictitious data, one-command quickstart
- [ ] 10. Final README, architecture diagram and technical decisions
