# Technical decisions

Each entry records the context, what was chosen, what was rejected and what it costs.

## 1. Plain JDBC (`JdbcClient`, `JdbcTemplate`) instead of JPA/Hibernate

**Context.** Destination tables, their columns and types are only known at run time, from the
data. The hot path is set-based: batched upserts, DDL, savepoints, server-side cursors.

**Decision.** Spring JDBC for everything, including the engine's own tables.

**Rejected: JPA.** Entities need a schema known at compile time. Dynamic tables would end up as
native queries anyway, and the persistence context (dirty checking, first-level cache) costs
memory per row in a bulk loader. JPA earns its keep in rich domain models with relationships,
which this engine does not have.

**Cost.** Hand-written SQL and row mappers; identifier safety (validation plus quoting) is our job.

## 2. Upsert (`INSERT ... ON CONFLICT DO UPDATE`) instead of delete + insert

**Decision.** Every load is an upsert by the pipeline's primary key, in JDBC batches.

**Rejected: delete + insert** (or truncate + reload). It opens a window in which readers see
missing rows, it multiplies write volume and index churn, and a crash between the two steps
loses data unless both share a transaction. **Rejected: SQL `MERGE`.** PostgreSQL 15+ only,
and with no advantage over `ON CONFLICT` for single-table upserts.

**Cost.** A primary key is mandatory. Duplicate keys inside one batch must be collapsed before
the statement (done in memory, last one wins).

## 3. Watermark (cursor column) instead of CDC

**Decision.** Incremental reads select `cursor >= watermark`, where the cursor is a column that
grows on every change (`updated_at`, an increasing id).

**Rejected: change data capture** (logical replication, Debezium). It sees deletes and every
intermediate version, but needs replication slots, elevated database privileges and a separate
pipeline, and works only for databases. Most SaaS APIs only offer an `updated_since` filter.

**Cost.** Deletes are invisible. A source that changes rows without moving the cursor is missed.

## 4. Inclusive watermark, at-least-once reads, idempotent writes

**Decision.** `>=` rather than `>`. Rows that share the boundary value are read again, and the
upsert absorbs them.

**Rejected: `>`.** A row that gets the same timestamp as the last loaded row, but is committed
in the source after the previous read, would be skipped forever.

## 5. Watermark committed in the same transaction as the data

**Decision.** For each batch, one transaction holds the upserts, the dead letters and the
new watermark. This requires the destination to be the engine's own PostgreSQL database.

**Rejected: storing state elsewhere** (a file, another database, a key-value store). With two
commits, a crash after the watermark and before the data loses rows permanently.

**Consequence.** For sources ordered by cursor (PostgreSQL) the watermark advances per batch and
a failed run resumes at the last committed batch. Unordered sources (REST, CSV) commit the
watermark only after the last batch, because an early batch may contain a larger cursor than a
later one.

## 6. Additive schema evolution

**Decision.** Tables are created from the types inferred in the first batch. New fields become
`ALTER TABLE ADD COLUMN IF NOT EXISTS`. Columns are never dropped or retyped; a value that does
not fit its column is dead-lettered.

DDL runs on its own autocommit connection, and a session that loses a race (another pipeline
created the same schema first) re-reads the catalog and continues. The first version ran DDL
inside the batch transaction. The CI smoke test, which starts three pipelines at once, failed on
`pg_namespace_nspname_index`, because `CREATE SCHEMA IF NOT EXISTS` is not safe against
concurrent sessions. A regression test now creates the same schema from 4 threads, 5 times.

**Rejected: automatic retyping** (for example `bigint` to `text` when a string shows up). One bad
record would silently change the contract of the table for every consumer.

## 7. Per-row isolation with savepoints

**Decision.** A batch runs under a savepoint. If it fails, it is replayed row by row, each row
under its own savepoint, and only data errors (SQLSTATE 22) and constraint violations (23) are
dead-lettered. Structural errors fail the run.

**Rejected: failing the whole batch** (one bad row blocks the pipeline). **Rejected: always going
row by row** (one round trip per row).

## 8. One active run per pipeline through a partial unique index

**Decision.** `unique (pipeline_name) where status = 'RUNNING'` on the runs table. Starting a run
is an insert. The database rejects the second one, and the API answers 409.

**Rejected: an in-memory lock.** It does not survive restarts and does not work across instances.
**Rejected: `pg_advisory_lock`.** It works, but it is tied to a session held open for the whole
run, and it leaves no history row.

**Cost.** A crash leaves a `RUNNING` row. `RunRecovery` marks those rows `FAILED` at startup,
which assumes a single instance.

## 9. Declarative pipelines: strict YAML/JSON, Bean Validation, stored as JSONB

**Decision.** Definitions are records with sealed interfaces for sources, transforms and
destinations (Jackson polymorphism by a `type` property). Unknown keys fail parsing; Bean
Validation (including cross-field rules such as "incremental requires cursorField") runs before
anything is stored. The canonical JSON is stored in a `jsonb` column.

**Rejected: a normalized relational model of every option.** Each new connector would need a
migration. **Rejected: lenient parsing.** A typo like `curosrField` would silently disable
incremental mode.

Secrets are never part of a definition: PostgreSQL passwords and API tokens are referenced by
environment variable name (`passwordRef`, `${CRM_API_TOKEN}` in headers).

## 10. JDK `HttpClient` and hand-written retry policy

**Decision.** `java.net.http.HttpClient` with explicit connect/request timeouts and a small
exponential backoff loop that understands `Retry-After` (seconds or HTTP date, capped at 15 min).

**Rejected: WebClient** (pulls in the reactive stack for a blocking, sequential workload) and
**Resilience4j** (a heavier dependency for a single policy). The retry loop is about 40 lines and
fully covered by WireMock tests.

## 11. Testcontainers instead of H2

**Decision.** Integration tests run against PostgreSQL 16 in Docker.

**Rejected: H2 in PostgreSQL mode.** It does not implement `ON CONFLICT ... DO UPDATE` with the
same semantics, partial unique indexes, `jsonb`, `format_type` or server-side cursors, which are
exactly the features under test.
