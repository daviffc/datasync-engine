# PostgreSQL destination

`PostgresDestination` writes into a table of the engine's own PostgreSQL database. It must be
called inside a transaction owned by the caller: the engine opens one per batch so the loaded
rows, their dead letters and the new watermark commit atomically.

## Table creation and schema evolution

On the first batch the destination creates the schema (if needed) and the table:

```sql
create table if not exists "analytics"."customers" (
  "id" bigint, "name" text, "balance" numeric, "active" boolean, "birth_date" date,
  "updated_at" timestamptz, "address" jsonb,
  "_synced_at" timestamptz not null default now(),
  primary key ("id")
)
```

Column types come from the values in the batch (`Long` → `bigint`, `BigDecimal` → `numeric`,
`Double` → `double precision`, `Boolean` → `boolean`, `LocalDate` → `date`, timestamps →
`timestamptz`, maps and lists → `jsonb`, anything else → `text`). A column that is null in every
record of the first batch is created as `text`.

When a later batch carries a field the table does not have, the destination runs
`ALTER TABLE ... ADD COLUMN IF NOT EXISTS` with the inferred type. Existing rows get `NULL`.
Columns are never dropped or retyped automatically: a value that does not fit an existing column
is rejected, which keeps a source-side type change from silently corrupting the table.

DDL runs on a separate autocommit connection, outside the batch transaction. `IF NOT EXISTS` is
not safe under concurrency in PostgreSQL. When two pipelines create the same schema at the same
moment, one of them fails on the catalog's unique index (`pg_namespace_nspname_index`): the CI
smoke test, which starts the three demo pipelines together, hit exactly that. Every DDL statement
here is additive and idempotent. A session that loses the race (SQLSTATE `23505`, `42P06`,
`42P07` or `42701`) reads the catalog again in a new transaction, sees the winner's work and
carries on, with up to 5 attempts. Committing DDL on its own is safe for the same reason: an empty
table or an extra nullable column left behind by a failed batch changes nothing for readers.

Field names are normalized into column names: lowercase, characters outside `[a-z0-9_]` become
`_`, a leading digit gets a `_` prefix, and names are cut at 63 characters (`First Name` becomes
`first_name`). Identifiers are always quoted. Two fields that normalize to the same name collide;
the last one wins.

## Upsert

```sql
insert into "analytics"."customers" ("id", "name", ..., "_synced_at") values (?, ?, ..., now())
on conflict ("id") do update set "name" = excluded."name", ..., "_synced_at" = excluded."_synced_at"
```

- Statements go to the server as JDBC batches of `batchSize` rows (default 500).
- Records repeating a primary key inside one batch are collapsed (the last one wins). Otherwise
  PostgreSQL could not apply two updates to the same row in one statement.
- A field missing from a record is written as `NULL` for that row.

Upserts make loading idempotent: replaying the same records leaves the table unchanged except for
`_synced_at`. That is what makes it safe to re-read records after a failure.

## Rejected rows

Rows are rejected one at a time, never the whole batch:

| Check | When | Reason example |
|-------|------|----------------|
| Primary key present | before SQL | `primary key column 'id' is null or missing` |
| Value fits the column type | before SQL | `column 'balance': cannot convert 'a lot' to DECIMAL` |
| Database accepts the row | during SQL | `ERROR: new row for relation "payments" violates check constraint ...` |

When a JDBC batch fails, the destination rolls back to a savepoint taken before the batch and
replays it row by row, each row under its own savepoint, to isolate the offending rows. Only data
errors (SQLSTATE class `22`) and constraint violations (class `23`) reject a row. Structural
errors, such as a missing unique constraint for `ON CONFLICT` or missing permissions, would fail
every row, so they fail the load instead of quietly dead-lettering everything.

## Dead-letter table

Every rejected record (from the source, a transform or the destination) is stored in
`datasync.dead_letters` with the pipeline, the run, the stage (`SOURCE`, `TRANSFORM`, `LOAD`),
the reason and the payload as JSONB. They are written in the same transaction as the batch.

```
GET /api/pipelines/{name}/dead-letters?limit=100
```

returns the most recent ones, newest first.
