# Incremental sync

`SyncEngine` runs one synchronization of a pipeline:

```
source.read(cursor >= watermark)
  └─ for each batch
       ├─ incremental window: drop records older than the watermark, reject records without a cursor
       ├─ transforms
       └─ one transaction:
            ├─ upsert rows into the destination table
            ├─ insert dead letters (source + transform + load rejects)
            └─ save the new watermark (ordered sources only)
save the watermark once more at the end (unordered sources)
```

## The watermark

The watermark is the highest value of the pipeline's `cursorField` that has been loaded (for
example the largest `updated_at`). It is stored per pipeline in `datasync.sync_state` as text,
together with the cursor field it belongs to. If the cursor field of a pipeline changes, the
stored watermark is ignored and the next run starts from scratch.

The next run asks the source for records where `cursor >= watermark`, **inclusive**. With `>`, a
record that has the same cursor value as the last loaded one, but arrived after the previous run
read that value, would be skipped forever. With `>=`, boundary records are read again and the
upsert makes the repetition harmless.

Values are compared by meaning (`Values.compare`): numbers numerically, timestamps as instants,
dates chronologically, so `"2026-03-01T08:00:00-03:00"` and `"2026-03-01T11:00:00Z"` are equal.

## Same transaction as the data

The watermark is written in the same PostgreSQL transaction as the rows it covers. That is why
the destination lives in the engine's own database. The two failure orders that break other
designs cannot happen:

| Failure | If watermark and data were committed separately | Here |
|---------|-----------------------------------------------|------|
| crash after the watermark, before the data | rows lost forever: the next run starts after them | impossible, one commit |
| crash after the data, before the watermark | rows read again | rows read again, upsert is idempotent |

## Resuming after a failure

- **Ordered sources** (PostgreSQL, `ORDER BY cursor`): every batch commits its rows and the
  watermark together. If a run fails at batch N, batches 1..N-1 are durable and the next run
  starts at the last committed cursor. `SyncEngineIntegrationTest` simulates a crash before the
  3rd of 4 batches: 6 rows and watermark `06:00` survive, and the resumed run reads only the
  5 remaining rows (one of them the boundary row) and ends with 10 distinct rows.
- **Unordered sources** (REST, CSV): a batch may contain a larger cursor than a later batch, so
  committing the batch maximum early could skip older records still to come. Rows are still
  committed per batch, but the watermark is committed only after the last batch. A failed run
  restarts from the previous watermark and re-upserts what it already loaded.

## Idempotency

Every run is at-least-once on reads and exactly-once in its effect on the destination table:
replaying a batch, re-reading the boundary, re-running a full sync or resuming after a crash
converges to the same rows, because loading is an upsert by primary key. `FULL` pipelines keep no
watermark and simply re-upsert everything on each run.

## Limits

- Deletes in the source are not propagated (a cursor only sees inserts and updates).
- The cursor must increase whenever a record changes. A source that updates rows without touching
  `updated_at` will not be picked up incrementally.
- Records with a null cursor are dead-lettered in incremental mode.
