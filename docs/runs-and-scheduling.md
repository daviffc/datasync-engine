# Runs, scheduling and metrics

## Runs

Every execution of a pipeline is a row in `datasync.runs`:

| Column | Meaning |
|--------|---------|
| `trigger_type` | `MANUAL` (API) or `SCHEDULED` (cron) |
| `status` | `RUNNING`, `SUCCEEDED` or `FAILED` |
| `started_at`, `finished_at`, `duration_ms` | timing |
| `rows_read`, `rows_loaded`, `rows_rejected`, `rows_filtered`, `rows_skipped` | counters from the sync |
| `watermark` | watermark after the run (incremental pipelines) |
| `error` | exception type and message of a failed run |

```
POST /api/pipelines/{name}/runs          -> 202 Accepted + Location: /api/runs/{id}  (409 if a run is active)
GET  /api/pipelines/{name}/runs?limit=20 -> history, newest first
GET  /api/runs/{id}                      -> one run
GET  /api/pipelines/{name}/dead-letters  -> rejected records of the pipeline
```

The run row is inserted synchronously and the sync executes on a bounded thread pool
(`datasync.runs.max-concurrent`, default 4, with a queue of `datasync.runs.queue-capacity`,
default 100; a full queue answers `503`).

## One active run per pipeline

Two runs of the same pipeline at the same time would race on the same watermark and the same
destination rows. The guard is a **partial unique index**:

```sql
create unique index runs_one_running_per_pipeline on datasync.runs (pipeline_name) where status = 'RUNNING';
```

Starting a run inserts a `RUNNING` row; a second insert for the same pipeline violates the index
and becomes `409 Conflict`. The decision is made by PostgreSQL, so it holds across threads and
across several engine instances sharing the database. No in-memory lock is needed.

If the process dies mid-run, its row would stay `RUNNING` and block the pipeline forever. On
startup `RunRecovery` marks leftover `RUNNING` runs as `FAILED`. No data is lost: everything a run
committed is consistent with the stored watermark, and the next run resumes from it.

## Scheduling

Pipelines with `schedule.cron` (Spring's 6-field cron, seconds first) are registered on a
`ThreadPoolTaskScheduler` at startup and whenever a pipeline is created. A tick only *starts* a
run, and the run executes on the sync pool. If the previous run is still active, the tick is
**skipped and counted** (`datasync.runs.skipped`) rather than queued, so a slow source cannot
build a backlog of runs.

## Metrics

Exposed through Spring Boot Actuator at `/actuator/metrics` and, in Prometheus format, at
`/actuator/prometheus`:

| Meter | Type | Tags |
|-------|------|------|
| `datasync.rows.read` / `datasync.rows.loaded` / `datasync.rows.rejected` | counter | `pipeline` |
| `datasync.run.duration` | timer | `pipeline`, `status` |
| `datasync.runs.skipped` | counter | `pipeline` |
| `datasync.runs.active` | gauge | – |

Health and readiness probes are at `/actuator/health`, `/actuator/health/liveness` and
`/actuator/health/readiness`.
