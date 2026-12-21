# Pipeline definition

A pipeline is a YAML or JSON document with five parts: `source`, `transforms`, `destination`,
`sync` and an optional `schedule`. Definitions are parsed strictly (unknown keys are errors, so a
typo never silently falls back to a default) and validated with Bean Validation before anything is
stored. Enum values are case-insensitive (`incremental`, `INCREMENTAL`).

```yaml
name: customers-api            # 2-63 chars: lowercase letters, digits, '-' and '_'
description: Fictitious customers served by the demo API
source:
  type: rest                   # rest | csv | postgres
  url: http://fake-api:8080/customers
  recordsPath: /data           # JSON Pointer to the array of records
  pagination:
    type: cursor               # none | page | offset | cursor
    nextCursorPath: /next_cursor
transforms:                    # applied in order
  - type: rename
    from: fullName
    to: full_name
  - type: cast
    field: updated_at
    to: timestamp              # boolean | long | decimal | double | text | date | timestamp | json
destination:
  type: postgres
  schema: public
  table: customers
  primaryKey: [id]
sync:
  mode: incremental            # full | incremental
  cursorField: updated_at      # required for incremental
schedule:
  cron: "0 */15 * * * *"       # Spring cron, 6 fields (seconds first)
```

## Sources

| type | key fields | defaults |
|------|-----------|----------|
| `rest` | `url`, `headers`, `queryParams`, `recordsPath`, `pagination`, `incrementalParam`, `retry` | `connectTimeoutMs: 5000`, `requestTimeoutMs: 30000`, retry 5 attempts from 500 ms, x2, capped at 30 s |
| `csv` | `path`, `delimiter` | `delimiter: ","`, `inferenceSampleSize: 1000`, `batchSize: 500` |
| `postgres` | `jdbcUrl`, `username`, `passwordRef`, `schema`, `table` | `schema: public`, `batchSize: 1000` |

`passwordRef` is the **name** of an environment variable (or Spring property) that holds the
password. Secrets are never written into pipeline definitions, which are stored as plain JSONB.

### REST pagination

| type | parameters (defaults) | stops when |
|------|-----------------------|-----------|
| `none` | – | after the first response |
| `page` | `pageParam: page`, `sizeParam: size`, `startPage: 1`, `pageSize: 100` | a page has fewer than `pageSize` records |
| `offset` | `offsetParam: offset`, `limitParam: limit`, `pageSize: 100` | a page has fewer than `pageSize` records |
| `cursor` | `cursorParam: cursor`, `nextCursorPath` (required) | the next cursor is missing, null or empty |

## Transforms

| type | fields | behaviour |
|------|--------|-----------|
| `rename` | `from`, `to` | moves a field to a new name |
| `drop` | `fields` | removes fields |
| `cast` | `field`, `to` | converts a value; records that cannot be converted go to the dead-letter table |
| `default` | `field`, `value` | fills missing or null values |
| `filter` | `field`, `op`, `value` | keeps records where the condition holds; `op` is `eq`, `ne`, `gt`, `gte`, `lt`, `lte`, `in`, `is_null`, `not_null` |
| `derive` | `field`, `template` | builds a field from a template such as `"${first_name} ${last_name}"` |

## Destination

Only `postgres` exists: a table in the engine's own database. Keeping the destination next to the
engine's state tables is what lets a batch of rows and the new watermark commit in one transaction.

## API

| Method | Path | Body | Result |
|--------|------|------|--------|
| `POST` | `/api/pipelines` | YAML (`application/yaml`) or JSON | `201` with the stored pipeline, `400` with `errors[]`, `409` if the name exists |
| `GET` | `/api/pipelines` | – | all pipelines, ordered by name |
| `GET` | `/api/pipelines/{name}` | – | one pipeline or `404` |

Errors use RFC 9457 problem details. Validation failures add an `errors` array with one
`path: message` entry per violation, for example
`sync.cursorFieldPresentForIncremental: cursorField is required when mode is INCREMENTAL`.
