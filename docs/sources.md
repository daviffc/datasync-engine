# Sources

A source is a connector that reads records from an external system and hands them to the engine
in batches. Every connector implements one interface:

```java
public interface Source {
    void read(ReadRequest request, Consumer<SourceBatch> consumer);
    default boolean orderedByCursor() { return false; }
}
```

- `ReadRequest` carries the cursor field and the current watermark (both `null` on a full read).
  Sources return records whose cursor is **greater than or equal to** the watermark. Re-reading the
  boundary value is harmless because the destination upserts by primary key, while a strict `>`
  could skip a record that shares the watermark value.
- A `SourceBatch` is the unit that is transformed, loaded and committed. It holds the parsed
  records and the records the source itself rejected (for example a JSON array element that is
  not an object); rejected records go to the dead-letter table instead of failing the run.
- `orderedByCursor()` tells the engine whether batches arrive sorted by the cursor. Only then can
  the watermark be committed after every batch.

## REST / JSON

`RestSource` uses the JDK `HttpClient` (HTTP/1.1) and Jackson. Each page becomes one batch.

| Concern | Behaviour |
|---------|-----------|
| Pagination | `none`, `page` (page + size), `offset` (offset + limit) and `cursor` (value read from the response with a JSON Pointer). Page and offset stop at the first page shorter than `pageSize`; cursor stops when the next cursor is missing, null or empty, and fails if the API repeats a cursor. A hard limit of 100 000 pages protects against endless pagination. |
| Records | `recordsPath` is a JSON Pointer to the array (`/data`); empty means the body is the array. Integers become `Long`, decimals `BigDecimal` (no floating-point rounding), nested objects and arrays stay as maps and lists. |
| Incremental reads | When `incrementalParam` is set, the watermark is sent as that query parameter (`?updated_since=...`). |
| Timeouts | `connectTimeoutMs` (default 5 s) for the TCP connection and `requestTimeoutMs` (default 30 s) for each exchange. |
| Retries | I/O errors, timeouts and HTTP 408, 429, 500, 502, 503 and 504 are retried up to `maxAttempts` (default 5). Other 4xx responses and invalid JSON fail immediately, since retrying cannot fix them. |
| Backoff | `initialBackoffMs * multiplier^(attempt-1)`, capped at `maxBackoffMs` (defaults: 500 ms, x2, 30 s). |
| Retry-After | On a retryable response, a `Retry-After` header in seconds or as an HTTP date replaces the computed backoff. It is capped at 15 minutes and never negative. |
| Secrets | Header values can reference environment variables, `Authorization: "Bearer ${CRM_API_TOKEN}"`, resolved at run time so tokens are never stored in the definition. |

The retry policy is covered by WireMock tests (`RestSourceTest`): exponential delays, both
`Retry-After` formats, giving up after the last attempt, no retry on 404, request timeouts and
every pagination style.

## CSV

`CsvSource` uses Apache Commons CSV and reads the file twice, both times streaming:

1. **Type inference** over the first `inferenceSampleSize` well-formed rows (default 1 000). Each
   column gets the smallest type that holds every sampled value: `LONG`, `DECIMAL`, `BOOLEAN`
   (`true`/`false`), `DATE` (`yyyy-MM-dd`), `TIMESTAMP` (ISO-8601, with or without offset; without
   an offset it is read as UTC) or `TEXT`. Numbers with leading zeros (`01234`) stay `TEXT` so zip
   codes and document numbers keep their zeros. Mixed columns widen (`LONG` + `DECIMAL` = `DECIMAL`,
   anything incompatible = `TEXT`).
2. **Conversion**, emitting a batch every `batchSize` rows (default 500). Empty fields become `null`.

Invalid rows are diverted to the dead-letter table with the row number and raw values instead of
failing the run:

| Problem | Reason recorded |
|---------|-----------------|
| Wrong number of fields | `row 4: row has 1 fields but the header has 2` |
| Value that does not fit the inferred type | `row 3: column 'amount': cannot convert 'abc' to LONG` |

Quoted fields, embedded delimiters and line breaks follow RFC 4180. The delimiter is configurable.
A CSV source is not ordered by cursor, so incremental runs commit the watermark at the end.

## PostgreSQL

`PostgresSource` connects with plain JDBC (`DriverManager`) using `jdbcUrl`, `username` and the
password found in the environment variable named by `passwordRef`.

- **Batched reads with a server-side cursor**: the query runs in a read-only transaction with
  autocommit off and `fetchSize = batchSize`, so the driver fetches `batchSize` rows per round
  trip instead of loading the table into memory.
- **Incremental reads**: `select * from "schema"."table" where "cursor" >= cast(? as <type>)
  order by "cursor"`. The column type comes from `pg_attribute` (`format_type`), so the watermark,
  stored as text, compares as a timestamp, number or date. Rows arrive in cursor order, which lets
  the engine commit the watermark after every batch.
- **Types**: `timestamptz` becomes `OffsetDateTime`, `timestamp` `LocalDateTime`, `date`
  `LocalDate`, `numeric` `BigDecimal`, integer types `Long`, `json`/`jsonb` maps and lists, and
  anything else (uuid, arrays, enums) its text form.
- **Safety**: schema, table and cursor are validated as plain identifiers and always quoted; the
  watermark is a bind parameter.
