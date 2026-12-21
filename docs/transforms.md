# Transforms

Transforms are declared in the pipeline and applied in order to every record of a batch, after the
source and before the destination. Each record ends up in exactly one bucket:

- **transformed**: goes on to the destination;
- **filtered**: removed by a `filter` rule and counted, not an error;
- **rejected**: a rule could not process it. It goes to the dead-letter table with the rule
  number, the rule type and the reason, and with the record as it came from the source, so it
  can be fixed and replayed.

The input records are never mutated; every rule returns a new map.

| Rule | Example | Notes |
|------|---------|-------|
| `rename` | `{type: rename, from: fullName, to: full_name}` | Keeps the field's position. Records without the field pass unchanged. |
| `drop` | `{type: drop, fields: [password_hash]}` | Missing fields are ignored. |
| `cast` | `{type: cast, field: updated_at, to: timestamp}` | Targets: `boolean`, `long`, `decimal`, `double`, `text`, `date`, `timestamp`, `json`. Nulls stay null. A value that does not fit rejects the record: `transform #2 (cast): cast of 'amount' failed: cannot convert 'twelve' to LONG`. |
| `default` | `{type: default, field: country, value: BR}` | Fills missing or null values only. |
| `filter` | `{type: filter, field: total, op: gte, value: 100}` | `eq`, `ne`, `gt`, `gte`, `lt`, `lte`, `in` (list), `is_null`, `not_null`. A missing or null field matches only `is_null` and `ne`. |
| `derive` | `{type: derive, field: display_name, template: "${last_name}, ${first_name}"}` | Missing or null placeholders render as empty text. |

## Comparing values

Filters compare by meaning, not by Java type (`Values.compare`):

- numbers compare numerically whatever their type (`10` vs `"9.99"` vs `BigDecimal`);
- timestamps compare as instants, so `2026-03-01T10:00:00Z` is before `2026-03-01T08:00:00-03:00`;
- a date or timestamp compared with text parses the text (`created_at >= "2026-03-05"`);
- two texts that both look like numbers or timestamps compare as such; other texts compare
  lexicographically;
- values that cannot be brought to a common type (a timestamp against `5`) reject the record
  instead of silently passing or failing the filter.

The same comparison decides which records are at or after the watermark in incremental syncs.
