# Outbox schema

Run `anetac init --db app.db` to apply embedded, idempotent migrations. Anetac records versions in `anetac_schema_migrations` and refuses a database newer than the binary supports.

## Producer-owned fields

| Column | Meaning |
|---|---|
| `id` | Globally unique event identifier. |
| `topic` | Non-empty application event name. |
| `destination` | Trusted destination alias from Anetac configuration. |
| `payload` | Valid JSON value embedded into the delivery envelope. |
| `created_at_ms` | Creation time; defaults to SQLite UTC epoch milliseconds. |
| `available_at_ms` | Earliest dispatch time; producers may set this for delayed availability. |

The minimal producer insert is:

```sql
INSERT INTO anetac_outbox (id, topic, destination, payload)
VALUES (?, ?, ?, ?);
```

Integrated producers may atomically add optional correlation metadata:

```sql
INSERT INTO anetac_outbox (
    id, topic, destination, payload,
    command_id, correlation_id, causation_id
) VALUES (?, ?, ?, ?, ?, ?, ?);
```

- `command_id`: receipt that created the event;
- `correlation_id`: larger business-flow identifier;
- `causation_id`: direct cause of the event.

Migration 2 adds these nullable columns and bounded query indexes. Existing
version-1 events migrate without data changes. Replay preserves all three
values while incrementing only the delivery generation.

Insert business data and the event in the same transaction. A committed business change then always has its committed event; a rolled-back change has neither.

## Relay-owned fields

`status` is `pending`, `processing`, `delivered`, or `dead`. `generation` changes only on manual replay. `attempts` counts completed processing attempts in the current generation. Lease fields establish temporary ownership. Delivery time, HTTP status, error code, sanitized error summary, and update time are operational metadata.

Producers must not edit relay-owned fields after insertion. They must not store a URL in `destination`. Anetac intentionally does not install triggers, inspect business tables, parse WAL files, or infer events from arbitrary database mutations.

`anetac_delivery_attempts` stores immutable generation and attempt history. History and current outbox state are finalized in one transaction. Purging an outbox row cascades to its history.
