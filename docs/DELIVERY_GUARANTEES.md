# Delivery guarantees

Optional command, correlation, and causation metadata is part of the stable
delivery envelope and request headers. It does not change Anetac's at-least-once
guarantee or make correlation identifiers deduplication keys. The stable
`Idempotency-Key` remains `<event_id>:<generation>`.

Anetac provides at-least-once HTTP delivery. It never claims exactly-once delivery.

The producer creates an immutable event ID. Anetac combines that ID with the generation as `<event-id>:<generation>`. Automatic retries retain the generation, request body, delivery ID, and `Idempotency-Key`. A receiver should durably deduplicate this value before applying side effects.

## Duplicate window

A receiver can accept a request immediately before the Anetac process exits, loses power, or fails to commit its result transaction. The database still shows a processing event. Once its lease expires, another worker or process reclaims and sends it again with the same delivery ID. This ambiguity is inherent when a local database and remote HTTP receiver do not share a transaction.

Manual replay is intentional new delivery. It increments the generation, resets current-generation attempts, and creates a new delivery ID. Previous history remains intact.

## Ordering

Anetac guarantees neither global ordering nor strict per-topic, per-destination, or partition ordering. Multiple workers improve throughput and can complete out of order. One worker reduces concurrency but retries, scheduled availability, leases, and replay still prevent a formal ordering guarantee.

## Recovery

Valid committed events remain recoverable until successfully delivered, explicitly purged, or manually discarded through direct database administration. Retryable failures return to `pending` with a future availability time. Permanent or exhausted failures become `dead`. Processing rows with expired leases can be reclaimed.

Anetac does not guarantee that the receiver completed a cancelled or timed-out request, that an external side effect occurs once, or that events are created automatically. The producer creates events; Anetac delivers them; the receiver processes them idempotently.
