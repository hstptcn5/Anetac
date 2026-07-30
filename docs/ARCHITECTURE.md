# Architecture

Anetac does not observe arbitrary database changes. The producer explicitly inserts an event into `anetac_outbox`; Anetac becomes responsible only after commit.

## Runtime flow

One dispatcher per process owns a bounded channel and worker-capacity tokens. It never claims beyond currently available capacity. Each claim uses a unique `instance-id:random-token` owner.

The SQLite claim uses a short `BEGIN IMMEDIATE` transaction. It selects pending events whose availability time has arrived and processing events whose lease expired, ordered by availability, creation, and ID. The repeated eligibility predicate protects against stale selections. Only rows carrying the batch token are returned.

Workers resolve the trusted destination alias, validate JSON and size, create a stable envelope, attach protected headers and optional HMAC, then use a shared HTTP transport. Redirect following and unbounded response reads are disabled.

Finalization starts a database transaction, verifies event ID, processing status, lease owner, and generation, inserts one attempt-history row, updates current state, and commits. A zero-row update is a lease loss; the worker never overwrites newer ownership.

## Multi-process behavior

SQLite serializes `BEGIN IMMEDIATE` writers. Multiple Anetac processes can select disjoint work after prior claims commit. A crashed process leaves leases behind. Reclaim does not increment attempts because no completed request result was recorded. Duplicate delivery remains possible after receiver acceptance and before result commit.

## Shutdown

Shutdown marks readiness false, cancels the dispatcher, stops new claims, closes the job queue when dispatch exits, and lets workers finish. After the configured deadline, request contexts are cancelled. Ambiguous cancelled work retains its lease and becomes recoverable after expiry. Repeated stop calls are safe.
