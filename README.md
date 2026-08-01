# Anetac

**Reliable events out of your database.**

[![CI](https://github.com/hstptcn5/Anetac/actions/workflows/ci.yml/badge.svg)](https://github.com/hstptcn5/Anetac/actions/workflows/ci.yml)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)

Anetac is Catena in reverse.

Catena connects external applications to local SQLite data. Anetac reliably delivers committed SQLite events to external HTTP systems. They are independent tools and neither requires the other.

Anetac is a single-binary, SQLite-first transactional outbox relay. It provides atomic claims, leases, bounded HTTP workers, retries with jitter, dead letters, replay, delivery history, health endpoints, and Prometheus-compatible metrics without requiring a message broker.

## Delivery guarantee

Anetac provides **at-least-once delivery with stable delivery IDs**. It does not provide exactly-once delivery or a strict ordering guarantee.

A crash can occur after a receiver accepts a request but before Anetac records success. The event will then be delivered again after its lease expires with the same `Event ID`, `Delivery ID`, and `Idempotency-Key`. Receivers must deduplicate on `Idempotency-Key`.

Manual replay increments the delivery generation, changing the delivery ID from, for example, `evt_123:0` to `evt_123:1`.

Set workers to 1 if sequential processing is more important than throughput, but even then retries and manually scheduled events mean strict ordering is not a formal guarantee.

See [Delivery Guarantees](docs/DELIVERY_GUARANTEES.md).

## Product boundary

> Anetac does not observe arbitrary database changes.
>
> An event exists only when the producer explicitly inserts it into `anetac_outbox`, ideally in the same transaction as the business change.
>
> Anetac is responsible for reliable delivery after commit. The producer remains responsible for creating the event. The receiver remains responsible for idempotent processing.

Anetac is not a message broker, workflow engine, scheduler, CDC platform, webhook SaaS, or replacement for Kafka, NATS, RabbitMQ, or Temporal.

## Architecture

```mermaid
flowchart TD
    A["Producer application"] -->|"one SQLite transaction"| B["Business tables + anetac_outbox"]
    B --> C["Anetac dispatcher"]
    C --> D["Bounded HTTP workers"]
    D --> E["HTTP receiver"]
    D -->|"retry, lease, history"| B
```

One dispatcher per process claims only currently available worker capacity. A short `BEGIN IMMEDIATE` transaction selects eligible rows and assigns a unique lease token. Workers may finalize only while they own that token and generation. State and attempt history are committed in one transaction.

Multiple Anetac processes may use the same SQLite database. Expired leases are recoverable and may intentionally cause duplicate delivery under crash ambiguity.

## Five-minute quick start

Requirements: Go 1.26 or a downloaded release binary.

```bash
git clone https://github.com/hstptcn5/Anetac.git
cd Anetac
go build -o anetac ./cmd/anetac
cp anetac.example.yaml anetac.yaml
```

For the local example, remove the `accounting` destination from `anetac.yaml` or set its referenced environment variables.

Initialize an existing or new SQLite database:

```bash
./anetac init --db ./app.db
./anetac validate --config ./anetac.yaml
./anetac doctor --config ./anetac.yaml
```

Start the example receiver and relay in separate terminals:

```bash
go run ./examples/receiver-go
./anetac serve --config ./anetac.yaml
```

Insert an order and event atomically:

```bash
go run ./examples/producer-go --db ./app.db --event-id evt_quickstart
./anetac events show --config ./anetac.yaml evt_quickstart
```

The producer writes directly to SQLite. It does not call Anetac to create the event.

## Producer transaction

Install the schema once with `anetac init`. The producer then owns event creation:

```sql
BEGIN;

INSERT INTO orders (id, amount_cents)
VALUES ('order_123', 1250);

INSERT INTO anetac_outbox (id, topic, destination, payload)
VALUES (
    'evt_01JABC',
    'order.created',
    'accounting',
    '{"order_id":"order_123","amount_cents":1250}'
);

COMMIT;
```

The destination is a trusted configuration alias, never a URL supplied by an event row. See [Outbox Schema](docs/OUTBOX_SCHEMA.md).

## Configuration

```yaml
version: 1
database:
  path: ./app.db
  busy_timeout: 5s
  poll_interval: 500ms
  workers: 4
  batch_size: 4
  lease_duration: 45s
  max_payload_bytes: 1048576
  auto_init: false
server:
  listen: 127.0.0.1:8787
  shutdown_timeout: 20s
  api_key_env: ""
logging:
  level: info
  format: text
destinations:
  accounting:
    url: https://example.com/hooks/accounting
    timeout: 10s
    headers:
      Authorization: "Bearer ${ACCOUNTING_API_TOKEN}"
    hmac:
      secret_env: ACCOUNTING_WEBHOOK_SECRET
    retry:
      max_attempts: 8
      base_delay: 1s
      max_delay: 5m
      honor_retry_after: true
```

Configuration decoding is strict. Missing `${ENV_VAR}` references fail startup. Lease duration must be at least the largest destination timeout plus five seconds. Redirects are disabled, TLS verification remains enabled, protected Anetac headers cannot be overridden, and non-loopback operational binds require an API key.

## HTTP receiver contract

Anetac sends `POST` with a stable JSON envelope:

```json
{
  "event_id": "evt_123",
  "delivery_id": "evt_123:0",
  "generation": 0,
  "topic": "order.created",
  "created_at": "2026-07-30T05:00:00Z",
  "payload": {"order_id": "order_456"}
}
```

Important headers include `Idempotency-Key`, `X-Anetac-Event-ID`, `X-Anetac-Delivery-ID`, `X-Anetac-Generation`, `X-Anetac-Topic`, and `X-Anetac-Attempt`. Optional HMAC-SHA256 signing adds `X-Anetac-Timestamp` and `X-Anetac-Signature`.

Outbox rows may also carry optional `command_id`, `correlation_id`, and
`causation_id`. When present, Anetac preserves them through claims, retries,
dead letters, and replay; includes them in the JSON envelope; and sends
`X-Catena-Command-ID`, `X-Correlation-ID`, and `X-Causation-ID`. Ordinary
producers can leave these columns null. Anetac never requires Catena.

## Retry, dead letters, and replay

All `2xx` responses succeed. Anetac retries transport errors and HTTP `408`, `425`, `429`, and `5xx` using exponential backoff with full jitter. Valid `Retry-After` values on `429` and `503` are honored when enabled.

Redirects and other `4xx` responses are permanent. Retryable failures become dead after `max_attempts`, which includes the first request. Malformed JSON, excessive payloads, and missing destinations also become dead letters.

```bash
./anetac events list --config ./anetac.yaml --status dead --limit 50
./anetac events show --config ./anetac.yaml evt_123
./anetac events replay --config ./anetac.yaml evt_123
./anetac events purge --config ./anetac.yaml --status delivered --before 720h
./anetac events purge --config ./anetac.yaml --status delivered --before 720h --yes
```

Payloads are hidden unless `events show --include-payload` is supplied. Purge is a dry run without `--yes` and never accepts pending or processing events.

## Operations

The default server binds to `127.0.0.1:8787`:

- `GET /healthz` — process liveness.
- `GET /readyz` — schema, database, and dispatcher readiness.
- `GET /v1/status` — bounded operational state without payloads or secrets.
- `GET /metrics` — Prometheus-compatible bounded-cardinality metrics.

See [Operations](docs/OPERATIONS.md), [Security](docs/SECURITY.md), and [Troubleshooting](docs/TROUBLESHOOTING.md).

## Demo

The demos build all binaries, start with the receiver offline, show retry recovery, and inspect history:

```bash
bash scripts/demo.sh
```

```powershell
.\scripts\demo.ps1
```

## Limitations

- SQLite and HTTP only.
- At-least-once delivery; duplicate delivery is possible.
- No global, per-topic, per-destination, or partition ordering guarantee.
- No dashboard, broker integration, automatic CDC, or payload transformation DSL.
- Configuration changes require a restart.
- Producer and relay contention remains bounded by SQLite's single-writer model.

## Roadmap

Possible future work includes opt-in WAL guidance, additional operational tooling, richer retry overrides, signed receiver libraries, and carefully evaluated database backends. These are directions, not release promises.

## Development

```bash
gofmt -w .
go vet ./...
go test ./...
go test -race ./...
go test ./... -count=20
go build ./...
govulncheck ./...
```

See [Contributing](CONTRIBUTING.md).

## License

Apache License 2.0. See [LICENSE](LICENSE).
