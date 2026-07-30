# Contributing

Open an issue before broad feature work so changes remain inside Anetac's transactional-outbox boundary. Keep code, comments, errors, CLI text, tests, and documentation in English.

Before submitting:

```bash
gofmt -w .
go vet ./...
go test ./...
go test -race ./...
go build ./...
```

Add deterministic tests for lease, retry, time, randomness, and concurrency changes. Do not add exactly-once claims, unbounded goroutines/channels/response reads, payload logging, arbitrary event URLs, insecure TLS, or silent journal-mode changes.

Commits must include only related work. Pull requests should explain delivery-semantic or migration impact and call out any behavior that can affect receiver idempotency.
