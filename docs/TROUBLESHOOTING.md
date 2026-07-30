# Troubleshooting

## Database locked

Confirm all processes use a busy timeout, transactions remain short, and no tool holds a long write transaction. Anetac does not change journal mode. Reduce worker/process pressure only after identifying writer contention.

## Schema missing or newer

Run `anetac init --db <path>` for a missing schema. Upgrade the binary rather than downgrading a database whose migration version is newer.

## Destination missing

The event alias must exactly match a configured destination. Add/fix trusted configuration, restart, then replay the dead event.

## Events stuck pending

Check `available_at_ms`, receiver reachability, logs, destination retry delay, and whether the service is ready. A future availability time is expected during backoff.

## Events stuck processing

An unexpired lease is in flight. Expired leases are reclaimed. Check system clocks, `lease_duration`, destination timeout, database locks, and whether another Anetac process is active.

## Repeated duplicate event

This is possible after crash ambiguity. Deduplicate using `Idempotency-Key`, not attempt number. Automatic retries share a key; manual replay deliberately changes it.

## Receiver returns 429

Anetac retries and, when enabled, honors valid seconds or HTTP-date `Retry-After` values clamped to maximum delay.

## Receiver returns 400

Ordinary `4xx` responses are permanent and become dead immediately. Correct the request contract or receiver, then replay.

## Missing environment variable

Set every `${NAME}`, HMAC secret environment variable, and required API-key variable in the service environment. Missing values intentionally fail startup.

## Invalid HMAC

Compare the exact raw body, timestamp string, shared secret bytes, `timestamp + "." + body` layout, lowercase hex encoding, and `v1=` prefix. Avoid re-serializing JSON before verification.

## Shutdown timeout

Increase the shutdown timeout or shorten destination timeouts. Forced cancellation retains ambiguous leases for recovery and may produce a duplicate after expiry.
