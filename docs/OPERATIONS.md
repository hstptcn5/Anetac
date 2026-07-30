# Operations

Run Anetac beside the application that owns the SQLite database. Use an absolute database path under a dedicated OS account, restrict database/config access, keep the process supervised, and rotate stdout/stderr logs outside Anetac.

## Linux systemd example

```ini
[Unit]
Description=Anetac outbox relay
After=network-online.target

[Service]
User=anetac
WorkingDirectory=/opt/anetac
ExecStart=/opt/anetac/anetac serve --config /etc/anetac/anetac.yaml
EnvironmentFile=/etc/anetac/anetac.env
Restart=on-failure
NoNewPrivileges=true

[Install]
WantedBy=multi-user.target
```

On Windows, use a service wrapper that forwards stop signals and grants the service identity access only to the binary, YAML file, database, and required environment secrets. Test graceful stop behavior with the chosen wrapper.

## Health and metrics

Use `/healthz` for liveness and `/readyz` for traffic/readiness decisions. Scrape `/metrics`; destination labels are bounded by trusted configuration. `/v1/status` exposes state counts and oldest pending age without payloads.

## Backup

Coordinate SQLite backups with the producer. Do not copy a live database with an arbitrary file-copy operation. Use SQLite's backup facilities or a quiesced process. Anetac does not force WAL mode and preserves the producer's journal-mode choice.

## Recovery

Inspect dead events with `events list` and `events show`. Fix the receiver or configuration before replay. Replaying a delivered event requires confirmation because it creates a new generation. Purge only delivered/dead history and always review the dry-run count first.

Processing events with unexpired leases are normally in flight. Expired processing rows are reclaimed automatically. If they remain stuck, check database locks, clock correctness, lease/timeout configuration, and active process ownership before intervening.
