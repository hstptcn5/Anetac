#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
TMP="$(mktemp -d)"
ANETAC_PID=""
RECEIVER_PID=""

cleanup() {
  if [[ -n "$RECEIVER_PID" ]]; then kill "$RECEIVER_PID" 2>/dev/null || true; fi
  if [[ -n "$ANETAC_PID" ]]; then kill "$ANETAC_PID" 2>/dev/null || true; fi
  wait 2>/dev/null || true
  rm -rf "$TMP"
}
trap cleanup EXIT INT TERM

cd "$ROOT"
go build -o "$TMP/anetac" ./cmd/anetac
go build -o "$TMP/producer" ./examples/producer-go
go build -o "$TMP/receiver" ./examples/receiver-go

cat >"$TMP/anetac.yaml" <<EOF
version: 1
database:
  path: $TMP/demo.db
  busy_timeout: 5s
  poll_interval: 100ms
  workers: 2
  batch_size: 2
  lease_duration: 7s
  max_payload_bytes: 1048576
  auto_init: false
server:
  listen: 127.0.0.1:18787
  shutdown_timeout: 5s
  api_key_env: ""
logging:
  level: info
  format: text
destinations:
  local-demo:
    url: http://127.0.0.1:19090/events
    timeout: 1s
    retry:
      max_attempts: 20
      base_delay: 100ms
      max_delay: 1s
      honor_retry_after: true
EOF

wait_for_status() {
  local event_id="$1"
  local expected="$2"
  for _ in {1..100}; do
    if "$TMP/anetac" events show --config "$TMP/anetac.yaml" "$event_id" |
      grep -q "\"status\": \"$expected\""; then
      return 0
    fi
    sleep 0.1
  done
  echo "timed out waiting for $event_id to become $expected" >&2
  return 1
}

"$TMP/anetac" init --db "$TMP/demo.db"
"$TMP/anetac" serve --config "$TMP/anetac.yaml" >"$TMP/anetac.log" 2>&1 &
ANETAC_PID=$!

"$TMP/producer" --db "$TMP/demo.db" --event-id evt_offline >/dev/null
sleep 0.4
"$TMP/anetac" events show --config "$TMP/anetac.yaml" evt_offline

"$TMP/receiver" --listen 127.0.0.1:19090 --mode success >"$TMP/receiver.log" 2>&1 &
RECEIVER_PID=$!
wait_for_status evt_offline delivered
"$TMP/anetac" events show --config "$TMP/anetac.yaml" evt_offline

kill "$RECEIVER_PID"
wait "$RECEIVER_PID" 2>/dev/null || true
RECEIVER_PID=""
"$TMP/receiver" --listen 127.0.0.1:19090 --mode 400 >"$TMP/receiver.log" 2>&1 &
RECEIVER_PID=$!
"$TMP/producer" --db "$TMP/demo.db" --event-id evt_dead >/dev/null
wait_for_status evt_dead dead
"$TMP/anetac" events list --config "$TMP/anetac.yaml" --status dead

kill "$RECEIVER_PID"
wait "$RECEIVER_PID" 2>/dev/null || true
"$TMP/receiver" --listen 127.0.0.1:19090 --mode success >"$TMP/receiver.log" 2>&1 &
RECEIVER_PID=$!
"$TMP/anetac" events replay --config "$TMP/anetac.yaml" --yes evt_dead
wait_for_status evt_dead delivered
"$TMP/anetac" events show --config "$TMP/anetac.yaml" evt_dead

echo "Anetac demo completed successfully."
