CREATE TABLE IF NOT EXISTS anetac_schema_migrations (
    version INTEGER PRIMARY KEY,
    applied_at_ms INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS anetac_outbox (
    id TEXT PRIMARY KEY,
    topic TEXT NOT NULL,
    destination TEXT NOT NULL,
    payload TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'pending'
        CHECK (status IN ('pending', 'processing', 'delivered', 'dead')),
    generation INTEGER NOT NULL DEFAULT 0 CHECK (generation >= 0),
    attempts INTEGER NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    created_at_ms INTEGER NOT NULL DEFAULT (CAST(strftime('%s', 'now') AS INTEGER) * 1000),
    available_at_ms INTEGER NOT NULL DEFAULT (CAST(strftime('%s', 'now') AS INTEGER) * 1000),
    lease_owner TEXT,
    lease_until_ms INTEGER,
    delivered_at_ms INTEGER,
    last_http_status INTEGER,
    last_error_code TEXT,
    last_error TEXT,
    updated_at_ms INTEGER NOT NULL DEFAULT (CAST(strftime('%s', 'now') AS INTEGER) * 1000)
);

CREATE INDEX IF NOT EXISTS idx_anetac_outbox_dispatch
ON anetac_outbox (status, available_at_ms, created_at_ms, id);
CREATE INDEX IF NOT EXISTS idx_anetac_outbox_lease
ON anetac_outbox (status, lease_until_ms);
CREATE INDEX IF NOT EXISTS idx_anetac_outbox_destination
ON anetac_outbox (destination, status, available_at_ms);

CREATE TABLE IF NOT EXISTS anetac_delivery_attempts (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    event_id TEXT NOT NULL,
    generation INTEGER NOT NULL,
    attempt INTEGER NOT NULL,
    destination TEXT NOT NULL,
    started_at_ms INTEGER NOT NULL,
    finished_at_ms INTEGER NOT NULL,
    duration_ms INTEGER NOT NULL,
    outcome TEXT NOT NULL CHECK (
        outcome IN ('delivered', 'retry_scheduled', 'permanent_failure', 'transport_error', 'cancelled')
    ),
    http_status INTEGER,
    error_code TEXT,
    error_message TEXT,
    FOREIGN KEY (event_id) REFERENCES anetac_outbox(id) ON DELETE CASCADE,
    UNIQUE (event_id, generation, attempt)
);
CREATE INDEX IF NOT EXISTS idx_anetac_attempts_event
ON anetac_delivery_attempts (event_id, generation, attempt);
CREATE INDEX IF NOT EXISTS idx_anetac_attempts_finished
ON anetac_delivery_attempts (finished_at_ms);
