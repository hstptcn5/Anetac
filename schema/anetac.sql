-- Producer-facing Anetac v0.1 schema. The `anetac init` command owns migrations.
-- Producers should insert only id, topic, destination, payload and optionally available_at_ms.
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
    command_id TEXT,
    correlation_id TEXT,
    causation_id TEXT,
    updated_at_ms INTEGER NOT NULL DEFAULT (CAST(strftime('%s', 'now') AS INTEGER) * 1000)
);

CREATE INDEX IF NOT EXISTS idx_anetac_outbox_command
    ON anetac_outbox(command_id, created_at_ms, id);

CREATE INDEX IF NOT EXISTS idx_anetac_outbox_correlation
    ON anetac_outbox(correlation_id, created_at_ms, id);
