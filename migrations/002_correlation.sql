ALTER TABLE anetac_outbox ADD COLUMN command_id TEXT;
ALTER TABLE anetac_outbox ADD COLUMN correlation_id TEXT;
ALTER TABLE anetac_outbox ADD COLUMN causation_id TEXT;

CREATE INDEX IF NOT EXISTS idx_anetac_outbox_command
    ON anetac_outbox(command_id, created_at_ms, id);

CREATE INDEX IF NOT EXISTS idx_anetac_outbox_correlation
    ON anetac_outbox(correlation_id, created_at_ms, id);
