-- Retain the IDs until the embedded outlier statuses have been updated.
ALTER TABLE embedded_purge_cleanup
    ADD COLUMN retained_event_ids TEXT NOT NULL DEFAULT '[]';
