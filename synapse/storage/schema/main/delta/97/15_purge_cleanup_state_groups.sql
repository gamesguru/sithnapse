-- Preserve candidates even when mapping deletion must be retried after SQL purge.
ALTER TABLE embedded_purge_cleanup ADD COLUMN state_groups TEXT NOT NULL DEFAULT '[]';
