-- Persist the embedded-store deletion work alongside the SQL purge. If a
-- process dies or mtxdb is unavailable after SQL commits, startup can retry
-- the idempotent cleanup before serving requests.
CREATE TABLE IF NOT EXISTS embedded_purge_cleanup (
    purge_id TEXT PRIMARY KEY,
    redacted_event_ids TEXT NOT NULL,
    deleted_event_ids TEXT NOT NULL
);

-- Keep the direct server's expiry paired with its provenance. The aggregate
-- active_until_ms may be extended by a notary response for the same body.
ALTER TABLE server_signature_key_candidates
    ADD COLUMN direct_active_until_ms BIGINT;

UPDATE server_signature_key_candidates
SET direct_active_until_ms = active_until_ms
WHERE direct_ts_ms IS NOT NULL;

CREATE TABLE IF NOT EXISTS event_edges_csr_backfill (
    lock TEXT PRIMARY KEY,
    completed INTEGER NOT NULL DEFAULT 0
);

INSERT INTO event_edges_csr_backfill (lock, completed)
VALUES ('X', 0)
ON CONFLICT (lock) DO NOTHING;
