-- Retain the origin-signed response blob for each distinct key body, so
-- historical notary queries can return every retained payload for a reused
-- key ID. Also track whether a retained body has verified an accepted event
-- and whether it was last observed as retired, for retention eviction.
ALTER TABLE server_signature_key_candidates ADD COLUMN response_id TEXT;
ALTER TABLE server_signature_key_candidates ADD COLUMN event_backed BOOLEAN NOT NULL DEFAULT FALSE;
ALTER TABLE server_signature_key_candidates ADD COLUMN retired BOOLEAN NOT NULL DEFAULT FALSE;

-- `ts_valid_until_ms` is the bound for event signatures: `expired_ts` once a
-- body is retired. These two describe the listings in `verify_keys`, which
-- decide the live key for federation request authentication: the greatest
-- `valid_until_ts`, and when it was last fetched directly from the origin
-- (NULL if only ever seen via a notary).
ALTER TABLE server_signature_key_candidates ADD COLUMN active_until_ms BIGINT;
ALTER TABLE server_signature_key_candidates ADD COLUMN direct_ts_ms BIGINT;

ALTER TABLE server_signature_keys ADD COLUMN event_backed BOOLEAN NOT NULL DEFAULT FALSE;
ALTER TABLE server_signature_keys ADD COLUMN retired BOOLEAN NOT NULL DEFAULT FALSE;

CREATE INDEX IF NOT EXISTS server_signature_key_candidates_response_id
    ON server_signature_key_candidates(response_id);
