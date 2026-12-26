-- Whether the whole room was purged. Then everything of the room must be deleted
-- from mtxdb, and not only what belongs to the listed events.
ALTER TABLE embedded_purge_cleanup ADD COLUMN whole_room BOOLEAN NOT NULL DEFAULT FALSE;
