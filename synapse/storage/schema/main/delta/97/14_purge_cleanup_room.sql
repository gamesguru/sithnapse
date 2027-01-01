-- Record the room so a repeated purge can retry the original cleanup under
-- that room's purge lock, even after its SQL events have been deleted.
-- Older rows have no room and must be drained before the writer serves traffic.
ALTER TABLE embedded_purge_cleanup ADD COLUMN room_id TEXT;
CREATE INDEX embedded_purge_cleanup_room ON embedded_purge_cleanup (room_id);
-- Retained outliers also lose their state mappings.
ALTER TABLE embedded_purge_cleanup ADD COLUMN mapping_event_ids TEXT NOT NULL DEFAULT '[]';
