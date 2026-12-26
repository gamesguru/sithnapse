-- Mark all cached URL preview metadata and preview media as expired.
--
-- Run this against Synapse's main database. Synapse's URL preview cleanup job
-- will then remove the cache rows, preview files, thumbnails, and media rows
-- in batches. The media background-jobs instance must be running with URL
-- previews enabled.
--
-- Preview images are eligible for immediate deletion, so clients still showing
-- an old preview may temporarily have broken mxc:// image links.

UPDATE local_media_repository_url_cache
SET expires_ts = 0;

UPDATE local_media_repository
SET created_ts = 0
WHERE url_cache IS NOT NULL;

-- Rows remaining right after the updates. The cleanup job runs in batches
-- every few seconds, so rerun these SELECTs until both counts reach 0.
SELECT COUNT(*) AS cached_previews
FROM local_media_repository_url_cache;

SELECT COUNT(*) AS preview_media
FROM local_media_repository
WHERE url_cache IS NOT NULL;
