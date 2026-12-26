-- Event adjacency now lives in mtxdb's CSR store. Consume the SQL index update
-- queued by schema delta 71 before the background updater starts looking for a
-- handler.
--
-- Keep `edge_backend`: a previous release that still checks it at startup can
-- be restarted if this build refuses to start on the store (for example before
-- the mtxdb format migration has run, with the old embedded store restored).
-- This build no longer reads or writes the table.
DELETE FROM background_updates
WHERE update_name = 'event_edges_replace_index';
