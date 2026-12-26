# Auth-chain cutover: mtxdb is authoritative

Status: implemented. mtxdb owns auth edges and all auth-chain queries, and
Synapse does not start without it. Nothing at runtime writes SQL `event_auth` or
reads auth edges from it. Room purge still deletes a room's old rows, and the
offline import below reads them.

Related documents:

- `docs/development-gg/mtxdb-performance-master-plan.md`
- `docs/development-gg/event-status-mtxdb-metadata.md`
- `goals.txt` (event-edge backend ownership and migration rules)

## End state

Auth edges are stored once, in the room's CSR adjacency, beside `prev_events`:

- every event has an `auth` row: message events and rejected events too. An
  event with no auth events (the create event) has an empty row;
- a rejected event has no `prev` row, so it can still get its real one if it is
  accepted later;
- there are no stored reverse edges. State resolution v2.1 inverts the direct
  edges of the events it is looking at, and `synapse_state_repair` scans the
  room;
- `put_stored_closures` saves complete state-event closures in their event
  records. `ClosureCache` keeps complete closures in memory, bounded by bytes
  (64 MiB per process).

After a restart, queries can load a stored closure before walking the direct
edges. When no complete closure is stored, they read the auth rows of the chain
they walk, one layer at a time. Later queries reuse cached closures. On the
scratch data (4 TB hard drive, cold), 64 scattered rows took 12.6 ms and read
282 KB; all rows of a 100,000-event room took 86 ms and read 10.6 MB. Reading
layer by layer could therefore cost more than reading the whole room when a
chain is deep. That has not been measured on a real room.

The persist path writes the edges before the SQL COMMIT. A rollback can leave
edges of an event nobody can see; a retry writes the same edges again.

There is no runtime SQL fallback, no lazy cold import, and no dual write. If the
graph is missing an event, `IncompleteAuthGraph` is a data-corruption error and
surfaces as `RuntimeError`, never as a SQL read.

The SQL chain-cover index (`event_auth_chains`, `event_auth_chain_links`,
`event_auth_chain_to_calculate`) is retired. It is no longer written, read, or
repaired. Auth-chain queries use the closure cache and forward BFS directly, so
there is no chain-id/sequence-number derivation to maintain and no background
chain-cover backfill to run. Schema delta 97 (`04_drop_sql_chain_cover`) drops
the obsolete tables and sequence after retiring any queued chain-cover
background updates.

## Ownership and migration marker

`auth_chain_backend` (schema delta 97) records `sql` or `mtxdb` in one row.

- A fresh database adopts the configured backend at boot.
- An existing database with a mismatched marker refuses to start with
  `AuthChainBackendMismatchError`.
- The marker flips only after `synapse_auth_edges_migrate` has rebuilt and
  verified the mtxdb graph.

`configured_backend()` is derived from `embedded_db.engine`; there is no
separate auth-chain backend opt-in. Configuring the embedded engine _is_ the
declaration that mtxdb owns auth chains.

## Migration

`synapse_auth_edges_migrate --config ... [--batch-size ...]` is an offline
operation. Stop every Synapse process first.

For each room the command reads the union of `state_events` and `event_auth`,
writes auth-only CSR rows (no `prev`), reads them back and compares them with
SQL. It rejects any `event_auth.auth_id` that has no edges of its own, and only
then flips `auth_chain_backend` to `mtxdb`, once for the whole database.
Recording the same edges twice changes nothing, so a run can be repeated.

`scripts-dev/mtxdb/mtxdb_edges_rebuild.py` then adds `prev` edges, and auth
edges for message events, from the event bodies.

If the marker already says `mtxdb`, the command returns immediately. A failed or
interrupted run leaves the marker at `sql`, so the server keeps refusing to boot
in mtxdb mode until a complete run succeeds.

Schema delta 97 and its compatibility floor are committed during database setup,
before the auth-backend and embedded-format startup checks run. A release from
schema 96 cannot start against that SQL database after this upgrade; rolling
back to it requires restoring the matched stopped-state SQL and mtxdb backup. A
schema-97 release that still reads `edge_backend` can be restarted before the
embedded store is converted because delta 97/09 leaves that table in place, but
traffic changes after the backup require separate recovery.

## Invariants

1. **One owner.** Auth edges are written only to mtxdb.
2. **Every stored event has an auth row**, possibly empty. A missing row for an
   event whose body is stored is corruption, and raises `IncompleteAuthGraph`. A
   state set can also name an event that was never stored; that one counts as
   having no auth events.
3. **Edges never change.** Recording different edges for an event is an error.
4. **Purge wins.** `bump_room_generation` runs before and after the room's edges
   are deleted, so no cached closure survives in that process.
