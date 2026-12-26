# mtxdb BLAKE3 event-record migration (approved 2026-12-24)

Status: **approved 2026-12-24; items 1–4 implemented in the working tree (not
yet run on prod).** This supersedes the SHA-256 de-salt target in
`res/docs/2026-11-24-mtxdb-desalt-prod-migration.md` and turns the draft
`res/docs/2026-11-27-event-record-format.md` into the implementation contract.

## Why this exists

The de-salt work (Nov 23–29) removed the tenant namespace but kept SHA-256
record ids. On Nov 27 the event key was settled as the first 16 bytes of
BLAKE3(event_id), and event status was moved into an inline record design, but
the migration script and adapter were never updated. The old migration runner
therefore produces an obsolete format that would require a second migration.

Prod is still on `4db1a920f` (schema 97, salted SHA-256 keys). Nothing from this
migration has run on prod.

## Decision

Implement items 1–5 as one format change and one mtxdb-only migration:

1. Move mtxdb record ids from SHA-256 to BLAKE3:
   - event record / timeline node id: `blake3(event_id)[..16]` (use mtxdb's
     `event_record_id` semantics); no `event:` prefix;
   - flat-KV state-group mapping and refcount keys, HAMT root pointer, semantic
     root id and refcount id: `blake3(<same tagged input>)[..16]`. The
     auth-chain ids are gone (see "Auth edges in CSR").
   - update the adapter's collection metadata digest algorithm to BLAKE3.
   - Matrix protocol hashes (event IDs, signatures) remain unchanged.
2. Store event metadata in a binary TLV block inline in the event record:
   `format_version(i32 BE, -1 for NULL) | metadata_len(u32 BE) | metadata TLV | body bytes`.
   Metadata block: `metadata_version = 1` followed by:
   - `0x10` application metadata: opaque bytes (Synapse currently stores its
     JSON `internal_metadata` here);
   - `0x04` outlier: empty value (presence means true);
   - `0x01` rejection: one byte presence/code;
   - `0x02` soft_fail: one byte presence/code;
   - `0x03` redacted_by: event id bytes (see "Redacted status");
   - `0x05` arrival_ordering: `u64` big-endian. Absent tags mean unset; unknown
     tags are preserved on rewrite. Keep body placement per-room (`EVNT(room)`).
3. Keep exactly one locator per event: the State-pool locator mapping node id to
   the 16-byte room collection id. Drop the duplicate EventDag locator (which
   also carried status flags and the event id). Body-first, locator-last
   ordering remains required.
4. Make the record self-describing enough for a standalone mtxdb-only
   rekey/migration without SQL: include the event id in the record metadata (new
   Synapse-owned TLV tag `0x11`, raw event-id bytes) so the migration can
   enumerate records, recompute the new key, and rewrite body, status and
   locator without Postgres, a second Synapse build, or a SQL backup. The binary
   must refuse to claim completion unless every rewritten record and locator
   reads back equal.

5. Move `event_to_state_group` out of flat-KV into sorted runs, in this same
   change and migration. The mapping and its state-group refcount change in one
   transaction.

## Auth edges in CSR (2026-12-24)

The approved shape moves auth edges out of the per-room `AUTH` collection into
the room's CSR adjacency:

- CSR `auth` rows are written for **every** event, rejected and non-state events
  included. A rejected event gets **no `prev` row at all** (not an empty one):
  rows never change once written, so an empty `prev` would stop the event being
  recorded with its real edges if it is later accepted or de-outliered. Readers
  still see "not recorded", as today. The migration and the live writer must
  emit identical rows.
- There is no reverse/citing-events list and no chain-cover index. Consumers
  that need citing events (`state_repair.py`, MSC4297's conflicted subgraph)
  build a room-local reverse map from CSR `auth` rows on demand.
- Closures are computed from CSR `auth` rows, keyed by room-local CSR short ids.
  Complete closures of state events are stored in their event records (tag
  `0x12`) and kept in a bounded byte-aware cache. Missing ancestry is an error
  after migration and is never cached as a partial answer. State-resolution sets
  stay bitmaps.
- The migration validates the old `AUTH` collection's counter, forward/reverse
  short ids, edge rows and children rows against body-derived auth edges and
  short ids before dropping it. It converts no AUTH records.
- A per-state-group **counts** HAMT beside state-group roots is deferred until
  cold-start resolution on the largest real room justifies it. Per-state closure
  bitmaps are not persisted.

Spec: `res/docs/2026-11-27-event-record-format.md` ("Auth edges in CSR").

## Cold-read measurement (2026-12-24)

Scratch data on the 4 TB HDD
(`/run/media/shane/shane4tb-ent/mtxdb-bench-scratch`),
`mtxdb/benches/cold_read_measure.rs`, eviction with `posix_fadvise(DONTNEED)` on
every scratch file while stores were closed (no root; per-process deltas from
`/proc/self/io` and `/proc/self/stat`).

Pack batch (`get_many`, 40,000 × 4 KiB records, 64 scattered ids, 5 passes,
median; needed payload 262,144 B):

| path                                  | `point_random_mmap` | median     | best wall  | disk read bytes | major faults |
| ------------------------------------- | ------------------- | ---------- | ---------- | --------------- | ------------ |
| main (`Database` pool)                | off                 | 981.6 ms   | 931.6 ms   | 147,357,696     | 23           |
| main                                  | on                  | 287.1 ms   | 278.7 ms   | 524,288         | 128          |
| worker (`open_read_committed_shared`) | off                 | 1,451.6 ms | 1,146.1 ms | 161,820,672     | 15           |
| worker                                | on                  | 305.5 ms   | 295.1 ms   | 524,288         | 128          |

With the point mapping on, the 64 records (which each straddle two 4 KiB pages)
read 512 KiB from disk instead of 141–154 MiB; the fix is active in sithnapse's
main and worker opens and was not enabled by env var. Production `4db1a920f`
does not have the fix.

CSR auth rows (one sealed segment, 100,000 rows × 10 auth edges, 10.6 MB; batch
of 64 rows, needed edge payload 5,120 B): median 12.6 ms, best 9.9 ms, 282,624
disk read bytes, 75 read syscalls. One whole-family read (whole room): 86 ms,
10,604,544 disk read bytes for 6,000,000 edge bytes. CSR uses buffered `read`
(no mmap), so `majflt` did not count its I/O. Batch reading 64 scattered rows
touches ~64 pages (~282 KiB), roughly 4–5 KiB per row; that is the granularity
cost of point reads in a sealed segment, not multi-megabyte readahead.

## Compatibility / migration

- No dual reader and no old-format fallback for the new build. The shipped
  migration reads the old layout offline with writers stopped, writes the new
  layout, verifies every record and locator, then records a format marker.
- Startup refuses a store whose format marker does not match the BLAKE3/record
  layout. The old 97/10 status-locator marker is superseded and must not gate
  the new store.
- Remove the obsolete SQL-based de-salt runner path from the promotion flow; it
  may remain only as historical tooling until replaced/removed.

## Implementation state (2026-12-24)

- Synapse adapter: BLAKE3 node keys, binary TLV event records with event-id tag
  `0x11`, inline status in metadata, single room-only State-pool locator, and a
  `mtxdb:format = blake3-event-record-v2` store marker checked at startup. The
  old SQL 97/10 status-locator marker no longer gates startup.
- mtxdb CLI: `migrate-synapse --check` and the full offline
  `migrate-synapse --from <dir> --to <fresh dir> --server-name <name>`
  conversion. It reads the source read-only, works out which events are outliers
  and which were rejected (and stops, naming them, if it cannot tell), converts
  events/locators/flat-KV/STAT/room-index, checks and drops AUTH, rebuilds CSR
  adjacency (`prev` and `auth`) from event bodies, writes the marker last, and
  verifies the destination read-back.
- The old SHA-256 `scripts-dev/gg/migrate_mtxdb.py`,
  `dump_desalt-*`/`restore_desalt-*` flow remain historical tooling only; they
  are not the BLAKE3 migration.
- Item 5 (`event_to_state_group` in sorted runs): built in mtxdb, sithnapse and
  `migrate-synapse`, which recounts the refcounts from the mappings. The `mtxdb`
  CLI commands that write to a single pool (`put`, `repack`, `sync`, deletes)
  refuse the State pool for now.
- Auth closures in event records: built in mtxdb, sithnapse and
  `migrate-synapse`, which checks each one against a separate walk of the event
  bodies. Body rewrites keep the closure. Dropping a room's edges removes its
  closures first, because its short ids are then handed out again.
- An event's room locator outlives the event. Backfill finds the events after a
  gap through the missing event's locator, so a history purge keeps it, and
  `migrate-synapse` writes one for every previous event that is named but not
  stored.
- Measured through the server's own lookup path (synthetic rooms, warm): at the
  end of a 300-event power-level chain, one closure takes under 0.1 ms stored
  and 10-14 ms walked. For thousands of events at once, loading every record
  costs more than reading their edges, so batches over 500 read edges for the
  first step and use stored closures only for shared ancestors.

## Redacted status (2026-12-24)

Tag `0x03` names the redaction that redacted an event. It is set only for a
redaction the server applies when it reads the event
(`_maybe_redact_event_row`): not rejected, in the same room, not of a create
event, and from the same server where the room version leaves that check to the
reader. The first such redaction is kept.

- Saving an event sets it if the redaction is already stored or in the same
  batch. Saving a redaction sets it on the stored event, in the same mtxdb
  transaction. Rewriting a record (censoring, de-outliering) keeps it.
- `migrate-synapse` applies the same rules to the stored events. It considers
  every redaction of an event, not only the one the `redaction:` record names,
  and prints how many redactions did not apply and why.
- Reads still decide from SQL `redactions`. `mtxdb flags --flag redacted` lists
  the tag.
- `have_censored` is only in SQL `redactions`: it says whether the body has been
  pruned yet, which the tag does not. The server no longer reads or writes the
  `redaction:` records, which were a copy of that table.
- If a purge removes the redaction but keeps the event, the tag is cleared, and
  set again if SQL still has another redaction that applies.
- Known limits: if a redaction is rejected after it was accepted (a faster join
  can do that), the tag stays. Reads also keep applying it if it arrived after
  its event, but not if it arrived before. If several redactions of an event
  apply, the tag may name another one than a read picks. Reads do not use the
  tag.

An event's place in the timeline is not a status and has no tag. It belongs to
the ordered timeline index, which the live store does not have: pagination reads
SQL unless `SYNAPSE_MTXDB_TIMELINE` is set, and the orderings are only in SQL.

## What purges leave behind (2026-12-24)

A purge on the live build deletes an event's record, locator and edge record,
but not its mention in its previous events' child lists, nor its edge locator.
Deleting a room also leaves the room's auth edges, room index entries and state
tree nodes. `migrate-synapse` leaves all of it out and prints how much there
was; `--check` counts it as "purged events still named by edges" and "state
groups of deleted rooms". An event that only lost its body still has its edge
record and locator, and either of them makes both commands fail.

A purge first deletes from SQL. In the same transaction it adds a row to
`embedded_purge_cleanup` which says what must still be deleted from mtxdb: the
listed events, or everything of the room (`whole_room`). The row goes once that
is done, so a crash or an error in between loses nothing.

A purge task fails if mtxdb could not be cleaned up, even though its SQL
transaction has committed. Purging the room again retries it. Until a failed
room purge is finished, no events can be stored in that room. After a failed
history purge the room stays in use, and events which are fetched again in the
meantime are kept.

Startup finishes every purge in the queue and refuses to serve if one fails;
resolve the storage error and retry. Do not discard queue rows to bypass this
check.

## Starting the server on a converted store

The server starts on the format marker in the store. `migrate-synapse` writes it
after everything else, so it covers the edges too: there is no separate edge
rebuild to run and no flag for it in SQL. (`auth_chain_backend` is still checked
in SQL; the live database already has it set to `mtxdb`.)
`mtxdb_edges_rebuild.py` changes the target marker to a different value while it
resets rooms, and changes it back once the rooms it reset are verified. If a
store has no marker, the edge rebuild leaves it without one.

The marker does not show that the edges of every room are right. With `--rooms`,
or if a room could not be rebuilt, a store which had the marker gets it back
although the other rooms were not checked. After a rebuild:

1. Check that the exit status is 0. It is 1 if any room was left as it was.
2. Run it again with `--dry-run` and without `--rooms`, which checks every room.
   `events_needing_rebuild`, `events_without_body` and `rooms_not_rebuilt` must
   all be 0.

To try a converted store locally, with the SQL dump taken at the same moment:

```bash
.venv/bin/python scripts-dev/gg/test_migrated_store.py STORE DUMP --server-name NAME
```

It works on copies and has no network. It loads the dump into a private
Postgres, starts this checkout's server, and compares every room's current state
and the events of its whole timeline with the SQL. It checks that past state can
be read, sends a message in each room a local user is in, restarts the server,
and checks that they are still there.

Done on 2026-12-24, on copies:

- A store filled by the live build (`4db1a920f`) with rooms of versions 1, 10,
  11 and 12, redactions, purged history, a deleted room and a room everyone
  left.
- The production snapshot of 2026-12-22 (54,974 events, 18 rooms), which
  converts in 12 seconds. Its rejected, outlier and redacted events are exactly
  those in SQL.
- The live build on that snapshot against this build on the converted copy: the
  same 53,464 timeline events in the same order, the same 4,470 current state
  events, and the same state at 974 sampled past events.

## Remaining before prod use

- Run the new converter on a matched stopped-state backup, then run
  `test_migrated_store.py` on the result. Federation, `compare-room-state` and
  auth-check are not covered by it.
- Repair command for events that lost edges before the in-transaction write fix;
  dead SQL `event_edges` cleanup.
- SQL-resident `events`, redactions, server keys and parts of rejections are
  separate later cutovers.
