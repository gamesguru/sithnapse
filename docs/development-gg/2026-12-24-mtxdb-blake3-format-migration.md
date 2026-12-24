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
     root id and refcount id, and auth-chain counter/forward/reverse/edge/child
     ids: `blake3(<same tagged input>)[..16]`.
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
   - `0x03` redacted_by: event id bytes;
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
   change and migration. Worker support is built in mtxdb. The sithnapse and
   migration parts are not built yet, so the format is not final and must not be
   run on prod.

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
  `mtxdb:format = blake3-event-record-v1` store marker checked at startup. The
  old SQL 97/10 status-locator marker no longer gates startup.
- mtxdb CLI: `migrate-format --check` and the full offline
  `migrate-format --from <dir> --to <fresh dir> --server-name <name> --rejected <file> --outliers <file>`
  conversion. It reads the source read-only, converts
  events/locators/flat-KV/STAT/AUTH/room-index, rebuilds CSR adjacency from
  event bodies, writes the marker last, and verifies the destination read-back.
- The old SHA-256 `scripts-dev/gg/migrate_mtxdb.py`,
  `dump_desalt-*`/`restore_desalt-*` and `rehearse_upgrade.sh` flow remain
  historical tooling only; they are not the BLAKE3 migration.
- Item 5 (`event_to_state_group` in sorted runs): mtxdb worker support is built.
  Sithnapse and `migrate-format` still use flat-KV and must be changed before
  the first migration.

## Remaining before prod use

- Run the new converter on a matched stopped-state backup, including the
  operator-exported rejected/outlier lists, then rehearse serving, federation,
  `compare-room-state`, and auth-check after the CSR rebuild.
- Repair command for events that lost edges before the in-transaction write fix;
  dead SQL `event_edges` cleanup.
- SQL-resident `events`, redactions, server keys and parts of rejections are
  separate later cutovers.
