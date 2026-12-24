# Offline mtxdb key-format migration

Status: implemented in the working tree 2026-12-24 (not run on prod). This
replaces the earlier Synapse-driven de-salt rehearsal as the migration tool
plan. It is a data conversion performed by mtxdb against a stopped, copied
store. It does not start Synapse, connect to SQL, or read a Synapse config.

## Why the November plan is obsolete

The Nov 24 runbook describes event keys as changing from
`sha256("event_json:event:" || namespace || NUL || event_id)[..16]` to
`sha256("event:" || event_id)[..16]`. That target description is stale for the
current checkout. The Nov 27 event-record design settles
`blake3(event_id)[..16]`, the mtxdb `event_record_id` contract, and the current
adapter now calls that function for event nodes. It also uses the BLAKE3 helper
for flat-KV, HAMT-root and auth-chain node IDs. The old dump reads old salted
event keys; the restore calls the target adapter, so its actual output depends
on the target build's FFI rather than the runbook's stale SHA-256 description.

The adapter, the standalone mtxdb conversion, inline status record and
single-locator layout are implemented. The command requires operator-exported
`--rejected` and `--outliers` text files for the source status that the old
mtxdb records do not contain; it never connects to SQL itself. Keep this
inventory precise; do not re-key families whose current BLAKE3 contract is
already correct.

## Scope

The operator-facing command belongs to mtxdb and takes explicit source and
destination store paths. It reads a quiescent source, writes a new destination,
and verifies the destination before reporting success. The source and the
operator's backup are never modified. No Synapse Python environment, SQL
database, server config, signing key, network access, or service process is part
of this command.

The conversion must account for all mtxdb-owned structures that the target
reader needs:

- event bodies, re-keyed to `event_record_id(event_id)`;
- event metadata and disposition, stored in the target event-record format;
- the event-to-room locator, with one authoritative mapping if the selected
  target layout removes the duplicate locators;
- state-group mappings, refcounts, roots and room-index records;
- event adjacency and other event-key-indexed structures.

HAMT node records, whose physical identities are already independent of the
namespace, should be copied without re-keying, after verification confirms their
contract. Auth-chain collections are checked against the event bodies and then
dropped: auth edges move to the CSR adjacency. Collection/member IDs and record
IDs are distinct: changing an event record ID must not accidentally change a
collection ID.

## Event identity and self-contained scanning

The target event record ID is the first 16 bytes of BLAKE3 over the complete
Matrix event ID, including `$` and any server name. The application supplies the
event ID; mtxdb does not inject it into the opaque JSON body.

To avoid SQL as the event inventory, the migration must scan mtxdb event
collections and derive each event ID from its stored PDU and room version. It
must handle every room version represented in the source, detect duplicate or
colliding target IDs, and verify that the derived old identity matches the
source record before writing. If an event ID or room version cannot be derived
unambiguously, stop with a report and leave the source untouched. Do not guess,
skip, or silently accept a partial conversion.

## Status and metadata constraint

The existing source record contains JSON `internal_metadata`; the current
outlier and rejected status used by the November restore is obtained from SQL.
Therefore an mtxdb-only converter cannot claim to reconstruct those statuses
from the old store unless the source mtxdb records themselves contain them. The
first implementation must inventory this for the actual source layout and fail
closed if the target requires status that is absent. It must not mark an unknown
event as accepted or turn an outlier into a timeline event.

The target event-record format uses versioned binary metadata with typed status
fields and opaque application metadata, preserving unknown fields on rewrite. No
body rewrite may clear status or application metadata. The migration and the
live writer must use the same codec. This format decision does not authorize
dropping SQL status data during the broader server cutover; that needs an
explicitly compatible deployment path.

## Conversion and verification contract

1. Open the source read-only and require that no writer is active.
2. Inventory collections, event records, room versions, locators, state-group
   data, and adjacency. Record counts and a deterministic source digest.
3. Derive and validate every event ID and target event record ID before any
   destination write.
4. Write into a fresh destination store using the target mtxdb APIs and target
   formats. Keep the source intact for rollback.
5. Sync the destination, close it, reopen it in a separate read-only process,
   and verify every record family, mapping, status, adjacency relation and
   digest. A successful command means all checks passed, not merely that writes
   returned success.
6. Print machine-readable counts and source/destination digests. On any error,
   do not report success or replace the source.

## Implemented command

```text
mtxdb migrate-format --check --from <copy of stopped store> --server-name <name>
mtxdb migrate-format --from <copy of stopped store> --to <fresh dest dir> \
    --server-name <name> --rejected <exported rejected list> \
    --outliers <exported outlier list>
```

- Reads the source read-only; never modifies it.
- Recovers every event id from its body and validates the old salted key.
- Converts events, inline status/application metadata TLV (including event-id
  tag `0x11`), the single State-pool room locator, flat-KV mappings/refcounts/
  redactions, HAMT roots/pointers/refcounts, auth-chain short-id records and the
  room-index sidecar. Legacy `PREV` adjacency is replaced by a CSR graph rebuilt
  from the converted event bodies (rejected events are omitted).
- Writes into a fresh destination, verifies the reopened destination records,
  locators, marker and CSR graph, and only then publishes the destination.
- Marker: `mtxdb:format = blake3-event-record-v1`, written last in the
  State-pool flat-KV collection.
- `--check` remains the read-only inventory/identity probe.

## Explicitly separate from this command

The command only converts mtxdb data. SQL schema deltas, SQL-owned tables,
deployment markers and server startup are separate cutover concerns and must not
be hidden inside the converter. If the target server requires an SQL marker to
start, document and run that as a separate operator step; it does not make SQL a
dependency of the mtxdb conversion.

The old `scripts-dev/gg/migrate_mtxdb.py`, `dump_desalt-*`, `restore_desalt-*`,
and `scripts-dev/gg/rehearse_upgrade.sh` implement or exercise the older
Synapse/SQL-coupled SHA-256 de-salt path. They are marked historical only and
must not be presented as a BLAKE3 or mtxdb-only migration.

## Gates before using a converted store

- Inventory succeeds for every event and collection in a production-sized copy.
- All source records and all target formats are accounted for, including
  outlier/rejection status; unknown status is a hard failure.
- Separate-process read-back validates every family and the expected counts.
- The exact target mtxdb and Synapse adapter pair passes its required tests.
- A matched, stopped-state backup is converted and compared; a mismatched
  nightly SQL/store pair is not evidence for a production cutover.
- Server start/serve, room-state comparison, federation, rollback and outage
  duration are verified separately from the mtxdb-only conversion.
