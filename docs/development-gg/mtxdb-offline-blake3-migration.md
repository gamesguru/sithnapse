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
single-locator layout are implemented. The command works out which events are
outliers and which were rejected from the source store itself; it takes no lists
and never connects to SQL. Keep this inventory precise; do not re-key families
whose current BLAKE3 contract is already correct.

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
outlier and rejected status used by the November restore was obtained from SQL.
The converter derives both from the source store instead:

- An event with no state group is an outlier.
- A state event with a state group was accepted if it is the value for its own
  key in that group, and rejected if it is not.
- Any other event is judged by the room version's auth rules, against its auth
  events and then against the state in its group.
- An event with an oversized field, or one that names a rejected auth event, is
  rejected.

If an event cannot be classified this way, for example because its state tree or
auth events are missing, the conversion stops and names it. `--check` reports
the same events. An unknown event is never marked as accepted, and an outlier is
never turned into a timeline event.

The store does not show the rejection reason `partial_state_auth_error`, so
those events are written as `auth_error`. The server only tells the two apart
while a room is still in a partial-state join.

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
   formats. Keep the source intact so the conversion can be rerun; this is not a
   full SQL rollback.
5. Sync the destination, close it, reopen it in a separate read-only process,
   and verify every record family, mapping, status, adjacency relation and
   digest. A successful command means all checks passed, not merely that writes
   returned success.
6. Print machine-readable counts and source/destination digests. On any error,
   do not report success or replace the source.

## Implemented command

```text
mtxdb migrate-synapse --check --from <copy of stopped store> --server-name <name>
mtxdb migrate-synapse --from <copy of stopped store> --to <fresh dest dir> \
    --server-name <name>
```

- Reads the source read-only; never modifies it.
- Recovers every event id from its body and validates the old salted key.
- Converts events, inline status/application metadata TLV (including event-id
  tag `0x11`), the single State-pool room locator, flat-KV mappings/refcounts/
  redactions, HAMT roots/pointers/refcounts, auth-chain short-id records and the
  room-index sidecar. Legacy `PREV` adjacency is replaced by a CSR graph rebuilt
  from the converted event bodies (rejected events are omitted).
- Files state under the room prefix the target server uses. For a room whose id
  is itself a hash (room version 12) that is the first 8 bytes of that hash, as
  in the source. For older rooms it is the first 8 bytes of BLAKE3 of the room
  id, where the source used SHA-256. Room ids never change.
- Writes into a fresh destination, verifies the reopened destination records,
  locators, marker and CSR graph, and only then publishes the destination.
- Marker: `mtxdb:format = blake3-event-record-v2`, written last in the
  State-pool flat-KV collection.
- `--check` remains the read-only inventory/identity probe.

## Explicitly separate from this command

The command only converts mtxdb data. SQL schema deltas, SQL-owned tables,
deployment markers and server startup are separate cutover concerns and must not
be hidden inside the converter. The target server starts on the format marker in
the converted store. The one SQL marker it still checks is `auth_chain_backend`,
which the live database already has set to `mtxdb`.

The old `scripts-dev/gg/migrate_mtxdb.py`, `dump_desalt-*` and
`restore_desalt-*` implement the older Synapse/SQL-coupled SHA-256 de-salt path.
They are marked historical only and must not be presented as a BLAKE3 or
mtxdb-only migration.

## Upgrade and rollback limits

Opening the SQL database with the new build applies pending schema deltas and
raises the compatibility floor during setup, before startup checks verify the
embedded format marker and `auth_chain_backend`. If a later check refuses
startup, the SQL database has already been upgraded: a release from schema 96
will refuse to start against it, so restoring only the old mtxdb directory or
configuration does not give binary-only rollback. Delta 97/09 leaves the
obsolete `edge_backend` table present so a previous schema-97 release that still
reads it can start again when the embedded store has not been converted, but
that does not make rollback portable to older schema releases.

Rollback therefore means restoring the matched stopped-state SQL backup and old
mtxdb store together. The backup must have been taken together with the source
store and the rollback rehearsed separately. Once the new build has served
traffic, restoring that backup also discards writes made since it was taken
unless those changes are recovered separately.

## Gates before using a converted store

- Inventory succeeds for every event and collection in a production-sized copy.
- All source records and all target formats are accounted for, including
  outlier/rejection status; unknown status is a hard failure.
- Separate-process read-back validates every family and the expected counts.
- The exact target mtxdb and Synapse adapter pair passes its required tests.
- A matched, stopped-state SQL and mtxdb backup is converted and compared; a
  mismatched nightly SQL/store pair is not evidence for a production cutover.
- Rollback is rehearsed as a matched SQL and mtxdb backup restore, including the
  fact that traffic after the backup is lost unless separately recovered.
  Restoring the old mtxdb directory alone cannot undo the SQL schema upgrade.
- Server start/serve, room-state comparison, federation, rollback and outage
  duration are verified separately from the mtxdb-only conversion.

## Matched-snapshot rehearsal and release-pair gate

Do not run the converter against the live store. Capture a matched stopped-state
PostgreSQL dump and the complete mtxdb root, including `wal.bin`, all three
pools, `room_index`, lifecycle sidecars, and CSR files. Confirm every Synapse
writer and worker and any other client that can write either store is stopped.
Keep an untouched, access-restricted backup; perform all checks and conversion
on separate copies. Restore-test both halves together before production cutover.
Restoring an old pair after serving traffic loses writes made after the
snapshot. Pause any host backup cron or systemd timer before capture so it
cannot overwrite or refresh the snapshot, and do not use a backup refreshed
while the old server was running in place of this capture.

The server's operator takes this capture by hand, one step at a time, in a root
shell inside tmux. No script or agent stops, copies, migrates or starts the
production server. Stop at the first step that fails or prints something
unexpected. If you give up before the migration, start the old units again and
discard the capture: a restarted server writes, so the copy no longer matches.

```sh
STORE=/var/lib/sithnapse/mtxdb
DB=<database name from homeserver.yaml>
OUT=<new directory, outside the store>

# 1. Free space: need more than the store plus the database.
du -sh "$STORE"
(cd / && runuser -u postgres -- psql -d "$DB" -XAtc \
    'SELECT pg_size_pretty(pg_database_size(current_database()))')
df -h "$(dirname "$OUT")"

# 2. Write down the running units, then stop them all, workers included.
systemctl list-units --type=service --state=active 'sithnapse*'
systemctl stop 'sithnapse*.service'

# 3. Nothing may still use the store or the database: no output, then 0.
grep -lsF "$STORE/" /proc/[0-9]*/maps
find /proc/[0-9]*/fd -lname "$STORE/*" 2>/dev/null
(cd / && runuser -u postgres -- psql -d "$DB" -XAtc \
    "SELECT count(*) FROM pg_stat_activity
     WHERE datname = current_database() AND pid <> pg_backend_pid()
       AND backend_type = 'client backend'")

# 4. Copy both halves.
umask 077
mkdir "$OUT"
cp -a --reflink=auto "$STORE" "$OUT/mtxdb"
(cd / && runuser -u postgres -- pg_dump -Fc "$DB") >"$OUT/postgres.dump"; echo "pg_dump: $?"

# 5. Check them: diff prints nothing, the dump lists its contents.
diff -r --no-dereference "$STORE" "$OUT/mtxdb"; echo "diff: $?"
(cd / && runuser -u postgres -- pg_restore -l) <"$OUT/postgres.dump" | tail -n 3
(cd "$OUT" && find mtxdb postgres.dump -type f -print0 | sort -z | xargs -0 sha256sum >SHA256SUMS)
sync -f "$OUT"
```

Leave the units stopped until the migration is finished. A reboot starts enabled
units, so do not reboot in between. For a rehearsal, start the units written
down in step 2 again after step 5.

Record the exact sithnapse commit and verify that `Cargo.lock` pins mtxdb to
`0b83318025ec5c55c8d62ff48a43436b4c19a2b0`. On the chosen release checkout:

```sh
git rev-parse HEAD
python3 - <<'PY'
import pathlib, tomllib
lock = tomllib.loads(pathlib.Path('Cargo.lock').read_text())
pkgs = [p for p in lock['package'] if p['name'] == 'mtxdb']
assert len(pkgs) == 1, f'expected one mtxdb package, found {len(pkgs)}'
source = pkgs[0].get('source', '')
expected = '0b83318025ec5c55c8d62ff48a43436b4c19a2b0'
assert source.endswith('#' + expected), f'unexpected mtxdb source: {source}'
print(source)
PY
cargo test --locked
cargo clippy --locked --all-features -- -D warnings
```

The CI release gate must use that same sithnapse commit and lockfile; record the
CI run URL, job results and actual resolved dependency. Run the existing Rust,
Python and embedded-mtxdb CI jobs, plus the intended integration tests. Confirm
the Python extension was built from this locked pair; an old installed extension
is not evidence for the release. No branch-tip update or `cargo update` belongs
in the rehearsal.

On the copied source, inspect the three pool directories for their lifecycle
authority: a `collection.lifecycle` file on a store written by this revision, or
the legacy `deleted.collections` and `collection.generations` files on the
deployed store. A missing file is not proof that no deletion or recreation ever
happened; a legacy store may predate them entirely. Reconcile room-derived
collections against the matched SQL snapshot as a read-only diagnostic only:
non-room internal collections must never be classified as deleted by that
comparison. Investigate and record every discrepancy. Only after that review,
pass `--allow-missing-source-ledger` to `migrate-synapse` for missing legacy
ledgers. Never create a ledger file, on the working copy, the backup or the live
store: the source must stay exactly as it was copied. Never replace a missing
`collection.lifecycle` with an empty table; restore it from a matched backup.

Build the `mtxdb` CLI from revision `0b833180` in an isolated checkout, and use
its absolute path below. `SOURCE_COPY`, `DEST_FRESH`, and `SQL_PLAIN_DUMP` must
refer to the matched rehearsal data, never production. `DEST_FRESH` must not be
a populated destination. Save the output and exit status of each command:

```sh
"$MTXDB" migrate-synapse --check --from "$SOURCE_COPY" --server-name "$SERVER_NAME"
"$MTXDB" migrate-synapse --from "$SOURCE_COPY" --to "$DEST_FRESH" --server-name "$SERVER_NAME"
```

If the source is the legacy two-sidecar layout and operator review authorized
missing `deleted.collections` or `collection.generations` files, add
`--allow-missing-source-ledger` to both commands. The converted destination
writes an empty `collection.lifecycle` into every pool.

Check the reported counts and digests and investigate all discrepancies. The
converter rebuilds CSR adjacency and verifies its destination; it is not a
substitute for the separate server, federation or rollback tests below.

Verify the converted destination read-only with the new whole-store check:

```sh
"$MTXDB" verify --dir "$DEST_FRESH"
```

It checks the destination's lifecycle tables, pack frames, indexes, run stores,
graph stores (the `mtgr-*` directories that hold the event edges) and shared WAL
without modifying it. A healthy converted store ends with `verify: ok`. A
`warning:` line does not fail the check; a rejected checkpoint means only that
the next open scans every pack.

The converted destination has no legacy AUTH collection; check its CSR auth
edges with:

```sh
"$MTXDB" --dir "$DEST_FRESH" room check "$ROOM_ID" --auth
```

`--legacy-auth` is only meaningful on an older pre-conversion store whose CSR
auth rows may be empty and whose real edges remain only in the legacy AUTH
collection; the converted destination has none, so use `--auth` there. On this
snapshot `--legacy-auth` compared 0 IDs, so it provides no validation evidence
and must not be recorded as a passed check.

`room check` requires a room ID and usable shared WAL. Select and record the
rooms tested and separately cover all intended rooms; it is not a generic store
verifier.

With a **scratch-only config** pointing to an isolated copy of the converted
store and restored matched database, run the edge checker over all rooms in dry
run mode twice; do not pass `--rooms` or `--allow-missing-bodies`:

```sh
.venv/bin/python scripts-dev/mtxdb/mtxdb_edges_rebuild.py --config "$SCRATCH_CONFIG" --dry-run
.venv/bin/python scripts-dev/mtxdb/mtxdb_edges_rebuild.py --config "$SCRATCH_CONFIG" --dry-run
```

Both runs must exit successfully with `events_needing_rebuild`,
`events_without_body`, and `rooms_not_rebuilt` all zero. If a rebuild is needed,
stop and investigate; an actual rebuild mutates the scratch store and SQL and is
a separate operation. Check its exit status, then repeat the all-room dry run.
The config and database must not point at production.

The existing isolated serving check accepts a **plain SQL dump**, not a custom
`pg_dump -Fc` archive. If the matched backup is custom format, render it on the
scratch machine with
`pg_restore --no-owner --no-privileges --file "$SQL_PLAIN_DUMP" "$SQL_ARCHIVE"`,
retaining the original archive. Then, from the chosen sithnapse checkout:

```sh
.venv/bin/python scripts-dev/gg/test_migrated_store.py "$DEST_FRESH" "$SQL_PLAIN_DUMP" --server-name "$SERVER_NAME"
```

Run the isolated worker, purge/crash/reclaim/rejoin and federation checks on the
same copies (remove any `--keep` work directories afterwards; they contain
private room data):

```sh
.venv/bin/python scripts-dev/gg/test_migrated_workers.py "$DEST_FRESH" "$SQL_PLAIN_DUMP" --server-name "$SERVER_NAME" --mtxdb "$MTXDB"
.venv/bin/python scripts-dev/gg/test_migrated_federation.py "$DEST_FRESH" "$SQL_PLAIN_DUMP" --server-name "$SERVER_NAME" --mtxdb "$MTXDB"
```

The worker and federation scripts exercise representative workloads on copies;
they do not cover every crash, purge or lifecycle path. Passing them is
necessary but not sufficient evidence for cutover. A roughly 20-second
conversion time on a rehearsal copy also does not by itself guarantee that
production fits in a single downtime window: measure the production-sized copy,
including backup, restore, startup, checks and rollback.

The worker check also writes until the running server shrinks `wal.bin` by
itself. This is a release gate. At sithnapse `1f2a44b4` the server never did,
and once the file reached 256 MiB mtxdb refused every write until a restart. The
currently deployed build has the same flush code, so until it is replaced, watch
the size of its `wal.bin`:

```sh
stat -c '%s %y' "$MTXDB_ROOT/wal.bin"
```

An earlier rehearsal missed this because it stopped the server before
reclaiming.

Record state and event comparisons, largest-room status and cold auth timings,
worker read latency during concurrent writes, status-read timings, deletion
ledger sizes/delete counts, and crash/rejoin results. Restore the matched old
pair and start the old release, and measure rollback and outage time. Update the
deployment runbook with the evidence and obtain an explicit production go-ahead
after all gates pass.
