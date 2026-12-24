#!/usr/bin/env bash
# Migrate a COPY of the local nightly mtxdb backup, using builds that already exist.
# Builds nothing and never contacts the live server. Output: .tmp/rehearsal-<date>.
#
# The old build reads the old records and this checkout's .venv writes the new ones.
# SQL is loaded because it holds the event IDs and the "migrated" markers.
set -euo pipefail

REPO=$(cd "$(dirname "$0")/../.." && pwd)
SCRATCH=$(dirname "$(dirname "$REPO")")
BACKUP=${BACKUP:-$HOME/.backups/pg_backups/sithnapse}
OLD_PY=${OLD_PY:-$SCRATCH/scratch-desalt-rehearsal/old/.venv/bin/python}
MTXDB=${MTXDB:-$SCRATCH/scratch-desalt-rehearsal-2026-12-23b/mtxdb-target/release/mtxdb}
NEW_PY=$REPO/.venv/bin/python
LIVE=$REPO/homeserver.yaml
SQL=$BACKUP/sithnapse-nightly.sql
PORT=54344
R=$REPO/.tmp/rehearsal-$(date +%Y%m%dT%H%M%S)

for f in "$OLD_PY" "$NEW_PY" "$MTXDB" "$LIVE" "$BACKUP/mtxdb/db.meta" "$SQL"; do
  [ -e "$f" ] || { echo "missing: $f" >&2; exit 1; }
done
umask 077
mkdir -p "$R/media_store"
cd "$R"
trap '[ ! -f pg/postmaster.pid ] || pg_ctl -D pg -m fast stop >/dev/null' EXIT

echo "1/4 copy mtxdb to $R/mtxdb"
cp -a "$BACKUP/mtxdb" mtxdb

echo "2/4 load SQL into a private Postgres"
initdb -D pg -U rehearsal --auth=trust --locale=C --encoding=UTF8 >initdb.log
pg_ctl -D pg -l pg.log -w -o "-p $PORT -k '$R' -c listen_addresses=" start >/dev/null
PSQL=(psql -X -q -v ON_ERROR_STOP=1 -h "$R" -p "$PORT" -U rehearsal)
"${PSQL[@]}" -d postgres -c 'CREATE ROLE sith' -c 'CREATE ROLE gg' -c 'CREATE DATABASE sithnapse TEMPLATE template0'
"${PSQL[@]}" -d sithnapse -f "$SQL" >pgload.log

config() {
  cat <<Y
server_name: sith.nutra.tk
report_stats: false
signing_key_path: $R/signing.key
media_store_path: $R/media_store
embedded_db:
  engine: mtxdb
  path: $R/mtxdb
$1
database:
  name: psycopg2
  args: {user: rehearsal, database: sithnapse, host: "$R", port: $PORT, cp_min: 1, cp_max: 3}
Y
}
config "  namespace: sith.nutra.tk" >old.yaml
config "" >new.yaml
"$NEW_PY" -m synapse._scripts.generate_signing_key -o signing.key

export SYNAPSE_MTXDB_WAL=1
migrate() {
  "$NEW_PY" "$REPO/scripts-dev/gg/migrate_mtxdb.py" "$@" --run-dir "$R/run" \
    --store-backup "$BACKUP/mtxdb" --sql-backup "$SQL" --apply
}

echo "3/4 export the old records"
migrate export --old-config "$R/old.yaml" --new-config "$R/new.yaml" --old-python "$OLD_PY" \
  --working-dir "$R" --rehearsal --live-config "$LIVE" >export.log 2>&1 ||
  { tail -n 30 export.log; exit 1; }

echo "4/4 migrate (details: $R/apply.log)"
migrate apply --new-python "$NEW_PY" --mtxdb "$MTXDB" 2>&1 | tee apply.log |
  grep --line-buffered -E '^(done |migration complete)' || { tail -n 30 apply.log; exit 1; }

[ "$("${PSQL[@]}" -d sithnapse -Atc 'SELECT completed FROM event_edges_csr_backfill')" = 1 ] ||
  { echo "FAILED: the edge rebuild is not marked complete"; exit 1; }
echo "PASSED: migrated copy is in $R/mtxdb"
