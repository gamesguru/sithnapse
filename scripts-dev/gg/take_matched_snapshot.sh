#!/usr/bin/env bash
# Take a matched, stopped copy of the mtxdb store and the Postgres database.
#
#   sudo DB=<database> OUT=<new directory> [KEEP_STOPPED=1] ./take_matched_snapshot.sh
#
# Stops every active service matching UNITS, copies the store, dumps the
# database, checks both, then starts the same services again, also on failure.
# Only reads the store and the database. Run it inside tmux: a killed (-9)
# script cannot restart the services.
#
# Use KEEP_STOPPED=1 for the cutover. A restarted server writes even with its
# ingress blocked, and the snapshot then no longer matches the live data. It
# leaves the services stopped after a good snapshot, and still starts them again
# if anything fails.
set -euo pipefail
shopt -s inherit_errexit

STORE=${STORE:-/var/lib/sithnapse/mtxdb}
UNITS=${UNITS:-sithnapse*.service}
PGUSER_OS=${PGUSER_OS:-postgres}
KEEP_STOPPED=${KEEP_STOPPED:-0}
KEEP_STOPPED=${KEEP_STOPPED:-0}
: "${DB:?set DB to the database name in homeserver.yaml}"
: "${OUT:?set OUT to a new directory with enough free space}"

die() { echo "ERROR: $*" >&2; exit 1; }
as_pg() { (cd / && runuser -u "$PGUSER_OS" -- "$@"); }

# --- Checks, with the server still running -------------------------------
case "$KEEP_STOPPED" in 0|1) ;; *) die "KEEP_STOPPED must be 0 or 1" ;; esac
[ "$(id -u)" = 0 ] || die "run as root"
case "$KEEP_STOPPED" in 0 | 1) ;; *) die "KEEP_STOPPED must be 0 or 1" ;; esac
[ -d "$STORE" ] || die "no store at $STORE"
[ ! -e "$OUT" ] || die "$OUT already exists"
STORE=$(realpath "$STORE")
OUT=$(realpath -m "$OUT")
case "$OUT/" in "$STORE"/*) die "OUT must not be inside the store" ;; esac
[ -d "$(dirname "$OUT")" ] || die "$(dirname "$OUT") does not exist"

db_bytes=$(as_pg psql -d "$DB" -XAtc 'SELECT pg_database_size(current_database())')
store_bytes=$(du -sb "$STORE" | cut -f1)
free_bytes=$(df -B1 --output=avail "$(dirname "$OUT")" | tail -n 1 | tr -d ' ')
need_bytes=$(((store_bytes + db_bytes) * 11 / 10))
[ "$free_bytes" -gt "$need_bytes" ] ||
    die "need $need_bytes bytes free next to $OUT, have $free_bytes"

unit_list=$(systemctl list-units --type=service --state=active --plain --no-legend "$UNITS" | awk '{print $1}')
mapfile -t units < <(printf '%s' "$unit_list")
[ "${#units[@]}" -gt 0 ] || die "no active service matches $UNITS"

echo "store: $STORE ($store_bytes bytes)"
echo "database: $DB ($db_bytes bytes)"
echo "output: $OUT"
if [ "$KEEP_STOPPED" = 1 ]; then
    echo "will stop and LEAVE STOPPED: ${units[*]}"
else
    if [ "$KEEP_STOPPED" = 1 ]; then
    echo "will stop and leave stopped after success: ${units[*]}"
else
    echo "will stop, then start again: ${units[*]}"
fi
fi
if [ "${YES:-}" != 1 ]; then
    read -rp "Type 'stop' to continue: " answer
    [ "$answer" = stop ] || die "cancelled, nothing was stopped"
fi

umask 077
mkdir "$OUT"

# --- Downtime starts -------------------------------------------------------
restart() {
    trap - EXIT
    echo "starting: ${units[*]}"
    systemctl start "${units[@]}" || {
        echo "ERROR: START FAILED. Run: systemctl start ${units[*]}" >&2
        exit 1
    }
}
trap restart EXIT
trap 'exit 130' INT TERM HUP
down_from=$SECONDS
systemctl stop "${units[@]}"

# A worker outside UNITS would make the two halves disagree.
for proc in /proc/[0-9]*; do
    if grep -qsF "$STORE/" "$proc/maps" ||
        [ -n "$(find "$proc/fd" -lname "$STORE/*" -print -quit 2>/dev/null)" ]; then
        die "process ${proc#/proc/} still uses the store: $(tr '\0' ' ' <"$proc/cmdline" || true)"
    fi
done
clients=$(as_pg psql -d "$DB" -XAtc "SELECT count(*) FROM pg_stat_activity
    WHERE datname = current_database() AND pid <> pg_backend_pid()
      AND backend_type = 'client backend'")
[ "$clients" = 0 ] || die "$clients other client(s) still connected to $DB"

cp -a --reflink=auto "$STORE" "$OUT/mtxdb"
as_pg pg_dump -Fc "$DB" >"$OUT/postgres.dump"
diff -r --no-dereference "$STORE" "$OUT/mtxdb" >/dev/null || die "the copy differs from the store"

as_pg pg_restore -l <"$OUT/postgres.dump" >/dev/null || die "the database dump is unreadable"
(cd "$OUT" && find mtxdb postgres.dump -type f -print0 | sort -z | xargs -0 sha256sum >SHA256SUMS)
sync -f "$OUT"
for name in deleted.collections collection.generations; do
    found=$(find "$OUT/mtxdb" -name "$name" | wc -l)
    echo "$name files in the copy: $found"
done

# --- The snapshot is good ---------------------------------------------------
if [ "$KEEP_STOPPED" = 1 ]; then
    trap - EXIT
    touch "$OUT/COMPLETE" || die "could not write COMPLETE; services are still stopped"
    echo "LEFT STOPPED: ${units[*]}"
    echo "A reboot starts enabled units. To go back: systemctl start ${units[*]}"
else
    restart
    echo "downtime: $((SECONDS - down_from)) s"
    touch "$OUT/COMPLETE"
fi
echo "done: $OUT"
