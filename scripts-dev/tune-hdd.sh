#!/usr/bin/env bash
# Tune the local rotational disk that backs the Complement mtxdb store
# (`COMPLEMENT_MTXDB_HOST_DIR`) and, on this machine, the git checkout.
#
# Why this exists
# ---------------
# The default writeback window on a 31 GiB host is `vm.dirty_ratio=20`, i.e.
# the kernel will buffer ~6 GiB of dirty pages before it starts throttling
# writers. The store disk sustains roughly 38 MiB/s of sequential write
# (measured with `fio --rw=write --bs=128k --direct=1`), so that window is
# more than two minutes of backlog. Once it fills, any `fsync`/`sync` -- an
# mtxdb journal commit, a Docker layer write, a Postgres checkpointer -- can
# block for seconds. Lowering the byte limits makes writeback start early and
# proceed steadily instead of in one long stall.
#
# The rest is small and reversible:
#   * noatime                - stop metadata writes for every read
#   * nr_requests=1024       - a deeper queue for a slow device
#   * read_ahead=1024 KiB    - 8 MiB readahead wastes bandwidth on the random
#                              reads mtxdb does; sequential readers still merge
#   * swappiness=10          - the host swaps to zram at 60; keep hot pages
#                              resident instead of compressing them
#   * vfs_cache_pressure=50  - keep the store's dentries/inodes cached
#
# Usage:
#   sudo scripts-dev/tune-hdd.sh [path]
#
# `path` defaults to the repository root; the script resolves the underlying
# block device through device-mapper. Nothing is written to disk except the
# sysctl drop-in (`--persist`), and every change is logged with its before and
# after value.
set -euo pipefail

path=""
persist=0
for arg in "$@"; do
    case "$arg" in
        --persist) persist=1 ;;
        -*)
            echo "error: unknown option $arg" >&2
            exit 2
            ;;
        *) path="$arg" ;;
    esac
done
path="${path:-$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)}"

if [[ "$(id -u)" -ne 0 ]]; then
    echo "error: this script changes sysctl/sysfs entries and needs root." >&2
    echo "       sudo $0 $path" >&2
    exit 1
fi

say() { printf '  %-42s %s\n' "$1" "$2"; }

mountpoint=$(findmnt -no TARGET --target "$path")
source=$(findmnt -no SOURCE --target "$path")
# Walk the stack (dm -> partition -> disk) and take the physical disk, which
# is what `nr_requests`/`read_ahead_kb` live on. A mapper device's PKNAME is
# the partition, not the disk.
base=$(lsblk -s -r -no NAME,TYPE "$source" 2>/dev/null | awk '$2 == "disk" { print $1; exit }' || true)
if [[ -z "$base" || ! -e "/sys/block/$base/queue" ]]; then
    base=$(lsblk -no PKNAME "$source" 2>/dev/null | head -1 || true)
fi
if [[ -z "$base" || ! -e "/sys/block/$base/queue" ]]; then
    base=$(basename "$source")
fi

echo "== target =="
say "path" "$path"
say "mountpoint" "$mountpoint"
say "device" "$source"
say "physical disk" "$base"
if [[ -r "/sys/block/$base/queue/rotational" ]]; then
    say "rotational" "$(cat "/sys/block/$base/queue/rotational")"
fi
say "model" "$(lsblk -dno MODEL "/dev/$base" 2>/dev/null | xargs || true)"
echo

echo "== memory writeback =="
for pair in \
    "vm.dirty_background_bytes=134217728" \
    "vm.dirty_bytes=402653184" \
    "vm.dirty_expire_centisecs=1500" \
    "vm.dirty_writeback_centisecs=500" \
    "vm.swappiness=10" \
    "vm.vfs_cache_pressure=50"; do
    key=${pair%%=*}
    value=${pair#*=}
    before=$(sysctl -n "$key" 2>/dev/null || echo "?")
    sysctl -q -w "$pair"
    after=$(sysctl -n "$key" 2>/dev/null || echo "?")
    say "$key" "$before -> $after"
done
echo

echo "== block queue =="
queue="/sys/block/$base/queue"
if [[ -d "$queue" ]]; then
    for pair in "nr_requests=1024" "read_ahead_kb=1024"; do
        key=${pair%%=*}
        value=${pair#*=}
        if [[ -w "$queue/$key" ]]; then
            before=$(cat "$queue/$key")
            echo "$value" >"$queue/$key"
            say "$key" "$before -> $(cat "$queue/$key")"
        fi
    done
    say "scheduler" "$(cat "$queue/scheduler" 2>/dev/null || echo '?')"
else
    say "queue" "not found for $base"
fi
echo

echo "== mount =="
if findmnt -no OPTIONS --target "$path" | grep -q '\brelatime\b'; then
    mount -o remount,noatime "$mountpoint"
    say "atime" "relatime -> $(findmnt -no OPTIONS --target "$path" | grep -oE 'noatime|relatime|atime' || echo 'custom')"
else
    say "atime" "$(findmnt -no OPTIONS --target "$path" | grep -oE 'noatime|relatime|atime' || echo 'custom')"
fi
echo

if [[ "$persist" -eq 1 ]]; then
    dropin=/etc/sysctl.d/99-mtxdb-hdd.conf
    cat >"$dropin" <<'EOF'
# Local Complement/mtxdb store on a rotational disk: bound the dirty window so
# fsync/sync does not stall behind minutes of writeback.
vm.dirty_background_bytes = 134217728
vm.dirty_bytes = 402653184
vm.dirty_expire_centisecs = 1500
vm.dirty_writeback_centisecs = 500
vm.swappiness = 10
vm.vfs_cache_pressure = 50
EOF
    say "persisted" "$dropin"

    # sysfs queue values are recreated on every boot, so they need a udev rule.
    rule=/etc/udev/rules.d/99-mtxdb-hdd.rules
    cat >"$rule" <<EOF
# Keep the queue deep and readahead modest on the store disk ($base).
ACTION=="add|change", KERNEL=="$base", ATTR{queue/nr_requests}="1024", ATTR{queue/read_ahead_kb}="1024"
EOF
    say "persisted" "$rule"
fi

echo
echo "Re-run the local Complement timing to compare. To revert, reboot. If this"
echo "ran with --persist, first delete /etc/sysctl.d/99-mtxdb-hdd.conf and"
echo "/etc/udev/rules.d/99-mtxdb-hdd.rules, or the settings return at boot."
echo "A noatime remount also lasts until reboot."
