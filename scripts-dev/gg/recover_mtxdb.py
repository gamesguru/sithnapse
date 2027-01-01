#!/usr/bin/env python3
"""Recover an mtxdb root whose open is refused with
"no readable version baseline covering the history the shared WAL reclaimed".

It COPIES the broken root and writes a conservative `index.versions` into each
pool of the copy. The input is never modified.

Why this is safe: a collection's logical version is bumped by a mutation, and
every mutation consumes at least one WAL LSN, so a version never exceeds the LSN
it was written at. Setting every version to the reclaimed LSN therefore
OVERestimates (it can only cause a spurious optimistic-concurrency conflict,
never a false success). Versions for groups still in the WAL are restored from
the WAL on open and merged with `max`.

`covered_lsn` is different: it must NOT be raised past what the pool really
covers, or replay skips retained WAL groups. It is set to the per-pool mark the
source root's WAL header records (the number in the
"...reclaimed ... through LSN N" refusal), cross-checked against
`mtxdb meta wal`. An override is accepted only inside
[mark, base_lsn - 1].

Collections are enumerated from the physical pack frames (`mtxdb packs dump`),
not from the index, which is the unreliable part.

It also refuses if a newer ACTIVE root could hold data the broken root lacks:
any difference in the latest value of any record (new, missing or changed), or
any group still in the active WAL. The script has no merge. Pass --active ROOT
(a frozen copy, not the live directory) to enable the check.

It is a deliberate override of mtxdb's baseline guard. Run it on a copy, verify
with verify_mtxdb.py (and boot the result), and only then use it.

Usage:
  recover_mtxdb.py --broken ROOT --out NEWROOT [--active ROOT] \
      [--also-ids ROOT ...] [--mtxdb /path/to/mtxdb] \
      [--state-lsn N] [--events-lsn N]
"""

import argparse
import hashlib
import json
import re
import shutil
import struct
import subprocess
import sys
import zlib
from pathlib import Path
from typing import Mapping

MAGIC = b"MTXVERS2"
POOLS = (("state", "mtpl-state"), ("events", "mtpl-event"))
# Pack frame flags byte: a removal marker removes its logical key. `packs
# dump` does not render frame flags, so read this byte from the frame itself.
_FLAG_REMOVED = 0x08


def collection_ids(mtxdb: str, root: Path, pool: str) -> set[bytes]:
    """Collection ids of a pool, from the read-only `mtxdb collections` report."""
    out = subprocess.run(
        [mtxdb, "-d", str(root), "-t", pool, "collections", "-l", "0"],
        capture_output=True,
        text=True,
        check=True,
    ).stdout
    return {
        bytes.fromhex(line.split()[0][2:])
        for line in out.splitlines()
        if line.lstrip().startswith("0x")
    }


def wal_header(mtxdb: str, root: Path) -> tuple[int, dict[str, int]]:
    """`(base_lsn, per-pool "history reclaimed through LSN" marks)` from the WAL.

    Layout (little endian): magic `MTXWAL01`, u32 version, u64 (unused here), u64
    base_lsn at 0x14, u32 pool count at 0x1c, then one u64 mark per pool in the
    order state, events, srvinfo. `base_lsn` is cross-checked against
    `mtxdb meta wal`; any mismatch aborts rather than guessing.
    """
    with (root / "wal.bin").open("rb") as handle:
        header = handle.read(0x40)
    if header[:8] != b"MTXWAL01":
        sys.exit(f"{root}/wal.bin: not an mtxdb shared WAL")
    base_lsn = struct.unpack("<Q", header[0x14:0x1C])[0]
    count = struct.unpack("<I", header[0x1C:0x20])[0]

    marks = []
    for i in range(count):
        _from = 0x20 + 8 * i
        _stop = 0x28 + 8 * i
        marks.append(struct.unpack("<Q", header[_from:_stop])[0])

    report = subprocess.run(
        [mtxdb, "-d", str(root), "meta", "wal"],
        capture_output=True,
        text=True,
        check=False,
    ).stdout
    match = re.search(r"base_lsn=(\d+)", report)
    if not match or int(match.group(1)) != base_lsn:
        sys.exit(
            f"WAL header base_lsn {base_lsn} disagrees with `mtxdb meta wal` "
            f"({match.group(1) if match else 'missing'}); refusing to guess marks"
        )
    names = ("state", "events", "srvinfo")
    return base_lsn, {names[i]: marks[i] for i in range(min(count, len(names)))}


def wal_group_count(mtxdb: str, root: Path) -> int:
    """How many groups the root's *shared* WAL holds (`mtxdb meta wal`).

    The report also lists per-pool WALs, which are ignored when a shared
    `wal.bin` exists. Select the root-level line specifically so an ignored
    per-pool count cannot hide pending shared-WAL data.
    """
    report = subprocess.run(
        [mtxdb, "-d", str(root), "meta", "wal"],
        capture_output=True,
        text=True,
        check=False,
    ).stdout
    shared_wal = (root / "wal.bin").resolve()
    for line in report.splitlines():
        match = re.match(r"wal (.+): (\d+) group\(s\)", line)
        if not match:
            continue
        try:
            path = Path(match.group(1)).resolve()
        except OSError:
            continue
        if path == shared_wal:
            return int(match.group(2))
    sys.exit(f"{root}: cannot read the shared WAL group count; refusing to guess")


def _pack_order_key(pack: Path) -> tuple[int, bytes]:
    """The pool's persisted `(creation_seq, pack address)` ordering key.

    mtime and the (possibly shortened) filename are not stable ordering inputs;
    the immutable header is what the engine uses to decide which duplicate
    record wins.
    """
    with open(pack, "rb") as handle:
        header = handle.read(37)
    if len(header) < 37 or header[:4] != b"MTDB":
        sys.exit(f"{pack}: not a valid mtxdb pack header")
    creation_seq = struct.unpack("<I", header[33:37])[0]
    pack_id = header[9:25]
    if creation_seq == 0:
        sys.exit(f"{pack}: pack header carries creation_seq 0")
    return creation_seq, pack_id


def deleted_collections(root: Path, directory: str) -> set[str]:
    """Collection ids marked deleted in a pool's lifecycle table.

    Falls back to the legacy `deleted.collections` file for a pre-lifecycle
    store.
    """
    lifecycle = root / directory / "collection.lifecycle"
    if lifecycle.exists():
        data = lifecycle.read_bytes()
        if len(data) < 16 or data[:8] != b"MTXLIFE1":
            sys.exit(f"{lifecycle}: malformed collection lifecycle header")
        count = struct.unpack("<I", data[8:12])[0]
        if len(data) != 12 + count * 21 + 4:
            sys.exit(f"{lifecycle}: malformed collection lifecycle length")
        if zlib.crc32(data[:-4]) & 0xFFFFFFFF != struct.unpack("<I", data[-4:])[0]:
            sys.exit(f"{lifecycle}: bad collection lifecycle checksum")
        results = set()
        for index in range(count):
            offset = 12 + index * 21
            if data[offset + 20] == 1:
                results.add("0x" + data[offset : offset + 16].hex())
        return results
    path = root / directory / "deleted.collections"
    if not path.exists():
        return set()
    data = path.read_bytes()
    if len(data) % 16:
        sys.exit(f"{path}: malformed deleted.collections (not 16-byte ids)")

    results = set()
    for start in range(0, len(data), 16):
        _end = start + 16
        results.add("0x" + data[start:_end].hex())
    return results


def _pack_frames(
    mtxdb: str, root: Path, pool: str, pack: Path
) -> dict[tuple[str, str], tuple[str, bool]]:
    """Map each frame key in one pack to `(value digest, removed marker)`."""
    _, pack_address = _pack_order_key(pack)
    out = subprocess.run(
        [
            mtxdb,
            "-d",
            str(root),
            "-t",
            pool,
            "packs",
            "dump",
            "--pack",
            f"0x{pack_address.hex()}",
        ],
        capture_output=True,
        text=True,
        check=True,
    ).stdout
    latest: dict[tuple[str, str], tuple[str, bool]] = {}
    with open(pack, "rb") as pack_file:
        for line in out.splitlines():
            try:
                rec = json.loads(line)
            except json.JSONDecodeError as error:
                sys.exit(f"{pack}: unparseable packs dump output: {error}")
            offset = int(rec["offset"])
            # Frame layout: u32 length, then the flags byte.
            pack_file.seek(offset + 4)
            flags = pack_file.read(1)
            if not flags:
                sys.exit(f"{pack}: truncated frame at offset {offset}")
            digest = hashlib.sha256(
                (
                    rec.get("payload_base64", "")
                    # `{}` and `null` both mean "no metadata" (a repack rewrites
                    # one as the other); anything else is part of the value.
                    + json.dumps(rec.get("metadata") or {}, sort_keys=True)
                ).encode()
            ).hexdigest()
            latest[(rec["collection_id"], rec["node_id"])] = (
                digest,
                bool(flags[0] & _FLAG_REMOVED),
            )
    return latest


def record_latest(
    mtxdb: str, root: Path, pool: str, directory: str
) -> dict[tuple[str, str], str]:
    """`(collection, node) -> digest of its latest frame`, from the pack frames.

    Reads the packs themselves, not the index. Packs are ordered by their
    persisted `(creation_seq, pack address)` header fields and frames by offset,
    so a later frame for the same key wins, as it does when the pool is opened.
    Deleted collections are removed: their frames remain physical until a
    repack, but they are not logical records. The digest covers the payload and
    metadata, so a rewritten value differs from the original even though the key
    is the same. Frame removal markers are read from the frame flags; `packs
    dump` does not include that state, and a removed key is not a logical record.
    """
    latest: dict[tuple[str, str], tuple[str, bool]] = {}
    packs = sorted(
        (root / directory).glob("pack_*.pack"),
        key=_pack_order_key,
    )
    for pack in packs:
        latest.update(_pack_frames(mtxdb, root, pool, pack))
    live_latest = {
        key: digest for key, (digest, removed) in latest.items() if not removed
    }
    deleted = deleted_collections(root, directory)
    if deleted:
        live_latest = {
            key: digest
            for key, digest in live_latest.items()
            if key[0].lower() not in deleted
        }
    if packs and not latest and not deleted:
        sys.exit(
            f"{root}/{directory}: has pack files but the frame scan found no "
            "records; refusing to build a baseline from nothing"
        )
    return live_latest


def read_versions(path: Path) -> set[bytes]:
    """Collection ids already named by an existing index.versions (may be absent)."""
    if not path.exists():
        return set()
    data = path.read_bytes()
    if len(data) < 24 or data[:8] != MAGIC:
        return set()
    count = struct.unpack("<I", data[16:20])[0]
    expected_length = 20 + 24 * count + 4
    if len(data) != expected_length:
        return set()
    if zlib.crc32(data[:-4]) & 0xFFFFFFFF != struct.unpack("<I", data[-4:])[0]:
        return set()

    results = set()
    for i in range(count):
        _from = 20 + 24 * i
        _stop = 36 + 24 * i
        results.add(data[_from:_stop])
    return results


def write_versions(path: Path, ids: set[bytes], lsn: int) -> None:
    """Atomically write a conservative `index.versions` baseline."""
    body = (
        MAGIC
        + struct.pack("<Q", lsn)
        + struct.pack("<I", len(ids))
        + b"".join(cid + struct.pack("<Q", lsn) for cid in sorted(ids))
    )
    tmp = path.with_suffix(".tmp")
    tmp.write_bytes(body + struct.pack("<I", zlib.crc32(body) & 0xFFFFFFFF))
    tmp.replace(path)


def _parse_args() -> argparse.Namespace:
    """Parse the recovery command line."""
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n", maxsplit=1)[0])
    ap.add_argument("--broken", required=True, type=Path)
    ap.add_argument("--out", required=True, type=Path)
    ap.add_argument(
        "--also-ids",
        action="append",
        default=[],
        type=Path,
        help="another root whose collection ids to include (e.g. the rebuilt root)",
    )
    ap.add_argument("--mtxdb", default="mtxdb")
    ap.add_argument("--state-lsn", type=int, help="override (bounded by the WAL)")
    ap.add_argument("--events-lsn", type=int, help="override (bounded by the WAL)")
    ap.add_argument(
        "--active",
        type=Path,
        help="a frozen copy of the newer root in service; refuse if it differs",
    )
    return ap.parse_args()


def _resolve_lsns(
    base_lsn: int, marks: Mapping[str, int], args: argparse.Namespace
) -> dict[str, int]:
    """Apply and bounds-check the per-pool baseline LSN overrides."""
    lsns: dict[str, int] = {}
    for pool, override in (("state", args.state_lsn), ("events", args.events_lsn)):
        mark = marks.get(pool, 0)
        lsn = override if override is not None else mark
        if not mark <= lsn <= max(base_lsn - 1, mark):
            sys.exit(
                f"{pool}: LSN {lsn} is outside [{mark}, {base_lsn - 1}]. Below the "
                "mark the guard still refuses; above base_lsn - 1 replay would "
                "skip retained WAL groups."
            )
        lsns[pool] = lsn
    return lsns


def _compare_against_active(mtxdb: str, active_root: Path, recovered: Path) -> int:
    """Count logical records where `recovered` differs from the active root."""
    problems = 0
    for pool, directory in POOLS:
        if not ((recovered / directory).is_dir() or (active_root / directory).is_dir()):
            continue
        ours = record_latest(mtxdb, recovered, pool, directory)
        theirs = record_latest(mtxdb, active_root, pool, directory)
        new = len(theirs.keys() - ours.keys())
        gone = len(ours.keys() - theirs.keys())
        changed = sum(1 for k in ours.keys() & theirs.keys() if ours[k] != theirs[k])
        print(
            f"{pool}: active vs recovered -> new {new}, missing {gone}, "
            f"changed value {changed}"
        )
        problems += new + gone + changed
    return problems


def _check_active_wal(mtxdb: str, broken_root: Path, active_root: Path) -> int:
    """Refuse pending active WAL; return the broken root's retained WAL groups."""
    groups = wal_group_count(mtxdb, active_root)
    if groups:
        sys.exit(
            f"the active root's WAL still holds {groups} group(s) that a pack "
            "scan cannot see; this script does not merge them. Refusing."
        )
    broken_wal_groups = wal_group_count(mtxdb, broken_root)
    if not broken_wal_groups:
        # No retained WAL mutations to replay, so the physical packs are the
        # post-replay contents.
        if _compare_against_active(mtxdb, active_root, broken_root):
            sys.exit(
                "the active root differs from the broken one; this script does "
                "not merge. Refusing."
            )
    else:
        print(
            f"broken root retains {broken_wal_groups} WAL group(s); comparing "
            "after replaying the recovered copy"
        )
    return broken_wal_groups


def _write_baselines(
    args: argparse.Namespace,
    frames: Mapping[str, Mapping[tuple[str, str], str]],
    lsns: Mapping[str, int],
) -> None:
    """Write each existing pool's conservative baseline into the output copy."""
    out = args.out
    for pool, directory in POOLS:
        pool_dir = out / directory
        if not pool_dir.is_dir():
            continue
        path = pool_dir / "index.versions"
        # Enumerate from the physical pack frames; the index-based report is
        # only added to, never relied on: a collection missing from the baseline
        # would restart at version 0.
        ids = read_versions(path) | collection_ids(args.mtxdb, out, pool)
        ids |= {
            bytes.fromhex(collection[2:]) for collection, _node in frames.get(pool, {})
        }
        for other in args.also_ids:
            ids |= collection_ids(args.mtxdb, other, pool)
        write_versions(path, ids, lsns[pool])
        print(f"{pool}: {len(ids)} collections, baseline LSN {lsns[pool]}")


def _replay_and_compare(mtxdb: str, out: Path, active_root: Path) -> None:
    """Replay the retained WAL into the copy, then compare it with active."""
    result = subprocess.run(
        [mtxdb, "-d", str(out), "reclaim-wal"],
        capture_output=True,
        text=True,
        check=False,
    )
    if result.returncode != 0:
        sys.exit(
            f"failed to replay/checkpoint the recovered copy: "
            f"{result.stderr.strip() or result.stdout.strip()}"
        )
    if _compare_against_active(mtxdb, active_root, out):
        sys.exit(
            "the active root differs from the replayed recovery; this script "
            "does not merge. Refusing."
        )


def main() -> int:
    """Recover a copy of the broken root and write its version baselines."""
    args = _parse_args()

    broken_root = args.broken.resolve()
    output_path = args.out.resolve()
    if output_path == broken_root or broken_root in output_path.parents:
        sys.exit(f"refusing output destination inside broken root: {args.out}")
    if args.out.exists():
        sys.exit(f"refusing to overwrite {args.out}")

    base_lsn, marks = wal_header(args.mtxdb, args.broken)
    lsns = _resolve_lsns(base_lsn, marks, args)
    print(f"WAL base_lsn {base_lsn}; marks {marks}; using {lsns}")

    frames = {
        pool: record_latest(args.mtxdb, args.broken, pool, directory)
        for pool, directory in POOLS
        if (args.broken / directory).is_dir()
    }

    active_root = args.active
    broken_wal_groups = 0
    if active_root:
        broken_wal_groups = _check_active_wal(args.mtxdb, broken_root, active_root)

    shutil.copytree(args.broken, args.out, symlinks=False)
    _write_baselines(args, frames, lsns)

    if active_root and broken_wal_groups:
        # The baseline now lets the recovered copy open and replay its retained
        # WAL. Materialize that replay into the copy so the comparison sees the
        # same post-replay contents the server will.
        _replay_and_compare(args.mtxdb, output_path, active_root)

    print(f"wrote {args.out}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
