#!/usr/bin/env python3
"""Dump Synapse's `event_to_state_groups` mapping for the run-backed store.

This follows the de-salt migration pair in `scripts-dev/mtxdb/`:

* the file is tagged JSONL, `header` first, `end` last;
* every record carries **both** the old (salted, `4db1a920f`) key hash and the
  new (namespace-free) key hash, so the old -> new mapping is explicit;
* the `end` line carries two hashes: `source_sha256` over the SQL rows as read
  (the "to" direction) and `target_sha256` over the emitted logical keys (the
  "fro" direction). `verify` recomputes both from the file.

This script only reads PostgreSQL. It never writes SQL rows and never opens the
mtxdb store. Phase 2 (writing `RunStore` files) must run with the new binary,
because only the engine can assign an LSN consistent with the shared WAL.

Usage
-----
    # 4db1a920f is salted: pass the namespace from homeserver.yaml.
    python3 scripts-dev/migrate_event_to_state_group.py export \
        --dsn "postgresql://synapse@localhost/synapse" \
        --namespace "sith.nutra.tk" \
        --out /var/backups/state-group-2026-11-28.jsonl

    python3 scripts-dev/migrate_event_to_state_group.py verify \
        --input /var/backups/state-group-2026-11-28.jsonl \
        --namespace "sith.nutra.tk" \
        --dsn "postgresql://synapse@localhost/synapse"

Run with the service stopped (or at least no event writes): the mapping and
refcount scans are separate statements.

Record types
------------
    {"type":"header","format":"sithnapse-state-group-dump/v1", ...}
    {"type":"event_to_state_group","event_id":...,"state_group":N,
     "old_key":"<32 hex>","new_key":"<32 hex>"}
    {"type":"state_group_refcount","state_group":N,"count":N,
     "old_key":"<32 hex>","new_key":"<32 hex>"}
    {"type":"end","counts":{...},"source_sha256":"...","target_sha256":"..."}
"""

from __future__ import annotations

import argparse
import contextlib
import gzip
import hashlib
import json
import os
import subprocess
import sys
import tempfile
from pathlib import Path
from typing import Any, BinaryIO, Iterator, cast

# Reuse the exact key derivations the de-salt pair uses.
sys.path.insert(0, str(Path(__file__).resolve().parent / "mtxdb"))
from _desalt import (  # noqa: E402
    new_event_to_state_group_key,
    new_state_group_refcount_key,
    old_event_to_state_group_key,
    old_state_group_refcount_key,
)

FORMAT = "sithnapse-state-group-dump/v1"
MAPPING = "event_to_state_group"
REFCOUNT = "state_group_refcount"

_COPY_MAPPINGS = (
    "COPY (SELECT event_id, state_group FROM event_to_state_groups "
    "ORDER BY event_id) TO STDOUT WITH (FORMAT csv)"
)
_COPY_REFCOUNTS = (
    "COPY (SELECT state_group, count(*) FROM event_to_state_groups "
    "GROUP BY state_group ORDER BY state_group) TO STDOUT WITH (FORMAT csv)"
)
_COUNT = "SELECT count(*), count(DISTINCT state_group) FROM event_to_state_groups"


def _psql(args: argparse.Namespace) -> list[str]:
    command = [args.psql]
    if args.dsn:
        command += ["-d", args.dsn]
    command += ["-X", "-q", "-v", "ON_ERROR_STOP=1"]
    return command


def _stream_copy(args: argparse.Namespace, sql: str) -> Iterator[str]:
    process = subprocess.Popen(
        _psql(args) + ["-c", sql],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    assert process.stdout is not None
    completed = False
    try:
        for line in process.stdout:
            yield line.decode("utf-8")
        completed = True
    finally:
        if not completed and process.poll() is None:
            process.kill()
        stderr = process.stderr.read() if process.stderr is not None else b""
        code = process.wait()
    if code != 0:
        raise SystemExit(
            f"psql failed ({code}): {stderr.decode('utf-8', 'replace').strip()}"
        )


def _csv_rows(lines: Iterator[str]) -> Iterator[list[str]]:
    import csv

    return csv.reader(lines)


def _count(args: argparse.Namespace) -> tuple[int, int]:
    process = subprocess.run(
        _psql(args) + ["-A", "-t", "-F", "\t", "-c", _COUNT],
        check=False,
        capture_output=True,
        text=True,
    )
    if process.returncode != 0:
        raise SystemExit(f"psql failed: {process.stderr.strip()}")
    fields = process.stdout.strip().split("\t")
    if len(fields) != 2:
        raise SystemExit(f"unexpected count output: {process.stdout!r}")
    return int(fields[0]), int(fields[1])


def _key_hashes(args: argparse.Namespace, event_id: str) -> tuple[str, str]:
    """The old (salted) and new (namespace-free) 16-byte key hashes."""
    old = (
        old_event_to_state_group_key(args.namespace, event_id)
        if args.namespace
        else b"event_to_state_group:" + event_id.encode("utf-8")
    )
    new = new_event_to_state_group_key(event_id)
    return (
        hashlib.sha256(old).hexdigest()[:32],
        hashlib.sha256(new).hexdigest()[:32],
    )


def _refcount_key_hashes(args: argparse.Namespace, state_group: int) -> tuple[str, str]:
    old = (
        old_state_group_refcount_key(args.namespace, state_group)
        if args.namespace
        else b"state_group_refcount:" + state_group.to_bytes(8, "big", signed=True)
    )
    new = new_state_group_refcount_key(state_group)
    return (
        hashlib.sha256(old).hexdigest()[:32],
        hashlib.sha256(new).hexdigest()[:32],
    )


@contextlib.contextmanager
def _open_output(path: Path) -> Iterator[BinaryIO]:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, temporary = tempfile.mkstemp(prefix=f".{path.name}.", dir=path.parent)
    raw = os.fdopen(fd, "wb")
    try:
        if path.suffix == ".gz":
            with gzip.GzipFile(fileobj=raw, mode="wb", compresslevel=6) as gz:
                # typeshed models GzipFile as io.BufferedIOBase, which mypy
                # does not accept as typing.BinaryIO even though the bytes
                # read/write API is identical.
                yield cast(BinaryIO, gz)
        else:
            yield raw
        raw.flush()
        os.fsync(raw.fileno())
        raw.close()
        os.replace(temporary, path)
    except BaseException:
        raw.close()
        with contextlib.suppress(FileNotFoundError):
            os.unlink(temporary)
        raise


@contextlib.contextmanager
def _open_input(path: Path) -> Iterator[BinaryIO]:
    if path.suffix == ".gz":
        with gzip.open(path, "rb") as fh:
            yield cast(BinaryIO, fh)
    else:
        with open(path, "rb") as fh:
            yield fh


def export(args: argparse.Namespace) -> int:
    rows, groups = _count(args)
    print(f"source: {rows:,} mappings, {groups:,} distinct state groups")
    if args.dry_run:
        return 0

    source_digest = hashlib.sha256()
    target_digest = hashlib.sha256()
    counts = {MAPPING: 0, REFCOUNT: 0}
    out_path = Path(args.out)

    with _open_output(out_path) as out:

        def emit(row: dict[str, Any]) -> None:
            out.write((json.dumps(row, ensure_ascii=False) + "\n").encode("utf-8"))
            if row["type"] in counts:
                counts[row["type"]] += 1

        emit(
            {
                "type": "header",
                "format": FORMAT,
                "old_key": (
                    "sha256(event_to_state_group:<namespace>:<event_id>)[..16]"
                    if args.namespace
                    else "sha256(event_to_state_group:<event_id>)[..16]"
                ),
                "new_key": "sha256(event_to_state_group:<event_id>)[..16]",
                "namespace": args.namespace,
                "table": "event_to_state_groups",
            }
        )

        for row in _csv_rows(_stream_copy(args, _COPY_MAPPINGS)):
            if len(row) != 2:
                raise SystemExit(f"unexpected row: {row!r}")
            event_id, state_group_text = row
            state_group = int(state_group_text)
            old_key, new_key = _key_hashes(args, event_id)
            source_digest.update(f"{event_id}\t{state_group}\n".encode("utf-8"))
            target_digest.update(
                f"{old_key}\t{new_key}\t{state_group}\n".encode("ascii")
            )
            emit(
                {
                    "type": MAPPING,
                    "event_id": event_id,
                    "state_group": state_group,
                    "old_key": old_key,
                    "new_key": new_key,
                }
            )

        for row in _csv_rows(_stream_copy(args, _COPY_REFCOUNTS)):
            if len(row) != 2:
                raise SystemExit(f"unexpected refcount row: {row!r}")
            state_group = int(row[0])
            count = int(row[1])
            if count <= 0:
                raise SystemExit(f"invalid refcount for {state_group}: {count}")
            old_key, new_key = _refcount_key_hashes(args, state_group)
            source_digest.update(f"refcount\t{state_group}\t{count}\n".encode("ascii"))
            target_digest.update(
                f"{old_key}\t{new_key}\t{state_group}\t{count}\n".encode("ascii")
            )
            emit(
                {
                    "type": REFCOUNT,
                    "state_group": state_group,
                    "count": count,
                    "old_key": old_key,
                    "new_key": new_key,
                }
            )

        if counts[MAPPING] != rows:
            raise SystemExit(
                f"row count changed during export: counted {rows:,}, wrote {counts[MAPPING]:,}"
            )
        if counts[REFCOUNT] != groups:
            raise SystemExit(
                "group count changed during export: "
                f"counted {groups:,}, wrote {counts[REFCOUNT]:,}"
            )
        emit(
            {
                "type": "end",
                "counts": counts,
                "source_sha256": source_digest.hexdigest(),
                "target_sha256": target_digest.hexdigest(),
            }
        )

    print(f"wrote {out_path}")
    print(f"  mappings: {counts[MAPPING]:,}  to(source) {source_digest.hexdigest()}")
    print(f"  groups:   {counts[REFCOUNT]:,}  fro(target) {target_digest.hexdigest()}")
    return 0


def _rows(fh: BinaryIO) -> Iterator[dict[str, Any]]:
    for raw in fh:
        line = raw.decode("utf-8").rstrip("\n")
        if line:
            yield json.loads(line)


def verify(args: argparse.Namespace) -> int:
    path = Path(args.input)
    explicit_namespace = args.namespace
    source_digest = hashlib.sha256()
    target_digest = hashlib.sha256()
    counts = {MAPPING: 0, REFCOUNT: 0}
    header: dict[str, Any] | None = None
    end: dict[str, Any] | None = None
    previous_event: str | None = None
    mapping_refcounts: dict[int, int] = {}
    seen_refcounts: set[int] = set()
    seen_header = False
    seen_end = False

    with _open_input(path) as fh:
        for row in _rows(fh):
            kind = row.get("type")
            if kind == "header":
                if seen_header or counts[MAPPING] or counts[REFCOUNT] or seen_end:
                    raise SystemExit(
                        f"{path}: header must be the first and only header"
                    )
                seen_header = True
                header = row
                recorded_namespace = header.get("namespace")
                if explicit_namespace is None:
                    args.namespace = recorded_namespace
                elif recorded_namespace != explicit_namespace:
                    raise SystemExit(
                        f"{path}: namespace {recorded_namespace!r} does not match "
                        f"--namespace {explicit_namespace!r}"
                    )
                continue
            if kind == "end":
                if not seen_header or seen_end:
                    raise SystemExit(f"{path}: end must be the single terminal record")
                seen_end = True
                end = row
                continue
            if seen_end or not seen_header:
                raise SystemExit(f"{path}: records must follow header and precede end")
            if kind == MAPPING:
                event_id = row["event_id"]
                if previous_event is not None and event_id <= previous_event:
                    raise SystemExit(f"{path}: mappings are not strictly ordered")
                previous_event = event_id
                state_group = int(row["state_group"])
                mapping_refcounts[state_group] = (
                    mapping_refcounts.get(state_group, 0) + 1
                )
                old_key, new_key = _key_hashes(args, event_id)
                if row.get("old_key") != old_key or row.get("new_key") != new_key:
                    raise SystemExit(f"{path}: key hash mismatch for {event_id}")
                source_digest.update(f"{event_id}\t{state_group}\n".encode("utf-8"))
                target_digest.update(
                    f"{old_key}\t{new_key}\t{state_group}\n".encode("ascii")
                )
                counts[MAPPING] += 1
            elif kind == REFCOUNT:
                state_group = int(row["state_group"])
                count = int(row["count"])
                if state_group in seen_refcounts:
                    raise SystemExit(f"{path}: duplicate refcount for {state_group}")
                seen_refcounts.add(state_group)
                if count <= 0 or mapping_refcounts.get(state_group, 0) != count:
                    raise SystemExit(f"{path}: invalid refcount for {state_group}")
                old_key, new_key = _refcount_key_hashes(args, state_group)
                if row.get("old_key") != old_key or row.get("new_key") != new_key:
                    raise SystemExit(f"{path}: refcount key mismatch for {state_group}")
                source_digest.update(
                    f"refcount\t{state_group}\t{count}\n".encode("ascii")
                )
                target_digest.update(
                    f"{old_key}\t{new_key}\t{state_group}\t{count}\n".encode("ascii")
                )
                counts[REFCOUNT] += 1
            else:
                raise SystemExit(f"{path}: unknown record type {kind!r}")

    if header is None or end is None:
        raise SystemExit(f"{path}: missing header or end (truncated dump)")
    if args.namespace is None:
        args.namespace = header.get("namespace")
    if header.get("format") != FORMAT:
        raise SystemExit(f"{path}: unknown format {header.get('format')!r}")
    if counts != end.get("counts"):
        raise SystemExit(
            f"{path}: counts differ (file {counts}, end {end.get('counts')})"
        )
    if source_digest.hexdigest() != end.get("source_sha256"):
        raise SystemExit(f"{path}: source (to) hash mismatch")
    if seen_refcounts != set(mapping_refcounts):
        raise SystemExit(f"{path}: refcount groups do not match mapping groups")
    if target_digest.hexdigest() != end.get("target_sha256"):
        raise SystemExit(f"{path}: target (fro) hash mismatch")

    if args.dsn:
        database_digest = hashlib.sha256()
        for database_event_id, database_state_group in _csv_rows(
            _stream_copy(args, _COPY_MAPPINGS)
        ):
            database_digest.update(
                f"{database_event_id}\t{int(database_state_group)}\n".encode("utf-8")
            )
        for database_state_group, database_refcount in _csv_rows(
            _stream_copy(args, _COPY_REFCOUNTS)
        ):
            database_digest.update(
                f"refcount\t{int(database_state_group)}\t"
                f"{int(database_refcount)}\n".encode("ascii")
            )
        if database_digest.hexdigest() != end.get("source_sha256"):
            raise SystemExit("database mapping digest differs from dump")
        rows, groups = _count(args)
        if rows != counts[MAPPING] or groups != counts[REFCOUNT]:
            raise SystemExit(
                "database changed since dump: "
                f"rows {rows:,} (dump {counts[MAPPING]:,}), "
                f"groups {groups:,} (dump {counts[REFCOUNT]:,})"
            )
        print("database counts match")
    print(
        f"ok: {counts[MAPPING]:,} mappings, {counts[REFCOUNT]:,} groups"
        f" | to {end['source_sha256']} | fro {end['target_sha256']}"
    )
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)

    common = argparse.ArgumentParser(add_help=False)
    common.add_argument("--psql", default=os.environ.get("PSQL", "psql"))
    common.add_argument("--dsn", default=os.environ.get("DATABASE_DSN"))
    common.add_argument(
        "--namespace",
        default=None,
        help="old embedded_db.namespace (4db1a920f is salted). Omit for a "
        "de-salted store; the old key is then the namespace-free key.",
    )

    p_export = sub.add_parser("export", parents=[common], help="read-only dump")
    p_export.add_argument("--out", required=True)
    p_export.add_argument("--dry-run", action="store_true")

    p_verify = sub.add_parser(
        "verify", parents=[common], help="check the dump's keys and to/fro hashes"
    )
    p_verify.add_argument("--input", required=True)

    args = parser.parse_args()
    return export(args) if args.command == "export" else verify(args)


if __name__ == "__main__":
    sys.exit(main())
