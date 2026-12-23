#!/usr/bin/env python3
"""Verify an mtxdb root the way Synapse uses it: open it WRITABLE and read event
bodies back. (A read-only open can look fine while a writable open returns
nothing -- that is exactly how the repacked root failed.)

Opening writable modifies the root (WAL, read_committed.gen, ...), so this
script opens a THROWAWAY COPY and deletes it afterwards.

Needs the sithnapse python (the synapse_rust extension), e.g.:
  cd /opt/sithnapse && SYNAPSE_MTXDB_WAL=1 bin/python -I verify_mtxdb.py ...
  or in the repo: uv run --no-sync python -I verify_mtxdb.py ...

Usage:
  verify_mtxdb.py ROOT IDS_FILE [--show-missing N]

IDS_FILE: one event id per line, e.g.
  psql sithnapse -Atc "select event_id from events" > ids.txt
"""

# The Synapse imports below are intentionally runtime imports: this script is
# run with the sithnapse interpreter and must copy the root before loading them.
# pylint: disable=import-outside-toplevel,import-error,no-name-in-module

import argparse
import shutil
import sys
import tempfile
from pathlib import Path


def _read_event_ids(path: Path) -> list[str]:
    """Read one event id per non-empty line."""
    return [line.strip() for line in path.read_text().splitlines() if line.strip()]


def _check_event_bodies(
    ids: list[str], show_missing: int
) -> tuple[int, int, list[str]]:
    """Return `(found, missing, missing samples)` from the mtxdb event FFI."""
    from synapse.synapse_rust.mtxdb_engine import event_json_get

    found_count = 0
    missing_count = 0
    missing_samples: list[str] = []
    batch_size = 1000
    for offset in range(0, len(ids), batch_size):
        _end = offset + batch_size
        batch = ids[offset:_end]
        for eid, record in event_json_get(batch):
            if record is None:
                missing_count += 1
                if len(missing_samples) < show_missing:
                    missing_samples.append(eid)
            else:
                found_count += 1
    return found_count, missing_count, missing_samples


def main() -> int:
    """Copy the root, open it writable, and verify its event bodies."""
    ap = argparse.ArgumentParser()
    ap.add_argument("root", type=Path)
    ap.add_argument("ids", type=Path)
    ap.add_argument("--show-missing", type=int, default=5)
    args = ap.parse_args()

    ids = _read_event_ids(args.ids)
    tmp = Path(tempfile.mkdtemp(prefix="mtxdb-verify-", dir=args.root.parent))
    copy = tmp / "root"
    try:
        shutil.copytree(args.root, copy, symlinks=False)
        from synapse.storage.databases.embedded_engine import get_embedded_engine

        get_embedded_engine("mtxdb").open_client(str(copy))
        print("writable open: OK")

        found_count, missing_count, missing_samples = _check_event_bodies(
            ids, args.show_missing
        )
        print(f"event bodies found: {found_count} / {len(ids)}")
        for eid in missing_samples:
            print("  missing:", eid)
        return 0 if not missing_count else 2
    except Exception as exc:  # noqa: BLE001  # pylint: disable=broad-exception-caught
        print("writable open FAILED:", str(exc)[:500])
        return 1
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


if __name__ == "__main__":
    sys.exit(main())
