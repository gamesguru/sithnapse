#!/usr/bin/env python3
"""Recompute the state and the auth verdict of stored events, and report where what
is stored is wrong. It has no way to change anything and contacts no servers.

    .venv/bin/python scripts-dev/gg/dry_run_state_repair.py STORE DUMP REPORT

STORE is a private copy of a store `mtxdb migrate-synapse` wrote, DUMP the plain-text
`pg_dump` of the same moment, and REPORT the TSV to write, which must not exist. How it
works, and what the columns mean, is described in `synapse/_scripts/event_states.py`.
"""

import argparse
import logging
import os
import re
import sys
from collections import Counter, defaultdict
from pathlib import Path
from typing import TextIO, cast

from synapse._scripts.event_states import (
    EventRow,
    ResolverErrors,
    Room,
    load_rooms,
    verdict_uses_descendant,
)
from synapse.synapse_rust import mtxdb_engine

_TABLES = (
    "events|rooms|current_state_events|event_forward_extremities|partial_state_rooms"
)
_COPY = re.compile(rf"COPY public\.({_TABLES}) \((.*)\) FROM stdin;")
_ESCAPE = re.compile(r"\\(.)")
_ESCAPED = {"t": "\t", "n": "\n", "r": "\r", "b": "\b", "f": "\f", "v": "\v"}


def read_dump(dump: Path) -> dict[str, list[dict[str, str | None]]]:
    """The rows of `_TABLES`."""
    tables: dict[str, list[dict[str, str | None]]] = defaultdict(list)
    rows: list[dict[str, str | None]] | None = None
    columns: list[str] = []
    with dump.open(encoding="utf-8", errors="replace", newline="\n") as lines:
        for line in lines:
            if rows is None:
                if (match := _COPY.match(line)) is not None:
                    rows = tables[match[1]]
                    columns = [name.strip(' "') for name in match[2].split(",")]
            elif line == "\\.\n":
                rows = None
            else:
                values = (
                    None
                    if value == "\\N"
                    else _ESCAPE.sub(lambda m: _ESCAPED.get(m[1], m[1]), value)
                    for value in line.rstrip("\n").split("\t")
                )
                rows.append(dict(zip(columns, values)))
    return tables


def load(store: Path, dump: Path) -> tuple[list[Room], dict[str, set[str]]]:
    tables = read_dump(dump)
    versions = {row["room_id"]: row["room_version"] for row in tables["rooms"]}
    partial = {
        cast(str, row["room_id"]) for row in tables.get("partial_state_rooms", ())
    }
    events = [row for row in tables["events"] if row["room_id"] not in partial]
    if len(events) != len(tables["events"]):
        print(
            f"left out: {len(tables['events']) - len(events)} events in partial-state rooms"
        )
    # A store with a write-ahead log does not open without this.
    os.environ["SYNAPSE_MTXDB_WAL"] = "1"
    mtxdb_engine.open_client_read_only(str(store))
    rooms, unsupported = load_rooms(
        [
            EventRow(
                event_id=cast(str, row["event_id"]),
                room_id=cast(str, row["room_id"]),
                room_version=versions.get(row["room_id"]),
                stream_ordering=int(cast(str, row["stream_ordering"])),
                received_ts=int(row["received_ts"] or 0),
                outlier=row["outlier"] == "t",
                rejection_reason=row["rejection_reason"],
            )
            for row in events
        ]
    )
    for version, count in unsupported.items():
        print(f"left out: {count} events in rooms of version {version}")
    special: dict[str, set[str]] = {
        name: {cast(str, row["event_id"]) for row in tables[table]}
        for name, table in (
            ("latest event", "event_forward_extremities"),
            ("in current state", "current_state_events"),
        )
    }
    return rooms, special


def _write_row(out: TextIO, *values: object) -> None:
    """Write one line. Events come from other servers, so any text can have tabs,
    line breaks or backslashes in it: these are written as in a Postgres dump."""
    print(
        *(
            str(value)
            .replace("\\", "\\\\")
            .replace("\t", "\\t")
            .replace("\n", "\\n")
            .replace("\r", "\\r")
            for value in values
        ),
        sep="\t",
        file=out,
    )


def report(rooms: list[Room], special: dict[str, set[str]], path: Path) -> None:
    columns = (
        "event_id room type state_event source stored_verdict evidence"
        " judged_on_later_membership basis blocker note support origin"
        " result_verdict result_reason state_added state_removed state_changed"
        " proposal part_of"
    ).split()
    totals: Counter[tuple[str, ...]] = Counter()
    control: Counter[tuple[str, ...]] = Counter()
    unsaved: Counter[str] = Counter()
    later_total = 0
    with path.open("x", encoding="utf-8", newline="\n") as out:
        print(*columns, sep="\t", file=out)
        for room in rooms:
            for event_id, result in room.results.items():
                stored = room.stored[event_id]
                complete = result.basis == "complete"
                gap = room.gaps[event_id]
                if complete and gap:
                    raise RuntimeError(f"{event_id}: complete, but {gap} is missing")
                # Name what is missing, rather than the stored event which leads to it.
                blocker = result.blocker
                if not blocker or blocker in room.stored:
                    blocker = gap or blocker
                note = result.note or ("" if complete else "gap further back")
                if stored.state is None or result.state is None:
                    # Nothing is stored to compare with.
                    outcome = "rebuilt" if complete else "incomplete"
                    unsaved[outcome] += 1
                    _write_row(
                        out,
                        event_id,
                        room.room_id,
                        stored.event.type,
                        "yes" if stored.event.is_state() else "no",
                        "live" if stored.live else "backfilled",
                        "rejected" if stored.rejected else "accepted",
                        "no saved state",
                        "no",
                        "complete" if complete else "incomplete",
                        blocker,
                        note,
                        *("",) * 7,
                        "",
                        ", ".join(
                            name for name, ids in special.items() if event_id in ids
                        ),
                    )
                    continue
                verdict = "rejected" if stored.rejected else "accepted"
                later = verdict_uses_descendant(room, event_id)
                later_total += later
                if later and not result.evidence.startswith("proven"):
                    raise RuntimeError(f"{event_id}: a later membership is no proof?")
                changed = [
                    name
                    for name, differs in (
                        ("state", result.state != stored.state),
                        ("verdict", result.rejected != stored.rejected),
                    )
                    if differs
                ]
                proposal = ""
                if complete and result.support in ("proven", "inherited"):
                    proposal = " and ".join(changed)
                if not complete:
                    outcome = "incomplete"
                elif proposal:
                    outcome = f"{result.support}, would change {proposal}"
                else:
                    outcome = result.support or "same"
                totals[verdict, result.evidence, outcome] += 1
                if result.evidence == "none" and not result.support and not result.note:
                    merge = "several parents" if len(stored.parents) > 1 else "one"
                    history = "complete" if complete else "older gap"
                    control[history, merge] += 1
                if (
                    not stored.rejected
                    and result.evidence == "none"
                    and not (complete and result.support)
                    and not result.note
                ):
                    continue
                shown: tuple[object, ...] = ("",) * 7
                if complete:
                    shown = (
                        result.support,
                        result.origin,
                        "rejected" if result.rejected else "accepted",
                        " ".join(result.reason.split()),
                        *room.states.difference(stored.state, result.state),
                    )
                _write_row(
                    out,
                    event_id,
                    room.room_id,
                    stored.event.type,
                    "yes" if stored.event.is_state() else "no",
                    "live" if stored.live else "backfilled",
                    verdict,
                    result.evidence,
                    "yes" if later else "no",
                    "complete" if complete else "incomplete",
                    blocker,
                    note,
                    *shown,
                    proposal,
                    ", ".join(name for name, ids in special.items() if event_id in ids),
                )
    print("Stored verdict / evidence about the stored state / result")
    for names, count in sorted(totals.items()):
        print(f"{count:7}  {' / '.join(names)}")
    print(f"{later_total:7}  rejected ones judged on a membership from after the event")
    print("\nEvents without a saved state")
    for name, count in sorted(unsaved.items()):
        print(f"{count:7}  {name}")
    print("\nControl: unsuspected events where recomputing gives what is stored")
    for names, count in sorted(control.items()):
        print(f"{count:7}  {' / '.join(names)}")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("store", type=Path)
    parser.add_argument("dump", type=Path)
    parser.add_argument("report", type=Path)
    args = parser.parse_args()
    if args.report.exists():
        sys.exit(f"{args.report} already exists")
    logging.getLogger("synapse.state.v2").addHandler(ResolverErrors(logging.ERROR))
    rooms, special = load(args.store, args.dump)
    for room in rooms:
        room.recompute_all()
    report(rooms, special, args.report)


if __name__ == "__main__":
    main()
