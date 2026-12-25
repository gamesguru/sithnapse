#
# This file is licensed under the Affero General Public License (AGPL) version 3.
#
# Copyright (C) 2026 New Vector, Ltd
#
# This program is free software: you can redistribute it and/or modify
# it under the terms of the GNU Affero General Public License as
# published by the Free Software Foundation, either version 3 of the
# License, or (at your option) any later version.
#
# See the GNU Affero General Public License for more details:
# <https://www.gnu.org/licenses/agpl-3.0.html>.
#

"""Rebuild mtxdb CSR event adjacency (`prev` and `auth` edges) from event bodies.

`--source sql-edges` also compares the bodies with the old SQL `event_edges`.
Rejected events get auth edges only, as when Synapse persists them.

Run with every Synapse process stopped, after the embedded-store key rekey.
The event-JSON source requires the current unsalted event locator to be
readable. The tool validates the full source before changing any CSR room.
"""

import argparse
import json
import logging
from collections.abc import Mapping, Sequence
from typing import Any, TypedDict, cast

import yaml

from twisted.internet import defer, reactor as reactor_

from synapse.api.room_versions import (
    KNOWN_ROOM_VERSIONS,
    EventFormatVersions,
    RoomVersion,
    RoomVersions,
)
from synapse.config.homeserver import HomeServerConfig
from synapse.events import make_event_from_dict
from synapse.server import HomeServer
from synapse.storage import DataStore
from synapse.storage.database import LoggingTransaction, make_in_list_sql_clause
from synapse.storage.databases.main.embedded_common import Pool, sync_now
from synapse.storage.databases.main.embedded_event_auth_chains import (
    get_auth_event_ids_batch,
)
from synapse.storage.databases.main.embedded_event_edges import (
    EdgeRow,
    edge_row,
    get_event_edges_backward_batch,
    get_event_edges_forward_batch,
    purge_event_edges_room,
    put_event_edges_batch,
)
from synapse.storage.databases.main.embedded_event_json import get_event_json_batch
from synapse.storage.databases.main.embedded_event_status import (
    FORMAT_MARKER_EDGES_REBUILD_UNFINISHED,
    FORMAT_MARKER_KEY,
    FORMAT_MARKER_VALUE,
)
from synapse.storage.engines import PostgresEngine
from synapse.synapse_rust import mtxdb_engine
from synapse.types import ISynapseReactor

reactor = cast(ISynapseReactor, reactor_)
logger = logging.getLogger("synapse_mtxdb_edges_rebuild")


# An event as stored: `(internal_metadata, json, format_version)`.
EventRecord = tuple[str, str, int | None]


class RebuildStats(TypedDict):
    source: str
    rooms: int
    events_scanned: int
    events_needing_rebuild: int
    events_without_body: int
    rooms_not_rebuilt: int
    written: int
    mismatches_after_write: int


class RebuildHomeserver(HomeServer):
    DATASTORE_CLASS = DataStore
    # This offline tool must never run database schema migrations.
    DATABASE_SCHEMA_READ_ONLY = True

    def __init__(self, config: HomeServerConfig):
        super().__init__(
            hostname=config.server.server_name,
            config=config,
            reactor=reactor,
        )


def _table_exists(txn: LoggingTransaction, postgres: bool) -> bool:
    if postgres:
        txn.execute("SELECT to_regclass('edge_backend')")
    else:
        txn.execute(
            "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'edge_backend'"
        )
    row = txn.fetchone()
    # Postgres's to_regclass returns a NULL row for a missing relation, so a
    # present row alone is not enough.
    return row is not None and row[0] is not None


def _select_source(txn: LoggingTransaction, postgres: bool, requested: str) -> str:
    if requested != "auto":
        return requested
    if not _table_exists(txn, postgres):
        # The current schema delta retires this marker. Event JSON is the
        # authoritative fallback once the salted event records are rekeyed.
        return "event-json"
    txn.execute("SELECT backend FROM edge_backend WHERE lock = 'X'")
    row = txn.fetchone()
    backend = str(row[0]) if row else "sql"
    if backend == "sql":
        return "sql-edges"
    if backend == "mtxdb":
        return "event-json"
    raise RuntimeError(f"unrecognized edge_backend value: {backend!r}")


def _room_ids_txn(txn: LoggingTransaction, requested: Sequence[str]) -> list[str]:
    if requested:
        clause, args = make_in_list_sql_clause(
            # `room_id` is text on both supported engines.
            txn.database_engine,
            "room_id",
            requested,
        )
        txn.execute(f"SELECT room_id FROM rooms WHERE {clause} ORDER BY room_id", args)
    else:
        txn.execute("SELECT room_id FROM rooms ORDER BY room_id")
    return [str(row[0]) for row in txn.fetchall()]


def _event_ids_txn(
    txn: LoggingTransaction, room_id: str, after: str, limit: int
) -> dict[str, bool]:
    """The next events of the room, in order, and whether each was rejected."""
    txn.execute(
        "SELECT e.event_id, r.event_id IS NOT NULL FROM events e "
        "LEFT JOIN rejections r ON r.event_id = e.event_id "
        "WHERE e.room_id = ? AND e.event_id > ? "
        "ORDER BY e.event_id LIMIT ?",
        (room_id, after, limit),
    )
    return {str(event_id): bool(rejected) for event_id, rejected in txn.fetchall()}


def _room_version_id_txn(txn: LoggingTransaction, room_id: str) -> str | None:
    txn.execute("SELECT room_version FROM rooms WHERE room_id = ?", (room_id,))
    row = txn.fetchone()
    return row[0] if row else None


def _sql_edge_rows_txn(
    txn: LoggingTransaction, event_ids: Sequence[str]
) -> dict[str, list[str]]:
    if not event_ids:
        return {}
    clause, args = make_in_list_sql_clause(txn.database_engine, "event_id", event_ids)
    txn.execute(
        f"SELECT event_id, prev_event_id FROM event_edges WHERE {clause} "
        "ORDER BY event_id, prev_event_id",
        args,
    )
    result: dict[str, list[str]] = {}
    for event_id, prev_event_id in txn.fetchall():
        result.setdefault(str(event_id), []).append(str(prev_event_id))
    return result


def _sql_event_json_txn(
    txn: LoggingTransaction, event_ids: Sequence[str]
) -> dict[str, EventRecord]:
    if not event_ids:
        return {}
    clause, args = make_in_list_sql_clause(txn.database_engine, "event_id", event_ids)
    txn.execute(
        "SELECT event_id, internal_metadata, json, format_version "
        f"FROM event_json WHERE {clause}",
        args,
    )
    return {str(row[0]): (row[1], row[2], row[3]) for row in txn.fetchall()}


def _room_version(
    room_version_id: str | None, format_version: int | None
) -> RoomVersion:
    if room_version_id:
        room_version = KNOWN_ROOM_VERSIONS.get(room_version_id)
        if room_version is None:
            raise RuntimeError(f"unknown room version {room_version_id}")
        return room_version
    # Some rooms only have old out-of-band memberships and no recorded version. Any
    # version with the event's format reads its edges the same way.
    if format_version is None or format_version == EventFormatVersions.ROOM_V1_V2:
        return RoomVersions.V1
    if format_version == EventFormatVersions.ROOM_V3:
        return RoomVersions.V3
    if format_version == EventFormatVersions.ROOM_V4_PLUS:
        return RoomVersions.V5
    raise RuntimeError(f"no room version recorded for event format {format_version}")


def _row_from_record(
    event_id: str, room_version_id: str | None, record: EventRecord, rejected: bool
) -> EdgeRow | None:
    """The event's row, read from its body as Synapse itself reads it.

    That includes auth events the body leaves out: the create event in rooms whose
    ID is derived from it, and the calculated auth events of state DAG rooms.
    """
    internal_metadata, event_json, format_version = record
    try:
        event = make_event_from_dict(
            json.loads(event_json),
            _room_version(room_version_id, format_version),
            json.loads(internal_metadata),
        )
        return edge_row(event, rejected)
    except Exception as e:
        raise RuntimeError(f"cannot read the edges of event {event_id}: {e}") from e


async def _source_rows(
    store: Any,
    engine_name: str,
    source: str,
    room_id: str,
    events: Mapping[str, bool],
    allow_missing_bodies: bool,
) -> tuple[list[EdgeRow], int]:
    """The edges each event should have, and how many events have no readable body.
    Those are left out, or fail the run unless `allow_missing_bodies` is set."""
    event_ids = list(events)
    room_version_id = await store.db_pool.runInteraction(
        "mtxdb_edges_rebuild_room_version", _room_version_id_txn, room_id
    )
    records = get_event_json_batch(engine_name, event_ids)
    records.update(
        await store.db_pool.runInteraction(
            "mtxdb_edges_rebuild_sql_event_json",
            _sql_event_json_txn,
            [event_id for event_id in event_ids if event_id not in records],
        )
    )
    missing = [event_id for event_id in event_ids if event_id not in records]
    if missing:
        listed = ", ".join(missing[:10]) + (" ..." if len(missing) > 10 else "")
        if not allow_missing_bodies:
            raise RuntimeError(f"missing event bodies for {listed}")
        logger.warning(
            "skipping %d events without readable bodies in room %s: %s",
            len(missing),
            room_id,
            listed,
        )

    rows: list[EdgeRow] = []
    for event_id, rejected in events.items():
        record = records.get(event_id)
        if record is None:
            continue
        row = _row_from_record(event_id, room_version_id, record, rejected)
        if row is not None:
            rows.append(row)

    if source == "sql-edges":
        # A discrepant SQL source is reported, while the body remains
        # authoritative.
        sql_prevs = await store.db_pool.runInteraction(
            "mtxdb_edges_rebuild_sql_edges", _sql_edge_rows_txn, event_ids
        )
        for _, event_id, prev, _ in rows:
            sql_ids = sql_prevs.get(event_id)
            if prev is not None and sql_ids is not None and set(sql_ids) != set(prev):
                logger.warning(
                    "SQL event_edges disagree with event body for %s; using body",
                    event_id,
                )
    return rows, len(missing)


def _mismatches(
    engine_name: str, room_id: str, expected_rows: Sequence[EdgeRow]
) -> list[str]:
    """The events whose stored edges are not the expected ones."""
    event_ids = [row[1] for row in expected_rows]
    stored_prev = get_event_edges_backward_batch(event_ids)
    stored_auth = get_auth_event_ids_batch(engine_name, room_id, event_ids)
    result = []
    for _, event_id, prev, auth in expected_rows:
        actual_prev = stored_prev.get(event_id)
        if prev is None:
            # A rejected outlier that was later de-outliered does have `prev`
            # edges, so any that are stored are not an error.
            prev_matches = True
        else:
            prev_matches = actual_prev is not None and set(actual_prev) == set(prev)
        if not prev_matches or stored_auth.get(event_id) != set(auth):
            result.append(event_id)
    return result


def _get_marker() -> bytes | None:
    return mtxdb_engine.format_marker_get()


def _is_marked_complete() -> bool:
    return _get_marker() == FORMAT_MARKER_VALUE


def _write_marker(value: bytes | None) -> None:
    """Record, durably, the store-level format marker value."""
    if value == FORMAT_MARKER_VALUE:
        mtxdb_engine.format_marker_put()
    elif value is None:
        mtxdb_engine.batch_delete([FORMAT_MARKER_KEY])
        mtxdb_engine.sync()
    else:
        mtxdb_engine.batch_put([(FORMAT_MARKER_KEY, value)])
        mtxdb_engine.sync()


def _set_marker(completed: bool) -> None:
    """Write the target marker or the unfinished-rebuild marker."""
    _write_marker(
        FORMAT_MARKER_VALUE if completed else FORMAT_MARKER_EDGES_REBUILD_UNFINISHED
    )


async def rebuild(
    hs: HomeServer,
    source_arg: str,
    rooms: Sequence[str],
    batch_size: int,
    dry_run: bool,
    allow_missing_bodies: bool = False,
) -> RebuildStats:
    if batch_size < 1:
        raise ValueError("batch_size must be positive")
    if (
        not hs.config.database.embedded_db_engine
        or not hs.config.database.embedded_db_path
    ):
        raise ValueError("configure embedded_db.engine and embedded_db.path")

    store = hs.get_datastores().main
    engine_name = hs.config.database.embedded_db_engine
    postgres = isinstance(store.database_engine, PostgresEngine)
    source = await store.db_pool.runInteraction(
        "mtxdb_edges_rebuild_source",
        _select_source,
        postgres,
        source_arg,
    )
    room_ids = await store.db_pool.runInteraction(
        "mtxdb_edges_rebuild_rooms", _room_ids_txn, rooms
    )
    missing_rooms = set(rooms) - set(room_ids)
    if missing_rooms:
        raise ValueError("unknown room IDs: " + ", ".join(sorted(missing_rooms)))
    stats: RebuildStats = {
        "source": source,
        "rooms": 0,
        "events_scanned": 0,
        "events_needing_rebuild": 0,
        "events_without_body": 0,
        "rooms_not_rebuilt": 0,
        "written": 0,
        "mismatches_after_write": 0,
    }
    rooms_to_rebuild: list[str] = []

    # Preflight the entire source before the first destructive room reset.
    for room_id in room_ids:
        after = ""
        room_mismatch_count = 0
        room_skipped = 0
        while True:
            event_ids = await store.db_pool.runInteraction(
                "mtxdb_edges_rebuild_event_ids",
                _event_ids_txn,
                room_id,
                after,
                batch_size,
            )
            if not event_ids:
                break
            rows, skipped = await _source_rows(
                store,
                engine_name,
                source,
                room_id,
                event_ids,
                allow_missing_bodies,
            )
            stats["events_without_body"] += skipped
            room_skipped += skipped
            # An unreadable event has no expected value, so it is never a
            # mismatch: it cannot be compared, and must not look parentless.
            mismatch_count = len(_mismatches(engine_name, room_id, rows))
            stats["events_scanned"] += len(event_ids)
            room_mismatch_count += mismatch_count
            stats["events_needing_rebuild"] += mismatch_count
            after = list(event_ids)[-1]
        if room_mismatch_count and room_skipped:
            # Rebuilding resets the room, which would drop the existing
            # adjacency of the events whose bodies cannot be read.
            logger.error(
                "Not rebuilding room %s: %d event(s) have no readable body",
                room_id,
                room_skipped,
            )
            stats["rooms_not_rebuilt"] += 1
        elif room_mismatch_count:
            rooms_to_rebuild.append(room_id)
        stats["rooms"] += 1

    if dry_run:
        return stats

    marker_at_start = _get_marker()
    if marker_at_start not in (
        None,
        FORMAT_MARKER_VALUE,
        FORMAT_MARKER_EDGES_REBUILD_UNFINISHED,
    ):
        raise RuntimeError(
            f"unrecognized format marker {marker_at_start!r}; convert the store "
            "with `mtxdb migrate-synapse` before rebuilding edges"
        )

    # Synapse must not start if we are interrupted after resetting a room. A
    # store which already had the target marker gets the unfinished-rebuild
    # marker before the first reset. An unmarked store stays unmarked: this tool
    # only repairs CSR adjacency and cannot confirm the event-record format.
    started_with_target_marker = marker_at_start == FORMAT_MARKER_VALUE
    started_with_unfinished_rebuild_marker = (
        marker_at_start == FORMAT_MARKER_EDGES_REBUILD_UNFINISHED
    )
    if rooms_to_rebuild and started_with_target_marker:
        _set_marker(False)

    for room_id in rooms_to_rebuild:
        # A room is rebuilt as a unit because CSR rows are add-only. Source
        # validation completed for every room before this destructive reset.
        purge_event_edges_room(room_id)
        after = ""
        while True:
            event_ids = await store.db_pool.runInteraction(
                "mtxdb_edges_rebuild_event_ids",
                _event_ids_txn,
                room_id,
                after,
                batch_size,
            )
            if not event_ids:
                break
            rows, _ = await _source_rows(
                store,
                engine_name,
                source,
                room_id,
                event_ids,
                allow_missing_bodies,
            )
            put_event_edges_batch(rows)
            stats["written"] += len(rows)
            after = list(event_ids)[-1]
        sync_now(pools=[Pool.EVENT_DAG, Pool.STATE])
        after = ""
        while True:
            event_ids = await store.db_pool.runInteraction(
                "mtxdb_edges_rebuild_verify_ids",
                _event_ids_txn,
                room_id,
                after,
                batch_size,
            )
            if not event_ids:
                break
            expected_rows, _ = await _source_rows(
                store,
                engine_name,
                source,
                room_id,
                event_ids,
                allow_missing_bodies,
            )
            mismatches = _mismatches(engine_name, room_id, expected_rows)
            if mismatches:
                stats["mismatches_after_write"] += len(mismatches)
                raise RuntimeError(
                    f"CSR verification failed for room {room_id}; first mismatches: "
                    + ", ".join(mismatches[:10])
                )
            expected_children: dict[str, set[str]] = {}
            for _, event_id, prev_ids, _ in expected_rows:
                for prev_id in prev_ids or ():
                    expected_children.setdefault(prev_id, set()).add(event_id)
            actual_children = get_event_edges_forward_batch(list(expected_children))
            reverse_mismatches = [
                parent_id
                for parent_id, children in expected_children.items()
                if not children.issubset(set(actual_children.get(parent_id) or []))
            ]
            if reverse_mismatches:
                stats["mismatches_after_write"] += len(reverse_mismatches)
                raise RuntimeError(
                    f"CSR reverse verification failed for room {room_id}; first parents: "
                    + ", ".join(reverse_mismatches[:10])
                )
            after = list(event_ids)[-1]
        logger.info("rebuilt CSR adjacency for room %s", room_id)

    checked_everything = (
        not rooms
        and stats["events_without_body"] == 0
        and stats["rooms_not_rebuilt"] == 0
    )
    # Repairing some of the rooms can't complete the store, but nor does it make a
    # complete one incomplete. Only a store which was already marked unfinished
    # (or had the target marker) can be marked complete again; never mark an
    # unmarked store as converted.
    if checked_everything and (
        started_with_target_marker or started_with_unfinished_rebuild_marker
    ):
        _set_marker(True)
    elif started_with_target_marker:
        _set_marker(True)

    return stats


async def rebuild_edges(
    hs: HomeServer,
    *,
    rooms: Sequence[str] = (),
    batch_size: int = 500,
    dry_run: bool = False,
    allow_missing_bodies: bool = False,
) -> RebuildStats:
    """Convenience entry point for tests and offline callers."""
    return await rebuild(hs, "auto", rooms, batch_size, dry_run, allow_missing_bodies)


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Rebuild mtxdb CSR event adjacency offline; stop all Synapse processes first."
    )
    parser.add_argument("--config", type=argparse.FileType("r"), required=True)
    parser.add_argument(
        "--source",
        choices=["auto", "sql-edges", "event-json"],
        default="auto",
        help="auto uses edge_backend when present, otherwise event JSON (after rekey)",
    )
    parser.add_argument("--rooms", nargs="*", default=[])
    parser.add_argument("--batch-size", type=int, default=500)
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument(
        "--allow-missing-bodies",
        action="store_true",
        help="explicitly permit incomplete event-json rebuilds (logs each affected page)",
    )
    parser.add_argument(
        "--rekey-complete",
        action="store_true",
        help="confirm the embedded store has already been rekeyed to unsalted IDs",
    )
    parser.add_argument(
        "--upgrade-schema",
        action="store_true",
        help="apply pending schema deltas first, as the new build would at its "
        "first start. Needed on a store whose deltas are not applied yet (a "
        "pre-migration prod snapshot). Delta 97/09 drops `edge_backend`, so "
        "this requires an explicit --source.",
    )
    parser.add_argument("-v", action="store_true")
    args = parser.parse_args()
    if args.upgrade_schema and args.source == "auto":
        parser.error(
            "--upgrade-schema drops the edge_backend marker that --source auto "
            "reads; read its value first and pass --source event-json or sql-edges"
        )
    logging.basicConfig(
        level=logging.DEBUG if args.v else logging.INFO,
        format="%(asctime)s - %(name)s - %(lineno)d - %(levelname)s - %(message)s",
    )

    config = HomeServerConfig()
    config.parse_config_dict(yaml.safe_load(args.config), "", "")
    if not args.rekey_complete:
        parser.error("run only after the embedded-store rekey; pass --rekey-complete")
    hs = RebuildHomeserver(config)
    if args.upgrade_schema:
        hs.DATABASE_SCHEMA_READ_ONLY = False
    hs.setup()
    hs.get_storage_controllers()
    exit_code = 0

    async def run() -> None:
        nonlocal exit_code
        try:
            result = await rebuild(
                hs,
                args.source,
                args.rooms,
                args.batch_size,
                args.dry_run,
                args.allow_missing_bodies,
            )
            print(json.dumps(result, indent=2, sort_keys=True))
            if result["rooms_not_rebuilt"]:
                # Some rooms were left as they were; the run is not complete.
                exit_code = 1
        except Exception:
            logger.exception("CSR edge rebuild failed")
            exit_code = 1
        finally:
            reactor.stop()

    hs.get_clock().call_when_running(lambda: defer.ensureDeferred(run()))
    reactor.run()
    if exit_code:
        raise SystemExit(exit_code)


if __name__ == "__main__":
    main()
