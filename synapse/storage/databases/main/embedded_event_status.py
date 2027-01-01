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

"""Per-event status flags stored inline in each event record.

Outlier, rejected and soft-failed bits, and the redaction which redacted the
event, live in the event record's metadata TLV, alongside its application metadata and body. The single State-pool
locator remains room-only.
"""

import time
from typing import TYPE_CHECKING, Any, Collection, Mapping, NamedTuple

from synapse.storage.databases.main.embedded_common import (
    ffi_timing,
    mirror_timing,
    retry_on_contention,
)

if TYPE_CHECKING:
    from synapse.server import HomeServer
    from synapse.synapse_rust.mtxdb_engine import MtxdbTransaction


_BACKFILL_LOCK = "X"


FORMAT_MARKER_KEY = b"mtxdb:format"
FORMAT_MARKER_VALUE = b"blake3-event-record-v2"
# Written by the offline edge rebuild only over a store whose format marker
# already said the store was converted. A crash or interruption before CSR
# verification leaves this value, so startup still refuses even though the
# target marker is gone. Re-running the rebuild restores the target marker.
FORMAT_MARKER_EDGES_REBUILD_UNFINISHED = (
    b"blake3-event-record-v2:edges-rebuild-unfinished"
)


class EventFormatMigrationRequiredError(Exception):
    """Startup found a non-empty store without the target format marker."""


# Historical name retained for callers that imported it during the old
# EventDag status-locator rollout.
EventStatusBackfillIncompleteError = EventFormatMigrationRequiredError


class EventStatus(NamedTuple):
    outlier: bool
    rejected: bool
    soft_failed: bool


def get_event_statuses(event_ids: list[str]) -> dict[str, EventStatus]:
    """Return inline status flags for IDs; missing records are omitted."""
    if not event_ids:
        return {}
    from synapse.synapse_rust.mtxdb_engine import event_status_get

    with mirror_timing("event_status_get"):
        _et = time.monotonic()
        found = retry_on_contention(
            lambda: event_status_get(event_ids), label="event_status"
        )
        ffi_timing("ffi_event_status_get", time.monotonic() - _et)
    return {
        event_id: EventStatus(*value) for event_id, value in found if value is not None
    }


def patch_event_statuses(
    event_ids: list[str],
    *,
    outlier: bool | None = None,
    rejected: bool | None = None,
    soft_failed: bool | None = None,
    transaction: "MtxdbTransaction | None" = None,
) -> None:
    """Set selected status bits in the event record metadata.

    An event whose record is already gone has no status to carry and is
    skipped, so a purge or sticky update racing a delete does not fail.
    """
    mask = 0
    values = 0
    for bit, value in ((1, outlier), (2, rejected), (4, soft_failed)):
        if value is not None:
            mask |= bit
            if value:
                values |= bit
    if not mask or not event_ids:
        return
    rows = [(event_id, mask, values) for event_id in event_ids]
    with mirror_timing("event_status_patch"):
        _et = time.monotonic()
        if transaction is not None:
            transaction.event_status_patch(rows)
        else:
            from synapse.synapse_rust.mtxdb_engine import event_status_patch

            retry_on_contention(lambda: event_status_patch(rows), label="event_status")
        ffi_timing("ffi_event_status_patch", time.monotonic() - _et)


def put_redacted_by(
    room_id: str,
    redacted_by: Mapping[str, str],
    transaction: "MtxdbTransaction | None" = None,
) -> None:
    """Record which redaction redacted each stored event of a room.

    `redacted_by` maps the redacted event's id to the redaction's. Only pass
    redactions that are known to be allowed (see
    `EventsWorkerStore._maybe_redact_event_row`). An event keeps the first one it
    was given, and an event with no record is skipped.
    """
    if not redacted_by:
        return
    rows = list(redacted_by.items())
    with mirror_timing("event_redacted_by_put"):
        _et = time.monotonic()
        if transaction is not None:
            transaction.event_redacted_by_put(room_id, rows)
        else:
            from synapse.synapse_rust.mtxdb_engine import event_redacted_by_put

            retry_on_contention(
                lambda: event_redacted_by_put(room_id, rows), label="event_redacted_by"
            )
        ffi_timing("ffi_event_redacted_by_put", time.monotonic() - _et)


def clear_redacted_by(
    room_id: str, event_ids: Collection[str], removed: Collection[str]
) -> None:
    """Forget which redaction redacted these events, where it is one of `removed`.

    Used when redactions are purged. Look for other redactions of the
    events only after this, and save them with `put_redacted_by`: it then does not
    matter whether one arrives in between. Missing events are skipped.
    """
    if not event_ids or not removed:
        return
    with mirror_timing("event_redacted_by_clear"):
        _et = time.monotonic()
        from synapse.synapse_rust.mtxdb_engine import event_redacted_by_clear

        rows = list(event_ids)
        removed = set(removed)
        retry_on_contention(
            lambda: event_redacted_by_clear(room_id, rows, removed),
            label="event_redacted_by_clear",
        )
        ffi_timing("ffi_event_redacted_by_clear", time.monotonic() - _et)


def _read_backfill_state(txn: Any) -> tuple[bool, str]:
    txn.execute(
        "SELECT completed, last_event_id FROM event_status_locator_backfill"
        " WHERE lock = ?",
        (_BACKFILL_LOCK,),
    )
    row = txn.fetchone()
    if row is None:
        return False, ""
    return bool(row[0]), str(row[1])


def _write_backfill_state(txn: Any, last_event_id: str, completed: bool) -> None:
    txn.execute(
        "UPDATE event_status_locator_backfill"
        " SET completed = ?, last_event_id = ? WHERE lock = ?",
        (1 if completed else 0, last_event_id, _BACKFILL_LOCK),
    )
    if txn.rowcount == 0:
        txn.execute(
            "INSERT INTO event_status_locator_backfill"
            " (lock, completed, last_event_id) VALUES (?, ?, ?)",
            (_BACKFILL_LOCK, 1 if completed else 0, last_event_id),
        )


async def check_backfill(hs: "HomeServer") -> None:
    """Refuse startup unless the embedded store has the target format marker.

    A fresh database with no events has nothing to convert. The main process
    writes the marker. Workers have the store open read-only, so they start without
    the marker if they get here first. An existing
    non-empty store without the marker (or with a different marker) must be
    converted with the offline mtxdb `migrate-synapse` command first. The marker
    covers the whole store, event edges included: `mtxdb_edges_rebuild.py`
    changes a target marker to an unfinished-rebuild value while a room has none
    and changes it back once the rooms it reset are verified. The old
    SQL 97/10 status-locator backfill marker no longer gates startup.
    """
    if not hs.config.database.embedded_db_engine:
        return

    from synapse.synapse_rust.mtxdb_engine import format_marker_get, format_marker_put

    marker = format_marker_get()
    if marker == FORMAT_MARKER_VALUE:
        return
    if marker == FORMAT_MARKER_EDGES_REBUILD_UNFINISHED:
        raise EventFormatMigrationRequiredError(
            "The embedded mtxdb store's format marker says an offline CSR edge "
            "rebuild did not finish. Stop Synapse and run "
            "`scripts-dev/mtxdb/mtxdb_edges_rebuild.py` to completion (with the "
            "same --source and --rekey-complete flags) before starting this build."
        )
    if marker is not None:
        raise EventFormatMigrationRequiredError(
            f"embedded mtxdb store has format marker {marker!r}, expected "
            f"{FORMAT_MARKER_VALUE!r}. Stop Synapse and run the offline "
            "`mtxdb migrate-synapse` conversion before starting this build."
        )

    store = hs.get_datastores().main

    def _has_events(txn: Any) -> bool:
        txn.execute("SELECT 1 FROM events LIMIT 1")
        return txn.fetchone() is not None

    if await store.db_pool.runInteraction("check_event_format_marker", _has_events):
        # The main process writes the marker before it accepts its first event, so
        # it may have done both since the marker was read above.
        if format_marker_get() == FORMAT_MARKER_VALUE:
            return
        raise EventFormatMigrationRequiredError(
            "The database has events but the embedded mtxdb store has no BLAKE3 "
            "event-record format marker. Stop Synapse and run the offline `mtxdb "
            "migrate-synapse` conversion before starting this build."
        )
    if hs.get_datastores().state._embedded_db_is_writer:
        format_marker_put()


async def migrate_event_statuses(
    hs: "HomeServer",
    *,
    batch_size: int = 1000,
    dry_run: bool = False,
) -> dict[str, int]:
    """Historical EventDag status-locator rewrite (superseded).

    Kept only for older databases that already have status-bearing EventDag
    locators; startup no longer gates on this marker. The target format uses
    inline record metadata. Stop every Synapse process first. Status comes from SQL (`events.outlier`,
    `rejections`, `events.rejection_reason`) and the body's `internal_metadata`
    (`soft_failed`); the body is read directly by `(room_id, event_id)` because
    a pre-status locator is not readable through the normal path. The scan is
    ordered by event id, resumes from the marker's `last_event_id`, and verifies
    each batch by reading it back. A dry run reports mismatches without writing
    or advancing the marker, including after a completed migration. There is no
    way to start past the marker: doing so could mark the store complete while
    earlier events were never rewritten.
    """
    if batch_size < 1:
        raise ValueError("batch_size must be positive")
    if not hs.config.database.embedded_db_engine:
        raise ValueError("configure embedded_db.engine for the mtxdb locator store")

    from synapse.storage._base import db_to_json
    from synapse.storage.databases.main.embedded_event_json import (
        get_event_json_body_batch,
    )

    store = hs.get_datastores().main

    completed, last_event_id = await store.db_pool.runInteraction(
        "event_status_migrate_read_marker", _read_backfill_state
    )
    if completed and not dry_run:
        return {
            "already_migrated": 1,
            "events": 0,
            "written": 0,
            "unchanged": 0,
            "mismatched": 0,
        }

    stats = {"events": 0, "written": 0, "unchanged": 0, "mismatched": 0}

    def _read_batch(
        txn: Any, after: str, limit: int
    ) -> list[tuple[str, str, bool, str | None, str | None]]:
        txn.execute(
            """
            SELECT e.event_id, e.room_id, e.outlier,
                   COALESCE(r.reason, e.rejection_reason),
                   ej.internal_metadata
            FROM events AS e
                LEFT JOIN rejections AS r USING (event_id)
                LEFT JOIN event_json AS ej USING (event_id)
            WHERE e.event_id > ?
            ORDER BY e.event_id
            LIMIT ?
            """,
            (after, limit),
        )
        return txn.fetchall()

    while True:
        rows = await store.db_pool.runInteraction(
            "event_status_migrate_batch", _read_batch, last_event_id, batch_size
        )
        if not rows:
            break

        missing_meta = [
            (room_id, event_id)
            for event_id, room_id, _, _, metadata in rows
            if metadata is None
        ]
        embedded_meta = get_event_json_body_batch(missing_meta)

        try:
            existing = get_event_statuses([event_id for event_id, *_ in rows])
        except RuntimeError as error:
            # A pre-status locator is unreadable through the normal path; the
            # whole batch needs a rewrite and its soft-failed bit must come
            # from the body, which was the authoritative store before status
            # moved into the locator. Any other read failure must abort the
            # migration instead of being mistaken for an old-format batch.
            if "invalid or legacy EventDag event locator" not in str(error):
                raise
            existing = None

        expected: dict[str, tuple[str, EventStatus]] = {}
        for event_id, room_id, outlier, reason, metadata in rows:
            if existing is not None and event_id in existing:
                soft_failed = existing[event_id].soft_failed
            else:
                if metadata is None:
                    found = embedded_meta.get(event_id)
                    if found is None:
                        raise RuntimeError(
                            f"event {event_id} has no event JSON in mtxdb or SQL; "
                            "refusing to leave it without a status header"
                        )
                    metadata = found[0]
                soft_failed = bool(db_to_json(metadata).get("soft_failed"))
            expected[event_id] = (
                room_id,
                EventStatus(
                    outlier=bool(outlier),
                    rejected=reason is not None,
                    soft_failed=soft_failed,
                ),
            )

        existing = existing or {}

        if dry_run:
            stats["mismatched"] += sum(
                existing.get(event_id) != status
                for event_id, (_, status) in expected.items()
            )
        else:
            for event_id, (_, status) in expected.items():
                patch_event_statuses(
                    [event_id],
                    outlier=status.outlier,
                    rejected=status.rejected,
                    soft_failed=status.soft_failed,
                )
            readback = get_event_statuses(list(expected))
            for event_id, (_, status) in expected.items():
                if readback.get(event_id) != status:
                    raise RuntimeError(
                        f"status verification failed for {event_id}: wrote "
                        f"{status}, read {readback.get(event_id)}"
                    )
            stats["written"] += len(expected)
            stats["unchanged"] += sum(
                existing.get(event_id) == status
                for event_id, (_, status) in expected.items()
            )

        stats["events"] += len(rows)
        last_event_id = rows[-1][0]
        if not dry_run:
            await store.db_pool.runInteraction(
                "event_status_migrate_marker",
                _write_backfill_state,
                last_event_id,
                False,
            )

    if not dry_run:
        await store.db_pool.runInteraction(
            "event_status_migrate_complete", _write_backfill_state, "", True
        )
    return stats
