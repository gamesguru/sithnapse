#
# This file is licensed under the Affero General Public License (AGPL) version 3.
#
# Copyright 2020 The Matrix.org Foundation C.I.C.
# Copyright (C) 2023 New Vector, Ltd
#
# This program is free software: you can redistribute it and/or modify
# it under the terms of the GNU Affero General Public License as
# published by the Free Software Foundation, either version 3 of the
# License, or (at your option) any later version.
#
# See the GNU Affero General Public License for more details:
# <https://www.gnu.org/licenses/agpl-3.0.html>.
#
# Originally licensed under the Apache License, Version 2.0:
# <http://www.apache.org/licenses/LICENSE-2.0>.
#
# [This file includes modifications made by New Vector Limited]
#
#

import json
import logging
import uuid
from collections.abc import Collection
from typing import TYPE_CHECKING, Any, NamedTuple, cast

from synapse.api.constants import EventTypes
from synapse.api.errors import SynapseError
from synapse.api.room_versions import KNOWN_ROOM_VERSIONS, EventFormatVersions
from synapse.logging.context import defer_to_thread
from synapse.storage.database import (
    DatabasePool,
    LoggingDatabaseConnection,
    LoggingTransaction,
    make_in_list_sql_clause,
    user_is_local_like_pattern,
)
from synapse.storage.databases.main import CacheInvalidationWorkerStore
from synapse.storage.databases.main.embedded_common import (
    Pool,
    retry_on_contention,
    sync_now,
)
from synapse.storage.databases.main.embedded_event_edges import (
    get_event_edges_forward_batch,
    purge_event_edges_room,
)
from synapse.storage.databases.main.embedded_event_json import delete_event_json_batch
from synapse.storage.databases.main.embedded_event_status import (
    clear_redacted_by,
    patch_event_statuses,
    put_redacted_by,
)
from synapse.storage.databases.main.embedded_event_timeline import (
    purge_room_timeline,
    remove_timeline_events,
)
from synapse.storage.databases.main.embedded_event_to_state_group import (
    delete_event_to_state_group_batch,
    get_state_group_for_events_batch,
)
from synapse.storage.databases.main.state import StateGroupWorkerStore
from synapse.storage.engines import PostgresEngine
from synapse.storage.engines._base import IsolationLevel
from synapse.types import RoomStreamToken, get_domain_from_id
from synapse.util.iterutils import batch_iter

if TYPE_CHECKING:
    from synapse.server import HomeServer

logger = logging.getLogger(__name__)


class _QueuedPurge(NamedTuple):
    """What a purge which has committed in SQL still has to do in mtxdb.

    An event can be stored again after it was purged, for example by backfill.
    Such an event is live, and only what is left of the purged one is listed.
    """

    purge_id: str
    # Only missing if queued by a version before delta 97/14.
    room_id: str | None
    # Whether the whole room was purged, and not only its history.
    whole_room: bool
    # Every event the purge deleted.
    purged_event_ids: set[str]
    # The events to delete.
    event_ids: list[str]
    # The events which are kept, but only as outliers.
    outlier_event_ids: list[str]
    # The events which are no longer part of the room's timeline.
    unlisted_event_ids: list[str]
    # The events which no longer have a state group.
    unmapped_event_ids: list[str]
    # The events whose redactions were purged, by room.
    unredacted_event_ids: dict[str, list[str]]
    # The state groups to delete if nothing else uses them.
    state_groups: list[int]


def _delete_purged(engine_name: str | None, purge: _QueuedPurge) -> None:
    """Delete from mtxdb what a purge deleted from SQL. This can be repeated."""

    def delete() -> None:
        if purge.outlier_event_ids:
            patch_event_statuses(purge.outlier_event_ids, outlier=True)
        for room_id, event_ids in purge.unredacted_event_ids.items():
            clear_redacted_by(room_id, event_ids, purge.purged_event_ids)
        delete_event_json_batch(engine_name, purge.event_ids)
        delete_event_to_state_group_batch(engine_name, purge.unmapped_event_ids)
        if purge.room_id is not None:
            if purge.whole_room:
                purge_event_edges_room(purge.room_id)
                purge_room_timeline(purge.room_id)
            else:
                remove_timeline_events(purge.room_id, purge.unlisted_event_ids)
        # The caller forgets the purge after this, so it must be on disk.
        sync_now(pools=[Pool.EVENT_DAG, Pool.STATE])

    retry_on_contention(delete, label="purge")


def _get_redacted_by_txn(
    txn: LoggingTransaction, event_ids: Collection[str]
) -> dict[str, dict[str, str]]:
    """Find the redaction which applies to each of these events.

    Returns:
        A map from room ID to a map from redacted event ID to the redaction's.
        Events which are not stored or not redacted are left out.
    """
    found: dict[str, dict[str, str]] = {}
    for batch in batch_iter(event_ids, 100):
        clause, args = make_in_list_sql_clause(
            txn.database_engine, "redactions.redacts", batch
        )
        # The same rules as when the events are persisted: see
        # `_compute_newly_redacted_events_txn`.
        txn.execute(
            f"""
            SELECT events.room_id, events.event_id, redactions.event_id,
                redactions.recheck, redaction_events.sender, events.sender,
                rooms.room_version
            FROM redactions
            INNER JOIN events AS redaction_events
                ON redaction_events.event_id = redactions.event_id
            INNER JOIN events
                ON events.event_id = redactions.redacts
                AND events.room_id = redaction_events.room_id
            LEFT JOIN rooms ON rooms.room_id = events.room_id
            WHERE {clause}
                AND redaction_events.rejection_reason IS NULL
                AND events.type != ?
            ORDER BY redactions.received_ts, redactions.event_id
            """,
            (*args, EventTypes.Create),
        )
        for (
            room_id,
            event_id,
            redaction_id,
            recheck,
            redaction_sender,
            sender,
            room_version_id,
        ) in txn:
            room_version = KNOWN_ROOM_VERSIONS.get(room_version_id)
            if (
                not recheck
                or (
                    room_version is not None
                    and room_version.event_format == EventFormatVersions.ROOM_V1_V2
                )
                or get_domain_from_id(redaction_sender) == get_domain_from_id(sender)
            ):
                found.setdefault(room_id, {}).setdefault(event_id, redaction_id)
    return found


def _put_redacted_by(redacted_by: dict[str, dict[str, str]]) -> None:
    """Save the redactions found by `_get_redacted_by_txn`."""
    for room_id, redactions in redacted_by.items():
        put_redacted_by(room_id, redactions)
    if redacted_by:
        sync_now(pools=[Pool.EVENT_DAG])


purge_room_tables_with_event_id_index = (
    "event_json",
    "event_push_actions_staging",
    "event_relations",
    "event_to_state_groups",
    "redactions",
    "rejections",
    "state_events",
)
"""
Tables which lack an index on `room_id` but have one on `event_id`
"""

purge_room_tables_with_room_id_column = (
    "current_state_events",
    "destination_rooms",
    "destination_rooms_sticky_events_backlog",
    "event_backward_extremities",
    "event_forward_extremities",
    "event_push_actions",
    "event_search",
    "event_failed_pull_attempts",
    # Note: the partial state tables have foreign keys between each other, and to
    # `events` and `rooms`. We need to delete from them in the right order.
    "partial_state_events",
    "partial_state_rooms_servers",
    "partial_state_rooms",
    # Note: the _membership(s) tables have foreign keys to the `events` table
    # so must be deleted first.
    "local_current_membership",
    "room_memberships",
    # Note: the sliding_sync_ tables have foreign keys to the `events` table
    # so must be deleted first.
    "sliding_sync_joined_rooms",
    "sliding_sync_membership_snapshots",
    # Note: msc4242_state_dag_forward_extremities/edges have a foreign key to the `events` table
    # so must be deleted first.
    "msc4242_state_dag_forward_extremities",
    "msc4242_state_dag_edges",
    # Note: `sticky_events` has foreign key to `events` so must be deleted first.
    "sticky_events",
    "events",
    "federation_inbound_events_staging",
    "receipts_graph",
    "receipts_linearized",
    "room_aliases",
    "room_depth",
    "room_stats_state",
    "room_stats_current",
    "room_stats_earliest_token",
    "stream_ordering_to_exterm",
    "users_in_public_rooms",
    "users_who_share_private_rooms",
    # no useful index, but let's clear them anyway
    "appservice_room_list",
    "e2e_room_keys",
    "event_push_summary",
    "pusher_throttle",
    "room_account_data",
    "room_tags",
    # "rooms" happens last, to keep the foreign keys in the other tables
    # happy
    "rooms",
)
"""
The tables with a `room_id` column regardless of whether they have a useful index on
`room_id`.
"""


class PurgeEventsStore(StateGroupWorkerStore, CacheInvalidationWorkerStore):
    def __init__(
        self,
        database: DatabasePool,
        db_conn: LoggingDatabaseConnection,
        hs: "HomeServer",
    ):
        super().__init__(database, db_conn, hs)

        # The rooms which have been purged from SQL but not yet from mtxdb. Events
        # must not be stored in them until then, or finishing the purge would delete
        # them from the room's edges and timeline. Only the process which
        # writes to mtxdb purges rooms and stores events, and it finishes all purges
        # at startup, so this need not be shared or saved.
        self._half_purged_rooms: set[str] = set()

    def check_room_purge_is_finished(self, room_id: str) -> None:
        """Refuse to store events in a room which is only half purged."""
        if room_id in self._half_purged_rooms:
            raise SynapseError(
                503,
                "This room is still being deleted. Delete it again, or restart the "
                "server, to finish that.",
            )

    async def purge_history(
        self, room_id: str, token: str, delete_local_events: bool
    ) -> set[int]:
        """Deletes room history before a certain point from SQL. The caller must
        then call `finish_purges` to delete it from mtxdb.

        Note that only a single purge can occur at once, this is guaranteed via
        a higher level (in the PaginationHandler).

        Args:
            room_id:
            token: A topological token to delete events before
            delete_local_events:
                if True, we will delete local events as well as remote ones
                (instead of just marking them as outliers and deleting their
                state groups).

        Returns:
            The state groups which the caller must delete if nothing else uses them.
            With mtxdb there are none, as `finish_purges` does that.
        """

        parsed_token = await RoomStreamToken.parse(self, token)

        return await self.db_pool.runInteraction(
            "purge_history",
            self._purge_history_txn,
            room_id,
            parsed_token,
            delete_local_events,
        )

    def _queue_purge_txn(
        self,
        txn: LoggingTransaction,
        room_id: str,
        *,
        deleted_event_ids: Collection[str] = (),
        retained_event_ids: Collection[str] = (),
        mapping_event_ids: Collection[str] = (),
        redacted_event_ids: Collection[str] = (),
        state_groups: Collection[int] = (),
        whole_room: bool = False,
    ) -> None:
        """Record what a purge must do in mtxdb, for `finish_purges`.

        This is part of the transaction which deletes the events from SQL, as
        nothing else knows what to delete from mtxdb once that has committed.

        Args:
            room_id: The room which is purged.
            deleted_event_ids: The events which are deleted.
            retained_event_ids: The events which are kept as outliers.
            mapping_event_ids: The events which lose their state group. The
                deleted ones always do.
            redacted_event_ids: The events whose redactions are deleted.
            state_groups: The state groups to delete if nothing else uses them.
            whole_room: Whether to delete everything of the room.
        """
        self.db_pool.simple_insert_txn(
            txn,
            table="embedded_purge_cleanup",
            values={
                "purge_id": str(uuid.uuid4()),
                "room_id": room_id,
                "deleted_event_ids": json.dumps(list(deleted_event_ids)),
                "retained_event_ids": json.dumps(list(retained_event_ids)),
                "mapping_event_ids": json.dumps(list(mapping_event_ids)),
                "redacted_event_ids": json.dumps(list(redacted_event_ids)),
                "state_groups": json.dumps(sorted(state_groups)),
                "whole_room": whole_room,
            },
        )

    def _get_queued_purges_txn(
        self, txn: LoggingTransaction, room_id: str | None
    ) -> list[_QueuedPurge]:
        rows = self.db_pool.simple_select_list_txn(
            txn,
            table="embedded_purge_cleanup",
            keyvalues=None if room_id is None else {"room_id": room_id},
            retcols=(
                "purge_id",
                "room_id",
                "whole_room",
                "deleted_event_ids",
                "retained_event_ids",
                "mapping_event_ids",
                "redacted_event_ids",
                "state_groups",
            ),
        )

        purges = []
        for purge_id, purged_room_id, whole_room, *lists in rows:
            deleted, retained, mapped, redacted, state_groups = map(json.loads, lists)

            # Which of the events SQL has now, by whether they are outliers.
            rooms: dict[str, str] = {}
            outliers: set[str] = set()
            for batch in batch_iter({*deleted, *retained, *mapped, *redacted}, 100):
                clause, args = make_in_list_sql_clause(
                    txn.database_engine, "event_id", batch
                )
                txn.execute(
                    f"SELECT event_id, room_id, outlier FROM events WHERE {clause}",
                    args,
                )
                for event_id, event_room_id, outlier in txn:
                    rooms[event_id] = event_room_id
                    if outlier:
                        outliers.add(event_id)

            unredacted: dict[str, list[str]] = {}
            for event_id in rooms.keys() & set(redacted):
                unredacted.setdefault(rooms[event_id], []).append(event_id)

            def not_live(event_ids: set[str]) -> list[str]:
                return [e for e in event_ids if e not in rooms or e in outliers]

            purges.append(
                _QueuedPurge(
                    purge_id=purge_id,
                    room_id=purged_room_id,
                    whole_room=bool(whole_room),
                    purged_event_ids=set(deleted),
                    event_ids=[e for e in deleted if e not in rooms],
                    outlier_event_ids=[e for e in retained if e in outliers],
                    unlisted_event_ids=not_live({*deleted, *retained}),
                    unmapped_event_ids=not_live({*deleted, *mapped}),
                    unredacted_event_ids=unredacted,
                    state_groups=state_groups,
                )
            )
        return purges

    async def finish_purges(self, room_id: str | None = None) -> None:
        """Delete from mtxdb what earlier purges have deleted from SQL.

        A purge stays queued in SQL until all of it is gone from mtxdb. One which
        fails, or is cut short by a crash, is finished the next time the room is
        purged or at the next startup.

        Args:
            room_id: The room whose purges to finish. The caller must hold its
                purge lock. Without it all purges are finished, which is only
                safe at startup, as events must not be persisted meanwhile.

        Raises:
            RuntimeError: If a purge could not be finished. The others have been.
        """
        if not self._embedded_db_engine:
            return

        purges = await self.db_pool.runInteraction(
            "get_queued_purges", self._get_queued_purges_txn, room_id
        )
        failure: Exception | None = None
        for purge in purges:
            try:
                await self._finish_purge(purge)
            except Exception as e:
                logger.exception("[purge] could not finish purge %s", purge.purge_id)
                failure = e
        if failure is not None:
            raise RuntimeError(
                "Could not delete all purged data from mtxdb. This is tried again "
                "when the room is purged again, or at the next startup."
            ) from failure
        if room_id is None:
            self._half_purged_rooms.clear()
        else:
            self._half_purged_rooms.discard(room_id)

    async def _finish_purge(self, purge: _QueuedPurge) -> None:
        # The mtxdb calls flush to disk, which must not block the reactor.
        reactor = self.hs.get_reactor()
        await defer_to_thread(reactor, _delete_purged, self._embedded_db_engine, purge)

        # An event can have more redactions than the purged one. Look for them only
        # now, or one which is saved in the meantime would be lost.
        redacted_by = await self.db_pool.runInteraction(
            "get_redacted_by",
            _get_redacted_by_txn,
            [e for events in purge.unredacted_event_ids.values() for e in events],
        )
        await defer_to_thread(reactor, _put_redacted_by, redacted_by)

        if purge.state_groups:
            unreferenced = await self.hs.get_storage_controllers().purge_events._find_unreferenced_groups(
                purge.state_groups
            )
            await self.hs.get_datastores().state_deletion.mark_state_groups_as_pending_deletion(
                unreferenced
            )

        await self.db_pool.simple_delete(
            table="embedded_purge_cleanup",
            keyvalues={"purge_id": purge.purge_id},
            desc="finish_purge",
        )

    def _purge_history_txn(
        self,
        txn: LoggingTransaction,
        room_id: str,
        token: RoomStreamToken,
        delete_local_events: bool,
    ) -> set[int]:
        # Tables that should be pruned:
        #     event_auth
        #     event_backward_extremities
        #     event_edges
        #     event_forward_extremities
        #     event_json
        #     event_push_actions
        #     event_relations
        #     event_search
        #     event_to_state_groups
        #     events
        #     rejections
        #     room_depth
        #     state_groups
        #     state_groups_state
        #     destination_rooms

        # we will build a temporary table listing the events so that we don't
        # have to keep shovelling the list back and forth across the
        # connection. Annoyingly the python sqlite driver commits the
        # transaction on CREATE, so let's do this first.
        #
        # furthermore, we might already have the table from a previous (failed)
        # purge attempt, so let's drop the table first.

        if isinstance(self.database_engine, PostgresEngine):
            # Disable statement timeouts for this transaction; purging rooms can
            # take a while!
            txn.execute("SET LOCAL statement_timeout = 0")

        txn.execute("DROP TABLE IF EXISTS events_to_purge")

        txn.execute(
            "CREATE TEMPORARY TABLE events_to_purge ("
            "    event_id TEXT NOT NULL,"
            "    should_delete BOOLEAN NOT NULL"
            ")"
        )

        # First ensure that we're not about to delete all the forward extremeties
        txn.execute(
            "SELECT e.event_id, e.depth FROM events as e "
            "INNER JOIN event_forward_extremities as f "
            "ON e.event_id = f.event_id "
            "AND e.room_id = f.room_id "
            "WHERE f.room_id = ?",
            (room_id,),
        )
        rows = txn.fetchall()
        # if we already have no forwards extremities (for example because they were
        # cleared out by the `delete_old_current_state_events` background database
        # update), then we may as well carry on.
        if rows:
            max_depth = max(row[1] for row in rows)

            if max_depth < token.topological:
                # We need to ensure we don't delete all the events from the database
                # otherwise we wouldn't be able to send any events (due to not
                # having any backwards extremities)
                raise SynapseError(
                    400, "topological_ordering is greater than forward extremities"
                )

        logger.info("[purge] looking for events to delete")

        should_delete_expr = "state_events.state_key IS NULL"
        should_delete_params: tuple[Any, ...] = ()
        if not delete_local_events:
            should_delete_expr += " AND sender NOT LIKE ?"

            # We include the parameter twice since we use the expression twice
            should_delete_params += (
                user_is_local_like_pattern(self.hs),
                user_is_local_like_pattern(self.hs),
            )

        should_delete_params += (room_id, token.topological)

        # Note that we insert events that are outliers and aren't going to be
        # deleted, as nothing will happen to them.
        txn.execute(
            "INSERT INTO events_to_purge"
            " SELECT event_id, %s"
            " FROM events AS e LEFT JOIN state_events USING (event_id)"
            " WHERE (NOT outlier OR (%s)) AND e.room_id = ? AND topological_ordering < ?"
            % (should_delete_expr, should_delete_expr),
            should_delete_params,
        )

        # We create the indices *after* insertion as that's a lot faster.

        # create an index on should_delete because later we'll be looking for
        # the should_delete / shouldn't_delete subsets
        txn.execute(
            "CREATE INDEX events_to_purge_should_delete"
            " ON events_to_purge(should_delete)"
        )

        # We do joins against events_to_purge for e.g. calculating state
        # groups to purge, etc., so lets make an index.
        txn.execute("CREATE INDEX events_to_purge_id ON events_to_purge(event_id)")

        txn.execute("SELECT event_id, should_delete FROM events_to_purge")
        event_rows = txn.fetchall()

        if len(event_rows) == 0:
            logger.info("[purge] no events found to purge")

            # For the sake of cleanliness: drop the temp table.
            # This will commit the txn in sqlite, so make sure to keep this actually last.
            txn.execute("DROP TABLE events_to_purge")
            return set()

        logger.info(
            "[purge] found %i events before cutoff, of which %i can be deleted",
            len(event_rows),
            sum(1 for e in event_rows if e[1]),
        )

        # Take the summary watermark now: the purge is about to start its
        # destructive work, and the row lock is held until this transaction
        # commits. Rotation and receipt processing therefore cannot summarize
        # rows we are about to delete. Doing this before the deletes matters on
        # Postgres: the transaction snapshot is fixed at its first data
        # statement, so a rotation that commits during a long purge would
        # otherwise make a late write fail with a serialization error and redo
        # every delete (the pool only retries a handful of times). The cost is
        # that rotation and receipt summary updates wait for the purge to
        # finish.
        #
        # Placing it after `events_to_purge` is populated skips the lock
        # entirely for purges that find nothing to delete, and still catches
        # serialization conflicts before any expensive work.
        #
        # This must be a write, not just `SELECT ... FOR UPDATE`: both sides run
        # at REPEATABLE READ, so a lock that leaves the row unmodified would not
        # make an older snapshot retry. SQLite commits on the temporary-table
        # DDL above, so the write starts a fresh transaction here.
        txn.execute(
            "UPDATE event_push_summary_stream_ordering"
            " SET stream_ordering = stream_ordering"
        )
        txn.execute("SELECT stream_ordering FROM event_push_summary_stream_ordering")
        rotation_row = txn.fetchone()
        if rotation_row is None:
            raise RuntimeError("event push summary rotation watermark is missing")
        rotated_upto = int(rotation_row[0])

        logger.info("[purge] Finding new backward extremities")

        # We calculate the new entries for the backward extremities by finding
        # events to be purged that are pointed to by events we're not going to
        # purge.
        purge_ids = {event_id for event_id, _ in event_rows}
        forward = get_event_edges_forward_batch(list(purge_ids))
        # The forward index can name children whose SQL rows are not
        # committed (or were deleted); only a child that is outside the
        # purge set and still has an events row keeps its parent.
        candidate_children = {
            child_id
            for event_id in purge_ids
            for child_id in (forward.get(event_id) or ())
            if child_id not in purge_ids
        }
        existing_children: set[str] = set()
        candidate_list = list(candidate_children)
        for start in range(0, len(candidate_list), 500):
            clause, args = make_in_list_sql_clause(
                self.database_engine,
                "event_id",
                candidate_list[start : start + 500],
            )
            txn.execute(f"SELECT event_id FROM events WHERE {clause}", args)
            existing_children.update(event_id for (event_id,) in txn)
        new_backwards_extrems = [
            (event_id,)
            for event_id in purge_ids
            if any(
                child_id in existing_children
                for child_id in (forward.get(event_id) or ())
            )
        ]

        logger.info("[purge] replacing backward extremities: %r", new_backwards_extrems)

        txn.execute(
            "DELETE FROM event_backward_extremities WHERE room_id = ?", (room_id,)
        )

        # Update backward extremeties
        txn.execute_batch(
            "INSERT INTO event_backward_extremities (room_id, event_id) VALUES (?, ?)",
            [(room_id, event_id) for (event_id,) in new_backwards_extrems],
        )

        logger.info("[purge] finding state groups referenced by purge-set events")

        # In MSC4242 rooms a later event may cite any older state event in its
        # `prev_state_events`, and is authorised against the state there. So
        # retained state events must keep their state group, or servers which
        # have and haven't purged can reach different verdicts.
        unlink_sql = "SELECT event_id FROM events_to_purge"
        # Not `get_room_version_txn`: that raises for versions we no longer
        # support, whose history must still be purgeable.
        room_version_id = self.db_pool.simple_select_one_onecol_txn(
            txn,
            table="rooms",
            keyvalues={"room_id": room_id},
            retcol="room_version",
            allow_none=True,
        )
        room_version = KNOWN_ROOM_VERSIONS.get(room_version_id or "")
        if room_version is not None and room_version.msc4242_state_dags:
            unlink_sql += (
                " WHERE should_delete OR NOT EXISTS ("
                "    SELECT 1 FROM state_events AS s"
                "    WHERE s.event_id = events_to_purge.event_id"
                ")"
            )

        # The mappings are in mtxdb, apart from SQL rows which have not been
        # migrated yet (the migration deletes each row once copied). Delete those
        # *before* consulting mtxdb: the delete takes the row locks the migration
        # batch also takes, so the migration either finishes first (and the lookup
        # below sees what it wrote) or can no longer select these rows. Otherwise it
        # could re-insert a stale mapping for a purged event.
        txn.execute(
            "SELECT DISTINCT state_group FROM event_to_state_groups "
            "WHERE event_id IN (%s)" % (unlink_sql,)
        )
        referenced_state_groups = {sg for (sg,) in txn}
        logger.info("[purge] removing events from event_to_state_groups")
        # Events retained as outliers must also stop referencing their state
        # groups, even though their event rows are kept (see `unlink_sql`
        # for the exception).
        txn.execute(
            "DELETE FROM event_to_state_groups WHERE event_id IN (%s)" % (unlink_sql,)
        )

        event_id_to_state_group: dict[str, int] = {}
        if self._embedded_db_engine:
            txn.execute(unlink_sql)
            event_id_to_state_group = get_state_group_for_events_batch(
                self._embedded_db_engine,
                [event_id for (event_id,) in txn],
                purpose="purge_traversal",
            )
            referenced_state_groups.update(event_id_to_state_group.values())
        logger.info(
            "[purge] found %i referenced state groups", len(referenced_state_groups)
        )

        redacted_event_ids: list[str] = []
        if self._embedded_db_engine:
            # The events these redact are recorded as redacted in mtxdb, so look
            # them up before the redactions are deleted.
            txn.execute(
                "SELECT redacts FROM redactions WHERE event_id IN ("
                "    SELECT event_id FROM events_to_purge WHERE should_delete"
                ")"
            )
            redacted_event_ids = [redacts for (redacts,) in txn if redacts is not None]

        # Delete all remote non-state events
        for table in (
            "events",
            "event_json",
            "event_auth",
            "event_forward_extremities",
            "event_relations",
            "event_search",
            "rejections",
            "redactions",
        ):
            logger.info("[purge] removing events from %s", table)

            txn.execute(
                "DELETE FROM %s WHERE event_id IN ("
                "    SELECT event_id FROM events_to_purge WHERE should_delete"
                ")" % (table,)
            )

        if self._embedded_db_engine:
            self._queue_purge_txn(
                txn,
                room_id,
                deleted_event_ids=[
                    e for e, should_delete in event_rows if should_delete
                ],
                retained_event_ids=[
                    e for e, should_delete in event_rows if not should_delete
                ],
                mapping_event_ids=event_id_to_state_group.keys(),
                redacted_event_ids=redacted_event_ids,
                state_groups=referenced_state_groups,
            )

        # Some of the `event_push_actions` we're about to delete may have already
        # been rotated into the aggregate `event_push_summary` counts. Deleting
        # the rows without adjusting those counts would leave the summary
        # over-counting, inflating users' notification counts. So first work out
        # how much of each summary is attributable to the events being deleted and
        # decrement it.
        #
        # We only count rows that have already been rotated into the summary:
        # those at or before the rotated-up-to position
        # (`event_push_summary_stream_ordering`) and after the receipt used to
        # compute the summary. Rows beyond that position aren't in the summary
        # yet (they're still counted live from `event_push_actions`), so deleting
        # them needs no adjustment here. This mirrors how rotation counts them in
        # `_rotate_notifs_before_txn`.
        #
        # `rotated_upto` was read while holding the watermark write lock before
        # the deletes started, so rotation and receipt processing have not been
        # able to add these rows to the summary since.
        logger.info("[purge] adjusting event_push_summary for deleted events")

        txn.execute(
            """
            SELECT epa.user_id, epa.thread_id,
                COUNT(CASE WHEN epa.notif = 1 THEN 1 END),
                COUNT(CASE WHEN epa.unread = 1 THEN 1 END)
            FROM event_push_actions AS epa
            INNER JOIN event_push_summary AS eps USING (user_id, room_id, thread_id)
            WHERE epa.room_id = ?
                AND epa.event_id IN (
                    SELECT event_id FROM events_to_purge WHERE should_delete
                )
                AND epa.stream_ordering <= ?
                AND (
                    eps.last_receipt_stream_ordering IS NULL
                    OR epa.stream_ordering > eps.last_receipt_stream_ordering
                )
            GROUP BY epa.user_id, epa.thread_id
            """,
            (room_id, rotated_upto),
        )
        summary_decrements = cast(list[tuple[str, str, int, int]], txn.fetchall())

        # `unread_count` is nullable, so `COALESCE` it before subtracting (else
        # the result would be NULL). Clamp both counts at 0 via `GREATEST`/`MAX`
        # to guard against ever driving a count negative if the summary is
        # somehow out of sync with `event_push_actions`.
        greatest_func = (
            "GREATEST" if isinstance(self.database_engine, PostgresEngine) else "MAX"
        )
        txn.execute_batch(
            f"""
            UPDATE event_push_summary
            SET notif_count = {greatest_func}(notif_count - ?, 0),
                unread_count = {greatest_func}(COALESCE(unread_count, 0) - ?, 0)
            WHERE room_id = ? AND user_id = ? AND thread_id = ?
            """,
            [
                (notif_count, unread_count, room_id, user_id, thread_id)
                for user_id, thread_id, notif_count, unread_count in summary_decrements
            ],
        )

        # event_push_actions lacks an index on event_id, and has one on
        # (room_id, event_id) instead.
        for table in ("event_push_actions",):
            logger.info("[purge] removing events from %s", table)

            txn.execute(
                "DELETE FROM %s WHERE room_id = ? AND event_id IN ("
                "    SELECT event_id FROM events_to_purge WHERE should_delete"
                ")" % (table,),
                (room_id,),
            )

        # Mark all state and own events as outliers
        logger.info("[purge] marking remaining events as outliers")
        txn.execute(
            "UPDATE events SET outlier = TRUE"
            " WHERE event_id IN ("
            "   SELECT event_id FROM events_to_purge "
            "   WHERE NOT should_delete"
            ")"
        )

        # synapse tries to take out an exclusive lock on room_depth whenever it
        # persists events (because upsert), and once we run this update, we
        # will block that for the rest of our transaction.
        #
        # So, let's stick it at the end so that we don't block event
        # persistence.
        #
        # We do this by calculating the minimum depth of the backwards
        # extremities. However, the events in event_backward_extremities
        # are ones we don't have yet so we need to look at the events that
        # point to them.
        txn.execute(
            "SELECT event_id FROM event_backward_extremities WHERE room_id = ?",
            (room_id,),
        )
        extremity_ids = [event_id for (event_id,) in txn]
        forward = get_event_edges_forward_batch(extremity_ids)
        child_ids = {
            child_id for children in forward.values() for child_id in (children or ())
        }
        # Batch the IN list like the extremity lookup above. `MIN` is NULL
        # for a batch with no matching rows; those are ignored, and the
        # depth is 0 only if no batch matched anything.
        child_list = list(child_ids)
        batch_depths: list[int] = []
        for start in range(0, len(child_list), 500):
            clause, args = make_in_list_sql_clause(
                self.database_engine,
                "event_id",
                child_list[start : start + 500],
            )
            txn.execute(f"SELECT MIN(depth) FROM events WHERE {clause}", args)
            (batch_min,) = cast(tuple[int | None], txn.fetchone())
            if batch_min is not None:
                batch_depths.append(batch_min)
        min_depth = min(batch_depths) if batch_depths else 0

        logger.info("[purge] updating room_depth to %d", min_depth)

        txn.execute(
            "UPDATE room_depth SET min_depth = ? WHERE room_id = ?",
            (min_depth, room_id),
        )

        # finally, drop the temp table. this will commit the txn in sqlite,
        # so make sure to keep this actually last.
        txn.execute("DROP TABLE events_to_purge")

        self._invalidate_cache_and_stream_bulk(
            txn,
            self._get_state_group_for_event_sql,
            [(event_id,) for event_id, _ in event_rows],
        )

        # XXX: This is racy, since have_seen_events could be called between the
        #    transaction completing and the invalidation running. On the other hand,
        #    that's no different to calling `have_seen_events` just before the
        #    event is deleted from the database.
        self._invalidate_cache_and_stream_bulk(
            txn,
            self.have_seen_event,
            [
                (room_id, event_id)
                for event_id, should_delete in event_rows
                if should_delete
            ],
        )

        for event_id, should_delete in event_rows:
            if should_delete:
                self.invalidate_get_event_cache_after_txn(txn, event_id)

        logger.info("[purge] done")

        self._invalidate_caches_for_room_events_and_stream(txn, room_id)

        return set() if self._embedded_db_engine else referenced_state_groups

    async def purge_room(self, room_id: str) -> None:
        """Deletes all record of a room from SQL. The caller must then call
        `finish_purges` to delete it from mtxdb.

        Args:
            room_id
        """

        # This first runs the purge transaction with READ_COMMITTED isolation level,
        # meaning any new rows in the tables will not trigger a serialization error.
        # We then run the same purge a second time without this isolation level to
        # purge any of those rows which were added during the first.

        logger.info("[purge] Starting initial main purge of [1/2]")
        await self.db_pool.runInteraction(
            "purge_room",
            self._purge_room_txn,
            room_id=room_id,
            isolation_level=IsolationLevel.READ_COMMITTED,
        )
        if self._embedded_db_engine:
            self._half_purged_rooms.add(room_id)

        logger.info("[purge] Starting secondary main purge of [2/2]")
        await self.db_pool.runInteraction(
            "purge_room",
            self._purge_room_txn,
            room_id=room_id,
        )

        logger.info("[purge] Done with main purge")

    def _purge_room_txn(
        self,
        txn: LoggingTransaction,
        room_id: str,
    ) -> None:
        # This collides with event persistence so we cannot write new events and metadata into
        # a room while deleting it or this transaction will fail.
        if isinstance(self.database_engine, PostgresEngine):
            txn.execute(
                "SELECT room_version FROM rooms WHERE room_id = ? FOR UPDATE",
                (room_id,),
            )

        if isinstance(self.database_engine, PostgresEngine):
            # Disable statement timeouts for this transaction; purging rooms can
            # take a while!
            txn.execute("SET LOCAL statement_timeout = 0")

        # event_auth is still retained as an offline migration snapshot, so
        # it may contain rows whose event rows are already absent (for
        # example, after an earlier partial purge). Delete by its own room_id
        # before removing events, rather than relying on an events subquery.
        txn.execute("DELETE FROM event_auth WHERE room_id = ?", (room_id,))

        # Keyed by (old_room_id, new_room_id, user_id) rather than a single
        # room_id column, so it is not covered by the generic room_id sweep.
        txn.execute(
            "DELETE FROM room_upgrade_user_transfers "
            "WHERE old_room_id = ? OR new_room_id = ?",
            (room_id, room_id),
        )

        if self._embedded_db_engine:
            # Queued even if there are no events: the edges are keyed by room, and
            # can exist without them.
            txn.execute("SELECT event_id FROM events WHERE room_id = ?", (room_id,))
            event_ids = [event_id for (event_id,) in txn]
            txn.execute(
                "SELECT redactions.redacts FROM redactions "
                "INNER JOIN events ON redactions.event_id = events.event_id "
                "WHERE events.room_id = ?",
                (room_id,),
            )
            self._queue_purge_txn(
                txn,
                room_id,
                deleted_event_ids=event_ids,
                redacted_event_ids=[
                    redacts for (redacts,) in txn if redacts is not None
                ],
                whole_room=True,
            )

        # Now we delete tables which lack an index on `room_id` but have one on `event_id`
        for table in purge_room_tables_with_event_id_index:
            logger.info("[purge] removing from %s", table)

            txn.execute(
                """
                DELETE FROM %s WHERE event_id IN (
                  SELECT event_id FROM events WHERE room_id=?
                )
                """
                % (table,),
                (room_id,),
            )

        # next, the tables with a `room_id` column regardless of whether they have a
        # useful index on `room_id`
        for table in purge_room_tables_with_room_id_column:
            logger.info("[purge] removing from %s", table)
            txn.execute("DELETE FROM %s WHERE room_id=?" % (table,), (room_id,))

        # Other tables we do NOT need to clear out:
        #
        #  - blocked_rooms
        #    This is important, to make sure that we don't accidentally rejoin a blocked
        #    room after it was purged
        #
        #  - user_directory
        #    This has a room_id column, but it is unused
        #

        # Other tables that we might want to consider clearing out include:
        #
        #  - event_reports
        #       Given that these are intended for abuse management my initial
        #       inclination is to leave them in place.
        #
        #  - current_state_delta_stream
        #  - ex_outlier_stream
        #  - room_tags_revisions
        #       The problem with these is that they are largeish and there is no room_id
        #       index on them. In any case we should be clearing out 'stream' tables
        #       periodically anyway (https://github.com/matrix-org/synapse/issues/5888)

        self._invalidate_caches_for_room_and_stream(txn, room_id)
