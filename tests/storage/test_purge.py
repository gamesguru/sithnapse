#
# This file is licensed under the Affero General Public License (AGPL) version 3.
#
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

from collections.abc import Iterator
from contextlib import contextmanager
from typing import Any
from unittest.mock import patch

from parameterized import parameterized

from twisted.internet import defer
from twisted.internet.testing import MemoryReactor

from synapse.api.constants import EventTypes
from synapse.api.errors import NotFoundError, SynapseError
from synapse.api.room_versions import (
    EventFormatVersions,
    RoomVersion,
    RoomVersions,
)
from synapse.events import EventBase
from synapse.events.snapshot import EventContext
from synapse.handlers.worker_lock import NEW_EVENT_DURING_PURGE_LOCK_NAME
from synapse.rest.client import room
from synapse.server import HomeServer
from synapse.storage.database import LoggingTransaction
from synapse.storage.databases.main import purge_events as purge_events_module
from synapse.storage.databases.main.embedded_event_auth_chains import (
    get_auth_event_ids_batch,
    resolve_event_ids_to_short_ids,
    resolve_short_ids_to_event_ids,
)
from synapse.storage.databases.main.embedded_event_edges import (
    get_event_edges_backward_batch,
    put_event_edges_batch,
)
from synapse.storage.databases.main.embedded_event_json import (
    _TAG_REDACTED_BY,
    _parse_event_json_record,
)
from synapse.storage.databases.main.embedded_event_status import get_event_statuses
from synapse.storage.databases.main.embedded_event_timeline import page_stream
from synapse.storage.databases.main.embedded_event_to_state_group import (
    delete_event_to_state_group_batch,
    get_state_group_for_events_batch,
)
from synapse.synapse_rust import mtxdb_engine
from synapse.types.state import StateFilter
from synapse.types.storage import _BackgroundUpdates
from synapse.util.clock import Clock

from tests.test_utils.event_builders import make_test_pdu_event
from tests.unittest import HomeserverTestCase


class PurgeTests(HomeserverTestCase):
    user_id = "@red:server"
    servlets = [room.register_servlets]

    def make_homeserver(self, reactor: MemoryReactor, clock: Clock) -> HomeServer:
        return self.setup_test_homeserver("server")

    def prepare(self, reactor: MemoryReactor, clock: Clock, hs: HomeServer) -> None:
        self.room_id = self.helper.create_room_as(self.user_id)

        self.store = hs.get_datastores().main
        self.state_store = hs.get_datastores().state
        self.state_deletion_store = hs.get_datastores().state_deletion
        self._storage_controllers = self.hs.get_storage_controllers()

    def _token_before(self, event_id: str) -> str:
        """The token to purge everything before this event."""
        token = self.get_success(self.store.get_topological_token_for_event(event_id))
        return self.get_success(token.to_string(self.store))

    def _queued_purges(self) -> list[str]:
        """The rooms with a purge which has not been finished."""
        return self.get_success(
            self.store.db_pool.simple_select_onecol(
                "embedded_purge_cleanup", None, "room_id"
            )
        )

    def _queue_purge(self, room_id: str, **kwargs: Any) -> None:
        self.get_success(
            self.store.db_pool.runInteraction(
                "queue_purge",
                lambda txn: self.store._queue_purge_txn(txn, room_id, **kwargs),
            )
        )

    def _has_edges(self, event_id: str) -> bool:
        return bool(get_event_edges_backward_batch([event_id]).get(event_id))

    def _timeline(self, room_id: str) -> list[str]:
        rows = page_stream(room_id, None, None, backwards=False, limit=100)
        assert rows is not None
        return [row[0] for row in rows]

    def test_purge_history(self) -> None:
        """
        Purging a room history will delete everything before the topological point.
        """
        # Send four messages to the room
        first = self.helper.send(self.room_id, body="test1")
        second = self.helper.send(self.room_id, body="test2")
        third = self.helper.send(self.room_id, body="test3")
        last = self.helper.send(self.room_id, body="test4")

        # Get the topological token
        token = self.get_success(
            self.store.get_topological_token_for_event(last["event_id"])
        )
        token_str = self.get_success(token.to_string(self.hs.get_datastores().main))

        # Purge everything before this topological token
        self.get_success(
            self._storage_controllers.purge_events.purge_history(
                self.room_id, token_str, True
            )
        )

        # 1-3 should fail and last will succeed, meaning that 1-3 are deleted
        # and last is not.
        self.get_failure(self.store.get_event(first["event_id"]), NotFoundError)
        self.get_failure(self.store.get_event(second["event_id"]), NotFoundError)
        self.get_failure(self.store.get_event(third["event_id"]), NotFoundError)
        self.get_success(self.store.get_event(last["event_id"]))

        # The purged history can be fetched again from other servers, starting
        # from the newest purged event.
        points = self.get_success(
            self.store.get_backfill_points_in_room(self.room_id, 1000, limit=10)
        )
        self.assertEqual([event_id for event_id, _ in points], [third["event_id"]])

    def test_purge_history_in_unsupported_room_version(self) -> None:
        """History of a room whose version we no longer support can be purged."""
        self.helper.send(self.room_id, body="old")
        last = self.helper.send(self.room_id, body="last")
        self.get_success(
            self.store.db_pool.simple_update_one(
                table="rooms",
                keyvalues={"room_id": self.room_id},
                updatevalues={"room_version": "no-longer-supported"},
                desc="test_set_unsupported_room_version",
            )
        )
        token = self.get_success(
            self.store.get_topological_token_for_event(last["event_id"])
        )
        token_str = self.get_success(token.to_string(self.store))

        self.get_success(
            self._storage_controllers.purge_events.purge_history(
                self.room_id, token_str, True
            )
        )

    def test_purge_retries_contention(self) -> None:
        """All of the deletes are run again if mtxdb was busy for one of them."""
        event_id = self.helper.send(self.room_id, body="purged")["event_id"]
        last = self.helper.send(self.room_id, body="last")["event_id"]

        with patch.object(
            purge_events_module,
            "delete_event_to_state_group_batch",
            side_effect=[BlockingIOError("busy"), None],
        ) as delete_mappings:
            self.get_success(
                self._storage_controllers.purge_events.purge_history(
                    self.room_id, self._token_before(last), True
                )
            )

        self.assertEqual(delete_mappings.call_count, 2)
        self.assertEqual(get_event_statuses([event_id]), {})
        self.assertEqual(self._queued_purges(), [])

    def test_purged_redaction_is_replaced_by_the_next_one(self) -> None:
        """A purge keeps state events but may delete their redactions."""
        room_id = self.helper.create_room_as(self.user_id)
        topic = self.helper.send_state(room_id, "m.room.topic", {"topic": "t"})[
            "event_id"
        ]

        def redact() -> str:
            channel = self.make_request("POST", f"/rooms/{room_id}/redact/{topic}", {})
            self.assertEqual(channel.code, 200, channel.json_body)
            # Redactions of an event are ordered by when they were received.
            self.reactor.advance(1)
            return channel.json_body["event_id"]

        def purge_before(event_id: str) -> None:
            token = self.get_success(
                self.store.get_topological_token_for_event(event_id)
            )
            self.get_success(
                self._storage_controllers.purge_events.purge_history(
                    room_id, self.get_success(token.to_string(self.store)), True
                )
            )

        def saved() -> str | None:
            """The redaction in the event's record."""
            [record] = mtxdb_engine.event_json_body_get([(room_id, topic)])
            assert record is not None
            tag = _parse_event_json_record(record)[2].get(_TAG_REDACTED_BY)
            return tag.decode() if tag else None

        first = redact()
        between = self.helper.send(room_id, body="between")["event_id"]
        second = redact()
        last = self.helper.send(room_id, body="last")["event_id"]
        self.assertEqual(saved(), first)

        purge_before(between)
        self.assertEqual(saved(), second)

        purge_before(last)
        self.assertIsNone(saved())

    def test_nothing_is_deleted_from_mtxdb_if_the_purge_rolls_back(self) -> None:
        """mtxdb is not part of the SQL transaction, so it must wait for the commit."""
        room_id = self.helper.create_room_as(self.user_id)
        event_id = self.helper.send(room_id, body="purged")["event_id"]
        last = self.helper.send(room_id, body="last")["event_id"]
        token_str = self._token_before(last)

        original_execute = LoggingTransaction.execute

        def failing_execute(
            txn: LoggingTransaction, sql: str, *args: Any, **kwargs: Any
        ) -> Any:
            # This runs after the purge is queued, and before the temp-table drop
            # that would commit on SQLite.
            if sql.startswith("UPDATE room_depth"):
                raise RuntimeError("purge failed late")
            return original_execute(txn, sql, *args, **kwargs)

        with patch.object(LoggingTransaction, "execute", failing_execute):
            self.get_failure(
                self._storage_controllers.purge_events.purge_history(
                    room_id, token_str, True
                ),
                RuntimeError,
            )

        self.assertEqual(set(get_event_statuses([event_id])), {event_id})
        self.assertEqual(self._queued_purges(), [])

        # A purge that commits removes it.
        self.get_success(
            self._storage_controllers.purge_events.purge_history(
                room_id, token_str, True
            )
        )
        self.assertEqual(get_event_statuses([event_id]), {})

    def test_failed_purge_stays_queued_and_is_finished_later(self) -> None:
        first = self.helper.send(self.room_id, body="first")["event_id"]
        second = self.helper.send(self.room_id, body="second")["event_id"]
        last = self.helper.send(self.room_id, body="last")["event_id"]
        second_group = mtxdb_engine.get_event_state_groups([second])[0]
        self.assertIsNotNone(second_group)

        with patch.object(
            purge_events_module,
            "delete_event_json_batch",
            side_effect=RuntimeError("mtxdb unavailable"),
        ):
            self.get_failure(
                self._storage_controllers.purge_events.purge_history(
                    self.room_id, self._token_before(last), True
                ),
                RuntimeError,
            )
        self.assertEqual(self._queued_purges(), [self.room_id])

        # `second` comes back before the retry, so its records are live again.
        self.get_success(
            self.store.db_pool.simple_insert(
                "events",
                {
                    "event_id": second,
                    "room_id": self.room_id,
                    "type": EventTypes.Message,
                    "topological_ordering": 1,
                    "depth": 1,
                    "stream_ordering": -1000,
                    "processed": True,
                    "outlier": False,
                    "sender": self.user_id,
                },
            )
        )

        self.get_success(self.store.finish_purges())
        self.assertEqual(self._queued_purges(), [])
        self.assertEqual(set(get_event_statuses([first, second])), {second})
        self.assertEqual(mtxdb_engine.get_event_state_groups([second])[0], second_group)

    def test_history_retry_schedules_original_state_groups(self) -> None:
        """A retry rechecks candidates after the original mappings are removed."""
        # A state change gives the purged event a group not shared by the cutoff.
        event = self.helper.send_state(self.room_id, "m.room.topic", {"topic": "old"})
        event_id = event["event_id"]
        group = mtxdb_engine.get_event_state_groups([event_id])[0]
        self.helper.send_state(self.room_id, "m.room.topic", {"topic": "new"})
        last = self.helper.send(self.room_id, body="cutoff")["event_id"]
        token = self.get_success(self.store.get_topological_token_for_event(last))
        token_str = self.get_success(token.to_string(self.store))
        with patch.object(
            purge_events_module,
            "delete_event_to_state_group_batch",
            side_effect=RuntimeError("unavailable"),
        ):
            self.get_failure(
                self._storage_controllers.purge_events.purge_history(
                    self.room_id, token_str, True
                ),
                RuntimeError,
            )
        # If scheduling fails after removing mappings, retain the candidates
        # and retry them even though neither SQL events nor mappings remain.
        with patch.object(
            self.state_deletion_store,
            "mark_state_groups_as_pending_deletion",
            side_effect=RuntimeError("cannot schedule deletion"),
        ):
            self.get_failure(self.store.finish_purges(), RuntimeError)
        self.assertIsNone(mtxdb_engine.get_event_state_groups([event_id])[0])
        self.get_success(self.store.finish_purges())
        pending = self.get_success(
            self.state_deletion_store.db_pool.simple_select_list(
                "state_groups_pending_deletion", {"state_group": group}, ["state_group"]
            )
        )
        self.assertTrue(pending)

    def test_room_purge_retry_deletes_original_event_mappings(self) -> None:
        """Retry the original queued IDs even after their SQL rows are gone."""
        room_id = self.helper.create_room_as(self.user_id)
        event_id = self.helper.send(room_id, body="purged")["event_id"]
        self.assertIsNotNone(mtxdb_engine.get_event_state_groups([event_id])[0])
        controller = self._storage_controllers.purge_events

        with (
            patch.object(
                purge_events_module,
                "delete_event_to_state_group_batch",
                side_effect=RuntimeError("mapping deletion unavailable"),
            ),
            patch.object(
                self.state_store,
                "purge_room_state",
                wraps=self.state_store.purge_room_state,
            ) as purge_room_state,
        ):
            self.get_failure(controller.purge_room(room_id), RuntimeError)
        purge_room_state.assert_called_once()
        self.assertEqual(
            self.get_success(
                self.store.db_pool.simple_select_list(
                    "events", {"event_id": event_id}, ["event_id"]
                )
            ),
            [],
        )
        self.assertIsNotNone(mtxdb_engine.get_event_state_groups([event_id])[0])

        # The second request cannot rediscover event_id from SQL. It must use
        # the first request's durable cleanup row.
        self.get_success(controller.purge_room(room_id))
        self.assertIsNone(mtxdb_engine.get_event_state_groups([event_id])[0])
        self.assertEqual(
            self.get_success(
                self.store.db_pool.simple_select_list(
                    "embedded_purge_cleanup", {"room_id": room_id}, ["purge_id"]
                )
            ),
            [],
        )

    def test_history_purge_retry_deletes_retained_event_mapping(self) -> None:
        """Retained outliers must also lose their original state mappings."""
        retained = self.helper.send(self.room_id, body="retained")["event_id"]
        last = self.helper.send(self.room_id, body="last")["event_id"]
        token = self.get_success(self.store.get_topological_token_for_event(last))
        token_str = self.get_success(token.to_string(self.store))
        controller = self._storage_controllers.purge_events
        self.assertIsNotNone(mtxdb_engine.get_event_state_groups([retained])[0])

        with patch.object(
            purge_events_module,
            "delete_event_to_state_group_batch",
            side_effect=RuntimeError("mapping deletion unavailable"),
        ):
            self.get_failure(
                controller.purge_history(self.room_id, token_str, False), RuntimeError
            )
        self.assertTrue(
            self.get_success(
                self.store.db_pool.simple_select_one_onecol(
                    "events", {"event_id": retained}, "outlier"
                )
            )
        )
        self.assertIsNotNone(mtxdb_engine.get_event_state_groups([retained])[0])

        self.get_success(controller.purge_history(self.room_id, token_str, False))
        self.assertIsNone(mtxdb_engine.get_event_state_groups([retained])[0])

    def test_purge_only_finishes_purges_of_its_room(self) -> None:
        """Events may be being persisted in the other rooms."""
        other_room = self.helper.create_room_as(self.user_id)
        self._queue_purge(self.room_id, deleted_event_ids=["$this-room"])
        self._queue_purge(other_room, deleted_event_ids=["$other-room"])
        last = self.helper.send(self.room_id, body="last")["event_id"]

        self.get_success(
            self._storage_controllers.purge_events.purge_history(
                self.room_id, self._token_before(last), True
            )
        )
        self.assertEqual(self._queued_purges(), [other_room])

    def test_a_failing_purge_does_not_stop_the_others(self) -> None:
        self._queue_purge("!failing:server", deleted_event_ids=["$failing"])
        self._queue_purge("!working:server", deleted_event_ids=["$working"])
        attempted: list[str] = []

        def delete(engine_name: str | None, event_ids: list[str]) -> None:
            attempted.extend(event_ids)
            if "$failing" in event_ids:
                raise RuntimeError("mtxdb unavailable")

        with patch.object(purge_events_module, "delete_event_json_batch", delete):
            self.get_failure(self.store.finish_purges(), RuntimeError)

        self.assertCountEqual(attempted, ["$failing", "$working"])
        self.assertEqual(self._queued_purges(), ["!failing:server"])

    def test_cleanup_without_a_recorded_room_is_finished_at_startup(self) -> None:
        """Queued rows from before the room was recorded are only drained by
        the startup pass, which selects every row."""
        first = self.helper.send(self.room_id, body="first")["event_id"]
        last = self.helper.send(self.room_id, body="last")["event_id"]
        self.get_success(
            self.store.purge_history(self.room_id, self._token_before(last), True)
        )
        self.get_success(
            self.store.db_pool.simple_update_one(
                "embedded_purge_cleanup",
                keyvalues={"room_id": self.room_id},
                updatevalues={"room_id": None},
                desc="forget_room",
            )
        )
        self.assertEqual(self._queued_purges(), [None])
        self.assertEqual(set(get_event_statuses([first])), {first})

        # As at startup, before the writer serves traffic.
        self.get_success(self.store.finish_purges())
        self.assertEqual(self._queued_purges(), [])
        self.assertEqual(get_event_statuses([first]), {})

    def test_retained_outlier_status_is_retried(self) -> None:
        retained = self.helper.send(self.room_id, body="retained")["event_id"]
        restored = self.helper.send(self.room_id, body="restored")["event_id"]
        self.get_success(
            self.store.db_pool.simple_update_one(
                "events", {"event_id": retained}, {"outlier": True}, "mark_outlier"
            )
        )
        self._queue_purge(self.room_id, retained_event_ids=[retained, restored])
        with patch.object(
            purge_events_module,
            "patch_event_statuses",
            side_effect=RuntimeError("unavailable"),
        ):
            self.get_failure(self.store.finish_purges(), RuntimeError)
        self.assertFalse(get_event_statuses([retained])[retained].outlier)
        self.get_success(self.store.finish_purges())
        statuses = get_event_statuses([retained, restored])
        self.assertTrue(statuses[retained].outlier)
        self.assertFalse(statuses[restored].outlier)

    def test_deleted_event_state_mapping_is_retried(self) -> None:
        existing = self.helper.send(self.room_id, body="existing")["event_id"]
        (group,) = mtxdb_engine.get_event_state_groups([existing])
        assert group is not None
        event_id = "$deleted-mapping-test"
        mtxdb_engine.set_event_state_groups([(event_id, group)])
        self._queue_purge(self.room_id, deleted_event_ids=[event_id])
        with patch.object(
            purge_events_module,
            "delete_event_to_state_group_batch",
            side_effect=RuntimeError("unavailable"),
        ):
            self.get_failure(self.store.finish_purges(), RuntimeError)
        self.assertIsNotNone(mtxdb_engine.get_event_state_groups([event_id])[0])
        self.get_success(self.store.finish_purges())
        self.assertIsNone(mtxdb_engine.get_event_state_groups([event_id])[0])

    def test_history_purge_waits_for_event_persistence(self) -> None:
        """History purge holds the new-event lock across the SQL and mtxdb deletes."""
        store = self.store
        first = self.helper.send(self.room_id, body="first")["event_id"]
        second = self.helper.send(self.room_id, body="second")["event_id"]
        last = self.helper.send(self.room_id, body="last")["event_id"]
        token = self.get_success(store.get_topological_token_for_event(last))
        token_str = self.get_success(token.to_string(store))
        locks = self.hs.get_worker_locks_handler()

        # Something is persisting events in the room.
        persist_lock = locks.acquire_read_write_lock(
            NEW_EVENT_DURING_PURGE_LOCK_NAME, self.room_id, write=False
        )
        self.get_success(persist_lock.__aenter__())

        deletes: list[None] = []
        original_delete = purge_events_module._delete_purged

        def delete(*args: Any) -> None:
            original_delete(*args)
            deletes.append(None)

        # Whether events could be persisted while state groups are being marked.
        could_persist: list[bool] = []
        original_mark = self.state_deletion_store.mark_state_groups_as_pending_deletion

        async def mark(state_groups: Any) -> None:
            lock = await store.try_acquire_read_write_lock(
                NEW_EVENT_DURING_PURGE_LOCK_NAME, self.room_id, write=False
            )
            could_persist.append(lock is not None)
            if lock is not None:
                await lock.release()
            await original_mark(state_groups)

        with (
            patch.object(purge_events_module, "_delete_purged", delete),
            patch.object(
                self.state_deletion_store,
                "mark_state_groups_as_pending_deletion",
                mark,
            ),
        ):
            purge = defer.ensureDeferred(
                self._storage_controllers.purge_events.purge_history(
                    self.room_id, token_str, True
                )
            )
            self.pump(0.1)
            # Purge must not commit SQL deletions before it can hold the write lock.
            self.assertEqual(
                self.get_success(
                    store.db_pool.simple_select_one_onecol(
                        "events", {"event_id": second}, "event_id", allow_none=True
                    )
                ),
                second,
            )
            self.assertNoResult(purge)
            self.assertEqual(deletes, [])
            self.assertEqual(set(get_event_statuses([first, second])), {first, second})

            self.get_success(persist_lock.__aexit__(None, None, None))
            self.get_success(purge)

        self.assertEqual(len(deletes), 1)
        # The lock is held until the last step, and released afterwards.
        self.assertTrue(could_persist)
        self.assertFalse(any(could_persist))
        lock = self.get_success(
            store.try_acquire_read_write_lock(
                NEW_EVENT_DURING_PURGE_LOCK_NAME, self.room_id, write=False
            )
        )
        assert lock is not None
        self.get_success(lock.release())
        self.assertIsNone(
            self.get_success(
                store.db_pool.simple_select_one_onecol(
                    "events", {"event_id": second}, "event_id", allow_none=True
                )
            )
        )

    def test_purge_history_writes_rotation_watermark_before_summary_adjustment(
        self,
    ) -> None:
        """Purge rewrites the rotation watermark row (not merely locks it)
        after it knows there are events to delete, but before any destructive
        SQL and the `event_push_summary` decrement.

        Rotation and purge both run at REPEATABLE READ, so a lock that leaves
        the row unmodified would let an in-flight rotation commit counts for
        rows purge has deleted. Taking the write before the deletes also keeps
        a long purge from being retried from scratch by a rotation that commits
        while it runs. Taking it after `events_to_purge` is populated avoids
        holding the lock for purges with nothing to delete.
        """
        self.helper.send(self.room_id, body="test1")
        last = self.helper.send(self.room_id, body="test2")
        token = self.get_success(
            self.store.get_topological_token_for_event(last["event_id"])
        )
        token_str = self.get_success(token.to_string(self.store))

        statements: list[str] = []
        original_execute = LoggingTransaction.execute

        def record_execute(
            txn: LoggingTransaction, sql: str, *args: Any, **kwargs: Any
        ) -> Any:
            statements.append(" ".join(sql.split()))
            return original_execute(txn, sql, *args, **kwargs)

        with patch.object(LoggingTransaction, "execute", record_execute):
            self.get_success(
                self._storage_controllers.purge_events.purge_history(
                    self.room_id, token_str, True
                )
            )

        write = next(
            i
            for i, sql in enumerate(statements)
            if sql.startswith("UPDATE event_push_summary_stream_ordering")
        )
        adjust = next(
            i
            for i, sql in enumerate(statements)
            if "FROM event_push_actions AS epa" in sql
        )
        populated = next(
            i
            for i, sql in enumerate(statements)
            if sql.startswith("INSERT INTO events_to_purge")
        )
        first_delete = next(
            i for i, sql in enumerate(statements) if sql.startswith("DELETE FROM")
        )
        delete = next(
            i
            for i, sql in enumerate(statements)
            if sql.startswith("DELETE FROM event_push_actions")
        )
        self.assertLess(populated, write, statements)
        self.assertLess(write, first_delete, statements)
        self.assertLess(write, adjust, statements)
        self.assertLess(adjust, delete, statements)

    def test_purge_history_wont_delete_extrems(self) -> None:
        """
        Purging a room history will delete everything before the topological point.
        """
        # Send four messages to the room
        first = self.helper.send(self.room_id, body="test1")
        second = self.helper.send(self.room_id, body="test2")
        third = self.helper.send(self.room_id, body="test3")
        last = self.helper.send(self.room_id, body="test4")

        # Set the topological token higher than it should be
        token = self.get_success(
            self.store.get_topological_token_for_event(last["event_id"])
        )
        assert token.topological is not None
        event = f"t{token.topological + 1}.{token.timestamp}.{token.stream + 1}"

        # Purge everything before this topological token
        f = self.get_failure(
            self._storage_controllers.purge_events.purge_history(
                self.room_id, event, True
            ),
            SynapseError,
        )
        self.assertIn("greater than forward", f.value.args[0])

        # Try and get the events
        self.get_success(self.store.get_event(first["event_id"]))
        self.get_success(self.store.get_event(second["event_id"]))
        self.get_success(self.store.get_event(third["event_id"]))
        self.get_success(self.store.get_event(last["event_id"]))

    def test_purge_room(self) -> None:
        """
        Purging a room will delete everything about it.
        """
        # Send four messages to the room
        first = self.helper.send(self.room_id, body="test1")

        # Get the current room state.
        create_event = self.get_success(
            self._storage_controllers.state.get_current_state_event(
                self.room_id, "m.room.create", ""
            )
        )
        assert create_event is not None

        # Purge everything before this topological token
        self.get_success(
            self._storage_controllers.purge_events.purge_room(self.room_id)
        )

        # The events aren't found.
        self.store._invalidate_local_get_event_cache(create_event.event_id)
        self.get_failure(self.store.get_event(create_event.event_id), NotFoundError)
        self.get_failure(self.store.get_event(first["event_id"]), NotFoundError)

    def test_purge_room_clears_embedded_auth_chain(self) -> None:
        engine = self.store._embedded_db_engine

        room_id = self.helper.create_room_as(self.user_id)
        event_id = self.helper.send(room_id, body="auth chain event")["event_id"]

        # Model a pre-cutover SQL snapshot. Runtime mtxdb writes no longer
        # populate event_auth, but the table can still hold rows from before
        # migration and purge must erase those rows for privacy.
        self.get_success(
            self.store.db_pool.simple_insert(
                table="event_auth",
                values={
                    "event_id": event_id,
                    "room_id": room_id,
                    "auth_id": "$old-auth-event",
                },
            )
        )

        expected_auth = get_auth_event_ids_batch(engine, room_id, [event_id])
        self.assertTrue(expected_auth.get(event_id))
        short_id = resolve_event_ids_to_short_ids(engine, room_id, [event_id])[0]
        assert short_id is not None
        self.assertEqual(
            resolve_short_ids_to_event_ids(engine, room_id, [short_id]),
            [event_id],
        )

        self.get_success(self._storage_controllers.purge_events.purge_room(room_id))

        sql_auth_rows = self.get_success(
            self.store.db_pool.simple_select_list(
                table="event_auth",
                keyvalues={"event_id": event_id},
                retcols=("auth_id",),
            )
        )
        self.assertEqual(sql_auth_rows, [])

        self.assertEqual(
            resolve_event_ids_to_short_ids(engine, room_id, [event_id]),
            [None],
        )
        self.assertEqual(
            resolve_short_ids_to_event_ids(engine, room_id, [short_id]),
            [None],
        )

    @patch.dict("os.environ", {"SYNAPSE_MTXDB_TIMELINE": "write"})
    def test_failed_room_purge_is_finished_at_startup(self) -> None:
        """Nothing of the room may be left in mtxdb if the purge is cut short after
        its SQL transactions have committed."""
        room_id = self.helper.create_room_as(self.user_id)
        event_id = self.helper.send(room_id, body="purged")["event_id"]
        self.assertTrue(self._has_edges(event_id))
        self.assertIn(event_id, self._timeline(room_id))

        with (
            patch.object(
                purge_events_module,
                "purge_event_edges_room",
                side_effect=RuntimeError("mtxdb unavailable"),
            ),
            patch.object(
                self.state_store,
                "purge_room_state",
                wraps=self.state_store.purge_room_state,
            ) as purge_room_state,
        ):
            self.get_failure(
                self._storage_controllers.purge_events.purge_room(room_id),
                RuntimeError,
            )
        # The rest of the purge has gone ahead.
        purge_room_state.assert_called_once()
        self.assertTrue(self._has_edges(event_id))
        self.assertIn(event_id, self._timeline(room_id))
        self.assertEqual(set(self._queued_purges()), {room_id})

        # As at startup.
        self.get_success(self.store.finish_purges())
        self.assertFalse(self._has_edges(event_id))
        self.assertEqual(self._timeline(room_id), [])
        self.assertEqual(self._queued_purges(), [])
        # Events can be stored in the room again.
        self.store.check_room_purge_is_finished(room_id)

    def test_no_events_are_stored_in_a_half_purged_room(self) -> None:
        """Otherwise finishing the purge would have to keep the old edges, as it
        could not tell them from the new ones."""
        room_id = self.helper.create_room_as(self.user_id)
        event_id = self.helper.send(room_id, body="purged")["event_id"]
        event = self.get_success(self.store.get_event(event_id))
        controllers = self._storage_controllers
        assert controllers.persistence is not None
        context = EventContext.for_outlier(controllers)
        event.internal_metadata.outlier = True

        with patch.object(
            purge_events_module,
            "purge_event_edges_room",
            side_effect=RuntimeError("mtxdb unavailable"),
        ):
            self.get_failure(controllers.purge_events.purge_room(room_id), RuntimeError)
        # Even if the first attempt to finish it fails as well.
        with patch.object(
            purge_events_module,
            "delete_event_json_batch",
            side_effect=RuntimeError("mtxdb unavailable"),
        ):
            self.get_failure(self.store.finish_purges(room_id), RuntimeError)

        failure = self.get_failure(
            controllers.persistence.persist_event(event, context), SynapseError
        )
        self.assertEqual(failure.value.code, 503)
        self.assertEqual(get_event_statuses([event_id]), {})
        # Other rooms are not affected.
        self.helper.send(self.room_id, body="elsewhere")

        self.get_success(controllers.purge_events.purge_room(room_id))
        self.assertFalse(self._has_edges(event_id))
        self.assertEqual(self._queued_purges(), [])
        # As when the room is joined again.
        self.get_success(
            self.store.maybe_store_room_on_outlier_membership(
                room_id, event.room_version
            )
        )
        self.get_success(controllers.persistence.persist_event(event, context))
        self.assertEqual(set(get_event_statuses([event_id])), {event_id})

    @contextmanager
    def _without_mtxdb(self, room_id: str) -> Iterator[None]:
        """Purge as if mtxdb was not configured. The state groups of the room's
        events are in SQL then."""
        event_ids = self.get_success(
            self.store.db_pool.simple_select_onecol(
                "events", {"room_id": room_id}, "event_id"
            )
        )
        state_groups = get_state_group_for_events_batch(
            self.store._embedded_db_engine, event_ids
        )
        delete_event_to_state_group_batch(self.store._embedded_db_engine, event_ids)
        self.get_success(
            self.store.db_pool.simple_insert_many(
                "event_to_state_groups",
                keys=("event_id", "state_group"),
                values=list(state_groups.items()),
                desc="test_insert",
            )
        )
        unavailable = RuntimeError("mtxdb is not configured")
        with (
            patch.object(self.store, "_embedded_db_engine", None),
            patch.object(self.store, "_embedded_event_json_enabled", False),
            patch.object(self.state_store, "_embedded_db_engine", None),
            patch.object(
                purge_events_module,
                "get_state_group_for_events_batch",
                side_effect=unavailable,
            ),
            patch.object(
                purge_events_module, "_delete_purged", side_effect=unavailable
            ),
        ):
            yield

    def test_purge_history_without_mtxdb(self) -> None:
        """Nothing is queued, and the state groups are cleaned up in SQL.

        This still reads the room's edges from mtxdb, as they are nowhere else: a
        history purge cannot run without it, and the server does not start without
        it. Only the rest of the purge is as if it was not configured."""
        self.helper.send_state(self.room_id, "m.room.topic", {"topic": "old"})
        first = self.helper.send(self.room_id, body="first")["event_id"]
        self.helper.send_state(self.room_id, "m.room.topic", {"topic": "new"})
        last = self.helper.send(self.room_id, body="last")["event_id"]
        token = self._token_before(last)

        with self._without_mtxdb(self.room_id):
            [first_group, last_group] = [
                self.get_success(self.store._get_state_group_for_event(event_id))
                for event_id in (first, last)
            ]
            self.get_success(
                self._storage_controllers.purge_events.purge_history(
                    self.room_id, token, True
                )
            )
            self.assertIsNone(
                self.get_success(self.store._get_state_group_for_event(first))
            )
        self.get_failure(self.store.get_event(first), NotFoundError)
        self.assertEqual(self._queued_purges(), [])

        # The state groups which only the purged events used are to be deleted.
        pending = self.get_success(
            self.store.db_pool.simple_select_onecol(
                "state_groups_pending_deletion", None, "state_group"
            )
        )
        self.assertIn(first_group, pending)
        self.assertNotIn(last_group, pending)

    def test_purge_room_without_mtxdb(self) -> None:
        room_id = self.helper.create_room_as(self.user_id)
        event_id = self.helper.send(room_id, body="purged")["event_id"]

        with self._without_mtxdb(room_id):
            self.get_success(self._storage_controllers.purge_events.purge_room(room_id))
        self.get_failure(self.store.get_event(event_id), NotFoundError)
        self.assertEqual(self._queued_purges(), [])
        # Nothing is left to finish, so events can be stored in the room again.
        self.store.check_room_purge_is_finished(room_id)

    def test_room_purge_deletes_edges_without_events(self) -> None:
        room_id = "!edges-only:server"
        put_event_edges_batch([(room_id, "$edges-only", ["$parent"], [])])
        self.assertTrue(self._has_edges("$edges-only"))

        self.get_success(self._storage_controllers.purge_events.purge_room(room_id))
        self.assertFalse(self._has_edges("$edges-only"))

    @patch.dict("os.environ", {"SYNAPSE_MTXDB_TIMELINE": "write"})
    def test_finishing_a_purge_keeps_what_is_live_in_the_room(self) -> None:
        """A history purge leaves the room in use, and events which were purged can
        have been stored again since."""
        old = self.helper.send(self.room_id, body="old")["event_id"]
        live = self.helper.send(self.room_id, body="live")["event_id"]
        self.assertEqual(self._timeline(self.room_id)[-2:], [old, live])
        for table in ("events", "event_forward_extremities"):
            self.get_success(
                self.store.db_pool.simple_delete(
                    table, {"event_id": old}, "test_delete"
                )
            )
        self._queue_purge(self.room_id, deleted_event_ids=[old, live])

        self.get_success(self.store.finish_purges())
        self.assertEqual(self._queued_purges(), [])
        self.assertEqual(self._timeline(self.room_id), [live])
        self.assertTrue(self._has_edges(live))
        self.assertEqual(set(get_event_statuses([old, live])), {live})

    @patch.dict("os.environ", {"SYNAPSE_MTXDB_TIMELINE": "write"})
    def test_history_purge_removes_events_from_the_timeline(self) -> None:
        """Both the deleted events and those kept as outliers, also on a retry."""
        room_id = self.helper.create_room_as(self.user_id)
        self.helper.send(room_id, body="old")
        last = self.helper.send(room_id, body="last")["event_id"]
        self.assertGreater(len(self._timeline(room_id)), 2)

        with patch.object(
            purge_events_module,
            "remove_timeline_events",
            side_effect=RuntimeError("mtxdb unavailable"),
        ):
            self.get_failure(
                self._storage_controllers.purge_events.purge_history(
                    room_id, self._token_before(last), True
                ),
                RuntimeError,
            )
        self.assertGreater(len(self._timeline(room_id)), 2)

        self.get_success(self.store.finish_purges())
        self.assertEqual(self._timeline(room_id), [last])

    def test_history_purge_looks_for_unused_state_groups_once(self) -> None:
        self.helper.send_state(self.room_id, "m.room.topic", {"topic": "old"})
        last = self.helper.send(self.room_id, body="last")["event_id"]
        controller = self._storage_controllers.purge_events

        with patch.object(
            controller,
            "_find_unreferenced_groups",
            wraps=controller._find_unreferenced_groups,
        ) as find_groups:
            self.get_success(
                controller.purge_history(self.room_id, self._token_before(last), True)
            )
        find_groups.assert_called_once()

    def test_purge_history_deletes_unmigrated_sql_state_group_rows(self) -> None:
        """A purged event whose `event_to_state_groups` row is still SQL-only
        (the SQL -> mtxdb migration retains SQL rows and may not have reached
        it) must lose that row too, or the migration -- or turning the
        embedded engine off -- would resurrect the purged event's mapping."""
        engine = self.store._embedded_db_engine
        room_id = self.helper.create_room_as(self.user_id)
        first = self.helper.send(room_id, body="unmigrated")
        last = self.helper.send(room_id, body="last")
        first_id = first["event_id"]

        # Turn `first`'s mapping back into the pre-migration shape: present in
        # SQL only.
        state_group = get_state_group_for_events_batch(engine, [first_id])[first_id]
        delete_event_to_state_group_batch(engine, [first_id])
        self.get_success(
            self.store.db_pool.simple_upsert(
                table="event_to_state_groups",
                keyvalues={"event_id": first_id},
                values={"state_group": state_group},
            )
        )

        token = self.get_success(
            self.store.get_topological_token_for_event(last["event_id"])
        )
        token_str = self.get_success(token.to_string(self.hs.get_datastores().main))
        self.get_success(
            self._storage_controllers.purge_events.purge_history(
                room_id, token_str, True
            )
        )

        rows = self.get_success(
            self.store.db_pool.simple_select_list(
                table="event_to_state_groups",
                keyvalues={"event_id": first_id},
                retcols=("state_group",),
            )
        )
        self.assertEqual(rows, [])

    def test_purge_history_deletes_state_groups(self) -> None:
        """Test that unreferenced state groups get cleaned up after purge"""

        # Send four state changes to the room.
        first = self.helper.send_state(
            self.room_id, event_type="m.foo", body={"test": 1}
        )
        second = self.helper.send_state(
            self.room_id, event_type="m.foo", body={"test": 2}
        )
        third = self.helper.send_state(
            self.room_id, event_type="m.foo", body={"test": 3}
        )
        last = self.helper.send_state(
            self.room_id, event_type="m.foo", body={"test": 4}
        )

        # Get references to the state groups
        event_to_groups = self.get_success(
            self.store._get_state_group_for_events(
                [
                    first["event_id"],
                    second["event_id"],
                    third["event_id"],
                    last["event_id"],
                ]
            )
        )

        # Get the topological token
        token = self.get_success(
            self.store.get_topological_token_for_event(last["event_id"])
        )
        token_str = self.get_success(token.to_string(self.hs.get_datastores().main))

        # Purge everything before this topological token
        self.get_success(
            self._storage_controllers.purge_events.purge_history(
                self.room_id, token_str, True
            )
        )

        # Advance so that the background jobs to delete the state groups runs
        self.reactor.advance(
            1 + self.state_deletion_store.DELAY_BEFORE_DELETION_MS / 1000
        )

        # We expect all the state groups associated with events above, except
        # the last one, should return no state.
        state_groups = self.get_success(
            self.state_store._get_state_groups_from_groups(
                list(event_to_groups.values()), StateFilter.all()
            )
        )
        first_state = state_groups[event_to_groups[first["event_id"]]]
        second_state = state_groups[event_to_groups[second["event_id"]]]
        third_state = state_groups[event_to_groups[third["event_id"]]]
        last_state = state_groups[event_to_groups[last["event_id"]]]

        self.assertEqual(first_state, {})
        self.assertEqual(second_state, {})
        self.assertEqual(third_state, {})
        self.assertNotEqual(last_state, {})

    def test_purge_unreferenced_state_group(self) -> None:
        """Test that purging a room also gets rid of unreferenced state groups
        it encounters during the purge.

        This is important, as otherwise these unreferenced state groups get
        "de-deltaed" during the purge process, consuming lots of disk space.
        """

        self.helper.send(self.room_id, body="test1")
        state1 = self.helper.send_state(
            self.room_id, "org.matrix.test", body={"number": 2}
        )
        state2 = self.helper.send_state(
            self.room_id, "org.matrix.test", body={"number": 3}
        )
        self.helper.send(self.room_id, body="test4")
        last = self.helper.send(self.room_id, body="test5")

        # Create an unreferenced state group that has a prev group of one of the
        # to-be-purged events.
        prev_group = self.get_success(
            self.store._get_state_group_for_event(state1["event_id"])
        )
        unreferenced_state_group = self.get_success(
            self.state_store.store_state_group(
                event_id=last["event_id"],
                room_id=self.room_id,
                room_version=RoomVersions.V1,
                prev_group=prev_group,
                delta_ids={("org.matrix.test", ""): state2["event_id"]},
                current_state_ids=None,
            )
        )

        # Get the topological token
        token = self.get_success(
            self.store.get_topological_token_for_event(last["event_id"])
        )
        token_str = self.get_success(token.to_string(self.hs.get_datastores().main))

        # Purge everything before this topological token
        self.get_success(
            self._storage_controllers.purge_events.purge_history(
                self.room_id, token_str, True
            )
        )

        # Advance so that the background jobs to delete the state groups runs
        self.reactor.advance(
            1 + self.state_deletion_store.DELAY_BEFORE_DELETION_MS / 1000
        )

        # We expect that the unreferenced state group has been deleted from all tables.
        row = self.get_success(
            self.state_store.db_pool.simple_select_one_onecol(
                table="state_groups",
                keyvalues={"id": unreferenced_state_group},
                retcol="id",
                allow_none=True,
                desc="test_purge_unreferenced_state_group",
            )
        )
        self.assertIsNone(row)

        row = self.get_success(
            self.state_store.db_pool.simple_select_one_onecol(
                table="state_groups_state",
                keyvalues={"state_group": unreferenced_state_group},
                retcol="state_group",
                allow_none=True,
                desc="test_purge_unreferenced_state_group",
            )
        )
        self.assertIsNone(row)

        row = self.get_success(
            self.state_store.db_pool.simple_select_one_onecol(
                table="state_group_edges",
                keyvalues={"state_group": unreferenced_state_group},
                retcol="state_group",
                allow_none=True,
                desc="test_purge_unreferenced_state_group",
            )
        )
        self.assertIsNone(row)

        row = self.get_success(
            self.state_store.db_pool.simple_select_one_onecol(
                table="state_groups_pending_deletion",
                keyvalues={"state_group": unreferenced_state_group},
                retcol="state_group",
                allow_none=True,
                desc="test_purge_unreferenced_state_group",
            )
        )
        self.assertIsNone(row)

        # We expect there to now only be one state group for the room, which is
        # the state group of the last event (as the only outlier).
        state_groups = self.get_success(
            self.state_store.db_pool.simple_select_onecol(
                table="state_groups",
                keyvalues={"room_id": self.room_id},
                retcol="id",
                desc="test_purge_unreferenced_state_group",
            )
        )
        self.assertEqual(len(state_groups), 1)

    def test_clear_unreferenced_state_groups(self) -> None:
        """Test that any unreferenced state groups are automatically cleaned up."""

        self.helper.send(self.room_id, body="test1")
        state1 = self.helper.send_state(
            self.room_id, "org.matrix.test", body={"number": 2}
        )
        # Create enough state events to require multiple batches of
        # mark_unreferenced_state_groups_for_deletion_bg_update to be run. Sending
        # events is the slow part, so shrink the batch size rather than send
        # hundreds of events.
        updates = self.store.db_pool.updates
        updates.default_background_batch_size = 5
        updates.minimum_background_batch_size = 1
        for i in range(20):
            self.helper.send_state(self.room_id, "org.matrix.test", body={"number": i})
        self.helper.send(self.room_id, body="test4")
        last = self.helper.send(self.room_id, body="test5")

        # Create an unreferenced state group that has no prev group.
        unreferenced_free_state_group = self.get_success(
            self.state_store.store_state_group(
                event_id=last["event_id"],
                room_id=self.room_id,
                room_version=RoomVersions.V1,
                prev_group=None,
                delta_ids={("org.matrix.test", ""): state1["event_id"]},
                current_state_ids={("org.matrix.test", ""): ""},
            )
        )

        # Create some unreferenced state groups that have a prev group of one of the
        # existing state groups.
        prev_group = self.get_success(
            self.store._get_state_group_for_event(state1["event_id"])
        )
        unreferenced_end_state_group = self.get_success(
            self.state_store.store_state_group(
                event_id=last["event_id"],
                room_id=self.room_id,
                room_version=RoomVersions.V1,
                prev_group=prev_group,
                delta_ids={("org.matrix.test", ""): state1["event_id"]},
                current_state_ids=None,
            )
        )
        another_unreferenced_end_state_group = self.get_success(
            self.state_store.store_state_group(
                event_id=last["event_id"],
                room_id=self.room_id,
                room_version=RoomVersions.V1,
                prev_group=unreferenced_end_state_group,
                delta_ids={("org.matrix.test", ""): state1["event_id"]},
                current_state_ids=None,
            )
        )

        # Add some other unreferenced state groups which lead to a referenced state
        # group.
        # These state groups should not get deleted.
        chain_state_group = self.get_success(
            self.state_store.store_state_group(
                event_id=last["event_id"],
                room_id=self.room_id,
                room_version=RoomVersions.V1,
                prev_group=None,
                delta_ids={("org.matrix.test", ""): ""},
                current_state_ids={("org.matrix.test", ""): ""},
            )
        )
        chain_state_group_2 = self.get_success(
            self.state_store.store_state_group(
                event_id=last["event_id"],
                room_id=self.room_id,
                room_version=RoomVersions.V1,
                prev_group=chain_state_group,
                delta_ids={("org.matrix.test", ""): ""},
                current_state_ids=None,
            )
        )
        referenced_chain_state_group = self.get_success(
            self.state_store.store_state_group(
                event_id=last["event_id"],
                room_id=self.room_id,
                room_version=RoomVersions.V1,
                prev_group=chain_state_group_2,
                delta_ids={("org.matrix.test", ""): ""},
                current_state_ids=None,
            )
        )
        # get_referenced_state_groups() reads whichever backend is actually
        # authoritative for event_to_state_groups: the embedded mtxdb
        # refcount store when the embedded engine is enabled (it's
        # exclusive, not a dual-write with SQL -- see
        # embedded_event_to_state_group.py), plain SQL otherwise. Go
        # through the same production functions the real persist-events
        # path uses for whichever is active, rather than reaching into one
        # backend directly -- a raw SQL-only insert would silently stop
        # making this group look referenced the moment the embedded engine
        # is on, since real writes wouldn't touch SQL at all in that case.
        if getattr(self.store, "_embedded_db_engine", None):
            from synapse.storage.databases.main.embedded_event_to_state_group import (
                put_event_to_state_group_batch,
            )

            put_event_to_state_group_batch(
                self.store._embedded_db_engine,
                [("$new_event", referenced_chain_state_group)],
            )
        else:
            self.get_success(
                self.store.db_pool.simple_insert(
                    "event_to_state_groups",
                    {
                        "event_id": "$new_event",
                        "state_group": referenced_chain_state_group,
                    },
                )
            )

        # Insert and run the background update.
        self.get_success(
            self.store.db_pool.simple_insert(
                "background_updates",
                {
                    "update_name": _BackgroundUpdates.MARK_UNREFERENCED_STATE_GROUPS_FOR_DELETION_BG_UPDATE,
                    "progress_json": "{}",
                },
            )
        )
        self.store.db_pool.updates._all_done = False
        self.wait_for_background_updates()

        # Advance so that the background job to delete the state groups runs
        self.reactor.advance(
            1 + self.state_deletion_store.DELAY_BEFORE_DELETION_MS / 1000
        )

        # We expect that the unreferenced free state group has been deleted.
        row = self.get_success(
            self.state_store.db_pool.simple_select_one_onecol(
                table="state_groups",
                keyvalues={"id": unreferenced_free_state_group},
                retcol="id",
                allow_none=True,
                desc="test_purge_unreferenced_state_group",
            )
        )
        self.assertIsNone(row)

        # We expect that both unreferenced end state groups have been deleted.
        row = self.get_success(
            self.state_store.db_pool.simple_select_one_onecol(
                table="state_groups",
                keyvalues={"id": unreferenced_end_state_group},
                retcol="id",
                allow_none=True,
                desc="test_purge_unreferenced_state_group",
            )
        )
        self.assertIsNone(row)
        row = self.get_success(
            self.state_store.db_pool.simple_select_one_onecol(
                table="state_groups",
                keyvalues={"id": another_unreferenced_end_state_group},
                retcol="id",
                allow_none=True,
                desc="test_purge_unreferenced_state_group",
            )
        )
        self.assertIsNone(row)

        # A direct event reference to the tail protects the entire chain: none
        # of its ancestors may be deleted merely because they are not directly
        # referenced themselves.
        for state_group in (
            chain_state_group,
            chain_state_group_2,
            referenced_chain_state_group,
        ):
            row = self.get_success(
                self.state_store.db_pool.simple_select_one_onecol(
                    table="state_groups",
                    keyvalues={"id": state_group},
                    retcol="id",
                    allow_none=True,
                    desc="test_purge_referenced_state_group_chain",
                )
            )
            self.assertEqual(row, state_group)


class PurgeLocalEventsTests(HomeserverTestCase):
    """Tests that purging history with ``delete_local_events=False`` preserves
    locally-originated events while still deleting remote ones.
    """

    user_id = "@red:server"
    servlets = [room.register_servlets]

    def make_homeserver(self, reactor: MemoryReactor, clock: Clock) -> HomeServer:
        hs = self.setup_test_homeserver("server")
        return hs

    def prepare(self, reactor: MemoryReactor, clock: Clock, hs: HomeServer) -> None:
        self.store = hs.get_datastores().main
        self.state = hs.get_state_handler()
        self._storage_controllers = hs.get_storage_controllers()

    @parameterized.expand([(RoomVersions.V2,), (RoomVersions.V12,)])
    def test_purge_history_keeps_local_events(self, room_version: RoomVersion) -> None:
        """
        Purging with `delete_local_events=False` should keep local events.
        """
        room_id = self.helper.create_room_as(
            self.user_id, room_version=room_version.identifier
        )

        def inject_remote_event(*, depth: int, prev_event_id: str) -> EventBase:
            pdu = {
                "type": EventTypes.Message,
                "sender": "@bob:other.example.com",
                "room_id": room_id,
                "content": {"msgtype": "m.text", "body": "this is a message"},
                "prev_events": [prev_event_id],
                "auth_events": [],
                "depth": depth,
                "origin_server_ts": 42,
            }
            if room_version.event_format == EventFormatVersions.ROOM_V1_V2:
                # For v1/v2 rooms we need to assign our own arbitrary event ID at creation time
                # For later versions, the event ID is computed (it's a hash)
                pdu["event_id"] = "$remote_abc:other.example.com"
                # The format of prev_events was also different
                pdu["prev_events"] = [[prev_event_id, {}]]

            remote_event = make_test_pdu_event(pdu, room_version)
            context = self.get_success(self.state.compute_event_context(remote_event))
            persistence = self._storage_controllers.persistence
            assert persistence is not None
            self.get_success(persistence.persist_event(remote_event, context))
            return remote_event

        # A local event before the purge threshold
        local_event_id = self.helper.send(room_id, body="local event")["event_id"]
        local_event = self.get_success(self.store.get_event(local_event_id))

        # A remote event before the purge threshold
        remote_event = inject_remote_event(
            prev_event_id=local_event_id,
            depth=local_event.depth + 1,
        )

        # A final local event, after the cutoff, to serve as the new forward
        # extremity (so the purge doesn't refuse to delete the extremities).
        last_event_id = self.helper.send(room_id, body="new fwd extrem")["event_id"]

        token = self.get_success(
            self.store.get_topological_token_for_event(last_event_id)
        )
        token_str = self.get_success(token.to_string(self.store))

        # Purge everything before the last event, keeping local events.
        self.get_success(
            self._storage_controllers.purge_events.purge_history(
                room_id, token_str, delete_local_events=False
            )
        )

        # The remote event below the cutoff should have been deleted.
        self.get_failure(self.store.get_event(remote_event.event_id), NotFoundError)

        # Both local event must be preserved
        self.get_success(self.store.get_event(local_event_id))
        self.get_success(self.store.get_event(last_event_id))
