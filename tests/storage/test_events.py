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
from collections.abc import Iterable
from typing import Any
from unittest import mock

from twisted.internet.testing import MemoryReactor

from synapse.api.constants import EventTypes, Membership
from synapse.api.errors import NotFoundError
from synapse.api.room_versions import RoomVersions
from synapse.events import EventBase
from synapse.events.snapshot import EventContext
from synapse.rest import admin
from synapse.rest.client import login, room
from synapse.server import HomeServer
from synapse.storage.database import LoggingTransaction
from synapse.storage.databases.main import (
    embedded_common,
    embedded_event_json,
    events as events_module,
    state as state_module,
)
from synapse.storage.databases.main.embedded_common import Pool, SyncTier
from synapse.storage.databases.main.embedded_event_auth_chains import (
    ClosureCache,
    get_auth_event_ids_batch,
    get_stored_closures,
    resolve_event_ids_to_short_ids,
    resolve_short_ids_to_event_ids,
)
from synapse.storage.databases.main.embedded_event_edges import (
    purge_event_edges_room,
    put_event_edges_batch,
)
from synapse.storage.databases.main.embedded_event_status import get_event_statuses
from synapse.synapse_rust import mtxdb_engine
from synapse.types import JsonDict, StateMap
from synapse.util.clock import Clock

from tests.storage.event_status import assert_statuses_match_sql
from tests.test_utils.event_builders import make_test_event, make_test_pdu_event
from tests.test_utils.event_injection import inject_event
from tests.unittest import HomeserverTestCase, skip_unless
from tests.utils import EMBEDDED_DB_ENGINE

logger = logging.getLogger(__name__)


class EventsTestCase(HomeserverTestCase):
    servlets = [
        admin.register_servlets,
        room.register_servlets,
        login.register_servlets,
    ]

    def prepare(
        self, reactor: MemoryReactor, clock: Clock, homeserver: HomeServer
    ) -> None:
        self._store = self.hs.get_datastores().main

    def test_event_json_read_uses_only_the_configured_backend(self) -> None:
        txn = mock.MagicMock()
        with mock.patch(
            "synapse.storage.databases.main.events_worker.get_event_json_batch",
            return_value={},
        ) as read_embedded:
            with mock.patch.object(self._store, "_embedded_event_json_enabled", True):
                self.assertEqual(
                    self._store._fetch_event_json_for_ids_txn(txn, ["$x"]), {}
                )
                read_embedded.assert_called_once_with(
                    self._store._embedded_db_engine, ["$x"]
                )
                txn.execute.assert_not_called()

            read_embedded.reset_mock()
            txn.database_engine = self._store.database_engine
            with mock.patch.object(self._store, "_embedded_event_json_enabled", False):
                self._store._fetch_event_json_for_ids_txn(txn, ["$x"])
                read_embedded.assert_not_called()
                txn.execute.assert_called_once()

    @skip_unless(bool(EMBEDDED_DB_ENGINE), "requires embedded DB engine")
    def test_get_event_via_embedded_mtxdb_engine(self) -> None:
        """`_store_event_txn` mirrors event_json into mtxdb when
        embedded_db_engine is configured; `_fetch_event_json_for_ids_txn`
        reads it back on the `get_event` path. Deleting the SQL
        `event_json` row entirely and still fetching the event correctly
        proves the embedded-engine fast path is actually taken, not a
        silent SQL fallback.

        The test homeserver already has a fresh mtxdb root, so use that root
        throughout the test. The base case tearDown closes the client.
        """
        persist_store = self.hs.get_datastores().persist_events
        assert persist_store is not None
        persist_store._embedded_event_json_enabled = True
        persist_store._embedded_db_engine = "mtxdb"
        self._store._embedded_event_json_enabled = True
        self._store._embedded_db_engine = "mtxdb"

        user = self.register_user("embedded_event_json_user", "pass")
        token = self.login("embedded_event_json_user", "pass")
        room_id = self.helper.create_room_as(user, tok=token)
        event_id = self.helper.send(room_id, "hello embedded mtxdb", tok=token)[
            "event_id"
        ]

        # Evict the in-process event cache so the next get_event actually
        # hits _fetch_event_rows rather than returning a cached object.
        self._store._get_event_cache.clear()

        self.get_success(
            self._store.db_pool.simple_delete(
                table="event_json",
                keyvalues={"event_id": event_id},
                desc="test_get_event_via_embedded_mtxdb_engine",
            )
        )

        event = self.get_success(self._store.get_event(event_id))
        self.assertEqual(event.event_id, event_id)
        self.assertEqual(event.content.get("body"), "hello embedded mtxdb")

    @skip_unless(bool(EMBEDDED_DB_ENGINE), "requires embedded DB engine")
    def test_persist_writes_auth_edges_to_mtxdb_only(self) -> None:
        """Persisting state events writes auth edges to mtxdb, not SQL.

        This is the ownership switch: the SQL `event_auth` table is no longer
        written when the embedded engine is configured, so a missing mtxdb
        row would mean a committed state event with no auth chain.
        """
        persist_store = self.hs.get_datastores().persist_events
        assert persist_store is not None
        self.assertTrue(persist_store._embedded_event_json_enabled)
        engine = persist_store._embedded_db_engine
        if engine is None:
            self.skipTest("embedded engine not configured")

        user = self.register_user("auth_edges_user", "pass")
        token = self.login("auth_edges_user", "pass")
        room_id = self.helper.create_room_as(user, tok=token)

        state_ids = self.get_success(
            self.hs.get_storage_controllers().state.get_current_state_ids(room_id)
        )
        state_event_id = state_ids[(EventTypes.RoomHistoryVisibility, "")]
        state_event = self.get_success(self._store.get_event(state_event_id))
        expected_auth_ids = set(state_event.auth_event_ids())
        self.assertTrue(expected_auth_ids)

        # The SQL table must not receive the new rows any more.
        sql_rows = self.get_success(
            self._store.db_pool.simple_select_list(
                table="event_auth",
                keyvalues={"room_id": room_id},
                retcols=("event_id", "auth_id"),
                desc="test_persist_writes_auth_edges_to_mtxdb_only",
            )
        )
        self.assertEqual(sql_rows, [])

        # The mtxdb outbound edges carry the same direct auth events.
        actual_auth_ids = get_auth_event_ids_batch(
            engine, room_id, [state_event_id]
        ).get(state_event_id)
        self.assertEqual(actual_auth_ids, expected_auth_ids)

    def _check_de_outlier_state_barrier(self, *, publish_at_commit: bool) -> None:
        """De-outliering an already-persisted outlier must schedule an immediate
        STATE barrier: a publish when `sync_mode` publishes at commit, else a
        synchronous `sync_now`.

        The ex-outlier pass writes the event's embedded event->state-group
        mapping on this writer; the HAMT root for the referenced state group
        normally already exists. Another worker -- e.g. the next event in the
        same /send transaction, whose prev is this event -- reads the mapping
        back as soon as it arrives, well inside the coalescer's 250-500ms flush
        window. Because `_update_outliers_txn` removes the de-outliered event
        from the normal persist list, the publishing barrier used to miss it and
        only `mark_dirty` the STATE pool; in the mtxdb-exclusive engine there is
        no SQL fallback, so that is a hard miss on the reader. Regression guard
        for that gap.
        """
        persistence = self.hs.get_storage_controllers().persistence
        assert persistence is not None

        # `SYNAPSE_TEST_MTXDB` makes the test harness configure and open the
        # embedded engine on the homeserver's stores (see tests.utils.
        # default_config), so the engine path here is the real one, not a
        # private client opened behind the store's back.
        persist_store = self.hs.get_datastores().persist_events
        assert persist_store is not None
        self.assertTrue(persist_store._embedded_event_json_enabled)
        self.assertEqual(persist_store._embedded_db_engine, "mtxdb")

        user = self.register_user("de_outlier_user", "pass")
        token = self.login("de_outlier_user", "pass")
        room_id = self.helper.create_room_as(user, tok=token)
        room_version = self.get_success(self._store.get_room_version(room_id))

        anchor = self.helper.send(room_id, "anchor", tok=token)["event_id"]
        state_group = self.get_success(
            self.hs.get_storage_controllers().state.get_state_group_for_events([anchor])
        )[anchor]
        self.assertIsNotNone(state_group)

        event = make_test_event(
            room_version=room_version,
            type="m.room.message",
            room_id=room_id,
            sender=user,
            content={"body": "de-outlier me"},
            prev_events=[anchor],
            depth=1,
            origin_server_ts=1,
        )
        event.internal_metadata.outlier = True

        # Persist it as an outlier first: the shape a partial-state resync pull
        # leaves behind. This only coalesces STATE, so it must not sync that
        # pool (its event JSON may still get a barrier of its own).
        with (
            mock.patch.object(
                events_module,
                "publishes_at_commit",
                return_value=publish_at_commit,
            ),
            mock.patch.object(events_module, "maybe_sync") as outlier_barrier,
        ):
            self.get_success(
                persistence.persist_event(
                    event,
                    EventContext.for_outlier(self.hs.get_storage_controllers()),
                )
            )
        for call in outlier_barrier.call_args_list:
            self.assertNotIn(Pool.STATE, call.kwargs.get("pools", []))

        assert_statuses_match_sql(self, self.hs, room_id)
        self.assertTrue(get_event_statuses([event.event_id])[event.event_id].outlier)

        # Now the live copy arrives and de-outliers it. Its embedded mapping
        # must be visible before this returns.
        event.internal_metadata.outlier = False
        live_context = EventContext.with_state(
            storage=self.hs.get_storage_controllers(),
            state_group=state_group,
            state_group_before_event=state_group,
            state_delta_due_to_event=None,
            partial_state=False,
            state_group_deltas={},
        )

        with (
            mock.patch.object(
                events_module,
                "publishes_at_commit",
                return_value=publish_at_commit,
            ),
            mock.patch.object(events_module, "maybe_sync") as de_outlier_barrier,
        ):
            self.get_success(persistence.persist_event(event, live_context))

        assert_statuses_match_sql(self, self.hs, room_id)
        self.assertFalse(get_event_statuses([event.event_id])[event.event_id].outlier)

        if publish_at_commit:
            # The mapping is visible as soon as it is journaled; durability is
            # left to the coalescer, so there is no barrier.
            de_outlier_barrier.assert_not_called()
        else:
            # A de-outlier writes a state mapping and republishes event JSON,
            # so both pools are synced in the transaction before it commits.
            de_outlier_barrier.assert_called_once_with(
                SyncTier.DURABLE, pools=[Pool.STATE, Pool.EVENT_DAG]
            )

    @skip_unless(bool(EMBEDDED_DB_ENGINE), "requires embedded DB engine")
    def test_de_outlier_syncs_state_barrier_by_default(self) -> None:
        self._check_de_outlier_state_barrier(publish_at_commit=False)

    @skip_unless(bool(EMBEDDED_DB_ENGINE), "requires embedded DB engine")
    def test_de_outlier_leaves_durability_to_the_coalescer_at_commit(
        self,
    ) -> None:
        self._check_de_outlier_state_barrier(publish_at_commit=True)

    def _persist_message_recording_event_json_sync(
        self, *, publish_at_commit: bool, action: str = "message"
    ) -> tuple[list[tuple[str, tuple[object, ...]]], list[object]]:
        """Persist one message, recording what the EVENT_DAG write path does.

        Returns `(calls, put_kwargs)`: an ordered log of barriers and of
        `call_after` registrations, and the keyword arguments each
        `put_event_json_batch` call received.
        """
        user = self.register_user("json_sync_user", "pass")
        token = self.login("json_sync_user", "pass")
        room_id = self.helper.create_room_as(user, tok=token)
        joiner = self.register_user("json_sync_joiner", "pass")
        joiner_token = self.login("json_sync_joiner", "pass")

        calls: list[tuple[str, tuple[object, ...]]] = []
        put_kwargs: list[object] = []
        real_put = events_module.put_event_json_batch
        real_call_after = LoggingTransaction.call_after

        def fake_sync(tier: SyncTier, pools: Iterable[Pool] | None = None) -> None:
            calls.append(("sync", tuple(pools or ())))

        def recording_put(*args: object, **kwargs: object) -> None:
            put_kwargs.append(kwargs.get("sync"))
            real_put(*args, **kwargs)  # type: ignore[arg-type]

        def recording_call_after(
            txn: LoggingTransaction, callback: object, *args: object, **kwargs: object
        ) -> None:
            if callback is events_module.mark_dirty:
                calls.append(("call_after_mark_dirty", args))
            elif callback is embedded_common.sync_now:
                calls.append(("call_after_sync_now", args))
            real_call_after(txn, callback, *args, **kwargs)  # type: ignore[arg-type]

        with (
            mock.patch.object(
                events_module, "publishes_at_commit", return_value=publish_at_commit
            ),
            mock.patch.object(
                events_module, "maybe_sync", mock.Mock(side_effect=fake_sync)
            ),
            mock.patch.object(events_module, "put_event_json_batch", recording_put),
            mock.patch.object(
                LoggingTransaction,
                "call_after",
                autospec=True,
                side_effect=recording_call_after,
            ),
        ):
            if action == "join":
                # A membership event is an auth-chain event: it takes the
                # auth barrier, which other workers read back immediately.
                self.helper.join(room_id, joiner, tok=joiner_token)
            else:
                self.helper.send(room_id, "event json sync mode", tok=token)
        return calls, put_kwargs

    @skip_unless(bool(EMBEDDED_DB_ENGINE), "requires embedded DB engine")
    def test_default_mode_issues_one_in_txn_barrier_per_persist(self) -> None:
        """`always` pays one fsync per persist: a single barrier, in the transaction.

        The pools share one journal, so a barrier covers every pool's pending
        records. Issuing it once at the end of the transaction (after the event
        JSON, the state mapping and any auth-chain links are written) replaces
        the old pair -- an event-JSON sync mid-transaction plus a post-commit
        `sync_now` for whatever was written after it -- and, being in the
        transaction, it runs on the database thread instead of the reactor.
        """
        calls, put_kwargs = self._persist_message_recording_event_json_sync(
            publish_at_commit=False
        )

        # No per-put sync: the end-of-transaction barrier covers the JSON.
        self.assertTrue(put_kwargs)
        self.assertTrue(all(sync is False for sync in put_kwargs), put_kwargs)

        barriers = [call for call in calls if call[0] == "sync"]
        self.assertEqual(
            barriers,
            [("sync", (Pool.STATE, Pool.EVENT_DAG))],
            "expected exactly one barrier covering the state and event-DAG writes",
        )
        # Nothing is left for the reactor thread.
        self.assertNotIn(("call_after_sync_now", ([Pool.STATE],)), calls)
        self.assertFalse([call for call in calls if call[0] == "call_after_sync_now"])

    @skip_unless(bool(EMBEDDED_DB_ENGINE), "requires embedded DB engine")
    def test_auth_event_leaves_durability_to_the_coalescer_at_commit(self) -> None:
        """`interval`/`off` do not `sync_now` for an auth event's writes.

        Auth-chain events (create, membership, power levels) are read back by
        another worker straight away, which needs no barrier: mtxdb publishes
        each write as it is journaled. Under `off`, `sync_now` is a no-op and
        under `interval` it would fsync on the reactor thread, so durability
        goes through the coalescer instead.
        """
        calls, _ = self._persist_message_recording_event_json_sync(
            publish_at_commit=True, action="join"
        )

        for pool in (Pool.STATE, Pool.EVENT_DAG):
            self.assertIn(
                ("call_after_mark_dirty", (pool,)),
                calls,
                f"{pool} was never marked for the coalescer",
            )
        self.assertFalse(
            [call for call in calls if call[0] == "call_after_sync_now"],
            "auth barrier is still a reactor-thread sync_now, a no-op under `off`",
        )
        self.assertFalse([call for call in calls if call[0] == "sync"])

    @skip_unless(bool(EMBEDDED_DB_ENGINE), "requires embedded DB engine")
    def test_auth_event_takes_one_in_txn_barrier_by_default(self) -> None:
        """`always` covers an auth event with one barrier over both pools."""
        calls, _ = self._persist_message_recording_event_json_sync(
            publish_at_commit=False, action="join"
        )

        self.assertEqual(
            [call for call in calls if call[0] == "sync"],
            [("sync", (Pool.STATE, Pool.EVENT_DAG))],
        )
        self.assertFalse([call for call in calls if call[0] == "call_after_sync_now"])

    def _rewrite_partial_state_mapping(
        self, *, publish_at_commit: bool
    ) -> tuple[mock.Mock, mock.Mock]:
        """Run the partial-state rewrite of an event's state group.

        Returns the `(sync_now, mark_dirty)` mocks it used.
        """
        user = self.register_user("partial_state_user", "pass")
        token = self.login("partial_state_user", "pass")
        room_id = self.helper.create_room_as(user, tok=token)
        event_id = self.helper.send(room_id, "rewrite me", tok=token)["event_id"]
        event = self.get_success(self._store.get_event(event_id))
        state_group = self.get_success(
            self.hs.get_storage_controllers().state.get_state_group_for_events(
                [event_id]
            )
        )[event_id]
        context = EventContext.with_state(
            storage=self.hs.get_storage_controllers(),
            state_group=state_group,
            state_group_before_event=state_group,
            state_delta_due_to_event=None,
            partial_state=False,
            state_group_deltas={},
        )
        # The rewrite un-partial-states the event, so it has to be recorded as
        # one first (the function deletes its `partial_state_events` row, which
        # references a partial-state room).
        self.get_success(
            self._store.store_partial_state_room(
                room_id=room_id,
                servers={"remote.example.org"},
                device_lists_stream_id=0,
                joined_via="remote.example.org",
            )
        )
        self.get_success(
            self._store.db_pool.simple_insert(
                table="partial_state_events",
                values={"room_id": room_id, "event_id": event_id},
                desc="test_mark_event_partial_state",
            )
        )

        with (
            mock.patch.object(
                state_module, "publishes_at_commit", return_value=publish_at_commit
            ),
            mock.patch.object(state_module, "sync_now") as sync,
            mock.patch.object(state_module, "mark_dirty") as dirty,
        ):
            self.get_success(
                self._store.update_state_for_partial_state_event(event, context)
            )
        return sync, dirty

    @skip_unless(bool(EMBEDDED_DB_ENGINE), "requires embedded DB engine")
    def test_partial_state_rewrite_defers_durability_when_publishing_at_commit(
        self,
    ) -> None:
        """`interval`/`off`: leave fsync of the rewritten mapping to the
        coalescer. A `sync_now` here fsyncs on the reactor thread under
        `interval` and does nothing at all under `off`, so workers never saw the
        rewrite (the resync tests then fail to find the event)."""
        sync, dirty = self._rewrite_partial_state_mapping(publish_at_commit=True)

        dirty.assert_called_once_with(Pool.STATE)
        sync.assert_not_called()

    @skip_unless(bool(EMBEDDED_DB_ENGINE), "requires embedded DB engine")
    def test_partial_state_rewrite_syncs_by_default(self) -> None:
        """`always` keeps the strict barrier."""
        sync, dirty = self._rewrite_partial_state_mapping(publish_at_commit=False)

        sync.assert_called_once_with([Pool.STATE])
        dirty.assert_not_called()

    @skip_unless(bool(EMBEDDED_DB_ENGINE), "requires embedded DB engine")
    def test_event_json_is_written_unsynced_and_marked_dirty_at_commit(
        self,
    ) -> None:
        """`interval`/`off` write EVENT_DAG unsynced and leave durability to the
        coalescer.

        The JSON is journaled, and so visible, inside the transaction, before
        the SQL row can be seen: a worker that finds the row also finds its JSON
        (there is no SQL copy to fall back to). Nothing is synced per put, and
        the coalescer is told the pool is dirty after commit.
        """
        calls, put_kwargs = self._persist_message_recording_event_json_sync(
            publish_at_commit=True
        )

        self.assertTrue(put_kwargs)
        self.assertTrue(all(sync is False for sync in put_kwargs), put_kwargs)
        self.assertIn(("call_after_mark_dirty", (Pool.EVENT_DAG,)), calls)
        self.assertFalse(
            [call for call in calls if call[0] in ("sync", "call_after_sync_now")]
        )

    @skip_unless(bool(EMBEDDED_DB_ENGINE), "requires embedded DB engine")
    def test_rolled_back_event_json_leaves_unreachable_orphan(self) -> None:
        """A rolled-back persist can leave event JSON that no reader serves.

        Exclusive event JSON is journaled, and so visible, inside the
        transaction (to avoid a committed-row/missing-JSON window), so the
        failure mode of a rollback is a visible-but-unreferenced JSON record
        rather than an invisible write. That orphan is acceptable because it is unreachable: every
        event-JSON read is driven by ids discovered from committed SQL
        ``events`` rows, so a record whose row rolled back is never looked up.
        This pins both halves -- the record really is in mtxdb, and the read
        path that learns an id (``get_event``) cannot find it.
        """
        self.assertTrue(self._store._embedded_event_json_enabled)
        engine = self._store._embedded_db_engine
        user = self.register_user("orphan_json_user", "pass")
        token = self.login("orphan_json_user", "pass")
        room_id = self.helper.create_room_as(user, tok=token)
        event_id = f"$orphan_json_{self.clock.time()}:test"
        body = json.dumps({"body": "orphan"})

        def bad_txn(txn: LoggingTransaction) -> None:
            # Attempt the SQL row too: the `get_event` miss afterwards then
            # proves the transaction rolled the row back, rather than the row
            # never having been written.
            self._store.db_pool.simple_insert_txn(
                txn,
                table="events",
                values={
                    "instance_name": "master",
                    "stream_ordering": 999999,
                    "topological_ordering": 1,
                    "depth": 1,
                    "event_id": event_id,
                    "room_id": room_id,
                    "type": "m.room.message",
                    "processed": True,
                    "outlier": False,
                    "origin_server_ts": int(self.clock.time_msec()),
                    "received_ts": int(self.clock.time_msec()),
                    "sender": user,
                    "contains_url": False,
                },
            )
            embedded_event_json.put_event_json_batch(
                engine,
                [(event_id, room_id, "{}", body, 1)],
                sync=False,
                statuses={event_id: (False, False, False)},
            )
            raise RuntimeError("simulated persist rollback")

        failure = self.get_failure(
            self._store.db_pool.runInteraction("test_orphan_json", bad_txn),
            RuntimeError,
        )
        self.assertEqual(str(failure.value), "simulated persist rollback")

        # The JSON record survives the rollback in mtxdb ...
        found = embedded_event_json.get_event_json_batch(engine, [event_id])
        self.assertEqual(found[event_id][1], body)

        # ... but is unreachable: with no committed row there is no id for a
        # reader to discover, and `get_event` is how a reader learns one. It
        # reports a missing event by raising, not by returning None.
        self.get_failure(self._store.get_event(event_id), NotFoundError)

    def _stage_json_in_persist(self, event_id: str, *, fail: bool) -> None:
        """Run `_persist_events_txn` with a body that stages one event's JSON in
        the transaction it is given, then raises if `fail`. Waits for it, and
        expects the `RuntimeError` when `fail`."""
        persist_store = self.hs.get_datastores().persist_events
        assert persist_store is not None
        room_id = "!staged:test"

        def body(txn: LoggingTransaction, **kwargs: object) -> None:
            embedded_event_json.put_event_json_batch(
                "mtxdb",
                [(event_id, room_id, "{}", json.dumps({"body": event_id}), 1)],
                transaction=kwargs["mtxdb_txn"],  # type: ignore[arg-type]
                statuses={event_id: (False, False, False)},
            )
            if fail:
                raise RuntimeError("simulated persist failure")

        def run(txn: LoggingTransaction) -> None:
            persist_store._persist_events_txn(
                txn,
                room_id=room_id,
                events_and_contexts=[],
                inhibit_local_membership_updates=False,
                state_delta_for_room=None,
                new_forward_extremities=None,
                sliding_sync_table_changes=None,
            )

        with (
            mock.patch.object(
                embedded_common, "publishes_at_commit", return_value=True
            ),
            mock.patch.object(
                persist_store, "_persist_events_txn_body", side_effect=body
            ),
        ):
            deferred = self._store.db_pool.runInteraction("staged_json", run)
            if fail:
                self.get_failure(deferred, RuntimeError)
            else:
                self.get_success(deferred)

    @skip_unless(bool(EMBEDDED_DB_ENGINE), "requires embedded DB engine")
    def test_failed_persist_leaves_no_state_group_mapping(self) -> None:
        """A persist that fails after writing the event's state group must leave
        neither the mapping nor a reference to the state group."""
        persist_store = self.hs.get_datastores().persist_events
        assert persist_store is not None
        user_id = self.register_user("rollback", "pass")
        token = self.login("rollback", "pass")
        room_id = self.helper.create_room_as(user_id, tok=token)

        attempts: list[tuple[str, int]] = []
        real_store_mappings = persist_store._store_event_state_mappings_txn

        def store_mappings(*args: Any, **kwargs: Any) -> None:
            self.assertIsNotNone(kwargs["mtxdb_txn"])
            ((event, context),) = args[1]
            assert context.state_group is not None
            attempts.append((event.event_id, context.state_group))
            real_store_mappings(*args, **kwargs)

        def fail_edges(*args: Any, **kwargs: Any) -> None:
            raise RuntimeError("simulated persist failure")

        def count(state_group: int) -> int:
            return mtxdb_engine.get_state_group_refcounts([state_group])[0]

        with (
            mock.patch.object(
                embedded_common, "publishes_at_commit", return_value=True
            ),
            mock.patch.object(
                persist_store, "_store_event_state_mappings_txn", store_mappings
            ),
        ):
            if embedded_common.begin_embedded_transaction() is None:
                self.skipTest("needs the shared WAL")
            self.helper.send(room_id, "before", tok=token)
            _, state_group = attempts[-1]
            before = count(state_group)

            with mock.patch.object(
                persist_store, "_persist_event_edges_txn", fail_edges
            ):
                self.helper.send(room_id, "fails", tok=token, expect_code=500)
            failed_id, failed_group = attempts[-1]
            self.assertEqual(failed_group, state_group)
            self.assertEqual(mtxdb_engine.get_event_state_groups([failed_id]), [None])
            self.assertEqual(count(state_group), before)

            sent = self.helper.send(room_id, "works", tok=token)["event_id"]
            self.assertEqual(mtxdb_engine.get_event_state_groups([sent]), [state_group])
            self.assertEqual(count(state_group), before + 1)

    def _json_present(self, event_id: str) -> bool:
        persist_store = self.hs.get_datastores().persist_events
        assert persist_store is not None
        found = embedded_event_json.get_event_json_batch("mtxdb", [event_id])
        return event_id in found

    @skip_unless(bool(EMBEDDED_DB_ENGINE), "requires embedded DB engine")
    def test_failed_persist_leaves_no_event_json(self) -> None:
        """A persist that raises after staging its event JSON leaves nothing.

        The JSON is staged in an mtxdb transaction that `_persist_events_txn`
        aborts on any error, so unlike a direct write there is no orphan record
        for the failed attempt.
        """
        with mock.patch.object(
            embedded_common, "publishes_at_commit", return_value=True
        ):
            if embedded_common.begin_embedded_transaction() is None:
                self.skipTest("needs the shared WAL")
        event_id = f"$never_committed_{self.clock.time()}:test"
        self._stage_json_in_persist(event_id, fail=True)
        self.assertFalse(self._json_present(event_id))

    @skip_unless(bool(EMBEDDED_DB_ENGINE), "requires embedded DB engine")
    def test_each_persist_attempt_gets_its_own_transaction(self) -> None:
        """A failed attempt does not leak its writes into the next one, and a
        successful attempt commits its JSON before the SQL transaction ends."""
        with mock.patch.object(
            embedded_common, "publishes_at_commit", return_value=True
        ):
            if embedded_common.begin_embedded_transaction() is None:
                self.skipTest("needs the shared WAL")
        failed = f"$attempt_one_{self.clock.time()}:test"
        committed = f"$attempt_two_{self.clock.time()}:test"
        self._stage_json_in_persist(failed, fail=True)
        self._stage_json_in_persist(committed, fail=False)
        self.assertFalse(self._json_present(failed))
        self.assertTrue(self._json_present(committed))

    def test_message_merging_two_branches_resolves_state_events_only(self) -> None:
        """A message with two prev events gets the resolution of the state at each.

        The auth difference is worked out from the state events in those state sets.
        Neither the merging message nor the messages it follows take part in it.
        """
        user_id = self.register_user("merger", "pass")
        token = self.login("merger", "pass")
        room_id = self.helper.create_room_as(user_id, tok=token, room_version="10")
        store = self.hs.get_datastores().main

        def inject(
            prevs: list[str], type: str, content: JsonDict, **kwargs: Any
        ) -> str:
            event = self.get_success(
                inject_event(
                    self.hs,
                    prev_event_ids=prevs,
                    room_id=room_id,
                    sender=user_id,
                    type=type,
                    content=content,
                    **kwargs,
                )
            )
            # Give the next event a later timestamp.
            self.reactor.advance(1)
            return event.event_id

        def message(prevs: list[str], body: str) -> str:
            return inject(prevs, "m.room.message", {"msgtype": "m.text", "body": body})

        fork = message(
            list(self.get_success(store.get_latest_event_ids_in_room(room_id))), "fork"
        )

        # One branch changes the power levels and then the topic. The other changes
        # the topic later, but under the old power levels, so its topic loses. The
        # branches are first resolved when the second one arrives, and the result
        # is cached, so watch from here rather than only around the merge.
        with mock.patch.object(
            store,
            "get_auth_chain_difference_extended",
            wraps=store.get_auth_chain_difference_extended,
        ) as difference:
            power = inject(
                [fork],
                "m.room.power_levels",
                {"users": {user_id: 100}, "events_default": 10},
                state_key="",
            )
            topic_1 = inject([power], "m.room.topic", {"topic": "1"}, state_key="")
            tip_1 = message([topic_1], "tip 1")
            topic_2 = inject([fork], "m.room.topic", {"topic": "2"}, state_key="")
            tip_2 = message([topic_2], "tip 2")
            merge = message([tip_1, tip_2], "merge")

        difference.assert_called()
        compared = {
            event_id
            for call in difference.call_args_list
            for state_set in call.args[1]
            for event_id in state_set
        }
        # `topic_2` was still being persisted when the branches were resolved, so the
        # resolver used the auth events it cites in its place.
        self.assertLessEqual({power, topic_1}, compared)
        self.assertFalse(compared & {fork, tip_1, tip_2, merge})

        # Read back through the stored event to state group mapping.
        state = self.get_success(
            self.hs.get_storage_controllers().state.get_state_ids_for_event(merge)
        )
        self.assertEqual(state[("m.room.power_levels", "")], power)
        self.assertEqual(state[("m.room.topic", "")], topic_1)

    def _stored_auth_chains(
        self, room_id: str, event_ids: list[str]
    ) -> dict[str, set[str | None]]:
        """The auth closure in each event's record, as event IDs."""
        short_ids = resolve_event_ids_to_short_ids("mtxdb", room_id, event_ids)
        by_short_id = {i: e for i, e in zip(short_ids, event_ids) if i is not None}
        return {
            by_short_id[short_id]: set(
                resolve_short_ids_to_event_ids("mtxdb", room_id, closure)
            )
            for short_id, closure in get_stored_closures(
                "mtxdb", room_id, by_short_id
            ).items()
        }

    @skip_unless(bool(EMBEDDED_DB_ENGINE), "requires embedded DB engine")
    def test_state_events_are_stored_with_their_auth_closure(self) -> None:
        user_id = self.register_user("closures", "pass")
        token = self.login("closures", "pass")
        room_id = self.helper.create_room_as(user_id, tok=token)
        self.helper.send_state(room_id, "m.room.topic", {"topic": "a"}, tok=token)
        message_id = self.helper.send(room_id, "hello", tok=token)["event_id"]
        store = self._store

        state = self.get_success(
            self.hs.get_storage_controllers().state.get_current_state_ids(room_id)
        )
        state_ids = list(state.values())
        auth = get_auth_event_ids_batch("mtxdb", room_id, [*state_ids, message_id])

        def chain(event_id: str) -> set[str]:
            found: set[str] = set()
            pending = [event_id]
            while pending:
                for auth_id in auth[pending.pop()] - found:
                    if auth_id not in auth:
                        auth.update(
                            get_auth_event_ids_batch("mtxdb", room_id, [auth_id])
                        )
                    found.add(auth_id)
                    pending.append(auth_id)
            return found

        expected = {event_id: chain(event_id) for event_id in state_ids}
        topic_id = state[("m.room.topic", "")]
        self.assertGreater(len(expected[topic_id]), 2)
        # The message has no closure of its own.
        self.assertEqual(
            self._stored_auth_chains(room_id, [*state_ids, message_id]), expected
        )

        # Rewriting the body leaves the closure where it was.
        def censor(txn: LoggingTransaction) -> None:
            store._censor_event_txn(txn, topic_id, '{"state_key":""}')

        self.get_success(store.db_pool.runInteraction("censor", censor))
        found = embedded_event_json.get_event_json_batch("mtxdb", [topic_id])
        self.assertEqual(found[topic_id][1], '{"state_key":""}')
        self.assertEqual(
            self._stored_auth_chains(room_id, [topic_id]),
            {topic_id: expected[topic_id]},
        )

        # Rebuild the edges in another order, so that short IDs change hands.
        everything = sorted(auth)
        before = resolve_event_ids_to_short_ids("mtxdb", room_id, everything)
        order = [e for _, e in sorted(zip(before, everything), reverse=True)]
        purge_event_edges_room(room_id)
        put_event_edges_batch([(room_id, e, None, sorted(auth[e])) for e in order])
        after = resolve_event_ids_to_short_ids("mtxdb", room_id, everything)
        self.assertNotEqual(before, after)
        self.assertEqual(self._stored_auth_chains(room_id, state_ids), {})

        # A lookup works from the new edges, and stores the closure again.
        self.assertEqual(
            self.get_success(store.get_auth_chain_ids(room_id, [topic_id])),
            expected[topic_id],
        )
        self.assertEqual(
            self._stored_auth_chains(room_id, state_ids),
            {topic_id: expected[topic_id]},
        )
        # Which another process, with nothing cached, reads back.
        [short_id] = resolve_event_ids_to_short_ids("mtxdb", room_id, [topic_id])
        assert short_id is not None
        closure = ClosureCache().get_closure("mtxdb", room_id, short_id)
        self.assertEqual(
            set(resolve_short_ids_to_event_ids("mtxdb", room_id, closure)),
            expected[topic_id],
        )

    def test_get_senders_for_event_ids(self) -> None:
        """Tests the `get_senders_for_event_ids` storage function."""

        users_and_tokens: dict[str, str] = {}
        for localpart_suffix in range(10):
            localpart = f"user_{localpart_suffix}"
            user_id = self.register_user(localpart, "rabbit")
            token = self.login(localpart, "rabbit")

            users_and_tokens[user_id] = token

        room_creator_user_id = self.register_user("room_creator", "rabbit")
        room_creator_token = self.login("room_creator", "rabbit")
        users_and_tokens[room_creator_user_id] = room_creator_token

        # Create a room and invite some users.
        room_id = self.helper.create_room_as(
            room_creator_user_id, tok=room_creator_token
        )
        event_ids_to_senders: dict[str, str] = {}
        for user_id, token in users_and_tokens.items():
            if user_id == room_creator_user_id:
                continue

            self.helper.invite(
                room=room_id,
                targ=user_id,
                tok=room_creator_token,
            )

            # Have the user accept the invite and join the room.
            self.helper.join(
                room=room_id,
                user=user_id,
                tok=token,
            )

            # Have the user send an event.
            response = self.helper.send_event(
                room_id=room_id,
                type="m.room.message",
                content={
                    "msgtype": "m.text",
                    "body": f"hello, I'm {user_id}!",
                },
                tok=token,
            )

            # Record the event ID and sender.
            event_id = response["event_id"]
            event_ids_to_senders[event_id] = user_id

        # Check that `get_senders_for_event_ids` returns the correct data.
        response = self.get_success(
            self._store.get_senders_for_event_ids(list(event_ids_to_senders.keys()))
        )
        self.assert_dict(event_ids_to_senders, response)


class BackwardExtremityTestCase(HomeserverTestCase):
    servlets = [
        admin.register_servlets,
        room.register_servlets,
        login.register_servlets,
    ]

    def prepare(
        self, reactor: MemoryReactor, clock: Clock, homeserver: HomeServer
    ) -> None:
        self._store = self.hs.get_datastores().main
        persist_events_store = self.hs.get_datastores().persist_events
        assert persist_events_store is not None
        self._persist_events_store = persist_events_store

    def test_persisting_event_without_prevs_clears_its_backward_extremity(
        self,
    ) -> None:
        """An event with no `prev_events` (a room's create event) that is
        persisted on its own must be removed from `event_backward_extremities`.

        A child can be persisted before the create event arrives, which records
        the create event as a gap. Persisting the create event alone yields no
        new potential extremities, and used to return before the cleanup ran.
        """
        user_id = self.register_user("creator", "pass")
        token = self.login("creator", "pass")
        room_id = self.helper.create_room_as(user_id, tok=token)
        create_event = self.get_success(self._store.get_create_event_for_room(room_id))
        self.assertEqual(create_event.prev_event_ids(), [])

        self.get_success(
            self._store.db_pool.simple_insert(
                "event_backward_extremities",
                {"room_id": room_id, "event_id": create_event.event_id},
            )
        )

        self.get_success(
            self._store.db_pool.runInteraction(
                "update_backward_extremities",
                self._persist_events_store._update_backward_extremeties,
                [create_event],
            )
        )

        remaining = self.get_success(
            self._store.db_pool.simple_select_onecol(
                "event_backward_extremities",
                {"room_id": room_id},
                "event_id",
            )
        )
        self.assertNotIn(create_event.event_id, remaining)


class ExtremPruneTestCase(HomeserverTestCase):
    servlets = [
        admin.register_servlets,
        room.register_servlets,
        login.register_servlets,
    ]

    def prepare(
        self, reactor: MemoryReactor, clock: Clock, homeserver: HomeServer
    ) -> None:
        self.state = self.hs.get_state_handler()
        persistence = self.hs.get_storage_controllers().persistence
        assert persistence is not None
        self._persistence = persistence
        self._state_storage_controller = self.hs.get_storage_controllers().state
        self.store = self.hs.get_datastores().main

        self.register_user("user", "pass")
        self.token = self.login("user", "pass")

        self.room_id = self.helper.create_room_as(
            "user", room_version=RoomVersions.V6.identifier, tok=self.token
        )

        body = self.helper.send(self.room_id, body="Test", tok=self.token)
        local_message_event_id = body["event_id"]

        current_state = self.get_success(
            self._state_storage_controller.get_current_state_ids(self.room_id)
        )

        # Fudge a remote event and persist it. This will be the extremity before
        # the gap.
        self.remote_event_1 = make_test_pdu_event(
            {
                "type": EventTypes.Message,
                "state_key": "@user:other",
                "content": {},
                "room_id": self.room_id,
                "sender": "@user:other",
                "depth": 5,
                "prev_events": [local_message_event_id],
                "auth_events": [
                    current_state.get((EventTypes.Create, "")),
                    current_state.get((EventTypes.PowerLevels, "")),
                    current_state.get((EventTypes.JoinRules, "")),
                ],
                "origin_server_ts": self.clock.time_msec(),
            },
            RoomVersions.V6,
        )

        self.persist_event(self.remote_event_1)

        # Check that the current extremities is the remote event.
        self.assert_extremities([self.remote_event_1.event_id])

    def persist_event(
        self, event: EventBase, state: StateMap[str] | None = None
    ) -> None:
        """Persist the event, with optional state"""
        context = self.get_success(
            self.state.compute_event_context(
                event,
                state_ids_before_event=state,
                partial_state=None if state is None else False,
            )
        )
        self.get_success(self._persistence.persist_event(event, context))

    def assert_extremities(self, expected_extremities: list[str]) -> None:
        """Assert the current extremities for the room"""
        extremities = self.get_success(
            self.store.get_prev_events_for_room(self.room_id)
        )
        self.assertCountEqual(extremities, expected_extremities)

    def test_prune_gap(self) -> None:
        """Test that we drop extremities after a gap when we see an event from
        the same domain.
        """

        state_before_gap = self.get_success(
            self._state_storage_controller.get_current_state_ids(self.room_id)
        )

        # Fudge a second event which points to an event we don't have. This is a
        # state event so that the state changes (otherwise we won't prune the
        # extremity as they'll have the same state group).
        remote_event_2 = make_test_pdu_event(
            {
                "type": EventTypes.Member,
                "state_key": "@user:other",
                "content": {"membership": Membership.JOIN},
                "room_id": self.room_id,
                "sender": "@user:other",
                "depth": 50,
                "prev_events": ["$some_unknown_message"],
                "auth_events": [
                    state_before_gap.get((EventTypes.Create, "")),
                    state_before_gap.get((EventTypes.PowerLevels, "")),
                    state_before_gap.get((EventTypes.JoinRules, "")),
                ],
                "origin_server_ts": self.clock.time_msec(),
            },
            RoomVersions.V6,
        )

        self.persist_event(remote_event_2, state=state_before_gap)

        # Check the new extremity is just the new remote event.
        self.assert_extremities([remote_event_2.event_id])

    def test_do_not_prune_gap_if_state_different(self) -> None:
        """Test that we don't prune extremities after a gap if the resolved
        state is different.
        """

        # Now we persist it with state with a dropped history visibility
        # setting. The state resolution across the old and new event will then
        # include it, and so the resolved state won't match the new state.
        state_before_gap = dict(
            self.get_success(
                self._state_storage_controller.get_current_state_ids(self.room_id)
            )
        )

        # Fudge a second event which points to an event we don't have.
        remote_event_2 = make_test_pdu_event(
            {
                "type": EventTypes.Message,
                "state_key": "@user:other",
                "content": {},
                "room_id": self.room_id,
                "sender": "@user:other",
                "depth": 10,
                "prev_events": ["$some_unknown_message"],
                "auth_events": [
                    state_before_gap.get((EventTypes.Create, "")),
                    state_before_gap.get((EventTypes.PowerLevels, "")),
                ],
                "origin_server_ts": self.clock.time_msec(),
            },
            RoomVersions.V6,
        )

        state_before_gap.pop(("m.room.history_visibility", ""))

        context = self.get_success(
            self.state.compute_event_context(
                remote_event_2,
                state_ids_before_event=state_before_gap,
                partial_state=False,
            )
        )

        self.get_success(self._persistence.persist_event(remote_event_2, context))

        # Check that we haven't dropped the old extremity.
        self.assert_extremities([self.remote_event_1.event_id, remote_event_2.event_id])

    def test_prune_gap_if_old(self) -> None:
        """Test that we drop extremities after a gap when the previous extremity
        is "old"
        """

        # Advance the clock for many days to make the old extremity "old". We
        # also set the depth to "lots".
        self.reactor.advance(7 * 24 * 60 * 60)

        state_before_gap = self.get_success(
            self._state_storage_controller.get_current_state_ids(self.room_id)
        )

        # Fudge a second event which points to an event we don't have. This is a
        # state event so that the state changes (otherwise we won't prune the
        # extremity as they'll have the same state group).
        remote_event_2 = make_test_pdu_event(
            {
                "type": EventTypes.Member,
                "state_key": "@user:other2",
                "content": {"membership": Membership.JOIN},
                "room_id": self.room_id,
                "sender": "@user:other2",
                "depth": 10000,
                "prev_events": ["$some_unknown_message"],
                "auth_events": [
                    state_before_gap.get((EventTypes.Create, "")),
                    state_before_gap.get((EventTypes.PowerLevels, "")),
                    state_before_gap.get((EventTypes.JoinRules, "")),
                ],
                "origin_server_ts": self.clock.time_msec(),
            },
            RoomVersions.V6,
        )

        self.persist_event(remote_event_2, state=state_before_gap)

        # Check the new extremity is just the new remote event.
        self.assert_extremities([remote_event_2.event_id])

    def test_do_not_prune_gap_if_other_server(self) -> None:
        """Test that we do not drop extremities after a gap when we see an event
        from a different domain.
        """

        state_before_gap = self.get_success(
            self._state_storage_controller.get_current_state_ids(self.room_id)
        )

        # Fudge a second event which points to an event we don't have. This is a
        # state event so that the state changes (otherwise we won't prune the
        # extremity as they'll have the same state group).
        remote_event_2 = make_test_pdu_event(
            {
                "type": EventTypes.Member,
                "state_key": "@user:other2",
                "content": {"membership": Membership.JOIN},
                "room_id": self.room_id,
                "sender": "@user:other2",
                "depth": 10,
                "prev_events": ["$some_unknown_message"],
                "auth_events": [
                    state_before_gap.get((EventTypes.Create, "")),
                    state_before_gap.get((EventTypes.PowerLevels, "")),
                ],
                "origin_server_ts": self.clock.time_msec(),
            },
            RoomVersions.V6,
        )

        self.persist_event(remote_event_2, state=state_before_gap)

        # Check the new extremity is just the new remote event.
        self.assert_extremities([self.remote_event_1.event_id, remote_event_2.event_id])

    def test_prune_gap_if_dummy_remote(self) -> None:
        """Test that we drop extremities after a gap when the previous extremity
        is a local dummy event and only points to remote events.
        """

        body = self.helper.send_event(
            self.room_id, type=EventTypes.Dummy, content={}, tok=self.token
        )
        local_message_event_id = body["event_id"]
        self.assert_extremities([local_message_event_id])

        # Advance the clock for many days to make the old extremity "old". We
        # also set the depth to "lots".
        self.reactor.advance(7 * 24 * 60 * 60)

        state_before_gap = self.get_success(
            self._state_storage_controller.get_current_state_ids(self.room_id)
        )

        # Fudge a second event which points to an event we don't have. This is a
        # state event so that the state changes (otherwise we won't prune the
        # extremity as they'll have the same state group).
        remote_event_2 = make_test_pdu_event(
            {
                "type": EventTypes.Member,
                "state_key": "@user:other2",
                "content": {"membership": Membership.JOIN},
                "room_id": self.room_id,
                "sender": "@user:other2",
                "depth": 10000,
                "prev_events": ["$some_unknown_message"],
                "auth_events": [
                    state_before_gap.get((EventTypes.Create, "")),
                    state_before_gap.get((EventTypes.PowerLevels, "")),
                    state_before_gap.get((EventTypes.JoinRules, "")),
                ],
                "origin_server_ts": self.clock.time_msec(),
            },
            RoomVersions.V6,
        )

        self.persist_event(remote_event_2, state=state_before_gap)

        # Check the new extremity is just the new remote event.
        self.assert_extremities([remote_event_2.event_id])

    def test_prune_gap_if_dummy_local(self) -> None:
        """Test that we don't drop extremities after a gap when the previous
        extremity is a local dummy event and points to local events.
        """

        body = self.helper.send(self.room_id, body="Test", tok=self.token)

        body = self.helper.send_event(
            self.room_id, type=EventTypes.Dummy, content={}, tok=self.token
        )
        local_message_event_id = body["event_id"]
        self.assert_extremities([local_message_event_id])

        # Advance the clock for many days to make the old extremity "old". We
        # also set the depth to "lots".
        self.reactor.advance(7 * 24 * 60 * 60)

        state_before_gap = self.get_success(
            self._state_storage_controller.get_current_state_ids(self.room_id)
        )

        # Fudge a second event which points to an event we don't have. This is a
        # state event so that the state changes (otherwise we won't prune the
        # extremity as they'll have the same state group).
        remote_event_2 = make_test_pdu_event(
            {
                "type": EventTypes.Member,
                "state_key": "@user:other2",
                "content": {"membership": Membership.JOIN},
                "room_id": self.room_id,
                "sender": "@user:other2",
                "depth": 10000,
                "prev_events": ["$some_unknown_message"],
                "auth_events": [
                    state_before_gap.get((EventTypes.Create, "")),
                    state_before_gap.get((EventTypes.PowerLevels, "")),
                    state_before_gap.get((EventTypes.JoinRules, "")),
                ],
                "origin_server_ts": self.clock.time_msec(),
            },
            RoomVersions.V6,
        )

        self.persist_event(remote_event_2, state=state_before_gap)

        # Check the new extremity is just the new remote event.
        self.assert_extremities([remote_event_2.event_id, local_message_event_id])

    def test_do_not_prune_gap_if_not_dummy(self) -> None:
        """Test that we do not drop extremities after a gap when the previous extremity
        is not a dummy event.
        """

        body = self.helper.send(self.room_id, body="test", tok=self.token)
        local_message_event_id = body["event_id"]
        self.assert_extremities([local_message_event_id])

        state_before_gap = self.get_success(
            self._state_storage_controller.get_current_state_ids(self.room_id)
        )

        # Fudge a second event which points to an event we don't have. This is a
        # state event so that the state changes (otherwise we won't prune the
        # extremity as they'll have the same state group).
        remote_event_2 = make_test_pdu_event(
            {
                "type": EventTypes.Member,
                "state_key": "@user:other2",
                "content": {"membership": Membership.JOIN},
                "room_id": self.room_id,
                "sender": "@user:other2",
                "depth": 10000,
                "prev_events": ["$some_unknown_message"],
                "auth_events": [
                    state_before_gap.get((EventTypes.Create, "")),
                    state_before_gap.get((EventTypes.PowerLevels, "")),
                    state_before_gap.get((EventTypes.JoinRules, "")),
                ],
                "origin_server_ts": self.clock.time_msec(),
            },
            RoomVersions.V6,
        )

        self.persist_event(remote_event_2, state=state_before_gap)

        # Check the new extremity is just the new remote event.
        self.assert_extremities([local_message_event_id, remote_event_2.event_id])


class InvalideUsersInRoomCacheTestCase(HomeserverTestCase):
    servlets = [
        admin.register_servlets,
        room.register_servlets,
        login.register_servlets,
    ]

    def prepare(
        self, reactor: MemoryReactor, clock: Clock, homeserver: HomeServer
    ) -> None:
        self.state = self.hs.get_state_handler()
        persistence = self.hs.get_storage_controllers().persistence
        assert persistence is not None
        self._persistence = persistence
        self.store = self.hs.get_datastores().main

    def test_remote_user_rooms_cache_invalidated(self) -> None:
        """Test that if the server leaves a room the `get_rooms_for_user` cache
        is invalidated for remote users.
        """

        # Set up a room with a local and remote user in it.
        user_id = self.register_user("user", "pass")
        token = self.login("user", "pass")

        room_id = self.helper.create_room_as(
            "user", room_version=RoomVersions.V6.identifier, tok=token
        )

        body = self.helper.send(room_id, body="Test", tok=token)
        local_message_event_id = body["event_id"]

        # Fudge a join event for a remote user.
        remote_user = "@user:other"
        remote_event_1 = make_test_pdu_event(
            {
                "type": EventTypes.Member,
                "state_key": remote_user,
                "content": {"membership": Membership.JOIN},
                "room_id": room_id,
                "sender": remote_user,
                "depth": 5,
                "prev_events": [local_message_event_id],
                "auth_events": [],
                "origin_server_ts": self.clock.time_msec(),
            },
            RoomVersions.V6,
        )

        context = self.get_success(self.state.compute_event_context(remote_event_1))
        self.get_success(self._persistence.persist_event(remote_event_1, context))

        # Call `get_rooms_for_user` to add the remote user to the cache
        rooms = self.get_success(self.store.get_rooms_for_user(remote_user))
        self.assertEqual(set(rooms), {room_id})

        # Now we have the local server leave the room, and check that calling
        # `get_user_in_room` for the remote user no longer includes the room.
        self.helper.leave(room_id, user_id, tok=token)

        rooms = self.get_success(self.store.get_rooms_for_user(remote_user))
        self.assertEqual(set(rooms), set())

    def test_room_remote_user_cache_invalidated(self) -> None:
        """Test that if the server leaves a room the `get_users_in_room` cache
        is invalidated for remote users.
        """

        # Set up a room with a local and remote user in it.
        user_id = self.register_user("user", "pass")
        token = self.login("user", "pass")

        room_id = self.helper.create_room_as(
            "user", room_version=RoomVersions.V6.identifier, tok=token
        )

        body = self.helper.send(room_id, body="Test", tok=token)
        local_message_event_id = body["event_id"]

        # Fudge a join event for a remote user.
        remote_user = "@user:other"
        remote_event_1 = make_test_pdu_event(
            {
                "type": EventTypes.Member,
                "state_key": remote_user,
                "content": {"membership": Membership.JOIN},
                "room_id": room_id,
                "sender": remote_user,
                "depth": 5,
                "prev_events": [local_message_event_id],
                "auth_events": [],
                "origin_server_ts": self.clock.time_msec(),
            },
            RoomVersions.V6,
        )

        context = self.get_success(self.state.compute_event_context(remote_event_1))
        self.get_success(self._persistence.persist_event(remote_event_1, context))

        # Call `get_users_in_room` to add the remote user to the cache
        users = self.get_success(self.store.get_users_in_room(room_id))
        self.assertEqual(set(users), {user_id, remote_user})

        # Now we have the local server leave the room, and check that calling
        # `get_user_in_room` for the remote user no longer includes the room.
        self.helper.leave(room_id, user_id, tok=token)

        users = self.get_success(self.store.get_users_in_room(room_id))
        self.assertEqual(users, [])
