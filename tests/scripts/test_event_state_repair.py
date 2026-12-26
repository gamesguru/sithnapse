#
# This file is licensed under the Affero General Public License (AGPL) version 3.
#

import copy
import json
import os
from collections.abc import Callable
from typing import Any
from unittest import mock

from parameterized import parameterized

from twisted.internet.testing import MemoryReactor

from synapse._scripts import event_state_repair
from synapse._scripts.event_state_repair import (
    RepairRefused,
    RepairUnfinished,
    _event_rows_txn,
    apply_plan,
    build_plan,
    check_plan,
    make_plan,
    refuse_if_running,
    resume_plan,
    without_verdict_changes,
)
from synapse._scripts.event_states import EventRow, load_rooms
from synapse.rest import admin
from synapse.rest.client import login, room
from synapse.server import HomeServer
from synapse.storage.database import LoggingDatabaseConnection, LoggingTransaction
from synapse.storage.databases.main.embedded_event_json import (
    _decode_event_json_record,
    put_event_json_batch,
)
from synapse.storage.databases.main.embedded_event_status import (
    get_event_statuses,
    patch_event_statuses,
)
from synapse.storage.databases.main.embedded_event_to_state_group import (
    put_event_to_state_group_batch,
)
from synapse.storage.engines import PostgresEngine
from synapse.synapse_rust import mtxdb_engine
from synapse.types import JsonDict
from synapse.util.clock import Clock
from synapse.util.json import json_encoder

from tests import unittest
from tests.test_utils.event_injection import create_event


@unittest.skip_unless(
    os.environ.get("SYNAPSE_MTXDB_WAL") != "0", "requires the write-ahead log"
)
class EventStateRepairTestCase(unittest.HomeserverTestCase):
    servlets = [
        admin.register_servlets,
        login.register_servlets,
        room.register_servlets,
    ]

    def prepare(self, reactor: MemoryReactor, clock: Clock, hs: HomeServer) -> None:
        self.store = hs.get_datastores().main
        self.state = hs.get_storage_controllers().state
        self.alice = self.register_user("alice", "pass")
        alice_token = self.login("alice", "pass")
        bob = self.register_user("bob", "pass")
        bob_token = self.login("bob", "pass")
        self.room_id = self.helper.create_room_as(self.alice, tok=alice_token)
        self.helper.join(self.room_id, bob, tok=bob_token)
        self.message = self.helper.send(self.room_id, "findme", tok=bob_token)[
            "event_id"
        ]
        self.topic = self._topic("one", alice_token)
        self.after_topic = self.helper.send(self.room_id, "two", tok=alice_token)[
            "event_id"
        ]
        self.later_topic = self._topic("two", alice_token)
        self.helper.leave(self.room_id, bob, tok=bob_token)
        self.last = self.helper.send(self.room_id, "three", tok=alice_token)["event_id"]
        self.right = {
            event_id: self._state(event_id)
            for event_id in (self.message, self.topic, self.after_topic, self.last)
        }
        self.current = self.get_success(self.state.get_current_state_ids(self.room_id))

    def _topic(self, topic: str, token: str) -> str:
        return self.helper.send_state(
            self.room_id, "m.room.topic", {"topic": topic}, tok=token
        )["event_id"]

    def _state(self, event_id: str) -> dict[tuple[str, str], str]:
        (group,) = mtxdb_engine.get_event_state_groups([event_id])
        assert group is not None
        return dict(self.get_success(self.state.get_state_ids_for_group(group)))

    def _give_present_state(self, event_id: str) -> None:
        """What the server used to do if it could not get the state before an event."""
        event = self.get_success(self.store.get_event(event_id, allow_rejected=True))
        state = dict(self.current)
        if event.is_state():
            state[event.type, event.state_key] = event_id
        group = self.get_success(
            self.state.store_state_group(
                event_id, self.room_id, event.room_version, None, None, state
            )
        )
        self.get_success(self.store.repoint_event_state_group(event_id, group))

    def _body(self, event_id: str) -> str:
        ((_, record),) = mtxdb_engine.event_json_get([event_id])
        assert record is not None
        return _decode_event_json_record(bytes(record))[1]

    def _unsigned(self, event_id: str) -> JsonDict:
        return json.loads(self._body(event_id))["unsigned"]

    def _set_replaces(self, event_id: str, replaces: str) -> None:
        ((_, record),) = mtxdb_engine.event_json_get([event_id])
        assert record is not None
        metadata, body, version = _decode_event_json_record(bytes(record))
        event = json.loads(body)
        event["unsigned"]["replaces_state"] = replaces
        put_event_json_batch(
            "mtxdb",
            [(event_id, self.room_id, metadata, json_encoder.encode(event), version)],
        )

    def _plan(self) -> JsonDict:
        # As it is after being written and read.
        return json.loads(json.dumps(self.get_success(make_plan(self.hs))))

    def test_nothing_to_repair(self) -> None:
        plan = self._plan()
        self.assertEqual(plan["rooms"], {})
        self.get_failure(apply_plan(self.hs, plan), RepairRefused)

    def test_repairs_state(self) -> None:
        self._give_present_state(self.message)
        self._give_present_state(self.topic)
        self._set_replaces(self.topic, self.later_topic)
        wrong_groups = mtxdb_engine.get_event_state_groups([self.message, self.topic])
        plan = self._plan()
        self.assertEqual(
            {change["event_id"] for change in plan["rooms"][self.room_id]},
            {self.message, self.topic},
        )

        # Neither of these changes anything.
        self.get_success(check_plan(self.hs, plan))
        self.assertEqual(
            mtxdb_engine.get_event_state_groups([self.message, self.topic]),
            wrong_groups,
        )

        summary = self.get_success(apply_plan(self.hs, plan))
        self.assertEqual(summary["events"], 2)
        self.assertEqual(summary["replaced event corrected"], 1)
        for event_id, state in self.right.items():
            self.assertEqual(self._state(event_id), state)
        self.assertNotIn("replaces_state", self._unsigned(self.topic))
        self.assertEqual(
            self.get_success(self.state.get_current_state_ids(self.room_id)),
            self.current,
        )
        self.assertEqual(self._plan()["rooms"], {})
        # The plan no longer describes the store.
        self.get_failure(apply_plan(self.hs, plan), RepairRefused)

    def test_accepts_event(self) -> None:
        self._give_present_state(self.message)

        def reject(txn: object) -> None:
            self.store.mark_event_rejected_txn(txn, self.message, "auth_error")  # type: ignore[arg-type]
            self.store.db_pool.simple_delete_txn(
                txn,  # type: ignore[arg-type]
                "event_search",
                {"event_id": self.message},
            )

        self.get_success(self.store.db_pool.runInteraction("reject", reject))
        self.assertTrue(get_event_statuses([self.message])[self.message].rejected)
        plan = self._plan()
        (change,) = plan["rooms"][self.room_id]
        self.assertEqual(change["rejected"], [True, False])
        self.assertEqual(self.get_success(apply_plan(self.hs, plan))["accepted"], 1)
        self.assertFalse(get_event_statuses([self.message])[self.message].rejected)
        event = self.get_success(self.store.get_event(self.message))
        self.assertIsNone(event.rejected_reason)
        self.assertEqual(self._state(self.message), self.right[self.message])
        found = self.get_success(
            self.store.db_pool.simple_select_onecol(
                "event_search", {"event_id": self.message}, "event_id"
            )
        )
        self.assertEqual(found, [self.message])

    def _backfill(self, body: str, rejected: bool) -> str:
        # Otherwise two events with the same content are the same event.
        self.reactor.advance(1)
        event, unpersisted = self.get_success(
            create_event(
                self.hs,
                room_id=self.room_id,
                sender=self.alice,
                type="m.room.message",
                content={
                    "msgtype": "m.text",
                    "body": body,
                    "url": "mxc://test/file",
                    "m.relates_to": {
                        "rel_type": "m.reference",
                        "event_id": self.message,
                    },
                },
                prev_event_ids=[self.after_topic],
            )
        )
        context = self.get_success(unpersisted.persist(event))
        if rejected:
            context.rejected = "auth_error"
        persistence = self.hs.get_storage_controllers().persistence
        assert persistence is not None
        self.get_success(
            persistence.persist_events([(event, context)], backfilled=True)
        )
        return event.event_id

    def _add_child(self, *parents: str) -> None:
        """Add a topic after the events, which becomes the present one.

        Finding it in the state of one of its parents proves that this is wrong.
        """
        self.reactor.advance(1)
        event, unpersisted = self.get_success(
            create_event(
                self.hs,
                room_id=self.room_id,
                sender=self.alice,
                type="m.room.topic",
                state_key="",
                content={"topic": "child"},
                prev_event_ids=list(parents),
            )
        )
        context = self.get_success(unpersisted.persist(event))
        persistence = self.hs.get_storage_controllers().persistence
        assert persistence is not None
        self.get_success(persistence.persist_event(event, context))
        self.current = self.get_success(self.state.get_current_state_ids(self.room_id))
        self.assertEqual(self.current["m.room.topic", ""], event.event_id)

    def _traces(self, event_id: str) -> dict[str, list[str]]:
        """Every SQL row which names an event, without what is its own."""
        own = self.get_success(
            self.store.db_pool.simple_select_one(
                "events", {"event_id": event_id}, ("stream_ordering", "received_ts")
            )
        )

        def read(txn: LoggingTransaction) -> dict[str, list[str]]:
            if isinstance(self.store.database_engine, PostgresEngine):
                txn.execute(
                    "SELECT table_name FROM information_schema.tables"
                    " WHERE table_schema = 'public' AND table_type = 'BASE TABLE'"
                )
            else:
                txn.execute("SELECT name FROM sqlite_master WHERE type = 'table'")
            found = {}
            for (table,) in txn.fetchall():
                # The event keeps its old state groups until they are purged, and
                # SQLite has more tables behind its search table.
                if table == "state_groups" or table.startswith("event_search_"):
                    continue
                txn.execute(f"SELECT * FROM {table}")
                assert txn.description is not None
                columns = [column[0] for column in txn.description]
                rows = [
                    {
                        name: "own" if value in (event_id, *own) else value
                        for name, value in zip(columns, row)
                        # These say when it was sent, and its number.
                        if name
                        not in ("origin_server_ts", "event_stream_seq", "event_nid")
                    }
                    for row in txn
                    if event_id in row
                ]
                if rows:
                    found[table] = sorted(map(repr, rows))
            return found

        return self.get_success(self.store.db_pool.runInteraction("traces", read))

    def test_accepting_is_like_backfill(self) -> None:
        normal = self._backfill("same words", rejected=False)
        repaired = self._backfill("same words", rejected=True)
        self.assertNotEqual(self._traces(normal), self._traces(repaired))
        right = self._state(repaired)
        self._add_child(normal, repaired)
        self._give_present_state(repaired)
        plan = self._plan()
        (change,) = plan["rooms"][self.room_id]
        self.assertEqual(change["event_id"], repaired)
        self.get_success(apply_plan(self.hs, plan))

        self.assertEqual(self._traces(normal), self._traces(repaired))
        self.assertIn("event_search", self._traces(repaired))
        self.assertIn("event_relations", self._traces(repaired))
        self.assertEqual(self._state(repaired), right)
        statuses = get_event_statuses([normal, repaired])
        self.assertEqual(statuses[normal], statuses[repaired])
        edges = dict(mtxdb_engine.adjacency_get_prev([normal, repaired]))
        self.assertEqual(edges[repaired], [self.after_topic])
        self.assertEqual(edges[normal], edges[repaired])

    def test_state_only(self) -> None:
        rejected = self._backfill("words", rejected=True)
        self._add_child(rejected)
        self._give_present_state(rejected)
        self._give_present_state(self.message)
        full = self._plan()
        state_only = json.loads(json.dumps(without_verdict_changes(full)))
        self.assertEqual(
            [change["event_id"] for change in state_only["rooms"][self.room_id]],
            [self.message],
        )
        before = self._traces(rejected)
        self.assertEqual(self.get_success(apply_plan(self.hs, state_only))["events"], 1)
        self.assertEqual(self._state(self.message), self.right[self.message])
        self.assertEqual(self._traces(rejected), before)
        self.assertTrue(get_event_statuses([rejected])[rejected].rejected)

        rest = self._plan()
        self.assertEqual(
            [change["event_id"] for change in rest["rooms"][self.room_id]], [rejected]
        )
        self.assertEqual(self.get_success(apply_plan(self.hs, rest))["accepted"], 1)
        self.assertEqual(self._plan()["rooms"], {})

    def test_refuses_other_plans(self) -> None:
        self._give_present_state(self.message)
        self._give_present_state(self.after_topic)
        plan = self._plan()
        ids = [self.message, self.after_topic, self.last]
        before = mtxdb_engine.get_event_state_groups(ids)

        def extra(changes: list[JsonDict]) -> None:
            changes.append({**changes[0], "event_id": self.last})

        def reject(changes: list[JsonDict]) -> None:
            changes[0]["rejected"] = [False, True]

        def other_state(changes: list[JsonDict]) -> None:
            changes[0]["state"][1] = "0" * 64

        def other_group(changes: list[JsonDict]) -> None:
            changes[0]["state_group"] += 1

        edits: list[Callable[[list[JsonDict]], object]] = [
            extra,
            reject,
            other_state,
            other_group,
            lambda changes: changes.pop(),
            lambda changes: changes.append(changes[0]),
        ]
        for edit in edits:
            edited = copy.deepcopy(plan)
            edit(edited["rooms"][self.room_id])
            self.get_failure(apply_plan(self.hs, edited), RepairRefused)
        self.get_failure(apply_plan(self.hs, {**plan, "version": 0}), RepairRefused)
        for field in ("state_only", "rooms"):
            incomplete = {k: v for k, v in plan.items() if k != field}
            self.get_failure(apply_plan(self.hs, incomplete), RepairRefused)

        shapes: list[Callable[[JsonDict], object]] = [
            lambda p: p.__setitem__("rooms", []),
            lambda p: p["rooms"].__setitem__(self.room_id, None),
            lambda p: p["rooms"].__setitem__(self.room_id, [None]),
            lambda p: p["rooms"][self.room_id][0].pop("state"),
            lambda p: p["rooms"][self.room_id][0].__setitem__("state", ["a"]),
            lambda p: p["rooms"][self.room_id][0].__setitem__("state_group", True),
            lambda p: p["rooms"][self.room_id][0].__setitem__("rejected", [False]),
            lambda p: p["rooms"][self.room_id][0].__setitem__(
                "state_changes", [["m.room.topic", "", 1, None]]
            ),
            lambda p: p["rooms"][self.room_id][0].__setitem__("replaces", ["a"]),
        ]
        for change_shape in shapes:
            edited = copy.deepcopy(plan)
            change_shape(edited)
            self.get_failure(apply_plan(self.hs, edited), RepairRefused)
        self.get_failure(apply_plan(self.hs, []), RepairRefused)  # type: ignore[arg-type]
        state_only = copy.deepcopy(plan)
        state_only["state_only"] = True
        state_only["rooms"][self.room_id][0]["rejected"] = [False, True]
        self.get_failure(apply_plan(self.hs, state_only), RepairRefused)
        self.assertEqual(mtxdb_engine.get_event_state_groups(ids), before)

    def test_refuses_partial_state_room(self) -> None:
        self._give_present_state(self.message)
        plan = self._plan()
        self.assertIn(self.room_id, plan["rooms"])
        self.get_success(
            self.store.db_pool.runInteraction(
                "partial_room",
                lambda txn: txn.execute(
                    "INSERT INTO partial_state_rooms (room_id) VALUES (?)",
                    (self.room_id,),
                ),
            )
        )
        before = mtxdb_engine.get_event_state_groups([self.message])
        self.assertEqual(self._plan()["rooms"], {})
        self.get_failure(check_plan(self.hs, plan), RepairRefused)
        self.get_failure(apply_plan(self.hs, plan), RepairRefused)
        self.get_failure(resume_plan(self.hs, plan), RepairRefused)
        self.assertEqual(mtxdb_engine.get_event_state_groups([self.message]), before)

    def _state_groups(self) -> set[int]:
        return set(
            self.get_success(
                self.store.db_pool.simple_select_onecol("state_groups", None, "id")
            )
        )

    def test_no_proposal_across_missing_parents(self) -> None:
        self._add_child(self.after_topic, self.message)
        merge = self.current[("m.room.topic", "")]
        self._add_child(merge)
        descendant = self.current[("m.room.topic", "")]
        event = self.get_success(self.store.get_event(merge, allow_rejected=True))
        group = self.get_success(
            self.state.store_state_group(
                merge, self.room_id, event.room_version, None, None, dict(self.current)
            )
        )
        self.get_success(self.store.repoint_event_state_group(merge, group))
        full = self._plan()
        proposed = {c["event_id"] for c in full["rooms"][self.room_id]}
        self.assertIn(merge, proposed)

        async def rows() -> list[EventRow]:
            return await self.store.db_pool.runInteraction(
                "rows", _event_rows_txn, [self.room_id]
            )

        all_rows = self.get_success(rows())
        for missing in (
            (self.after_topic,),
            (self.message,),
            (self.after_topic, self.message),
        ):
            kept = [row for row in all_rows if row.event_id not in missing]
            rooms, _ = load_rooms(kept)
            (room,) = rooms
            plan = build_plan([room])
            proposed = {
                change["event_id"] for change in plan["rooms"].get(self.room_id, ())
            }
            for event_id in (merge, descendant):
                self.assertNotIn(event_id, proposed)
                self.assertNotEqual(room.results[event_id].basis, "complete")
            self.assertIn(room.results[merge].blocker, missing)

    def test_failure_changes_nothing(self) -> None:
        self._give_present_state(self.topic)
        # Otherwise there is a state group with the right state to use again.
        self._give_present_state(self.after_topic)
        before = mtxdb_engine.get_event_state_groups([self.topic])
        plan = self._plan()
        groups = self._state_groups()
        real_store = self.hs.get_datastores().state.store_state_group
        made: list[int] = []

        async def store(*args: Any, **kwargs: Any) -> int:
            group = await real_store(*args, **kwargs)
            made.append(group)
            return group

        with (
            mock.patch.object(
                self.hs.get_datastores().state,
                "store_state_group",
                side_effect=store,
            ),
            mock.patch(
                "synapse._scripts.event_state_repair.put_event_to_state_group_batch",
                side_effect=ValueError("broken"),
            ),
        ):
            self.get_failure(apply_plan(self.hs, plan), ValueError)
        self.assertTrue(made)
        self.assertEqual(mtxdb_engine.get_event_state_groups([self.topic]), before)
        self.assertEqual(self._state_groups(), groups)
        self.assertTrue(
            all(root is None for root in mtxdb_engine.get_state_hamt_roots_bulk(made))
        )
        self.assertEqual(self._plan(), plan)
        self.get_failure(resume_plan(self.hs, plan), RepairRefused)

    def test_failure_while_making_groups_cleans_them(self) -> None:
        # Move every event to a wrong state so none has the right group already.
        event_ids = self.get_success(
            self.store.db_pool.simple_select_onecol(
                "events", {"room_id": self.room_id}, "event_id"
            )
        )
        for event_id in event_ids:
            self._give_present_state(event_id)
        plan = self._plan()
        self.assertGreaterEqual(len(plan["rooms"][self.room_id]), 2)
        before = {
            event_id: mtxdb_engine.get_event_state_groups([event_id])[0]
            for event_id in event_ids
        }
        groups = self._state_groups()
        real_store = self.hs.get_datastores().state.store_state_group
        made: list[int] = []
        calls = 0

        async def store(*args: Any, **kwargs: Any) -> int:
            nonlocal calls
            calls += 1
            if calls == 2:
                raise ValueError("second state group failed")
            group = await real_store(*args, **kwargs)
            made.append(group)
            return group

        with mock.patch.object(
            self.hs.get_datastores().state,
            "store_state_group",
            side_effect=store,
        ):
            self.get_failure(apply_plan(self.hs, plan), ValueError)
        self.assertEqual(len(made), 1)
        self.assertEqual(
            {
                event_id: mtxdb_engine.get_event_state_groups([event_id])[0]
                for event_id in event_ids
            },
            before,
        )
        self.assertEqual(self._state_groups(), groups)
        self.assertTrue(
            all(root is None for root in mtxdb_engine.get_state_hamt_roots_bulk(made))
        )
        self.assertEqual(self._plan(), plan)

    def test_body_rewrite_failure_rolls_back(self) -> None:
        self._give_present_state(self.topic)
        self._give_present_state(self.after_topic)
        self._set_replaces(self.topic, self.later_topic)
        plan = self._plan()
        before = mtxdb_engine.get_event_state_groups([self.topic])
        body = self._body(self.topic)
        groups = self._state_groups()
        with mock.patch(
            "synapse._scripts.event_state_repair.put_event_json_batch",
            side_effect=ValueError("body write failed"),
        ):
            self.get_failure(apply_plan(self.hs, plan), ValueError)
        self.assertEqual(mtxdb_engine.get_event_state_groups([self.topic]), before)
        self.assertEqual(self._body(self.topic), body)
        self.assertEqual(self._state_groups(), groups)
        self.assertEqual(self._plan(), plan)

    def test_failed_cleanup_does_not_hide_the_failure(self) -> None:
        self._give_present_state(self.topic)
        self._give_present_state(self.after_topic)
        plan = self._plan()
        with (
            mock.patch(
                "synapse._scripts.event_state_repair._write",
                side_effect=ValueError("the cause"),
            ),
            mock.patch(
                "synapse._scripts.event_state_repair._remove_groups",
                side_effect=RuntimeError("cleanup"),
            ),
        ):
            failure = self.get_failure(apply_plan(self.hs, plan), ValueError)
        self.assertIn("the cause", str(failure.value))
        # What is left over does not matter.
        self.assertEqual(self._plan(), plan)
        self.get_success(apply_plan(self.hs, plan))
        self.assertEqual(self._plan()["rooms"], {})

    @parameterized.expand(["group", "metadata", "body", "status"])
    def test_unplanned_change_is_noticed(self, what: str) -> None:
        self._give_present_state(self.topic)
        plan = self._plan()
        real_write = event_state_repair._write

        async def write(*args: Any) -> None:
            await real_write(*args)
            if what == "group":
                (group,) = mtxdb_engine.get_event_state_groups([self.message])
                assert group is not None
                put_event_to_state_group_batch("mtxdb", [(self.last, group)])
                return
            if what == "status":
                patch_event_statuses([self.last], soft_failed=True)
                return
            ((_, record),) = mtxdb_engine.event_json_get([self.last])
            assert record is not None
            metadata, body, version = _decode_event_json_record(bytes(record))
            if what == "metadata":
                metadata = json_encoder.encode({**json.loads(metadata), "txn_id": "x"})
            else:
                body = json_encoder.encode({**json.loads(body), "depth": 1})
            put_event_json_batch(
                "mtxdb", [(self.last, self.room_id, metadata, body, version)]
            )

        with mock.patch.object(event_state_repair, "_write", write):
            failure = self.get_failure(apply_plan(self.hs, plan), RuntimeError)
        self.assertIn(f"{self.last}: unexpected", str(failure.value))

    @parameterized.expand([("once", 1), ("always", 1000)])
    def test_sql_commit_fails(self, _name: str, times: int) -> None:
        rejected = self._backfill("words", rejected=True)
        self._add_child(rejected)
        self._give_present_state(rejected)
        self._give_present_state(self.topic)
        plan = self._plan()
        error = self.store.database_engine.module.OperationalError
        real_commit = LoggingDatabaseConnection.commit
        real_sync = mtxdb_engine.sync
        store_changed = False
        failures = 0

        def sync() -> None:
            nonlocal store_changed
            real_sync()
            store_changed = True

        def commit(conn: LoggingDatabaseConnection) -> None:
            nonlocal failures
            if store_changed and failures < times:
                failures += 1
                raise error("the connection was lost")
            real_commit(conn)

        with (
            mock.patch.object(mtxdb_engine, "sync", sync),
            mock.patch.object(LoggingDatabaseConnection, "commit", commit),
        ):
            if times == 1:
                # The transaction is done again.
                self.get_success(apply_plan(self.hs, plan))
            else:
                self.get_failure(apply_plan(self.hs, plan), RepairUnfinished)
        self.assertGreaterEqual(failures, 1)
        self.assertFalse(get_event_statuses([rejected])[rejected].rejected)
        if times > 1:
            self.assertIn("rejections", self._traces(rejected))
            self.get_success(resume_plan(self.hs, plan))
        self.assertNotIn("rejections", self._traces(rejected))
        self.assertIn("event_search", self._traces(rejected))
        self.assertEqual(self._state(self.topic), self.right[self.topic])
        self.assertEqual(self._plan()["rooms"], {})

    def test_interrupted_state_repair_says_to_resume(self) -> None:
        """Without a change of verdict, SQL and the store do not disagree."""
        self._give_present_state(self.topic)
        plan = self._plan()
        self.get_success(apply_plan(self.hs, plan))
        failure = self.get_failure(apply_plan(self.hs, plan), RepairRefused)
        self.assertIn("`resume`", str(failure.value))
        self.assertEqual(
            self.get_success(resume_plan(self.hs, plan)),
            {"events": 1, "accepted in SQL": 0},
        )

    def test_refuses_if_the_server_is_running(self) -> None:
        config = self.hs.config
        path = self.mktemp()
        with mock.patch.object(config.server, "pid_file", path):
            with open(path, "w") as f:
                f.write(f"{os.getpid()}\n")
            with self.assertRaisesRegex(RepairRefused, "as process"):
                refuse_if_running(config)
        with mock.patch.object(config.server, "pid_file", None):
            engine = self.store.database_engine
            if isinstance(engine, PostgresEngine):
                # This test is connected.
                with self.assertRaisesRegex(RepairRefused, "connected"):
                    refuse_if_running(config)
            else:
                refuse_if_running(config)

    def test_resume_refuses_wrong_result(self) -> None:
        self._give_present_state(self.topic)
        plan = self._plan()
        self.get_success(apply_plan(self.hs, plan))
        wrong = copy.deepcopy(plan)
        wrong["rooms"][self.room_id][0]["state"][1] = "0" * 64
        before = mtxdb_engine.get_event_state_groups([self.topic])
        self.get_failure(resume_plan(self.hs, wrong), RepairRefused)
        self.assertEqual(mtxdb_engine.get_event_state_groups([self.topic]), before)

    def test_accept_sql_failure_rolls_back(self) -> None:
        rejected = self._backfill("words", rejected=True)
        self._add_child(rejected)
        self._give_present_state(rejected)
        plan = self._plan()
        before = mtxdb_engine.get_event_state_groups([rejected])
        traces = self._traces(rejected)
        persist = self.hs.get_datastores().persist_events
        assert persist is not None
        with mock.patch.object(
            persist, "_update_metadata_tables_txn", side_effect=ValueError("failed")
        ):
            self.get_failure(apply_plan(self.hs, plan), ValueError)
        self.assertEqual(mtxdb_engine.get_event_state_groups([rejected]), before)
        self.assertTrue(get_event_statuses([rejected])[rejected].rejected)
        self.assertEqual(self._traces(rejected), traces)
        self.assertEqual(self._plan(), plan)

    def test_resume(self) -> None:
        """SQL can fail to commit after the store was changed."""
        rejected = self._backfill("words", rejected=True)
        self._add_child(rejected)
        self._give_present_state(rejected)
        self._give_present_state(self.topic)
        # Otherwise there is a state group with the right state to use again.
        self._give_present_state(self.after_topic)
        plan = self._plan()
        (parent,) = json.loads(self._body(rejected))["prev_events"]
        children = dict(mtxdb_engine.adjacency_get_children([parent]))[parent]
        groups = self._state_groups()
        begin = mtxdb_engine.begin_transaction

        def begin_then_fail() -> Any:
            staged = begin()
            assert staged is not None
            wrapped = mock.Mock(wraps=staged)

            def commit() -> None:
                staged.commit()
                raise ValueError("connection lost")

            wrapped.commit.side_effect = commit
            return wrapped

        with mock.patch.object(mtxdb_engine, "begin_transaction", begin_then_fail):
            self.get_failure(apply_plan(self.hs, plan), RepairUnfinished)
        # The state groups are in use now.
        self.assertLess(groups, self._state_groups())
        self.assertFalse(get_event_statuses([rejected])[rejected].rejected)
        self.assertIn("rejections", self._traces(rejected))
        self.assertNotIn("event_search", self._traces(rejected))

        result = self.get_success(resume_plan(self.hs, plan))
        self.assertEqual(result, {"events": 3, "accepted in SQL": 1})
        self.assertIn("event_search", self._traces(rejected))
        self.assertNotIn("rejections", self._traces(rejected))
        self.assertEqual(
            sorted(dict(mtxdb_engine.adjacency_get_children([parent]))[parent] or ()),
            sorted([*(children or ()), rejected]),
        )
        self.assertEqual(self._state(self.topic), self.right[self.topic])
        self.assertEqual(self._plan()["rooms"], {})
        # There is nothing left to do.
        result = self.get_success(resume_plan(self.hs, plan))
        self.assertEqual(result, {"events": 3, "accepted in SQL": 0})
