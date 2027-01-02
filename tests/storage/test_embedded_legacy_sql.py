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

from unittest.mock import Mock, patch

from twisted.internet.testing import MemoryReactor

import synapse.rest.admin
from synapse.rest.client import login, room
from synapse.server import HomeServer
from synapse.storage.databases.main.embedded_legacy_sql import (
    LegacySqlDataError,
    check_no_legacy_sql_data,
)
from synapse.synapse_rust import mtxdb_engine
from synapse.util.clock import Clock

from tests.unittest import HomeserverTestCase

BACKFILL = "state_hamt_backfill_roots"


class LegacySqlDataCheckTestCase(HomeserverTestCase):
    servlets = [
        synapse.rest.admin.register_servlets_for_client_rest_resource,
        login.register_servlets,
        room.register_servlets,
    ]

    def prepare(self, reactor: MemoryReactor, clock: Clock, hs: HomeServer) -> None:
        self.main = hs.get_datastores().main
        self.state = hs.get_datastores().state

    def _create_room(self) -> str:
        self.register_user("user", "pass")
        self.token = self.login("user", "pass")
        return self.helper.create_room_as("user", tok=self.token)

    def _queue_backfill(self) -> None:
        self.get_success(
            self.state.db_pool.simple_upsert(
                "background_updates",
                {"update_name": BACKFILL},
                {"progress_json": "{}"},
            )
        )

    def _assert_refused(self, expected: str) -> str:
        failure = self.get_failure(
            check_no_legacy_sql_data(self.hs), LegacySqlDataError
        )
        message = str(failure.value)
        self.assertIn(expected, message)
        return message

    def test_server_with_rooms_may_start(self) -> None:
        self._create_room()
        self.get_success(check_no_legacy_sql_data(self.hs))

    def test_rows_in_any_old_table_are_refused(self) -> None:
        rows: dict[str, dict[str, object]] = {
            "event_json": {
                "event_id": "$old",
                "room_id": "!old:test",
                "internal_metadata": "{}",
                "json": "{}",
                "format_version": 3,
            },
            "event_to_state_groups": {"event_id": "$old", "state_group": 1},
            "state_groups_state": {
                "state_group": 1,
                "room_id": "!old:test",
                "type": "m.room.name",
                "state_key": "",
                "event_id": "$old",
            },
            "state_hamt_roots": {
                "state_group": 1,
                "room_prefix": memoryview(b"p"),
                "root_structural_hash": memoryview(b"h"),
            },
            "state_hamt_nodes": {
                "structural_hash": memoryview(b"h"),
                "node_bytes": memoryview(b"n"),
            },
        }
        for table, values in rows.items():
            with self.subTest(table):
                pool = self.main.db_pool
                self.get_success(pool.simple_insert(table, values))
                message = self._assert_refused(table)
                # Only this table can hold copies left by an old purge.
                self.assertEqual(
                    "purged room history" in message, table == "state_groups_state"
                )
                # Workers refuse too.
                with patch.object(self.state, "_embedded_db_is_writer", False):
                    self._assert_refused(table)
                self.get_success(
                    pool.runInteraction(
                        "clear",
                        lambda txn, table=table: txn.execute(f"DELETE FROM {table}"),
                    )
                )
        self.get_success(check_no_legacy_sql_data(self.hs))

    def test_pending_backfill_on_a_new_database_is_allowed(self) -> None:
        """Every new database starts with the backfill queued."""
        self._queue_backfill()
        self.get_success(check_no_legacy_sql_data(self.hs))

    def test_pending_backfill_is_allowed_if_mtxdb_has_every_root(self) -> None:
        self._create_room()
        self._queue_backfill()
        with patch(
            "synapse.storage.databases.main.embedded_legacy_sql._ROOT_CHECK_BATCH_SIZE",
            2,
        ):
            self.get_success(check_no_legacy_sql_data(self.hs))

    def test_worker_may_start_while_backfill_is_pending(self) -> None:
        self._create_room()
        self._queue_backfill()
        with patch.object(self.state, "_embedded_db_is_writer", False):
            self.get_success(check_no_legacy_sql_data(self.hs))

    def test_root_is_looked_up_again_with_an_up_to_date_view(self) -> None:
        """A worker whose view of mtxdb is behind must not be refused."""
        self._create_room()
        self._queue_backfill()
        module = "synapse.storage.databases.main.embedded_legacy_sql"
        real = mtxdb_engine.get_state_hamt_roots_bulk
        refreshed: list[int] = []

        def roots(groups: list[int]) -> list[tuple[bytes, bytes, str] | None]:
            return real(groups) if refreshed else [None] * len(groups)

        engine = Mock(get_state_hamt_roots_bulk=roots)
        with (
            patch(f"{module}.get_embedded_engine", return_value=engine),
            patch(
                f"{module}.refresh_state_hamt_collections_for_groups",
                side_effect=refreshed.extend,
            ),
        ):
            self.get_success(check_no_legacy_sql_data(self.hs))
        self.assertTrue(refreshed)

    def test_pending_backfill_is_refused_if_a_root_is_missing(self) -> None:
        room_id = self._create_room()
        self.get_success(
            self.state.db_pool.simple_insert(
                "state_groups", {"id": 999999, "room_id": room_id, "event_id": "$old"}
            )
        )
        mtxdb_engine.set_event_state_groups([("$old", 999999)])
        self._queue_backfill()
        self._assert_refused("999999")
        # Workers refuse too.
        with patch.object(self.state, "_embedded_db_is_writer", False):
            self._assert_refused("999999")

    def test_pending_backfill_allows_an_unreferenced_rootless_group(self) -> None:
        room_id = self._create_room()
        self.get_success(
            self.state.db_pool.simple_insert(
                "state_groups", {"id": 999999, "room_id": room_id, "event_id": "$old"}
            )
        )
        self._queue_backfill()
        self.get_success(check_no_legacy_sql_data(self.hs))

        # The backfill must not record the group's state as empty.
        self.state.db_pool.updates._all_done = False
        while not self.get_success(
            self.state.db_pool.updates.has_completed_background_updates()
        ):
            self.get_success(
                self.state.db_pool.updates.do_next_background_update(False)
            )
        self.assertEqual(mtxdb_engine.get_state_hamt_roots_bulk([999999]), [None])

    def test_server_may_start_after_a_purge(self) -> None:
        """Deleting a state group which others build on must not write their
        state back to SQL."""
        room_id = self._create_room()
        event_ids = [
            self.helper.send_state(room_id, "m.test", {"i": i}, tok=self.token)[
                "event_id"
            ]
            for i in range(2)
        ]
        groups = self.get_success(self.main._get_state_group_for_events(event_ids))
        old, new = (groups[event_id] for event_id in event_ids)
        self.assertEqual(
            self.get_success(self.state.get_previous_state_groups([new])), {new: old}
        )
        before = self.get_success(self.state._get_state_for_groups([new]))[new]
        self.assertTrue(before)

        token = self.get_success(
            self.main.get_topological_token_for_event(event_ids[1])
        )
        self.get_success(
            self.hs.get_storage_controllers().purge_events.purge_history(
                room_id, self.get_success(token.to_string(self.main)), True
            )
        )
        deletion_delay_ms = (
            self.hs.get_datastores().state_deletion.DELAY_BEFORE_DELETION_MS
        )
        self.reactor.advance(1 + deletion_delay_ms / 1000)

        # The old group is gone, and the new one no longer builds on it.
        remaining = self.get_success(
            self.state.db_pool.simple_select_onecol(
                "state_groups", {"room_id": room_id}, "id"
            )
        )
        self.assertNotIn(old, remaining)
        self.assertIn(new, remaining)
        self.assertEqual(
            self.get_success(self.state.get_previous_state_groups([new])), {}
        )
        self.state._state_group_cache.invalidate_all()
        self.state._state_group_members_cache.invalidate_all()
        after = self.get_success(self.state._get_state_for_groups([new]))[new]
        self.assertEqual(after, before)
        self.get_success(check_no_legacy_sql_data(self.hs))
