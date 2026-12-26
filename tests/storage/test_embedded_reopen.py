#
# This file is licensed under the Affero General Public License (AGPL) version 3.
#
# Copyright (C) 2026 Element Creations Ltd
#
# This program is free software: you can redistribute it and/or modify
# it under the terms of the GNU Affero General Public License as
# published by the Free Software Foundation, either version 3 of the
# License, or (at your option) any later version.
#
# See the GNU Affero General Public License for more details:
# <https://www.gnu.org/licenses/agpl-3.0.html>.
#

import shutil
import tempfile

from synapse.synapse_rust import mtxdb_engine

from tests import unittest


class EmbeddedReopenTestCase(unittest.TestCase):
    """`close_client` must release *all* per-root state, including caches that
    live outside the pool handles.

    The room index keeps shard file handles and a state-group -> prefix cache
    in process-global statics keyed only by shard. If those survive a close,
    reopening a different root silently appends to (or answers from) the first
    root's index files. Reusing the same key in both roots makes that visible.
    """

    def setUp(self) -> None:
        mtxdb_engine.close_client()

    def tearDown(self) -> None:
        mtxdb_engine.close_client()

    def test_close_and_reopen_does_not_share_state(self) -> None:
        root_a = tempfile.mkdtemp(prefix="test-mtxdb-reopen-a-")
        root_b = tempfile.mkdtemp(prefix="test-mtxdb-reopen-b-")
        self.addCleanup(shutil.rmtree, root_a, ignore_errors=True)
        self.addCleanup(shutil.rmtree, root_b, ignore_errors=True)

        group = 987_654_321
        prefix_a = b"ROOMAAAA"
        prefix_b = b"ROOMBBBB"
        key = b"reopen-test"

        mtxdb_engine.open_client(root_a)
        mtxdb_engine.batch_put([(key, b"a")])
        mtxdb_engine.put_room_index([(group, prefix_a)])
        self.assertEqual(mtxdb_engine.get_room_index([group]), [prefix_a])
        mtxdb_engine.close_client()

        # Same key, same state-group id, different root: neither the store
        # nor the room-index caches may leak the first root's values.
        mtxdb_engine.open_client(root_b)
        self.assertEqual(mtxdb_engine.batch_get([key]), [])
        self.assertEqual(mtxdb_engine.get_room_index([group]), [None])
        mtxdb_engine.batch_put([(key, b"b")])
        mtxdb_engine.put_room_index([(group, prefix_b)])
        mtxdb_engine.close_client()

        # Reopening the first root must still read its own write, not the
        # second root's later one.
        mtxdb_engine.open_client(root_a)
        self.assertEqual(mtxdb_engine.batch_get([key]), [(key, b"a")])
        self.assertEqual(mtxdb_engine.get_room_index([group]), [prefix_a])
