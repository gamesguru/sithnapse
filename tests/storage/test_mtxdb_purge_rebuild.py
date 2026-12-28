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

"""Purged room data must stay purged when the room is written again and the
mtxdb indexes are rebuilt from the packfiles.

The engine is driven from subprocesses: mtxdb's binding owns process-global pools.
"""

import json
import os
import subprocess
import sys
import tempfile
from pathlib import Path
from typing import Any

from tests import unittest

_WRITE = """
import sys
from synapse.synapse_rust import mtxdb_engine as m

room = "!purged:test"
m.open_client(sys.argv[1])
m.event_json_put([(room, "$old", b"old body")])
m.adjacency_put([(room, "$old", ["$older"], ["$create"])])
m.sync()
m.event_json_purge_room(room)
m.adjacency_purge_room(room)
# Writing the room again clears the deletion markers.
m.event_json_put([(room, "$new", b"new body")])
m.adjacency_put([(room, "$new", [], ["$create"])])
m.sync()
m.close_client()
"""

_READ = """
import json, sys
from synapse.synapse_rust import mtxdb_engine as m

room = "!purged:test"
m.open_client(sys.argv[1])
bodies = dict(m.event_json_get(["$old", "$new"]))
old_edges, new_edges = (
    None if short_id is None else m.adjacency_get_auth(room, [short_id])[0]
    for short_id in m.adjacency_short_ids(room, ["$old", "$new"])
)
m.close_client()
print(json.dumps({
    "old_body": None if bodies.get("$old") is None else bodies["$old"].decode(),
    "new_body": None if bodies.get("$new") is None else bodies["$new"].decode(),
    "old_edges": old_edges is not None,
    "new_edges": new_edges is not None,
}))
"""


class MtxdbPurgeRebuildTestCase(unittest.TestCase):
    def _engine(self, script: str, store: str) -> str:
        result = subprocess.run(
            [sys.executable, "-c", script, store],
            capture_output=True,
            text=True,
            env=dict(os.environ, SYNAPSE_MTXDB_WAL="1"),
            timeout=120,
        )
        self.assertEqual(result.returncode, 0, result.stderr[-1000:])
        return result.stdout

    def _rebuild_after_purge(self) -> dict[str, Any]:
        with tempfile.TemporaryDirectory(prefix="test-mtxdb-purge-rebuild-") as store:
            self._engine(_WRITE, store)

            # Without the saved indexes, reopening has to scan the packfiles,
            # which still hold the purged records.
            derived = [
                path
                for pattern in ("index.checkpoint", "index.delta*", "shard_coll*")
                for path in Path(store).rglob(pattern)
            ]
            self.assertTrue(derived, "found no saved indexes to remove")
            for path in derived:
                path.unlink()

            out: dict[str, Any] = json.loads(
                self._engine(_READ, store).strip().splitlines()[-1]
            )
            return out

    def test_purged_records_stay_gone_after_rebuild(self) -> None:
        self.assertEqual(
            self._rebuild_after_purge(),
            {
                "old_body": None,
                "new_body": "new body",
                "old_edges": False,
                "new_edges": True,
            },
        )

    def test_rebuild_refuses_a_missing_collection_lifecycle(self) -> None:
        """The lifecycle file is required; losing it must not resurrect old data."""
        with tempfile.TemporaryDirectory(prefix="test-mtxdb-purge-rebuild-") as store:
            self._engine(_WRITE, store)
            derived = [
                path
                for pattern in ("index.checkpoint", "index.delta*", "shard_coll*")
                for path in Path(store).rglob(pattern)
            ]
            for path in derived:
                path.unlink()
            lifecycles = list(Path(store).rglob("collection.lifecycle"))
            self.assertTrue(lifecycles, "the purge recorded no lifecycle file")
            for path in lifecycles:
                path.unlink()
            result = subprocess.run(
                [sys.executable, "-c", _READ, store],
                capture_output=True,
                text=True,
                env=dict(os.environ),
                timeout=120,
            )
            self.assertNotEqual(result.returncode, 0)
            self.assertIn("collection.lifecycle", result.stderr)
            self.assertIn("missing", result.stderr)
