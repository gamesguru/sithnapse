#
# This file is licensed under the Affero General Public License (AGPL) version 3.
#

"""Tests for recomputing the state of stored events, without a server."""

import importlib.util
import io
import random
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast
from unittest import skipUnless

from synapse._scripts.event_states import (
    BLOCK,
    EventRow,
    Room,
    States,
    Stored,
    load_rooms,
    run,
)
from synapse.api.room_versions import RoomVersions

from tests import unittest

SCRIPT = Path(__file__).resolve().parents[2] / "scripts-dev/gg/dry_run_state_repair.py"


class AncestorsTestCase(unittest.TestCase):
    def _room(self, count: int) -> Room:
        """A room with branches, merges and gaps, read in no particular order."""
        rng = random.Random(0)
        room = Room("!room:test", RoomVersions.V10, States())
        ids: list[str] = []
        stored = {}
        for number in range(count):
            parents = ids[-1:]
            if number and number % 3 == 0:
                parents = sorted({rng.choice(ids[-40:]) for _ in range(3)})
            if number % 500 == 499:
                parents.append(f"$missing{number}")
            auth = sorted({rng.choice(ids[-200:]) for _ in range(2)}) if ids else []
            event = SimpleNamespace(
                type="m.room.message" if ids else "m.room.create",
                auth_event_ids=lambda auth=auth: auth,
            )
            ids.append(f"${number}")
            stored[ids[-1]] = Stored(
                event=cast(Any, event),
                number=number,
                outlier=False,
                rejected=False,
                live=True,
                received=0,
                parents=parents,
            )
        rng.shuffle(ids)
        room.stored = {event_id: stored[event_id] for event_id in ids}
        room.prepare()
        return room

    def test_ancestors_and_auth_chains(self) -> None:
        # So that there are several blocks, and one which is not full.
        room = self._room(2 * BLOCK + 100)
        rng = random.Random(1)

        def walk(event_id: str, auth: bool) -> set[str]:
            found: set[str] = set()
            todo = [event_id]
            while todo:
                stored = room.stored[todo.pop()]
                for other in stored.event.auth_event_ids() if auth else stored.parents:
                    if other in room.stored and other not in found:
                        found.add(other)
                        todo.append(other)
            return found

        sample = rng.sample(sorted(room.stored), 20)
        for event_id in sample:
            self.assertEqual(
                {other for other in room.stored if room.descends(event_id, other)},
                walk(event_id, auth=False),
            )
        self.assertFalse(room.descends("$unknown", sample[0]))
        self.assertFalse(room.descends(sample[0], "$unknown"))

        chains = {e: walk(e, auth=True) | {e} for e in sample}
        sets = [set(sample[:3]), set(sample[3:5]), set(sample[5:9])]
        full = [{e for event_id in ids for e in chains[event_id]} for ids in sets]
        conflicted = set(sample[9:12])
        difference = run(
            room.get_auth_chain_difference("", sets, conflicted, set(sample[12:14]))
        )
        self.assertEqual(
            difference.auth_difference,
            (full[0] | full[1] | full[2]) - (full[0] & full[1] & full[2]),
        )
        self.assertEqual(
            difference.conflicted_subgraph,
            {
                event_id
                for event_id in set().union(*(chains[e] for e in sample[9:14]))
                if not conflicted.isdisjoint(walk(event_id, auth=True) | {event_id})
            },
        )

    def test_histories_share_memory(self) -> None:
        room = self._room(4 * BLOCK)
        for histories in (room.ancestors, room._auth):
            blocks = {id(block) for bits in histories.values() for block in bits}
            # About one new block for each event, not one for each earlier `BLOCK` too.
            self.assertLess(len(blocks), 1.5 * len(room.stored))


class LoadTestCase(unittest.HomeserverTestCase):
    # The server opens the store.

    def test_unknown_room_versions_are_counted(self) -> None:
        rows = [
            EventRow(f"${n}", f"!{n}:test", version, n, 0, False, None)
            for n, version in enumerate((None, None, "org.example.unknown"))
        ]
        self.assertEqual(
            load_rooms(rows), ([], {"unknown": 2, "org.example.unknown": 1})
        )

    @skipUnless(SCRIPT.exists(), "scripts-dev/gg is absent")
    def test_report_escapes_text_from_events(self) -> None:
        spec = importlib.util.spec_from_file_location("dry_run_state_repair", SCRIPT)
        assert spec is not None and spec.loader is not None
        tool = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(tool)
        out = io.StringIO()
        tool._write_row(out, "$event", "a\tb\nc\rd\\n", 3)
        self.assertEqual(out.getvalue(), "$event\ta\\tb\\nc\\rd\\\\n\t3\n")
