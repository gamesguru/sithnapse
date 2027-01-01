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

"""Unit tests for `embedded_event_auth_chains.py`'s closure-walk logic,
against a fake in-memory mtxdb engine -- these exercise the module's own
logic (walk correctness, gap handling, cache-generation invalidation)
independent of the real Rust engine or a running homeserver.
"""

import random
from types import ModuleType
from unittest import TestCase
from unittest.mock import patch

from pyroaring import BitMap

from synapse.storage.databases.main.embedded_event_auth_chains import (
    ClosureCache,
    IncompleteAuthGraph,
    _closure_bytes,
    _room_generation,
    bump_room_generation,
    get_forward_reachable_short_ids,
    replacing_short_ids,
)

ROOM_ID = "!room:example.org"


class FakeEngine(ModuleType):
    """A tiny in-memory stand-in for `synapse_rust.mtxdb_engine`, scoped to
    the CSR auth-row primitives this module calls. Subclasses `ModuleType` so
    it can stand in where `get_embedded_engine` promises a module.
    """

    def __init__(self, name: str = "fake_mtxdb_engine") -> None:
        super().__init__(name)
        self._counters: dict[str, int] = {}
        self._forward: dict[tuple[str, str], int] = {}
        self._reverse: dict[tuple[str, int], str] = {}
        self._auth: dict[tuple[str, int], list[int]] = {}
        self.closures: dict[tuple[str, str], bytes] = {}
        self.edge_reads: set[int] = set()

    def _short_id(self, room_id: str, event_id: str) -> int:
        key = (room_id, event_id)
        if key in self._forward:
            return self._forward[key]
        next_id = self._counters.get(room_id, 0) + 1
        self._counters[room_id] = next_id
        self._forward[key] = next_id
        self._reverse[(room_id, next_id)] = event_id
        return next_id

    def adjacency_put(
        self,
        rows: list[tuple[str, str, list[str] | None, list[str]]],
        durable: bool = True,
    ) -> None:
        for room_id, event_id, _prev, auth_ids in rows:
            owner = self._short_id(room_id, event_id)
            targets = [self._short_id(room_id, auth_id) for auth_id in auth_ids]
            previous = self._auth.get((room_id, owner))
            if previous is not None and previous != targets:
                raise ValueError("event auth edges differ from recorded")
            self._auth[(room_id, owner)] = targets

    def adjacency_short_ids(
        self, room_id: str, event_ids: list[str]
    ) -> list[int | None]:
        return [self._forward.get((room_id, event_id)) for event_id in event_ids]

    def adjacency_event_ids(
        self, room_id: str, short_ids: list[int]
    ) -> list[str | None]:
        return [self._reverse.get((room_id, short_id)) for short_id in short_ids]

    def adjacency_get_auth(
        self, room_id: str, short_ids: list[int]
    ) -> list[list[int] | None]:
        self.edge_reads.update(short_ids)
        return [self._auth.get((room_id, short_id)) for short_id in short_ids]

    def event_closures_get(
        self, room_id: str, event_ids: list[str]
    ) -> list[bytes | None]:
        return [self.closures.get((room_id, event_id)) for event_id in event_ids]

    def event_closures_put(self, room_id: str, rows: list[tuple[str, bytes]]) -> None:
        for event_id, closure in rows:
            self.closures[(room_id, event_id)] = closure

    def adjacency_scan_auth_children(self, room_id: str, event_id: str) -> list[str]:
        target = self._forward.get((room_id, event_id))
        if target is None:
            return []
        return [
            self._reverse[(room_id, owner)]
            for (room, owner), auth_ids in self._auth.items()
            if room == room_id and target in auth_ids
        ]

    def adjacency_purge_room(self, room_id: str) -> None:
        self._forward = {k: v for k, v in self._forward.items() if k[0] != room_id}
        self._reverse = {k: v for k, v in self._reverse.items() if k[0] != room_id}
        self._auth = {k: v for k, v in self._auth.items() if k[0] != room_id}
        self.closures = {k: v for k, v in self.closures.items() if k[0] != room_id}
        self._counters.pop(room_id, None)


class ClosureWalkTests(TestCase):
    def setUp(self) -> None:
        self.engine = FakeEngine()
        import synapse.storage.databases.embedded_engine as embedded_engine_module

        self._real_get_embedded_engine = embedded_engine_module.get_embedded_engine
        embedded_engine_module.get_embedded_engine = lambda engine_name: self.engine
        self.cache = ClosureCache()

    def tearDown(self) -> None:
        import synapse.storage.databases.embedded_engine as embedded_engine_module

        embedded_engine_module.get_embedded_engine = self._real_get_embedded_engine

    def _embed_graph(self, graph: dict[str, list[str]]) -> dict[str, int]:
        self.engine.adjacency_put(
            [(ROOM_ID, event_id, None, parents) for event_id, parents in graph.items()]
        )
        return {
            event_id: self.engine._short_id(ROOM_ID, event_id) for event_id in graph
        }

    def test_diamond_shaped_graph_and_leaf_with_zero_auth_events(self) -> None:
        # create -> (nothing)
        # a -> create
        # b -> create
        # c -> a, b   (diamond: c's closure should include create only once)
        ids = self._embed_graph(
            {
                "$create": [],
                "$a": ["$create"],
                "$b": ["$create"],
                "$c": ["$a", "$b"],
            }
        )
        create_id, a_id, b_id, c_id = (ids[k] for k in ("$create", "$a", "$b", "$c"))

        closure = self.cache.get_closure(None, ROOM_ID, c_id)
        self.assertEqual(set(closure), {a_id, b_id, create_id})
        # Ancestors only -- c itself is not included.
        self.assertNotIn(c_id, closure)

        # The leaf's own closure is empty (zero auth events), not an error.
        leaf_closure = self.cache.get_closure(None, ROOM_ID, create_id)
        self.assertEqual(len(leaf_closure), 0)

    def test_missing_edge_raises_and_is_not_cached(self) -> None:
        self.engine.adjacency_put([(ROOM_ID, "$a", None, ["$missing"])])
        a_id = self.engine._short_id(ROOM_ID, "$a")

        with self.assertRaises(IncompleteAuthGraph) as raised:
            self.cache.get_closure(None, ROOM_ID, a_id)

        self.assertEqual(raised.exception.args, ("$missing",))

        # An incomplete walk must not be cached: retrying must raise again,
        # not silently return a partial closure.
        with self.assertRaises(IncompleteAuthGraph):
            self.cache.get_closure(None, ROOM_ID, a_id)

    def test_unrecorded_root_can_be_reported_instead_of_raised(self) -> None:
        a_id = self._embed_graph({"$a": ["$missing"]})["$a"]
        missing_id = self.engine._short_id(ROOM_ID, "$missing")

        unrecorded: set[int] = set()
        closures = self.cache.get_closures_batch(
            None, ROOM_ID, [missing_id], unrecorded
        )
        self.assertEqual((closures, unrecorded), ({}, {missing_id}))

        # A gap further up the chain is always an error.
        with self.assertRaises(IncompleteAuthGraph):
            self.cache.get_closures_batch(None, ROOM_ID, [a_id], unrecorded)

    def test_deep_uncached_chain_does_not_recurse(self) -> None:
        chain_length = 1_500
        graph = {
            f"$event{i}": ([f"$event{i - 1}"] if i else []) for i in range(chain_length)
        }
        ids = self._embed_graph(graph)

        closure = self.cache.get_closure(
            None, ROOM_ID, ids[f"$event{chain_length - 1}"]
        )

        self.assertEqual(len(closure), chain_length - 1)
        self.assertNotIn(ids[f"$event{chain_length - 1}"], closure)

    def test_cycle_uses_incomplete_auth_graph_failure_path(self) -> None:
        ids = self._embed_graph({"$a": ["$b"], "$b": ["$a"]})

        with self.assertRaises(IncompleteAuthGraph):
            self.cache.get_closure(None, ROOM_ID, ids["$a"])

    def test_cache_generation_invalidation_on_purge(self) -> None:
        ids = self._embed_graph({"$create": [], "$a": ["$create"]})
        create_id, a_id = ids["$create"], ids["$a"]

        first = self.cache.get_closure(None, ROOM_ID, a_id)
        self.assertEqual(set(first), {create_id})

        # Purge the room: bump generation first (as purge_events.py must),
        # then delete the underlying edges.
        bump_room_generation(ROOM_ID)
        self.engine.adjacency_purge_room(ROOM_ID)

        # Re-allocate short ids in the "new" room generation. An unused
        # placeholder alloc first shifts every subsequent id so
        # `create2_id` is guaranteed *not* to numerically equal
        # `create_id` -- otherwise a stale-cache bug could coincidentally
        # produce the right-looking set after the counter resets.
        self.engine._short_id(ROOM_ID, "$placeholder")
        # Allocate `$a` first so it reuses its pre-purge short id; the stale
        # cache entry for (old_generation, a_id) would be hit if the
        # generation were not part of the key.
        ids2 = self._embed_graph({"$a": ["$create2"], "$create2": []})
        create2_id, a2_id = ids2["$create2"], ids2["$a"]
        self.assertEqual(a2_id, a_id)
        self.assertNotEqual(create2_id, create_id)

        second = self.cache.get_closure(None, ROOM_ID, a2_id)
        # The post-purge lookup must recompute against the new graph, not
        # serve the pre-purge cached bitmap for (old_generation, a_id).
        self.assertEqual(set(second), {create2_id})
        self.assertNotEqual(set(second), set(first))

    def test_eviction_during_batch_does_not_look_like_a_gap(self) -> None:
        ids = self._embed_graph(
            {"$create": [], "$a": ["$create"], "$b": ["$a"], "$c": ["$a"]}
        )
        create_id, a_id, b_id, c_id = (ids[k] for k in ("$create", "$a", "$b", "$c"))
        # Cache only `$a`'s closure, then shrink the byte budget so that
        # computing `$b` evicts it before `$c` is walked.
        self.cache.get_closure(None, ROOM_ID, a_id)
        self.cache._max_bytes = 420

        results = self.cache.get_closures_batch(None, ROOM_ID, [b_id, c_id])
        self.assertEqual(set(results[b_id]), {a_id, create_id})
        self.assertEqual(set(results[c_id]), {a_id, create_id})

    def test_the_writer_stores_what_it_walked_and_reads_it_back(self) -> None:
        graph = {"$create": [], "$a": ["$create"], "$b": ["$a"], "$c": ["$b"]}
        ids = self._embed_graph(graph)
        expected = BitMap([ids["$create"], ids["$a"]])

        # A worker computes the closure but stores nothing.
        self.assertEqual(self.cache.get_closure(None, ROOM_ID, ids["$b"]), expected)
        self.assertEqual(self.engine.closures, {})

        writer = ClosureCache(writable=True)
        self.assertEqual(writer.get_closure(None, ROOM_ID, ids["$b"]), expected)
        self.assertEqual(list(self.engine.closures), [(ROOM_ID, "$b")])

        # The stored closure ends the walk: nothing below `$b` is read.
        self.engine.edge_reads.clear()
        self.assertEqual(
            ClosureCache().get_closure(None, ROOM_ID, ids["$c"]),
            expected | BitMap([ids["$b"]]),
        )
        self.assertEqual(self.engine.edge_reads, {ids["$c"]})

    def test_a_large_batch_reads_stored_closures_only_for_shared_ancestors(
        self,
    ) -> None:
        members = [f"$member{i}" for i in range(20)]
        ids = self._embed_graph(
            {"$create": [], "$power": ["$create"], **{m: ["$power"] for m in members}}
        )
        writer = ClosureCache(writable=True)
        writer.get_closure(None, ROOM_ID, ids["$power"])
        self.engine.edge_reads.clear()

        roots = [ids[m] for m in members]
        with patch(
            "synapse.storage.databases.main.embedded_event_auth_chains"
            "._MAX_STORED_LOOKUP",
            10,
        ):
            closures = ClosureCache(writable=True).get_closures_batch(
                None, ROOM_ID, roots
            )
        expected = BitMap([ids["$create"], ids["$power"]])
        self.assertEqual(closures, dict.fromkeys(roots, expected))
        self.assertEqual(self.engine.edge_reads, set(roots))
        self.assertEqual(list(self.engine.closures), [(ROOM_ID, "$power")])

    def test_nothing_is_stored_once_short_ids_are_being_replaced(self) -> None:
        ids = self._embed_graph({"$create": [], "$a": ["$create"]})
        writer = ClosureCache(writable=True)
        with replacing_short_ids(ROOM_ID):
            writer.get_closure(None, ROOM_ID, ids["$a"])
        self.assertEqual(self.engine.closures, {})

        # One computed before the replacement started must not be stored after it.
        closure = writer.get_closure(None, ROOM_ID, ids["$create"])
        self.engine.closures.clear()
        generation = _room_generation(ROOM_ID)
        with replacing_short_ids(ROOM_ID):
            pass
        writer._store(None, ROOM_ID, generation, {ids["$create"]: closure})
        self.assertEqual(self.engine.closures, {})

    def test_a_gap_only_leaves_out_the_events_above_it(self) -> None:
        self._embed_graph(
            {"$create": [], "$a": ["$create"], "$gap": ["$lost"], "$b": ["$gap", "$a"]}
        )
        complete = self.cache.get_complete_closures(
            None, ROOM_ID, ["$gap", "$b", "$a", "$create", "$unknown"]
        )
        self.assertEqual(set(complete), {"$a", "$create"})

    def test_get_closures_batch_shares_memo_across_roots(self) -> None:
        ids = self._embed_graph(
            {
                "$create": [],
                "$a": ["$create"],
                "$b": ["$a"],
                "$c": ["$a"],
            }
        )
        create_id, a_id, b_id, c_id = (ids[k] for k in ("$create", "$a", "$b", "$c"))

        results = self.cache.get_closures_batch(None, ROOM_ID, [b_id, c_id])
        self.assertEqual(set(results[b_id]), {a_id, create_id})
        self.assertEqual(set(results[c_id]), {a_id, create_id})

    def test_cache_is_bounded_by_bytes(self) -> None:
        ids = self._embed_graph(
            {f"$event{i}": ([f"$event{i - 1}"] if i else []) for i in range(200)}
        )
        self.cache = ClosureCache(max_bytes=20_000)
        for short_id in ids.values():
            self.cache.get_closure(None, ROOM_ID, short_id)
            self.assertLessEqual(self.cache._bytes, 20_000)
        self.assertGreater(len(self.cache._cache), 1)
        self.assertLess(len(self.cache._cache), 200)

        # The recorded size is the size of what is held.
        self.assertEqual(
            self.cache._bytes, sum(map(_closure_bytes, self.cache._cache.values()))
        )

        # The latest closure is still held, so asking again reads nothing.
        with patch.object(
            self.engine, "adjacency_get_auth", side_effect=AssertionError
        ):
            self.cache.get_closure(None, ROOM_ID, ids["$event199"])


class ForwardReachabilityTests(TestCase):
    """Tests for the V2.1 mtxdb-only forward BFS."""

    def setUp(self) -> None:
        self.engine = FakeEngine()
        import synapse.storage.databases.embedded_engine as embedded_engine_module

        self._real_get_embedded_engine = embedded_engine_module.get_embedded_engine
        embedded_engine_module.get_embedded_engine = lambda engine_name: self.engine

    def tearDown(self) -> None:
        import synapse.storage.databases.embedded_engine as embedded_engine_module

        embedded_engine_module.get_embedded_engine = self._real_get_embedded_engine

    def _short_id(self, event_id: str) -> int:
        return self.engine._short_id(ROOM_ID, event_id)

    def _embed_graph(self, graph: dict[str, list[str]]) -> dict[str, int]:
        self.engine.adjacency_put(
            [(ROOM_ID, event_id, None, parents) for event_id, parents in graph.items()]
        )
        return {
            event_id: self.engine._short_id(ROOM_ID, event_id) for event_id in graph
        }

    def _forward(
        self, start_short_ids: list[int], candidates: set[int] | None = None
    ) -> BitMap:
        if candidates is None:
            candidates = set(range(1, self.engine._counters.get(ROOM_ID, 0) + 1))
        return get_forward_reachable_short_ids(
            None, ROOM_ID, start_short_ids, BitMap(candidates)
        )

    def test_linear_chain_forward_reachable(self) -> None:
        # create <- a <- b <- c  (each arrow: "auths")
        graph = {
            "$create": [],
            "$a": ["$create"],
            "$b": ["$a"],
            "$c": ["$b"],
        }
        ids = self._embed_graph(graph)
        create_id, a_id, b_id, c_id = (ids[k] for k in graph)

        reachable = self._forward([create_id])
        # Seed-inclusive (see the function docstring): the starting event
        # itself is part of the forward-reachable set, matching the v2.1
        # chain-cover/rezzy forward-pass contract the conflicted-subgraph
        # intersection depends on.
        self.assertEqual(set(reachable), {create_id, a_id, b_id, c_id})

    def test_diamond_forward_reachable(self) -> None:
        graph = {
            "$create": [],
            "$a": ["$create"],
            "$b": ["$create"],
            "$c": ["$a", "$b"],
        }
        ids = self._embed_graph(graph)
        create_id, a_id, b_id, c_id = (ids[k] for k in graph)

        reachable = self._forward([create_id])
        self.assertEqual(set(reachable), {create_id, a_id, b_id, c_id})

    def test_leaf_has_no_forward_reachable_events(self) -> None:
        graph = {"$create": [], "$a": ["$create"]}
        a_id = self._embed_graph(graph)["$a"]

        reachable = self._forward([a_id])
        self.assertEqual(set(reachable), {a_id})

    def test_candidate_prune_bounds_walk_to_intersectable_universe(self) -> None:
        """Children outside `candidate_short_ids` are dead weight (they
        cannot intersect a backwards-reachable set the caller computed
        first) and must be neither returned nor expanded -- bounding the
        walk by |candidate| rather than the whole room.
        """
        # create has children a and x; x has its own subtree (y) that must
        # not be reached when x is excluded from the candidate set.
        graph = {
            "$create": [],
            "$a": ["$create"],
            "$x": ["$create"],
            "$y": ["$x"],
        }
        ids = self._embed_graph(graph)
        create_id, a_id, x_id, y_id = (ids[k] for k in graph)

        candidate = {create_id, a_id}
        reachable = self._forward([create_id], candidate)
        self.assertEqual(set(reachable), {create_id, a_id})
        self.assertNotIn(x_id, reachable)
        self.assertNotIn(y_id, reachable)

    def test_candidate_prune_keeps_seeds_even_outside_candidate(self) -> None:
        """The starting events are always returned, regardless of candidate
        membership -- the conflict roots the subgraph intersection circles
        around must never vanish from the forwards side.
        """
        graph = {"$create": [], "$a": ["$create"]}
        ids = self._embed_graph(graph)
        a_id, create_id = ids["$a"], ids["$create"]

        reachable = self._forward([a_id], {create_id})
        self.assertEqual(set(reachable), {a_id})

    def test_late_child_write_updates_embedded_children(self) -> None:
        """A child persisted (and short-id allocated) *after* the parent
        was already touched must still show up in the forward walk. The
        child's normal embed write appends its inbound edge in mtxdb.
        """
        graph = {"$create": [], "$a": ["$create"]}
        ids = self._embed_graph(graph)
        create_id, a_id = ids["$create"], ids["$a"]

        # First walk: only $a is a child of $create.
        first = self._forward([create_id], set(ids.values()))
        self.assertEqual(set(first), {create_id, a_id})

        # A new event "$b" is persisted, also authed by $create.
        self.engine.adjacency_put([(ROOM_ID, "$b", None, ["$create"])])
        b_id = self._short_id("$b")

        second = self._forward([create_id], {create_id, a_id, b_id})
        self.assertEqual(set(second), {create_id, a_id, b_id})

    def test_candidate_walk_uses_only_mtxdb_edges(self) -> None:
        graph = {
            "$create": [],
            "$a": ["$create"],
            "$b": ["$a"],
            "$c": ["$b"],
            "$d": ["$c"],
        }
        ids = self._embed_graph(graph)
        candidate = set(ids.values())

        reachable = self._forward([ids["$create"]], candidate)
        self.assertEqual(set(reachable), candidate)

    def test_conflicted_subgraph_matches_its_definition(self) -> None:
        """On random graphs: the events that are both an ancestor of (or equal to)
        one conflicted event and a descendant of (or equal to) another."""
        rng = random.Random(1)
        cache = ClosureCache()
        for _ in range(100):
            size = rng.randint(2, 40)
            graph = {
                f"${i}": [
                    f"${p}" for p in rng.sample(range(i), min(i, rng.randint(1, 4)))
                ]
                for i in range(size)
            }
            self.engine.adjacency_purge_room(ROOM_ID)
            bump_room_generation(ROOM_ID)
            ids = self._embed_graph(graph)

            ancestors: dict[int, set[int]] = {}
            for event_id, parents in graph.items():
                chain = {ids[event_id]}
                for parent in parents:
                    chain |= ancestors[ids[parent]]
                ancestors[ids[event_id]] = chain

            conflicted = rng.sample(sorted(ids.values()), rng.randint(1, min(5, size)))
            backwards = BitMap(conflicted).union(
                *cache.get_closures_batch(None, ROOM_ID, conflicted).values()
            )
            subgraph = backwards & get_forward_reachable_short_ids(
                None, ROOM_ID, conflicted, backwards
            )
            self.assertEqual(
                set(subgraph),
                {
                    event
                    for event, chain in ancestors.items()
                    if any(event in ancestors[c] for c in conflicted)
                    and not chain.isdisjoint(conflicted)
                },
            )
