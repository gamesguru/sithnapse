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

"""Auth chains, derived from the direct auth edges in mtxdb's CSR store.

Each event's direct `auth_events` are stored once, in its room's CSR adjacency
(see `embedded_event_edges`), as room-scoped `u32` short ids. Everything
transitive is computed here:

  * `ClosureCache` turns direct edges into an event's *closure*: the short ids of
    all its auth ancestors, not including itself, as a `pyroaring.BitMap`. It
    keeps them in RAM, in an LRU bounded by bytes.
  * A state event's closure is also stored in its event record, beside the JSON.
    It is written when the event is persisted. If an auth ancestor was missing
    then, a later lookup on the events writer fills it in. Only complete closures
    are cached or stored.
  * `get_forward_reachable_short_ids` answers the opposite question, for state
    resolution v2.1, by inverting the direct edges of a bounded set of events.

An event with no auth events has an empty edge row. An event with *no* row was
never recorded, and a walk that reaches one raises `IncompleteAuthGraph` instead
of returning a partial answer.

`room_generation` is part of the cache key and lives only in this process.
Dropping a room's edges drops its short ids, which may then be handed out again
for other events, so it must happen inside `replacing_short_ids`. The engine
removes the room's stored closures before it drops the ids.
"""

from __future__ import annotations

import logging
import threading
from array import array
from collections import OrderedDict
from contextlib import contextmanager
from typing import TYPE_CHECKING, Any, Collection, Iterable, Iterator, cast

from pyroaring import BitMap

if TYPE_CHECKING:
    from synapse.synapse_rust.mtxdb_engine import MtxdbTransaction

logger = logging.getLogger(__name__)


class IncompleteAuthGraph(Exception):
    """Raised internally when a closure walk finds an incomplete auth graph.

    This includes a missing auth-edge record (not an ordinary cache miss) or
    a cycle, which cannot occur in a valid event auth graph. In mtxdb mode
    this indicates corrupted or incompletely migrated data and must surface
    as an error; it must never trigger a SQL fallback. Never caught by a bare
    `except` anywhere in this module; a storage/(de)serialization bug must
    propagate instead of being mistaken for this.
    """


class AuthChainBackendMismatchError(Exception):
    """The configured auth-edge backend does not hold the migrated graph."""


def configured_backend(hs: object) -> str:
    """mtxdb is authoritative whenever its engine is configured."""
    return "mtxdb" if hs.config.database.embedded_db_engine else "sql"  # type: ignore[attr-defined]


async def check_backend(hs: object) -> None:
    """Refuse startup when the auth-edge data has not been migrated to the
    configured authoritative backend.

    An empty database can adopt either backend because it has no event graph
    to migrate. Once events exist, switching is an explicit offline operation.
    """
    store = hs.get_datastores().main  # type: ignore[attr-defined]
    configured = configured_backend(hs)

    def _txn(txn: Any) -> str:
        txn.execute("SELECT backend FROM auth_chain_backend WHERE lock = 'X'")
        row = txn.fetchone()
        stored = row[0] if row else "sql"
        if stored != configured:
            txn.execute("SELECT 1 FROM events LIMIT 1")
            if txn.fetchone() is None:
                txn.execute("DELETE FROM auth_chain_backend")
                txn.execute(
                    "INSERT INTO auth_chain_backend (lock, backend) VALUES ('X', ?)",
                    (configured,),
                )
                return configured
        return str(stored)

    stored = await store.db_pool.runInteraction("check_auth_chain_backend", _txn)
    if stored != configured:
        raise AuthChainBackendMismatchError(
            f"Auth edges are stored in {stored!r} but this server is configured "
            f"for {configured!r}. Refusing to start: stop Synapse and run "
            f"`synapse_auth_edges_migrate --to {configured}` with this config, "
            "or restore the previous embedded_db configuration."
        )


async def migrate_auth_chain_edges(
    hs: object, *, batch_size: int = 1000
) -> dict[str, int]:
    """Offline SQL -> mtxdb import. Stop every Synapse process first.

    Only auth edges are written, so this can run before or after the `prev`
    edges are rebuilt. Recording the same edges twice changes nothing, so an
    interrupted run can be repeated. The backend marker is changed only after
    every edge has been read back and compared with SQL.
    """
    if batch_size < 1:
        raise ValueError("batch_size must be positive")
    if not hs.config.database.embedded_db_engine:  # type: ignore[attr-defined]
        raise ValueError("configure embedded_db.engine for the mtxdb destination")

    store = hs.get_datastores().main  # type: ignore[attr-defined]
    engine_name = hs.config.database.embedded_db_engine  # type: ignore[attr-defined]

    def _read_marker(txn: Any) -> str:
        txn.execute("SELECT backend FROM auth_chain_backend WHERE lock = 'X'")
        row = txn.fetchone()
        return str(row[0]) if row else "sql"

    current_backend = await store.db_pool.runInteraction(
        "auth_chain_migrate_read_marker", _read_marker
    )
    if current_backend == "mtxdb":
        return {"already_migrated": 1, "rooms": 0, "state_events": 0, "auth_edges": 0}
    if current_backend != "sql":
        raise RuntimeError(
            f"Unrecognized auth-chain backend marker: {current_backend!r}"
        )

    def _rejected_metadata_pending(txn: Any) -> bool:
        txn.execute(
            "SELECT 1 FROM background_updates "
            "WHERE update_name = 'rejected_events_metadata'"
        )
        return txn.fetchone() is not None

    if await store.db_pool.runInteraction(
        "auth_chain_migrate_check_bg_updates", _rejected_metadata_pending
    ):
        raise RuntimeError(
            "The rejected_events_metadata background update is still queued, so "
            "SQL event_auth lacks some rejected state events' auth edges. Let it "
            "finish (run Synapse with the SQL backend) before migrating."
        )

    def _read_rooms(txn: Any) -> list[str]:
        txn.execute("SELECT room_id FROM rooms ORDER BY room_id")
        return [room_id for (room_id,) in txn.fetchall()]

    rooms = await store.db_pool.runInteraction("auth_chain_migrate_rooms", _read_rooms)
    stats = {"rooms": 0, "state_events": 0, "auth_edges": 0}

    from synapse.storage.database import make_in_list_sql_clause
    from synapse.storage.databases.main.embedded_common import Pool, sync_now
    from synapse.storage.databases.main.embedded_event_edges import (
        put_event_edges_batch,
    )

    for room_id in rooms:
        last_event_id = ""

        while True:

            def _read_batch(txn: Any) -> tuple[list[str], dict[str, list[str]]]:
                # Union both sources: `event_auth` covers every imported edge
                # (including rejected state events, which may not be in
                # `state_events`), while `state_events` adds the durable empty
                # marker for state events whose auth_events list is empty
                # (e.g. the room create event).
                txn.execute(
                    "SELECT event_id FROM ("
                    "  SELECT event_id FROM state_events WHERE room_id = ?"
                    "  UNION"
                    "  SELECT event_id FROM event_auth WHERE room_id = ?"
                    ") AS ids WHERE event_id > ? "
                    "ORDER BY event_id LIMIT ?",
                    (room_id, room_id, last_event_id, batch_size),
                )
                event_ids = [event_id for (event_id,) in txn.fetchall()]
                if not event_ids:
                    return [], {}

                clause, args = make_in_list_sql_clause(
                    txn.database_engine, "event_id", event_ids
                )
                txn.execute(
                    "SELECT event_id, auth_id FROM event_auth WHERE room_id = ? AND "
                    + clause,
                    (room_id, *args),
                )
                auth_events: dict[str, list[str]] = {
                    event_id: [] for event_id in event_ids
                }
                for event_id, auth_id in txn.fetchall():
                    auth_events[event_id].append(auth_id)
                return event_ids, auth_events

            event_ids, auth_events = await store.db_pool.runInteraction(
                "auth_chain_migrate_batch", _read_batch
            )
            if not event_ids:
                break

            put_event_edges_batch(
                [
                    (room_id, event_id, None, auth_events[event_id])
                    for event_id in event_ids
                ]
            )
            stored = get_auth_event_ids_batch(engine_name, room_id, event_ids)
            for event_id in event_ids:
                if stored.get(event_id) != set(auth_events[event_id]):
                    raise RuntimeError(
                        f"Auth-edge verification failed for {event_id} in {room_id}"
                    )

            stats["state_events"] += len(event_ids)
            stats["auth_edges"] += sum(
                len(auth_events[event_id]) for event_id in event_ids
            )
            last_event_id = event_ids[-1]

        def _read_dangling(txn: Any) -> list[str]:
            # Every auth target must itself have an outbound record, or the
            # runtime would later report IncompleteAuthGraph for it.
            txn.execute(
                "SELECT DISTINCT ea.auth_id FROM event_auth AS ea "
                "WHERE ea.room_id = ? "
                "AND NOT EXISTS (SELECT 1 FROM state_events AS se "
                "                WHERE se.event_id = ea.auth_id "
                "                AND se.room_id = ea.room_id) "
                "AND NOT EXISTS (SELECT 1 FROM event_auth AS e2 "
                "                WHERE e2.event_id = ea.auth_id "
                "                AND e2.room_id = ea.room_id) "
                "LIMIT 5",
                (room_id,),
            )
            return [auth_id for (auth_id,) in txn.fetchall()]

        dangling = await store.db_pool.runInteraction(
            "auth_chain_migrate_dangling", _read_dangling
        )
        if dangling:
            raise RuntimeError(
                f"Room {room_id} has auth references with no outbound auth-event "
                f"record, e.g. {dangling}; refusing to migrate"
            )

        sync_now(pools=[Pool.STATE])
        stats["rooms"] += 1

    def _set_marker(txn: Any) -> None:
        txn.execute("UPDATE auth_chain_backend SET backend = 'mtxdb' WHERE lock = 'X'")
        if txn.rowcount == 0:
            txn.execute(
                "INSERT INTO auth_chain_backend (lock, backend) VALUES ('X', 'mtxdb')"
            )

    await store.db_pool.runInteraction("auth_chain_migrate_set_marker", _set_marker)
    return stats


def _engine(engine_name: str | None):  # type: ignore[no-untyped-def]
    from synapse.storage.databases.embedded_engine import get_embedded_engine

    return get_embedded_engine(engine_name)


def resolve_event_ids_to_short_ids(
    engine_name: str | None, room_id: str, event_ids: list[str]
) -> list[int | None]:
    """The room-scoped short id of each event. `None` for an event that the
    room's graph has never recorded or referenced.

    An event has a short id as soon as anything references it, so having one does
    not mean that its own edges are recorded.
    """
    if not event_ids:
        return []
    return _engine(engine_name).adjacency_short_ids(room_id, event_ids)


def resolve_short_ids_to_event_ids(
    engine_name: str | None, room_id: str, short_ids: Iterable[int]
) -> list[str | None]:
    """The event id of each room-scoped short id, `None` for an unknown one."""
    short_ids = list(short_ids)
    if not short_ids:
        return []
    return _engine(engine_name).adjacency_event_ids(room_id, short_ids)


def get_auth_edges_batch(
    engine_name: str | None, room_id: str, short_ids: Iterable[int]
) -> dict[int, list[int] | None]:
    """The direct auth events of each short id. An empty list is an event with no
    auth events; `None` means its edges were never recorded.
    """
    short_ids = list(short_ids)
    if not short_ids:
        return {}
    results = _engine(engine_name).adjacency_get_auth(room_id, short_ids)
    return dict(zip(short_ids, results))


def get_auth_event_ids_batch(
    engine_name: str | None, room_id: str, event_ids: list[str]
) -> dict[str, set[str]]:
    """The direct auth events of each event, as event ids. An event whose edges
    were never recorded is absent from the result.
    """
    short_id_of = {
        event_id: short_id
        for event_id, short_id in zip(
            event_ids, resolve_event_ids_to_short_ids(engine_name, room_id, event_ids)
        )
        if short_id is not None
    }
    edges = get_auth_edges_batch(engine_name, room_id, short_id_of.values())
    targets = sorted({target for row in edges.values() for target in row or ()})
    name_of = dict(
        zip(targets, resolve_short_ids_to_event_ids(engine_name, room_id, targets))
    )
    result: dict[str, set[str]] = {}
    for event_id, short_id in short_id_of.items():
        row = edges[short_id]
        if row is None:
            continue
        names = {name_of[target] for target in row}
        if None in names:
            raise RuntimeError(f"an auth event of {event_id} has no event id")
        result[event_id] = cast(set[str], names)
    return result


def get_stored_closures(
    engine_name: str | None, room_id: str, short_ids: Collection[int]
) -> dict[int, BitMap]:
    """The closures stored in the records of these events. An event without one is
    absent from the result.
    """
    short_ids = list(short_ids)
    names = resolve_short_ids_to_event_ids(engine_name, room_id, short_ids)
    known = {name: short_id for name, short_id in zip(names, short_ids) if name}
    if not known:
        return {}
    stored = _engine(engine_name).event_closures_get(room_id, list(known))
    return {
        short_id: BitMap(array("I", closure))
        for short_id, closure in zip(known.values(), stored)
        if closure is not None
    }


def put_stored_closures(
    engine_name: str | None,
    room_id: str,
    closures: dict[str, BitMap],
    transaction: MtxdbTransaction | None = None,
) -> None:
    """Store complete closures in the records of their events. The engine skips
    events that are not stored, or are not state events.
    """
    if not closures:
        return
    rows = [
        (event_id, array("I", closure).tobytes())
        for event_id, closure in closures.items()
    ]
    if transaction is not None:
        transaction.event_closures_put(room_id, rows)
    else:
        _engine(engine_name).event_closures_put(room_id, rows)


def scan_auth_children(
    engine_name: str | None, room_id: str, event_id: str
) -> list[str]:
    """Every event in the room that names `event_id` in its `auth_events`.

    This reads all of the room's auth edges, so it is for offline repair only.
    """
    return _engine(engine_name).adjacency_scan_auth_children(room_id, event_id)


# Purely in-process (see the module docstring).
_room_generations: dict[str, int] = {}
_rooms_replacing_short_ids: set[str] = set()
# Held while a closure computed earlier is stored, so that a room's short ids
# cannot start to be replaced between checking its generation and writing.
_short_ids_lock = threading.Lock()


def _room_generation(room_id: str) -> int:
    return _room_generations.get(room_id, 0)


def bump_room_generation(room_id: str) -> None:
    """Discard every cached closure of a room whose edges are being purged.

    Call it before the purge, so that nothing computed from the old edges is
    served afterwards, and again once the purge is done, because a concurrent read
    may have cached such a closure in between.
    """
    with _short_ids_lock:
        _room_generations[room_id] = _room_generations.get(room_id, 0) + 1


@contextmanager
def replacing_short_ids(room_id: str) -> Iterator[None]:
    """Hold off closures of a room while its edges and short ids are dropped.

    Nothing computed from the old edges is served or stored afterwards, even if
    the drop fails partway.
    """
    with _short_ids_lock:
        _rooms_replacing_short_ids.add(room_id)
    bump_room_generation(room_id)
    try:
        yield
    finally:
        bump_room_generation(room_id)
        with _short_ids_lock:
            _rooms_replacing_short_ids.discard(room_id)


# What one cache entry costs besides its bitmap's containers: the key tuple, the
# `BitMap` object and the dict slot. An estimate; it stops a very large number of
# tiny closures from counting as almost nothing.
_CLOSURE_OVERHEAD_BYTES = 400


# Reading a stored closure loads the whole event record, so for many events at once
# it is cheaper to batch-read their edges, and look for the stored closures of the
# far fewer events they share as ancestors.
_MAX_STORED_LOOKUP = 500


def _closure_bytes(closure: BitMap) -> int:
    stats = closure.get_statistics()
    return _CLOSURE_OVERHEAD_BYTES + int(
        stats["n_bytes_array_containers"]
        + stats["n_bytes_run_containers"]
        + stats["n_bytes_bitset_containers"]
    )


class ClosureCache:
    """An in-process LRU of ancestor closures, plus the walk that fills it.

    The cache is bounded by the memory its closures use, not by their number: in a
    small room a closure is tens of ids, in a very large one many thousands.

    Reads run on database threads, so every public method takes the lock.
    """

    def __init__(
        self, max_bytes: int = 64 * 1024 * 1024, *, writable: bool = False
    ) -> None:
        self._max_bytes = max_bytes
        # Whether this process may store the closures it computes.
        self._writable = writable
        self._bytes = 0
        # OrderedDict as a simple LRU: move-to-end on access, pop oldest
        # on overflow. Deliberately not synapse.util.caches.lrucache's
        # LruCache -- that one is wired to a HomeServer's Clock/metrics
        # registry, which this module (plain functions, no store/HS
        # handle) doesn't carry.
        #
        # Keyed by (room_id, generation, short_id) -- NOT just
        # (generation, short_id). short_id is only unique within one room's
        # own graph (every room's counter independently starts
        # at 1), and generation defaults to 0 for every room that's never
        # been purged, so two different rooms' short_id=1, 2, 3... land on
        # the exact same (generation, short_id) pair. A single process-wide
        # ClosureCache instance keyed without room_id will serve
        # one room's cached ancestor closure for another room's identical
        # short_id -- silently, since a cache hit never re-walks or
        # re-verifies anything. room_id must be part of the key for this cache to
        # be safe with more than one room per process.
        self._cache: OrderedDict[tuple[str, int, int], BitMap] = OrderedDict()
        # Reads run on database threads (see event_federation.py), so the
        # check-then-evict sequences below must be serialized.
        self._lock = threading.RLock()

    def _get(self, room_id: str, generation: int, short_id: int) -> BitMap | None:
        key = (room_id, generation, short_id)
        value = self._cache.get(key)
        if value is not None:
            self._cache.move_to_end(key)
        return value

    def _put(
        self,
        room_id: str,
        generation: int,
        short_id: int,
        closure: BitMap,
    ) -> None:
        key = (room_id, generation, short_id)
        size = _closure_bytes(closure)
        if size > self._max_bytes:
            # Too large to admit; still returned to this caller, just not cached.
            return
        old = self._cache.pop(key, None)
        if old is not None:
            self._bytes -= _closure_bytes(old)
        self._cache[key] = closure
        self._bytes += size
        while self._bytes > self._max_bytes:
            _, evicted = self._cache.popitem(last=False)
            self._bytes -= _closure_bytes(evicted)

    def clear(self) -> None:
        """Test/debug helper -- production invalidation goes through
        `bump_room_generation`, not this.
        """
        with self._lock:
            self._cache.clear()
            self._bytes = 0

    def get_closure(
        self,
        engine_name: str | None,
        room_id: str,
        event_short_id: int,
    ) -> BitMap:
        """Returns event_short_id's ancestor closure (not including
        event_short_id itself), computing and caching it if necessary.

        Raises `IncompleteAuthGraph` if the walk hits an event whose auth edges
        were never recorded.
        """
        return self.get_closures_batch(engine_name, room_id, [event_short_id])[
            event_short_id
        ]

    def get_closures_batch(
        self,
        engine_name: str | None,
        room_id: str,
        event_short_ids: Collection[int],
        unrecorded: set[int] | None = None,
    ) -> dict[int, BitMap]:
        """Batch form of `get_closure`, sharing one memo dict across all
        requested roots so overlapping ancestor subgraphs are only walked
        once per call.

        If `unrecorded` is given, a *requested* event whose own edges were never
        recorded is added to it and left out of the result, for the caller to
        judge. A gap further up an event's auth chain always raises.

        The returned closures are the cached objects: callers must not modify them.
        """
        with self._lock:
            generation = _room_generation(room_id)
            closures, walked = self._get_closures_batch_locked(
                engine_name, room_id, event_short_ids, unrecorded
            )
        # A larger batch did not look for stored closures, so most are not missing.
        if self._writable and 0 < len(walked) <= _MAX_STORED_LOOKUP:
            self._store(engine_name, room_id, generation, walked)
        return closures

    def get_complete_closures(
        self, engine_name: str | None, room_id: str, event_ids: list[str]
    ) -> dict[str, BitMap]:
        """The closures of those events whose whole auth chain is recorded."""
        short_ids = resolve_event_ids_to_short_ids(engine_name, room_id, event_ids)
        known = {
            short_id: event_id
            for event_id, short_id in zip(event_ids, short_ids)
            if short_id is not None
        }
        with self._lock:
            closures, _ = self._get_closures_batch_locked(
                engine_name, room_id, known, None, skip_incomplete=True
            )
        return {known[short_id]: closure for short_id, closure in closures.items()}

    def _store(
        self,
        engine_name: str | None,
        room_id: str,
        generation: int,
        closures: dict[int, BitMap],
    ) -> None:
        """Store closures that had to be walked, so the next lookup need not."""
        names = resolve_short_ids_to_event_ids(engine_name, room_id, closures)
        rows = {
            name: closure for name, closure in zip(names, closures.values()) if name
        }
        with _short_ids_lock:
            if (
                room_id in _rooms_replacing_short_ids
                or _room_generation(room_id) != generation
            ):
                return
            try:
                put_stored_closures(engine_name, room_id, rows)
            except BlockingIOError:
                # The lookup itself succeeded, and a later one will try again.
                logger.debug("could not store auth closures in %s yet", room_id)

    def _get_closures_batch_locked(
        self,
        engine_name: str | None,
        room_id: str,
        event_short_ids: Collection[int],
        unrecorded: set[int] | None,
        skip_incomplete: bool = False,
    ) -> tuple[dict[int, BitMap], dict[int, BitMap]]:
        """The closures, and which of them were found by walking edges.

        With `skip_incomplete`, an event with a gap in its auth chain is left out
        instead of raising.
        """
        generation = _room_generation(room_id)
        # Closures found in the LRU while preloading. `_put` below may evict
        # them before the walk reaches them; the preload skipped loading their
        # edges because they were cached, so the walk must keep using these
        # request-local references rather than re-reading the LRU.
        pinned: dict[int, BitMap] = {}
        roots_to_load: list[int] = []
        for short_id in event_short_ids:
            cached = self._get(room_id, generation, short_id)
            if cached is None:
                roots_to_load.append(short_id)
            else:
                pinned[short_id] = cached
        direct_edges = self._load_direct_edges(
            engine_name, room_id, roots_to_load, generation, pinned
        )

        memo: dict[int, tuple[BitMap, bool]] = {}
        out: dict[int, BitMap] = {}
        walked: dict[int, BitMap] = {}
        for short_id in event_short_ids:
            cached = pinned.get(short_id)
            if cached is not None:
                out[short_id] = cached
                continue
            if unrecorded is not None and direct_edges.get(short_id) is None:
                unrecorded.add(short_id)
                continue
            try:
                closure, is_complete = self._walk(
                    room_id, short_id, generation, memo, direct_edges, pinned
                )
            except IncompleteAuthGraph as e:
                if skip_incomplete:
                    continue
                missing = e.args[0] if e.args else short_id
                if isinstance(missing, int):
                    resolved = resolve_short_ids_to_event_ids(
                        engine_name, room_id, [missing]
                    )
                    if resolved and resolved[0] is not None:
                        missing = resolved[0]
                raise IncompleteAuthGraph(missing) from None
            if not is_complete:
                # Report the event id when we can, so the surfaced error names
                # the gap rather than an opaque per-room short id.
                resolved = resolve_short_ids_to_event_ids(
                    engine_name, room_id, [short_id]
                )
                event_id = resolved[0] if resolved else None
                raise IncompleteAuthGraph(
                    event_id if event_id is not None else short_id
                )
            self._put(room_id, generation, short_id, closure)
            out[short_id] = closure
            walked[short_id] = closure
        return out, walked

    def _load_direct_edges(
        self,
        engine_name: str | None,
        room_id: str,
        root_short_ids: list[int],
        generation: int,
        pinned: dict[int, BitMap],
    ) -> dict[int, list[int] | None]:
        """Collect direct auth edges from mtxdb for the requested closures.

        An event whose closure is stored needs no edges: its closure is added to
        `pinned`, and the walk stops there.

        An explicit empty list is the durable leaf marker. `None` means the
        event has no record at all, which the caller reports as an incomplete
        graph.
        """
        direct_edges: dict[int, list[int] | None] = {}
        pending = set(root_short_ids)
        seen: set[int] = set()

        while pending:
            layer = pending - seen
            pending.clear()
            if not layer:
                continue
            seen.update(layer)

            uncached: set[int] = set()
            for short_id in layer:
                cached = pinned.get(short_id)
                if cached is None:
                    cached = self._get(room_id, generation, short_id)
                if cached is None:
                    uncached.add(short_id)
                else:
                    pinned[short_id] = cached
            stored = (
                get_stored_closures(engine_name, room_id, uncached)
                if len(uncached) <= _MAX_STORED_LOOKUP
                else {}
            )
            for short_id, closure in stored.items():
                pinned[short_id] = closure
                self._put(room_id, generation, short_id, closure)
            layer = uncached - stored.keys()
            if not layer:
                continue

            recorded = get_auth_edges_batch(engine_name, room_id, layer)
            for short_id, auth_short_ids in recorded.items():
                if auth_short_ids is None:
                    direct_edges[short_id] = None
                else:
                    direct_edges[short_id] = auth_short_ids
                    pending.update(auth_short_ids)

        return direct_edges

    def _walk(
        self,
        room_id: str,
        event_short_id: int,
        generation: int,
        memo: dict[int, tuple[BitMap, bool]],
        direct_edges: dict[int, list[int] | None],
        pinned: dict[int, BitMap],
    ) -> tuple[BitMap, bool]:
        """Iteratively walk direct auth edges and union child closures.

        Returns `(closure, is_complete)`; incomplete results are never cached
        by the caller. An iterative depth-first traversal avoids Python's
        recursion limit for long, valid auth chains.
        """
        if event_short_id in memo:
            return memo[event_short_id]

        def cached_closure(short_id: int) -> BitMap | None:
            cached = pinned.get(short_id)
            if cached is None:
                cached = self._get(room_id, generation, short_id)
            return cached

        root_cached = cached_closure(event_short_id)
        if root_cached is not None:
            memo[event_short_id] = (root_cached, True)
            return root_cached, True

        root_edges = direct_edges.get(event_short_id)
        if root_edges is None:
            logger.debug(
                "auth-chain closure walk: genuine gap at short_id=%s "
                "(room=%s) -- no recorded edges; treating as "
                "incomplete",
                event_short_id,
                room_id,
            )
            raise IncompleteAuthGraph(event_short_id)

        # Frames hold [event id, next child index, accumulated closure,
        # completeness]. `active` tracks only the current DFS path, so a cycle
        # is treated as an incomplete auth graph rather than recursing forever.
        stack: list[list[object]] = [[event_short_id, 0, BitMap(), True]]
        active = {event_short_id}
        while stack:
            frame = stack[-1]
            short_id = cast(int, frame[0])
            auth_short_ids = direct_edges.get(short_id)
            assert auth_short_ids is not None
            child_index = cast(int, frame[1])

            if child_index < len(auth_short_ids):
                child_id = auth_short_ids[child_index]
                frame[1] = child_index + 1
                closure = cast(BitMap, frame[2])
                closure.add(child_id)

                child_result = memo.get(child_id)
                if child_result is not None:
                    closure |= child_result[0]
                    frame[3] = cast(bool, frame[3]) and child_result[1]
                    continue

                child_cached = cached_closure(child_id)
                if child_cached is not None:
                    memo[child_id] = (child_cached, True)
                    closure |= child_cached
                    continue

                if child_id in active:
                    # Cycles cannot be produced by valid event auth edges. Use
                    # the established incomplete-graph path for corrupt data.
                    raise IncompleteAuthGraph(child_id)

                child_edges = direct_edges.get(child_id)
                if child_edges is None:
                    logger.debug(
                        "auth-chain closure walk: genuine gap at short_id=%s "
                        "(room=%s) -- no recorded edges; treating "
                        "as incomplete",
                        child_id,
                        room_id,
                    )
                    raise IncompleteAuthGraph(child_id)

                logger.debug(
                    "auth-chain closure walk: short_id=%s has %d direct auth "
                    "edge(s): %s",
                    child_id,
                    len(child_edges),
                    child_edges,
                )
                active.add(child_id)
                stack.append([child_id, 0, BitMap(), True])
                continue

            closure = cast(BitMap, frame[2])
            complete = cast(bool, frame[3])
            memo[short_id] = (closure, complete)
            active.remove(short_id)
            stack.pop()
            if stack:
                parent = stack[-1]
                parent_closure = cast(BitMap, parent[2])
                parent_closure |= closure
                parent[3] = cast(bool, parent[3]) and complete

        return memo[event_short_id]


def get_forward_reachable_short_ids(
    engine_name: str | None,
    room_id: str,
    start_short_ids: Iterable[int],
    candidate_short_ids: BitMap,
) -> BitMap:
    """The events of `candidate_short_ids` that have one of `start_short_ids` in
    their auth chain, plus the starting events themselves.

    State resolution v2.1 needs this for its conflicted subgraph, which is the
    events that are both ancestors and descendants of conflicted events. It passes
    the ancestors as candidates, so a path between two conflicted events never
    leaves the candidates, and their direct edges, inverted here, are all that has
    to be read. No reverse edges are stored for this.

    The starting events are always in the result, even outside the candidates:
    the conflicted events belong to their own subgraph.
    """
    children: dict[int, list[int]] = {}
    edges = get_auth_edges_batch(engine_name, room_id, candidate_short_ids)
    for child, auth_short_ids in edges.items():
        for parent in auth_short_ids or ():
            children.setdefault(parent, []).append(child)

    result = BitMap(start_short_ids)
    frontier = list(result)
    while frontier:
        for child in children.get(frontier.pop(), ()):
            if child not in result:
                result.add(child)
                frontier.append(child)
    return result
