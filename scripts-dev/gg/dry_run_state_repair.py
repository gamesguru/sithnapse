#!/usr/bin/env python3
"""Recompute the state and the auth verdict of stored events, and report where what
is stored is wrong. It has no way to change anything and contacts no servers.

    .venv/bin/python scripts-dev/gg/dry_run_state_repair.py STORE DUMP REPORT

STORE is a private copy of a store `mtxdb migrate-synapse` wrote, DUMP the plain-text
`pg_dump` of the same moment, and REPORT the TSV to write, which must not exist.

An event is recomputed for certain only if every event before it (`prev_events`) and
every event which authorises it (`auth_events`) is stored, back to the room's creation.
Its state is then resolved from its parents and its auth checks run again, with the
server's own code. Its `basis` is then `complete`.

Otherwise the basis is `incomplete`, `blocker` names what is missing and nothing is
proposed. A gap elsewhere in the room does not matter. An event without a saved state is
no gap by itself: its state is recomputed too. A missing input is never replaced with
an empty state.

Where a complete result differs from what is stored, `support` says why it is right:

  proven     the stored state contains a descendant of the event, which is impossible
  inherited  the stored state was copied from such an event
  disputed   neither: the stored state may be another server's answer, and nothing shows
             which one is right. Nothing is proposed. `origin` is where this starts
"""

import argparse
import json
import logging
import os
import random
import re
import sys
from array import array
from collections import Counter, defaultdict
from collections.abc import Collection, Coroutine, Iterable
from functools import lru_cache
from pathlib import Path
from typing import Any, TypeVar, cast

import attr

from synapse import event_auth
from synapse.api.constants import EventTypes
from synapse.api.errors import AuthError, EventSizeError
from synapse.api.room_versions import (
    KNOWN_ROOM_VERSIONS,
    RoomVersion,
    StateResolutionVersions,
)
from synapse.events import EventBase, make_event_from_json
from synapse.state import v2
from synapse.storage.databases.main.embedded_event_json import (
    _decode_event_json_record,
)
from synapse.storage.databases.main.event_federation import StateDifference
from synapse.synapse_rust import mtxdb_engine

T = TypeVar("T")
_TABLES = "events|rooms|current_state_events|event_forward_extremities"
_COPY = re.compile(rf"COPY public\.({_TABLES}) \((.*)\) FROM stdin;")
_ESCAPE = re.compile(r"\\(.)")
_ESCAPED = {"t": "\t", "n": "\n", "r": "\r", "b": "\b", "f": "\f", "v": "\v"}

# A state is identified by the sum of a random number for each of its events.
Digest = int


def read_dump(dump: Path) -> dict[str, list[dict[str, str | None]]]:
    """The rows of `_TABLES`."""
    tables: dict[str, list[dict[str, str | None]]] = defaultdict(list)
    rows: list[dict[str, str | None]] | None = None
    columns: list[str] = []
    with dump.open(encoding="utf-8", errors="replace", newline="\n") as lines:
        for line in lines:
            if rows is None:
                if (match := _COPY.match(line)) is not None:
                    rows = tables[match[1]]
                    columns = [name.strip(' "') for name in match[2].split(",")]
            elif line == "\\.\n":
                rows = None
            else:
                values = (
                    None
                    if value == "\\N"
                    else _ESCAPE.sub(lambda m: _ESCAPED.get(m[1], m[1]), value)
                    for value in line.rstrip("\n").split("\t")
                )
                rows.append(dict(zip(columns, values)))
    return tables


def run(coroutine: Coroutine[Any, Any, T]) -> T:
    """Run a coroutine which never has to wait for anything."""
    try:
        coroutine.send(None)
    except StopIteration as done:
        return done.value
    raise RuntimeError("the coroutine waited for something")


class NoWaitClock:
    async def sleep(self, duration: object) -> None:
        pass


class ResolverErrors(logging.Handler):
    """Stop if the Rust resolver fails, rather than let the server's code fall back."""

    def emit(self, record: logging.LogRecord) -> None:
        raise RuntimeError(f"state resolution failed: {record.getMessage()}")


class MissingEvent(Exception):
    """An event which is needed is not stored."""


@attr.s(slots=True, auto_attribs=True)
class Stored:
    """What the snapshot has for an event."""

    event: EventBase
    number: int
    outlier: bool
    rejected: bool
    live: bool
    received: int
    parents: list[str]
    state: Digest | None = None


@attr.s(slots=True, auto_attribs=True)
class Result:
    evidence: str
    basis: str
    blocker: str = ""
    # The state after the event and whether it is rejected, as far as is known. This
    # is what the events after it are computed from.
    state: Digest | None = None
    rejected: bool = False
    reason: str = ""
    # Whether `state` may be used for the events after it.
    usable: bool = True
    note: str = ""
    # Why this differs from what is stored, if it does, and the event it started at.
    support: str = ""
    origin: str = ""


class States:
    """Every distinct state, in little memory."""

    def __init__(self) -> None:
        self._entries: dict[Digest, tuple[array, array]] = {}
        self._keys: dict[tuple[str, str], int] = {}
        self.key_names: list[tuple[str, str]] = []
        self._random = random.Random(0)
        self._ids: dict[str, int] = {}
        self.names: list[str] = []
        self._values: list[int] = []
        self.get = lru_cache(maxsize=256)(self._get)

    def number(self, event_id: str) -> int:
        number = self._ids.get(event_id)
        if number is None:
            number = self._ids[event_id] = len(self.names)
            self.names.append(event_id)
            self._values.append(self._random.getrandbits(128))
        return number

    def key(self, key: tuple[str, str]) -> int:
        number = self._keys.get(key)
        if number is None:
            number = self._keys[key] = len(self.key_names)
            self.key_names.append(key)
        return number

    def add(self, state: dict[int, int]) -> Digest:
        digest = sum(self._values[event] for event in state.values())
        if digest not in self._entries:
            self._entries[digest] = (array("i", state), array("i", state.values()))
        return digest

    def _get(self, digest: Digest) -> dict[int, int]:
        """The state as numbers. Do not change it."""
        return dict(zip(*self._entries[digest]))

    def events(self, digest: Digest) -> array:
        return self._entries[digest][1]

    def after(self, before: Digest, event: EventBase, rejected: bool) -> Digest:
        """The state after an event, given the state before it."""
        if rejected or not event.is_state():
            return before
        key, number = (
            self.key((event.type, event.state_key)),
            self.number(event.event_id),
        )
        old = self.get(before).get(key)
        digest = before + self._values[number]
        if old is not None:
            digest -= self._values[old]
        if digest not in self._entries:
            self.add({**self.get(before), key: number})
        return digest

    def difference(self, old: Digest, new: Digest) -> tuple[int, int, int]:
        """How many entries were added, removed and changed."""
        a, b = self.get(old), self.get(new)
        both = a.keys() & b.keys()
        changed = sum(a[key] != b[key] for key in both)
        return len(b) - len(both), len(a) - len(both), changed


class Room:
    """Recomputes one room. Also the store which the server's code reads from."""

    def __init__(self, room_id: str, version: RoomVersion, states: States) -> None:
        if (
            version.state_res == StateResolutionVersions.V1
            or version.msc4242_state_dags
        ):
            # The latter work out state from `prev_state_events`.
            raise RuntimeError(f"room version {version.identifier} is not supported")
        self.room_id = room_id
        self.version = version
        self.states = states
        self.stored: dict[str, Stored] = {}
        self.results: dict[str, Result] = {}
        # Events as they are after recomputing, i.e. with the new verdict.
        self.events: dict[str, EventBase] = {}
        self._resolved: dict[frozenset[Digest], Digest] = {}
        # An event of each state which is not stored, or "".
        self._missing: dict[Digest, str] = {}
        self._auth: dict[str, int] = {}
        self._auth_complete: dict[str, str] = {}
        self._local: dict[str, int] = {}
        self._locals: list[str] = []
        self.order: list[str] = []
        self.ancestors: dict[str, bytes] = {}
        # An event missing from the history of each event, or "" if it is complete.
        self.gaps: dict[str, str] = {}

    # The parts of the server's stores which its state and auth code uses.

    async def get_events(
        self,
        event_ids: Collection[str],
        *_: Any,
        allow_rejected: bool = False,
        **__: Any,
    ) -> dict[str, EventBase]:
        return {
            event_id: event
            for event_id in event_ids
            if (event := self.events.get(event_id)) is not None
            and (allow_rejected or event.rejected_reason is None)
        }

    async def get_auth_chain_difference(
        self,
        room_id: str,
        state_sets: list[set[str]],
        conflicted_state: set[str] | None,
        additional: set[str] | None,
    ) -> StateDifference:
        chains = [self._auth_chain(ids) for ids in state_sets]
        union, common = 0, chains[0]
        for chain in chains:
            union, common = union | chain, common & chain
        subgraph = None
        if conflicted_state is not None:
            roots = conflicted_state | (additional or set())
            conflicted = self._bits(conflicted_state)
            subgraph = {
                event_id
                for event_id in self._names(self._auth_chain(roots))
                if self._auth[event_id] & conflicted
            }
        return StateDifference(
            auth_difference=set(self._names(union & ~common)),
            conflicted_subgraph=subgraph,
        )

    def _bits(self, event_ids: Iterable[str]) -> int:
        bits = 0
        for event_id in event_ids:
            bits |= 1 << self._local[event_id]
        return bits

    def _names(self, bits: int) -> list[str]:
        names = []
        while bits:
            low = bits & -bits
            names.append(self._locals[low.bit_length() - 1])
            bits ^= low
        return names

    def _auth_chain(self, event_ids: Iterable[str]) -> int:
        bits = 0
        for event_id in event_ids:
            bits |= self._auth[event_id]
        return bits

    def prepare(self) -> None:
        """Work out the order of the events, their ancestors and their auth chains."""
        self._locals = list(self.stored)
        self._local = {event_id: n for n, event_id in enumerate(self._locals)}
        self.events = {event_id: s.event for event_id, s in self.stored.items()}

        size = (len(self._locals) + 7) // 8
        ancestors: dict[str, int] = {}
        for event_id in self._sorted({e: s.parents for e, s in self.stored.items()}):
            self.order.append(event_id)
            bits = 0
            for parent in self.stored[event_id].parents:
                if parent in ancestors:
                    bits |= ancestors[parent] | 1 << self._local[parent]
            ancestors[event_id] = bits
        self.ancestors = {e: b.to_bytes(size, "little") for e, b in ancestors.items()}

        auth = {e: list(s.event.auth_event_ids()) for e, s in self.stored.items()}
        for event_id in self._sorted(auth):
            bits, missing = 1 << self._local[event_id], ""
            for auth_id in auth[event_id]:
                if auth_id in self._auth:
                    bits |= self._auth[auth_id]
                    missing = missing or self._auth_complete[auth_id]
                else:
                    missing = missing or auth_id
            self._auth[event_id] = bits
            self._auth_complete[event_id] = missing

        history = {e: [*s.parents, *auth[e]] for e, s in self.stored.items()}
        for event_id in self._sorted(history):
            stored = self.stored[event_id]
            gap = ""
            if not stored.parents and stored.event.type != EventTypes.Create:
                gap = "(it names no parents)"
            for other in history[event_id]:
                gap = gap or self.gaps.get(other, other)
            self.gaps[event_id] = gap

    def _sorted(self, edges: dict[str, list[str]]) -> list[str]:
        """The events, each after those its edges lead to."""
        waiting, children = {}, defaultdict(list)
        for event_id, targets in edges.items():
            known = {target for target in targets if target in edges}
            waiting[event_id] = len(known)
            for target in known:
                children[target].append(event_id)
        ready = [event_id for event_id, count in waiting.items() if not count]
        for event_id in ready:
            for child in children[event_id]:
                waiting[child] -= 1
                if not waiting[child]:
                    ready.append(child)
        if len(ready) != len(edges):
            raise RuntimeError(f"{self.room_id} has a cycle of events")
        return ready

    def descends(self, event_id: str, ancestor: str) -> bool:
        bits, number = self.ancestors.get(event_id), self._local.get(ancestor)
        if bits is None or number is None:
            return False
        return bool(bits[number >> 3] >> (number & 7) & 1)

    def _check_stored(self, digest: Digest) -> None:
        """Raise `MissingEvent` if an event of the state is not stored."""
        if digest not in self._missing:
            self._missing[digest] = next(
                (
                    self.states.names[number]
                    for number in self.states.events(digest)
                    if self.states.names[number] not in self.stored
                ),
                "",
            )
        if missing := self._missing[digest]:
            raise MissingEvent(missing)

    def resolve(self, digests: Iterable[Digest]) -> Digest:
        """The state before an event, given the states after its parents."""
        wanted = frozenset(digests)
        # Before anything else: the event itself may replace an entry which is missing.
        for digest in wanted:
            self._check_stored(digest)
        if len(wanted) == 1:
            return next(iter(wanted))
        if wanted in self._resolved:
            return self._resolved[wanted]
        states = self.states
        # In a fixed order, so that every run does the same.
        maps = [states.get(digest) for digest in sorted(wanted)]
        # What all of them agree on needs no events: the resolver copies it.
        conflicted = {
            number
            for key in set().union(*maps)
            if len(numbers := {m.get(key) for m in maps}) > 1
            for number in numbers
            if number is not None
        }
        for event_id in (states.names[number] for number in conflicted):
            if missing := self._auth_complete.get(event_id, event_id):
                raise MissingEvent(missing)
        resolved = run(
            v2.resolve_events_with_store(
                cast(Any, NoWaitClock()),
                self.room_id,
                self.version,
                [
                    {states.key_names[k]: states.names[n] for k, n in m.items()}
                    for m in maps
                ],
                None,
                cast(Any, self),
            )
        )
        digest = states.add(
            {states.key(key): states.number(e) for key, e in resolved.items()}
        )
        self._resolved[wanted] = digest
        return digest

    def check_auth(self, event: EventBase, before: Digest | None) -> str:
        """Why the event is rejected, or "". This has to do what
        `FederationEventHandler._check_event_auth` does in a room with full state."""
        try:
            event_auth.validate_event_for_room_version(event)
        except (AuthError, EventSizeError) as e:
            return f"invalid event: {e}"
        for auth_id in event.auth_event_ids():
            if auth_id not in self.events:
                raise MissingEvent(auth_id)
        claimed = [self.events[auth_id] for auth_id in set(event.auth_event_ids())]
        try:
            run(event_auth.check_state_independent_auth_rules(cast(Any, self), event))
            event_auth.check_state_dependent_auth_rules(event, claimed)
        except AuthError as e:
            return f"against its own auth events: {e.msg}"
        if before is None or event.type == EventTypes.Create:
            return ""
        state = self.states.get(before)
        calculated = [
            self.states.names[number]
            for key in event_auth.auth_types_for_event(event.room_version, event)
            if (number := state.get(self.states.key(key))) is not None
        ]
        if Counter(calculated) == Counter(event.auth_event_ids()):
            return ""
        for event_id in calculated:
            if event_id not in self.events:
                raise MissingEvent(event_id)
        # As the server does, leave out rejected ones.
        accepted = [
            self.events[event_id]
            for event_id in calculated
            if self.events[event_id].rejected_reason is None
        ]
        try:
            event_auth.check_state_dependent_auth_rules(event, accepted)
        except AuthError as e:
            return f"against the state before it: {e.msg}"
        return ""

    def set_verdict(self, event_id: str, rejected: bool) -> None:
        """Let the checks of later events see a new verdict for this one."""
        event = self.stored[event_id].event
        if rejected != (event.rejected_reason is not None):
            self.events[event_id] = make_event_from_json(
                json.dumps(event.get_dict()),
                event.room_version,
                event.internal_metadata.get_dict(),
                # The checks only look at whether there is a reason.
                "auth_error" if rejected else None,
            )

    def evidence(self, event_id: str) -> str:
        """What is wrong with the stored state, going by the stored graph alone."""
        stored = self.stored[event_id]
        assert stored.state is not None
        deeper = False
        for number in self.states.events(stored.state):
            other = self.states.names[number]
            if other == event_id or other not in self.stored:
                continue
            if self.descends(other, event_id):
                return "proven: contains a descendant"
            deeper |= self.stored[other].event.depth >= stored.event.depth
        if deeper:
            return "suspected: contains a deeper event"
        parents = [self.stored.get(parent) for parent in stored.parents]
        if stored.event.type == EventTypes.Create:
            return "none"
        if not parents or any(p is None or p.state is None for p in parents):
            return "unknown: a parent or its state is missing"
        try:
            before = self.resolve(
                p.state for p in parents if p is not None and p.state is not None
            )
        except MissingEvent:
            return "unknown: an event its state relies on is missing"
        after = self.states.after(before, stored.event, stored.rejected)
        return (
            "none" if after == stored.state else "suspected: differs from its parents"
        )

    def recompute(self, event_id: str) -> Result:
        stored = self.stored[event_id]
        event = stored.event
        evidence = "no saved state" if stored.state is None else self.evidence(event_id)
        proven = evidence.startswith("proven")
        # Where nothing better is known, later events rely on what is stored.
        keep = Result(
            evidence,
            "incomplete",
            state=stored.state,
            rejected=stored.rejected,
            usable=not proven,
        )

        parents: list[Result] = []
        for parent in stored.parents:
            if parent not in self.stored:
                keep.blocker, keep.note = parent, "parent not stored"
                return keep
            result = self.results.get(parent)
            if result is None or result.state is None:
                keep.blocker, keep.note = parent, "parent has no state"
                return keep
            parents.append(result)
        if not parents and event.type != EventTypes.Create:
            keep.note = "has no parents"
            return keep
        if missing := self._auth_complete[event_id]:
            keep.blocker, keep.note = missing, "auth event not stored"
            return keep
        for parent, result in zip(stored.parents, parents):
            if not result.usable:
                keep.blocker = result.blocker or parent
                keep.note = "relies on a state which is proven wrong"
                # If it only repeats that state, it is as wrong.
                keep.usable = not proven and evidence != "none"
                return keep

        try:
            before = (
                self.resolve(cast(Digest, result.state) for result in parents)
                if parents
                else self.states.add({})
            )
            reason = self.check_auth(event, before)
        except MissingEvent as e:
            keep.blocker = str(e)
            keep.note = "event of the state before it, or its auth event, not stored"
            return keep
        rejected = bool(reason)
        new = Result(
            evidence,
            "complete",
            state=self.states.after(before, event, rejected),
            rejected=rejected,
            reason=reason,
        )
        for parent, result in zip(stored.parents, parents):
            if result.basis != "complete":
                new.basis = "conditional"
                new.blocker = result.blocker or parent
                break
        if new.basis == "complete":
            # Auth events are judged for certain too if they are ancestors.
            for auth_id in event.auth_event_ids():
                if not self.descends(event_id, auth_id):
                    new.basis, new.blocker = "conditional", auth_id
                    new.note = "auth event is not one of its ancestors"
                    break
        if new.basis == "conditional" and evidence.startswith(("suspected", "unknown")):
            # Either side may be the wrong one, so do not carry the new one on.
            if (new.state, new.rejected) != (stored.state, stored.rejected):
                keep.basis, keep.blocker = "conditional", new.blocker
                keep.note = "conflicts with its parents; either may be wrong"
                return keep
        return new

    def explain(self, event_id: str, result: Result) -> None:
        """Set why the result differs from what is stored."""
        stored = self.stored[event_id]
        if stored.state is None or (result.state, result.rejected) == (
            stored.state,
            stored.rejected,
        ):
            return
        parents = [self.results[parent] for parent in stored.parents]
        disputed = next((p for p in parents if p.support == "disputed"), None)
        changed = next((p for p in parents if p.support), None)
        if disputed is not None:
            result.support, result.origin = "disputed", disputed.origin
        elif result.evidence.startswith("proven"):
            result.support, result.origin = "proven", event_id
        elif changed is not None and result.evidence == "none":
            result.support, result.origin = "inherited", changed.origin
        else:
            result.support, result.origin = "disputed", event_id

    def recompute_all(self) -> None:
        for event_id in self.order:
            result = self.results[event_id] = self.recompute(event_id)
            self.explain(event_id, result)
            self.set_verdict(event_id, result.rejected)


def load(store: Path, dump: Path) -> tuple[list[Room], dict[str, set[str]]]:
    tables = read_dump(dump)
    versions = {row["room_id"]: row["room_version"] for row in tables["rooms"]}
    rows = {cast(str, row["event_id"]): row for row in tables["events"]}
    ids = list(rows)
    # A store with a write-ahead log does not open without this.
    os.environ["SYNAPSE_MTXDB_WAL"] = "1"
    mtxdb_engine.open_client_read_only(str(store))
    records = {
        event_id: record
        for start in range(0, len(ids), 4000)
        for event_id, record in mtxdb_engine.event_json_get(ids[start : start + 4000])
    }
    statuses = dict(mtxdb_engine.event_status_get(ids))
    states = States()
    rooms: dict[str, Room] = {}
    for event_id, row in rows.items():
        record, status = records.get(event_id), statuses.get(event_id)
        if record is None or status is None:
            raise RuntimeError(f"{event_id} is in the dump but not in the store")
        outlier, rejected, _ = status
        if (outlier, rejected) != (
            row["outlier"] == "t",
            row["rejection_reason"] is not None,
        ):
            raise RuntimeError(f"the dump and the store disagree on {event_id}")
        room_id = cast(str, row["room_id"])
        if room_id not in rooms:
            version = KNOWN_ROOM_VERSIONS[cast(str, versions[room_id])]
            rooms[room_id] = Room(room_id, version, states)
        room = rooms[room_id]
        metadata, body, _ = _decode_event_json_record(bytes(record))
        event = make_event_from_json(
            body, room.version, json.loads(metadata), row["rejection_reason"]
        )
        room.stored[event_id] = Stored(
            event=event,
            number=states.number(event_id),
            outlier=outlier,
            rejected=rejected,
            live=int(cast(str, row["stream_ordering"])) > 0,
            received=int(row["received_ts"] or 0),
            parents=list(dict.fromkeys(event.prev_event_ids())),
        )

    groups = dict(zip(ids, mtxdb_engine.get_event_state_groups(ids)))
    wanted = sorted({group for group in groups.values() if group is not None})
    digests: dict[int, Digest] = {}
    for start in range(0, len(wanted), 300):
        chunk = wanted[start : start + 300]
        roots = []
        for group, root in zip(chunk, mtxdb_engine.get_state_hamt_roots_bulk(chunk)):
            if root is None:
                raise RuntimeError(f"state group {group} is not in the store")
            roots.append((bytes(root[0]), bytes(root[1]), root[2]))
        for group, entries in zip(chunk, mtxdb_engine.materialize_state_hamts(roots)):
            digests[group] = states.add(
                {states.key((kind, key)): states.number(e) for kind, key, e in entries}
            )
    for room in rooms.values():
        for event_id, stored in room.stored.items():
            saved = groups[event_id]
            if saved is not None and not stored.outlier:
                stored.state = digests[saved]
        room.prepare()
    special: dict[str, set[str]] = {
        name: {cast(str, row["event_id"]) for row in tables[table]}
        for name, table in (
            ("latest event", "event_forward_extremities"),
            ("in current state", "current_state_events"),
        )
    }
    return list(rooms.values()), special


def verdict_uses_descendant(room: Room, event_id: str) -> bool:
    """Whether a rejected event was judged on a membership of its sender which came
    after it."""
    stored = room.stored[event_id]
    if not stored.rejected or stored.state is None:
        return False
    key = room.states.key((EventTypes.Member, stored.event.sender))
    number = room.states.get(stored.state).get(key)
    return number is not None and room.descends(room.states.names[number], event_id)


def report(rooms: list[Room], special: dict[str, set[str]], path: Path) -> None:
    columns = (
        "event_id room type state_event source stored_verdict evidence"
        " judged_on_later_membership basis blocker note support origin"
        " result_verdict result_reason state_added state_removed state_changed"
        " proposal part_of"
    ).split()
    totals: Counter[tuple[str, ...]] = Counter()
    control: Counter[tuple[str, ...]] = Counter()
    unsaved: Counter[str] = Counter()
    later_total = 0
    with path.open("x", encoding="utf-8") as out:
        print(*columns, sep="\t", file=out)
        for room in rooms:
            for event_id, result in room.results.items():
                stored = room.stored[event_id]
                complete = result.basis == "complete"
                gap = room.gaps[event_id]
                if complete and gap:
                    raise RuntimeError(f"{event_id}: complete, but {gap} is missing")
                # Name what is missing, rather than the stored event which leads to it.
                blocker = result.blocker
                if not blocker or blocker in room.stored:
                    blocker = gap or blocker
                note = result.note or ("" if complete else "gap further back")
                if stored.state is None or result.state is None:
                    # Nothing is stored to compare with.
                    outcome = "rebuilt" if complete else "incomplete"
                    unsaved[outcome] += 1
                    print(
                        event_id,
                        room.room_id,
                        stored.event.type,
                        "yes" if stored.event.is_state() else "no",
                        "live" if stored.live else "backfilled",
                        "rejected" if stored.rejected else "accepted",
                        "no saved state",
                        "no",
                        "complete" if complete else "incomplete",
                        blocker,
                        note,
                        *("",) * 7,
                        "",
                        ", ".join(
                            name for name, ids in special.items() if event_id in ids
                        ),
                        sep="\t",
                        file=out,
                    )
                    continue
                verdict = "rejected" if stored.rejected else "accepted"
                later = verdict_uses_descendant(room, event_id)
                later_total += later
                if later and not result.evidence.startswith("proven"):
                    raise RuntimeError(f"{event_id}: a later membership is no proof?")
                changed = [
                    name
                    for name, differs in (
                        ("state", result.state != stored.state),
                        ("verdict", result.rejected != stored.rejected),
                    )
                    if differs
                ]
                proposal = ""
                if complete and result.support in ("proven", "inherited"):
                    proposal = " and ".join(changed)
                if not complete:
                    outcome = "incomplete"
                elif proposal:
                    outcome = f"{result.support}, would change {proposal}"
                else:
                    outcome = result.support or "same"
                totals[verdict, result.evidence, outcome] += 1
                if result.evidence == "none" and not result.support and not result.note:
                    merge = "several parents" if len(stored.parents) > 1 else "one"
                    history = "complete" if complete else "older gap"
                    control[history, merge] += 1
                if (
                    not stored.rejected
                    and result.evidence == "none"
                    and not (complete and result.support)
                    and not result.note
                ):
                    continue
                shown: tuple[object, ...] = ("",) * 7
                if complete:
                    shown = (
                        result.support,
                        result.origin,
                        "rejected" if result.rejected else "accepted",
                        " ".join(result.reason.split()),
                        *room.states.difference(stored.state, result.state),
                    )
                print(
                    event_id,
                    room.room_id,
                    stored.event.type,
                    "yes" if stored.event.is_state() else "no",
                    "live" if stored.live else "backfilled",
                    verdict,
                    result.evidence,
                    "yes" if later else "no",
                    "complete" if complete else "incomplete",
                    blocker,
                    note,
                    *shown,
                    proposal,
                    ", ".join(name for name, ids in special.items() if event_id in ids),
                    sep="\t",
                    file=out,
                )
    print("Stored verdict / evidence about the stored state / result")
    for names, count in sorted(totals.items()):
        print(f"{count:7}  {' / '.join(names)}")
    print(f"{later_total:7}  rejected ones judged on a membership from after the event")
    print("\nEvents without a saved state")
    for name, count in sorted(unsaved.items()):
        print(f"{count:7}  {name}")
    print("\nControl: unsuspected events where recomputing gives what is stored")
    for names, count in sorted(control.items()):
        print(f"{count:7}  {' / '.join(names)}")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("store", type=Path)
    parser.add_argument("dump", type=Path)
    parser.add_argument("report", type=Path)
    args = parser.parse_args()
    if args.report.exists():
        sys.exit(f"{args.report} already exists")
    logging.getLogger("synapse.state.v2").addHandler(ResolverErrors(logging.ERROR))
    rooms, special = load(args.store, args.dump)
    for room in rooms:
        room.recompute_all()
    report(rooms, special, args.report)


if __name__ == "__main__":
    main()
