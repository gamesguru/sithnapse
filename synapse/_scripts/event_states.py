#
# This file is licensed under the Affero General Public License (AGPL) version 3.
#

"""Recompute the state and the auth verdict of stored events. Changes nothing.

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

import json
import logging
import random
from array import array
from collections import Counter, defaultdict
from collections.abc import Collection, Coroutine, Iterable
from functools import lru_cache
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
from synapse.storage.databases.main.embedded_event_status import get_event_statuses
from synapse.storage.databases.main.event_federation import StateDifference
from synapse.synapse_rust import mtxdb_engine

T = TypeVar("T")

# A set of numbers: whether each is in it, in blocks of `BLOCK` bits. The history of an
# event is nearly that of its parents, so it shares almost all of its blocks with
# them, where one number for each event would take memory for the square of the room.
Bits = tuple[int, ...]
BLOCK = 2048

# A state is identified by the sum of a random number for each of its events.
Digest = int


def bit(number: int) -> Bits:
    return (0,) * (number // BLOCK) + (1 << number % BLOCK,)


def union(a: Bits, b: Bits) -> Bits:
    if a is b:
        return a
    if len(a) < len(b):
        a, b = b, a
    blocks = list(a)
    for index, block in enumerate(b):
        old = blocks[index]
        if old is not block and (new := old | block) != old:
            # Share the block with either, if it is the same.
            blocks[index] = block if new == block else new
    return tuple(blocks)


def contains(bits: Bits, number: int) -> bool:
    index = number // BLOCK
    return index < len(bits) and bool(bits[index] >> number % BLOCK & 1)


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
    group: int | None = None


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
    # The state before the event, if it was recomputed.
    before: Digest | None = None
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
        self._auth: dict[str, Bits] = {}
        self._auth_complete: dict[str, str] = {}
        self._local: dict[str, int] = {}
        self._locals: list[str] = []
        self.order: list[str] = []
        self.ancestors: dict[str, Bits] = {}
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
        everything, common = chains[0], chains[0]
        for chain in chains[1:]:
            everything = union(everything, chain)
            common = tuple(a & b for a, b in zip(common, chain))
        # Not in all of them.
        common += (0,) * (len(everything) - len(common))
        difference = tuple(a & ~b for a, b in zip(everything, common))
        subgraph = None
        if conflicted_state is not None:
            roots = conflicted_state | (additional or set())
            conflicted = self._bits(conflicted_state)
            subgraph = {
                event_id
                for event_id in self._names(self._auth_chain(roots))
                if any(a & b for a, b in zip(self._auth[event_id], conflicted))
            }
        return StateDifference(
            auth_difference=set(self._names(difference)),
            conflicted_subgraph=subgraph,
        )

    def _bits(self, event_ids: Iterable[str]) -> Bits:
        bits: Bits = ()
        for event_id in event_ids:
            bits = union(bits, bit(self._local[event_id]))
        return bits

    def _names(self, bits: Bits) -> list[str]:
        names = []
        for index, block in enumerate(bits):
            while block:
                low = block & -block
                names.append(self._locals[index * BLOCK + low.bit_length() - 1])
                block ^= low
        return names

    def _auth_chain(self, event_ids: Iterable[str]) -> Bits:
        bits: Bits = ()
        for event_id in event_ids:
            bits = union(bits, self._auth[event_id])
        return bits

    def prepare(self) -> None:
        """Work out the order of the events, their ancestors and their auth chains."""
        self.order = self._sorted({e: s.parents for e, s in self.stored.items()})
        # Numbered in this order, so that an event only adds to the last blocks.
        self._locals = self.order
        self._local = {event_id: n for n, event_id in enumerate(self._locals)}
        self.events = {event_id: s.event for event_id, s in self.stored.items()}

        for event_id in self.order:
            bits: Bits = ()
            for parent in self.stored[event_id].parents:
                if parent in self.ancestors:
                    bits = union(bits, self.ancestors[parent])
                    bits = union(bits, bit(self._local[parent]))
            self.ancestors[event_id] = bits

        auth = {e: list(s.event.auth_event_ids()) for e, s in self.stored.items()}
        for event_id in self._sorted(auth):
            bits, missing = bit(self._local[event_id]), ""
            for auth_id in auth[event_id]:
                if auth_id in self._auth:
                    bits = union(bits, self._auth[auth_id])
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
        return contains(bits, number)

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
            before=before,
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
        if (result.state, result.rejected) == (stored.state, stored.rejected):
            return
        parents = [self.results[p] for p in stored.parents if p in self.results]
        disputed = next((p for p in parents if p.support == "disputed"), None)
        if stored.state is None:
            # There is nothing to compare, but the events after it rely on this too.
            if disputed is not None:
                result.support, result.origin = "disputed", disputed.origin
            return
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


@attr.s(slots=True, frozen=True, auto_attribs=True)
class EventRow:
    """What SQL has for an event."""

    event_id: str
    room_id: str
    # None if SQL does not say.
    room_version: str | None
    stream_ordering: int
    received_ts: int
    outlier: bool
    rejection_reason: str | None


def load_rooms(rows: Collection[EventRow]) -> tuple[list[Room], dict[str, int]]:
    """Read the events and their states from the open mtxdb store.

    Returns the rooms, and how many events are in rooms of each version which is not
    supported.
    """
    unsupported: Counter[str] = Counter()
    states = States()
    rooms: dict[str, Room] = {}
    todo = []
    for row in rows:
        version = KNOWN_ROOM_VERSIONS.get(row.room_version or "")
        if version is None:
            unsupported[row.room_version or "unknown"] += 1
            continue
        if (
            version.state_res == StateResolutionVersions.V1
            or version.msc4242_state_dags
        ):
            # The latter work out state from `prev_state_events`.
            unsupported[version.identifier] += 1
            continue
        if row.room_id not in rooms:
            rooms[row.room_id] = Room(row.room_id, version, states)
        todo.append(row)
    ids = [row.event_id for row in todo]
    statuses = get_event_statuses(ids)
    for start in range(0, len(todo), 4000):
        batch = todo[start : start + 4000]
        records = dict(mtxdb_engine.event_json_get([row.event_id for row in batch]))
        for row in batch:
            event_id = row.event_id
            record, status = records.get(event_id), statuses.get(event_id)
            if record is None or status is None:
                raise RuntimeError(f"{event_id} is in SQL but not in the store")
            rejected = row.rejection_reason is not None
            if (status.outlier, status.rejected) != (row.outlier, rejected):
                raise RuntimeError(
                    f"SQL and the store disagree on {event_id}. If a repair was"
                    " interrupted, `resume` it with the same plan"
                )
            room = rooms[row.room_id]
            metadata, body, _ = _decode_event_json_record(bytes(record))
            event = make_event_from_json(
                body, room.version, json.loads(metadata), row.rejection_reason
            )
            room.stored[event_id] = Stored(
                event=event,
                number=states.number(event_id),
                outlier=row.outlier,
                rejected=rejected,
                live=row.stream_ordering > 0,
                received=row.received_ts,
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
                stored.group, stored.state = saved, digests[saved]
        room.prepare()
    return list(rooms.values()), dict(unsupported)


def verdict_uses_descendant(room: Room, event_id: str) -> bool:
    """Whether a rejected event was judged on a membership of its sender which came
    after it."""
    stored = room.stored[event_id]
    if not stored.rejected or stored.state is None:
        return False
    key = room.states.key((EventTypes.Member, stored.event.sender))
    number = room.states.get(stored.state).get(key)
    return number is not None and room.descends(room.states.names[number], event_id)
