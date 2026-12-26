#
# This file is licensed under the Affero General Public License (AGPL) version 3.
#

"""Repair events whose stored state is proven wrong, from a plan someone reviewed.

    python -m synapse._scripts.event_state_repair --config homeserver.yaml plan FILE
    python -m synapse._scripts.event_state_repair --config homeserver.yaml check FILE
    python -m synapse._scripts.event_state_repair --config homeserver.yaml apply FILE \\
        --homeserver-is-stopped

`plan` writes every change that `event_states.py` can prove. Rooms can be taken out of
the file, but not single events: later ones rely on them. `check` and `apply` work out
the plan again for the rooms in the file, and refuse if anything at all differs.
`plan --state-only` leaves out the events whose verdict changes, so that these can be
repaired separately, with a second plan.

With `--gaps GAPS --answers ANSWERS`, `plan`, `check` and `apply` also use the events
which `event_gap_fill.py` got from other servers, after verifying them again. These are
only evidence and are never saved, so changes which would need one of them in the state
are left out. The plan names them, and `apply` needs the same files.

`apply` never changes an existing state group, since events share them. It points the
events at other ones, and leaves the current state of the room alone. The changes
to the store are published together, right before the SQL transaction commits. If it
stops between the two, `resume FILE --homeserver-is-stopped` finishes the job. Both
refuse if they can tell that something else uses the database. Back up both first: there
is no undo.
"""

import argparse
import hashlib
import json
import logging
import os
from collections import Counter, defaultdict
from collections.abc import Awaitable, Callable, Collection

import attr
import yaml

from twisted.internet import defer

from synapse._scripts.event_states import (
    Digest,
    EventRow,
    ResolverErrors,
    Room,
    States,
    load_rooms,
)
from synapse._scripts.state_repair import RepairHomeserver, reactor
from synapse.api.constants import EventTypes
from synapse.config.homeserver import HomeServerConfig
from synapse.events import EventBase
from synapse.events.snapshot import EventContext
from synapse.server import HomeServer
from synapse.storage.database import LoggingTransaction, make_conn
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
from synapse.storage.databases.main.events_worker import EventRedactBehaviour
from synapse.storage.engines import PostgresEngine, create_engine
from synapse.synapse_rust import mtxdb_engine
from synapse.types import JsonDict
from synapse.util.json import json_encoder

logger = logging.getLogger("synapse_event_state_repair")

PLAN_VERSION = 1

# Adds events from elsewhere to rooms, as evidence.
Fill = Callable[[list[Room]], Awaitable[list[Room]]]


class RepairRefused(Exception):
    """The repair was not started, and nothing was changed."""


class RepairUnfinished(Exception):
    """The store was changed, but SQL may not have been."""


def _state_hash(states: States, digest: Digest) -> str:
    entries = sorted(
        (*states.key_names[key], states.names[event])
        for key, event in states.get(digest).items()
    )
    return hashlib.sha256(json.dumps(entries).encode()).hexdigest()


def build_plan(
    rooms: Collection[Room], found: dict[str, list[str]] | None = None
) -> JsonDict:
    """Every change which is proven. Recomputes the rooms.

    Args:
        found: The events in each room which the server does not have.
    """
    plan: dict[str, list[JsonDict]] = {}
    found = found or {}
    for room in rooms:
        room.recompute_all()
        states = room.states
        not_ours = {states.number(event_id) for event_id in found.get(room.room_id, ())}
        for event_id, result in room.results.items():
            stored = room.stored[event_id]
            if stored.number in not_ours:
                continue
            if result.basis != "complete" or result.support not in (
                "proven",
                "inherited",
            ):
                continue
            assert stored.state is not None
            assert result.state is not None and result.before is not None
            old, new = states.get(stored.state), states.get(result.state)
            if not not_ours.isdisjoint(
                [*new.values(), *states.get(result.before).values()]
            ):
                logger.warning(
                    "Left out %s: its state has an event which we do not have", event_id
                )
                continue

            def name(state: dict[int, int], key: int) -> str | None:
                return states.names[state[key]] if key in state else None

            change = {
                "event_id": event_id,
                "type": stored.event.type,
                "evidence": result.evidence,
                "support": result.support,
                "origin": result.origin,
                "state_group": stored.group,
                "state": [
                    _state_hash(states, stored.state),
                    _state_hash(states, result.state),
                ],
                "state_changes": sorted(
                    [*states.key_names[key], name(old, key), name(new, key)]
                    for key in old.keys() | new.keys()
                    if old.get(key) != new.get(key)
                ),
                "rejected": [stored.rejected, result.rejected],
            }
            if stored.event.is_state():
                # The server saves which event it replaced, from the state before it.
                key = states.key((stored.event.type, stored.event.state_key))
                change["replaces"] = [
                    stored.event.unsigned.get("replaces_state"),
                    name(states.get(result.before), key),
                ]
            plan.setdefault(room.room_id, []).append(change)
    built = {"version": PLAN_VERSION, "state_only": False, "rooms": plan}
    if any(found.values()):
        built["evidence"] = {room_id: ids for room_id, ids in found.items() if ids}
    return built


def compare_plans(reviewed: JsonDict, computed: JsonDict) -> None:
    """Raise `RepairRefused` unless both are the same."""
    problems = []

    def evidence(plan: JsonDict) -> JsonDict:
        # Rooms can be left out of a plan, after which theirs does not matter.
        rooms = plan.get("evidence", {})
        return {r: rooms[r] for r in reviewed["rooms"] if r in rooms}

    if evidence(reviewed) != evidence(computed):
        problems.append("the events from other servers are not the ones in the plan")
    for room_id, changes in reviewed["rooms"].items():
        wanted = {change["event_id"]: change for change in changes}
        if len(wanted) != len(changes):
            problems.append(f"{room_id}: an event is in the plan twice")
        found = {
            change["event_id"]: change for change in computed["rooms"].get(room_id, ())
        }
        for event_id in wanted.keys() | found.keys():
            if event_id not in found:
                problems.append(f"{event_id}: in the plan, but no longer proven")
            elif event_id not in wanted:
                problems.append(f"{event_id}: proven, but not in the plan")
            elif wanted[event_id] != found[event_id]:
                problems.append(f"{event_id}: the change is not the one in the plan")
    if problems:
        shown = "\n  ".join(sorted(problems)[:20])
        if not any(computed["rooms"].get(room_id) for room_id in reviewed["rooms"]):
            shown += (
                "\nNothing is left to repair in these rooms. If the plan was applied,"
                " `resume` checks its result and finishes it if it was interrupted"
            )
        raise RepairRefused(
            f"{len(problems)} differences from the reviewed plan:\n  {shown}"
        )


def without_verdict_changes(plan: JsonDict) -> JsonDict:
    """The plan with only the events which stay accepted, or rejected.

    The other events do not need the ones left out: `refuse_unsupported` only allows
    these to be events which cannot change the state of the room.
    """
    refuse_unsupported(plan)
    rooms = {
        room_id: [c for c in changes if c["rejected"][0] == c["rejected"][1]]
        for room_id, changes in plan["rooms"].items()
    }
    return {
        **plan,
        "state_only": True,
        "rooms": {room_id: changes for room_id, changes in rooms.items() if changes},
    }


def refuse_unsupported(plan: JsonDict) -> None:
    for changes in plan["rooms"].values():
        for change in changes:
            old, new = change["rejected"]
            if old == new:
                continue
            # These also change which state or redactions apply elsewhere.
            if new or "replaces" in change or change["type"] == EventTypes.Redaction:
                raise RepairRefused(
                    f"{change['event_id']}: this change of verdict is not supported"
                )


def _event_rows_txn(
    txn: LoggingTransaction, room_ids: Collection[str] | None
) -> list[EventRow]:
    rows = []
    # A partial-state room's local history and state are incomplete. Do not
    # recompute from them, even for events whose own ancestry looks complete:
    # their stored state may be a partial placeholder, not a wrong answer.
    where = "WHERE e.room_id NOT IN (SELECT room_id FROM partial_state_rooms)"
    args = []
    if room_ids is not None:
        placeholders = ", ".join("?" for _ in room_ids)
        where += f" AND e.room_id IN ({placeholders})"
        args = list(room_ids)
    txn.execute(
        f"""
        SELECT e.event_id, e.room_id, r.room_version, e.stream_ordering,
            e.received_ts, e.outlier, e.rejection_reason
        FROM events AS e JOIN rooms AS r USING (room_id) {where}
        ORDER BY e.stream_ordering
        """,
        args,
    )
    for event_id, room_id, version, stream, received, outlier, reason in txn:
        rows.append(
            EventRow(
                event_id=event_id,
                room_id=room_id,
                room_version=version,
                stream_ordering=stream,
                received_ts=received or 0,
                outlier=bool(outlier),
                rejection_reason=reason,
            )
        )
    return rows


async def _load(
    hs: HomeServer, room_ids: Collection[str] | None
) -> tuple[list[Room], dict[str, int]]:
    return load_rooms(
        await hs.get_datastores().main.db_pool.runInteraction(
            "event_state_repair_rows", _event_rows_txn, room_ids
        )
    )


def _room_state_txn(txn: LoggingTransaction) -> list[set[tuple]]:
    """What a repair may not change in SQL."""
    result = []
    for sql in (
        "SELECT room_id, event_id FROM event_forward_extremities",
        "SELECT room_id, event_id FROM event_backward_extremities",
        "SELECT room_id, type, state_key, event_id, membership"
        " FROM current_state_events",
        "SELECT room_id, user_id, event_id, membership FROM local_current_membership",
        "SELECT room_id, user_id, event_id, membership FROM room_memberships",
        "SELECT event_id, stream_ordering, topological_ordering, outlier FROM events",
        "SELECT stream_id, room_id, event_id FROM current_state_delta_stream",
    ):
        txn.execute(sql)
        result.append(set(txn))
    return result


class _Snapshot:
    """What the store has for every event."""

    def __init__(self, event_ids: list[str]) -> None:
        self.groups = dict(
            zip(event_ids, mtxdb_engine.get_event_state_groups(event_ids))
        )
        self.statuses = get_event_statuses(event_ids)
        self.records: dict[str, bytes] = {}
        self.metadata: dict[str, tuple[str, int | None]] = {}
        for start in range(0, len(event_ids), 4000):
            for event_id, record in mtxdb_engine.event_json_get(
                event_ids[start : start + 4000]
            ):
                metadata, body, version = _decode_event_json_record(
                    bytes(record or b"")
                )
                self.metadata[event_id] = (metadata, version)
                self.records[event_id] = hashlib.sha256(body.encode()).digest()


async def _target_groups(
    hs: HomeServer, rooms: Collection[Room], plan: JsonDict, made: list[int]
) -> dict[str, int]:
    """The state group for each event, made if the room does not have it yet.

    Adds the ones which it makes to `made`.
    """
    stores = hs.get_datastores()
    pending = {
        group
        for (group,) in await stores.state.db_pool.simple_select_list(
            "state_groups_pending_deletion", None, ("state_group",)
        )
    }
    targets: dict[str, int] = {}
    for room in rooms:
        existing: dict[Digest, int] = {}
        for stored in room.stored.values():
            if stored.state is not None and stored.group not in pending:
                assert stored.group is not None
                existing.setdefault(stored.state, stored.group)
        for change in plan["rooms"][room.room_id]:
            event_id = change["event_id"]
            state = room.results[event_id].state
            assert state is not None
            if state not in existing:
                names = room.states.key_names, room.states.names
                existing[state] = await stores.state.store_state_group(
                    event_id,
                    room.room_id,
                    room.version,
                    # Do not build on the state group which is wrong.
                    prev_group=None,
                    delta_ids=None,
                    current_state_ids={
                        names[0][key]: names[1][event]
                        for key, event in room.states.get(state).items()
                    },
                )
                made.append(existing[state])
            targets[event_id] = existing[state]
    return targets


def _corrected_bodies(plan: JsonDict) -> list[tuple[str, str, str, str, int | None]]:
    """The records of the state events which name the wrong event as replaced."""
    rows = []
    for room_id, changes in plan["rooms"].items():
        for change in changes:
            old, new = change.get("replaces", (None, None))
            if old == new:
                continue
            event_id = change["event_id"]
            ((_, record),) = mtxdb_engine.event_json_get([event_id])
            metadata, body, version = _decode_event_json_record(bytes(record or b""))
            event = json.loads(body)
            if json_encoder.encode(event) != body:
                raise RepairRefused(f"{event_id}: cannot rewrite its JSON unchanged")
            unsigned = event.setdefault("unsigned", {})
            unsigned.pop("replaces_state", None)
            if new is not None:
                unsigned["replaces_state"] = new
            rows.append(
                (event_id, room_id, metadata, json_encoder.encode(event), version)
            )
    return rows


async def _remove_groups(hs: HomeServer, groups: list[int]) -> None:
    """Remove state groups which nothing uses, after a failure."""
    if not groups:
        return
    state = hs.get_datastores().state

    def remove_txn(txn: LoggingTransaction) -> None:
        for table, column in (
            ("state_groups_state", "state_group"),
            ("state_group_edges", "state_group"),
            ("state_groups", "id"),
        ):
            state.db_pool.simple_delete_many_txn(txn, table, column, groups, {})

    await state.db_pool.runInteraction("event_state_repair_undo", remove_txn)
    by_room = defaultdict(list)
    for group, prefix in zip(groups, mtxdb_engine.get_room_index(groups)):
        if prefix is not None:
            by_room[bytes(prefix)].append(group)
    for prefix, in_room in by_room.items():
        mtxdb_engine.delete_state_hamt_roots_for_room(prefix, in_room)


async def _write(
    hs: HomeServer,
    targets: dict[str, int],
    bodies: list[tuple[str, str, str, str, int | None]],
    accepted: Collection[EventBase],
) -> None:
    """Point the events at their state groups, and mark some as accepted."""
    stores = hs.get_datastores()
    store, persist = stores.main, stores.persist_events
    assert persist is not None
    engine = store._embedded_db_engine

    def write_txn(txn: LoggingTransaction) -> None:
        # Doing this again, after a failure to commit, has the same result.
        store.db_pool.simple_delete_many_txn(
            txn, "event_to_state_groups", "event_id", list(targets), {}
        )
        staged = mtxdb_engine.begin_transaction()
        if staged is None:
            raise RepairRefused("the store has no write-ahead log")
        committing = False
        try:
            for event in accepted:
                store.mark_event_rejected_txn(txn, event.event_id, None)
                # Rejected events are saved without these.
                persist._persist_event_edges_txn(txn, [event], mtxdb_txn=staged)
                pair = (event, EventContext.for_outlier(hs.get_storage_controllers()))
                persist._update_metadata_tables_txn(
                    txn,
                    events_and_contexts=[pair],
                    all_events_and_contexts=[pair],
                    inhibit_local_membership_updates=True,
                    mtxdb_txn=staged,
                )
                # That cached the event as it was read, still rejected.
                store.invalidate_get_event_cache_after_txn(txn, event.event_id)
            if accepted:
                patch_event_statuses(
                    [event.event_id for event in accepted],
                    rejected=False,
                    transaction=staged,
                )
            if bodies:
                put_event_json_batch(engine, bodies, transaction=staged)
            put_event_to_state_group_batch(
                engine, list(targets.items()), transaction=staged
            )
            # The last step before SQL commits, as when the server saves events.
            committing = True
            staged.commit()
            # SQL must never have a repair which the store can still lose: `resume`
            # can only finish the opposite.
            mtxdb_engine.sync()
        except BaseException:
            if not committing:
                staged.abort()
            raise

    await store.db_pool.runInteraction("event_state_repair", write_txn)


async def _events_to_accept(hs: HomeServer, plan: JsonDict) -> list[EventBase]:
    wanted = [
        change["event_id"]
        for changes in plan["rooms"].values()
        for change in changes
        if change["rejected"] == [True, False]
    ]
    events = await hs.get_datastores().main.get_events_as_list(
        wanted, redact_behaviour=EventRedactBehaviour.as_is, allow_rejected=True
    )
    if len(events) != len(wanted):
        raise RepairRefused("could not read the events to accept")
    return events


async def resume_plan(hs: HomeServer, reviewed: JsonDict) -> JsonDict:
    """Finish a plan which changed the store but did not get to commit SQL."""
    _check_format(reviewed)
    store = hs.get_datastores().main
    changes = {c["event_id"]: c for room in reviewed["rooms"].values() for c in room}
    rows = await store.db_pool.runInteraction(
        "event_state_repair_rows", _event_rows_txn, list(reviewed["rooms"])
    )
    accepted = {i for i, c in changes.items() if c["rejected"] == [True, False]}
    waiting = {row.event_id for row in rows if row.rejection_reason} & accepted
    statuses = get_event_statuses(list(accepted))
    if any(i not in statuses or statuses[i].rejected for i in accepted):
        raise RepairRefused("the store does not have the result of this plan")
    # As SQL will be.
    rooms, _ = load_rooms(
        [
            attr.evolve(row, rejection_reason=None) if row.event_id in waiting else row
            for row in rows
        ]
    )
    stored = {i: (room, event) for room in rooms for i, event in room.stored.items()}
    for event_id, change in changes.items():
        if event_id not in stored:
            raise RepairRefused(f"{event_id}: not found")
        room, event = stored[event_id]
        if (
            event.state is None
            or _state_hash(room.states, event.state) != change["state"][1]
            or event.rejected != change["rejected"][1]
            or (
                "replaces" in change
                and event.event.unsigned.get("replaces_state") != change["replaces"][1]
            )
        ):
            raise RepairRefused(
                f"{event_id}: the store does not have the result of this plan"
            )
    remaining = {
        change["event_id"]
        for in_room in build_plan(rooms)["rooms"].values()
        for change in in_room
    }
    if remaining & changes.keys():
        raise RepairRefused("the result of this plan is not right for these events")
    events = await _events_to_accept(hs, reviewed) if waiting else []
    # All of it again but the bodies: the store has these already, SQL may not.
    await _write(
        hs,
        {
            event_id: group
            for event_id in changes
            if (group := stored[event_id][1].group) is not None
        },
        [],
        [event for event in events if event.event_id in waiting],
    )
    return {"events": len(changes), "accepted in SQL": len(waiting)}


async def apply_plan(
    hs: HomeServer, reviewed: JsonDict, fill: Fill | None = None
) -> JsonDict:
    """Check the plan and carry it out. Returns a summary."""
    rooms, plan = await check_plan(hs, reviewed, fill)
    store = hs.get_datastores().main
    bodies = _corrected_bodies(plan)
    accepted_events = await _events_to_accept(hs, plan)
    accepted = {event.event_id for event in accepted_events}

    all_ids = await store.db_pool.simple_select_onecol(
        "events", None, "event_id", desc="event_state_repair_ids"
    )
    before = _Snapshot(all_ids)
    sql_before = await store.db_pool.runInteraction("event_state", _room_state_txn)

    # Nothing uses new state groups until the events are pointed at them.
    made: list[int] = []
    targets: dict[str, int] = {}
    try:
        targets = await _target_groups(hs, rooms, plan, made)
        await _write(hs, targets, bodies, accepted_events)
    except Exception as e:
        if targets and mtxdb_engine.get_event_state_groups(list(targets)) == list(
            targets.values()
        ):
            raise RepairUnfinished(
                f"the store was changed, but SQL may not have been: {e}"
            ) from e
        try:
            await _remove_groups(hs, made)
        except Exception:
            # Harmless, as nothing uses them. What went wrong first matters more.
            logger.exception("Could not remove the new state groups %s", made)
        raise

    after = _Snapshot(all_ids)
    problems = []
    rewritten = {row[0] for row in bodies}
    for event_id in all_ids:
        if after.groups[event_id] != targets.get(event_id, before.groups[event_id]):
            problems.append(f"{event_id}: unexpected state group")
        old = before.statuses[event_id]
        if after.statuses[event_id] != (
            old._replace(rejected=False) if event_id in accepted else old
        ):
            problems.append(f"{event_id}: unexpected status")
        if (after.records[event_id] != before.records[event_id]) != (
            event_id in rewritten
        ):
            problems.append(f"{event_id}: unexpected body")
        if after.metadata[event_id] != before.metadata[event_id]:
            problems.append(f"{event_id}: unexpected metadata")
    if sql_before != await store.db_pool.runInteraction("event_state", _room_state_txn):
        problems.append("the current state, extremities or timeline changed")
    if problems:
        shown = "\n  ".join(problems[:20])
        raise RuntimeError(f"the repair went wrong, restore the backups:\n  {shown}")
    groups = {before.groups[event_id] for event_id in all_ids}
    return {
        "events": len(targets),
        "accepted": len(accepted),
        "replaced event corrected": len(bodies),
        "state groups made": len(set(targets.values()) - groups),
        "state groups reused": len(set(targets.values()) & groups),
    }


def _check_change(room_id: str, change: object) -> None:
    """Check one plan entry has the exact shape this tool writes."""
    if not isinstance(change, dict):
        raise RepairRefused(f"{room_id}: a change is not an object")
    for field in ("event_id", "type", "evidence", "support", "origin"):
        if not isinstance(change.get(field), str):
            raise RepairRefused(f"{room_id}: a change has no valid {field}")
    if not change.get("event_id"):
        raise RepairRefused(f"{room_id}: a change has an empty event ID")
    if not isinstance(change.get("state_group"), int) or isinstance(
        change["state_group"], bool
    ):
        raise RepairRefused(f"{room_id}: a change has no valid state group")
    state = change.get("state")
    if (
        not isinstance(state, list)
        or len(state) != 2
        or not all(isinstance(value, str) for value in state)
    ):
        raise RepairRefused(f"{room_id}: a change has no valid state hashes")
    rejected = change.get("rejected")
    if (
        not isinstance(rejected, list)
        or len(rejected) != 2
        or not all(isinstance(value, bool) for value in rejected)
    ):
        raise RepairRefused(f"{room_id}: a change has no valid verdicts")
    changes = change.get("state_changes")
    if not isinstance(changes, list):
        raise RepairRefused(f"{room_id}: a change has no valid state changes")
    for entry in changes:
        if (
            not isinstance(entry, list)
            or len(entry) != 4
            or not isinstance(entry[0], str)
            or not isinstance(entry[1], str)
            or not (entry[2] is None or isinstance(entry[2], str))
            or not (entry[3] is None or isinstance(entry[3], str))
        ):
            raise RepairRefused(f"{room_id}: a change has an invalid state change")
    if "replaces" in change:
        replaces = change["replaces"]
        if (
            not isinstance(replaces, list)
            or len(replaces) != 2
            or not all(value is None or isinstance(value, str) for value in replaces)
        ):
            raise RepairRefused(f"{room_id}: a change has invalid replaces values")


def _check_format(reviewed: JsonDict) -> None:
    if not isinstance(reviewed, dict):
        raise RepairRefused("the plan is not complete")
    if reviewed.get("version") != PLAN_VERSION:
        raise RepairRefused("the plan was written by another version of this tool")
    if not isinstance(reviewed.get("state_only"), bool) or not isinstance(
        reviewed.get("rooms"), dict
    ):
        raise RepairRefused("the plan is not complete")
    if not reviewed["rooms"]:
        raise RepairRefused("the plan is empty")
    for room_id, changes in reviewed["rooms"].items():
        if not isinstance(room_id, str) or not isinstance(changes, list) or not changes:
            raise RepairRefused("the plan is not complete")
        for change in changes:
            _check_change(room_id, change)
            if (
                reviewed["state_only"]
                and change["rejected"][0] != change["rejected"][1]
            ):
                raise RepairRefused(
                    f"{change['event_id']}: a state-only plan changes a verdict"
                )
    refuse_unsupported(reviewed)


async def _fill(
    rooms: list[Room], fill: Fill | None
) -> tuple[list[Room], dict[str, list[str]]]:
    """Returns the rooms with the events from elsewhere, and which these are."""
    if fill is None:
        return rooms, {}
    ours = {room.room_id: room.stored.keys() for room in rooms}
    filled = await fill(rooms)
    return filled, {
        room.room_id: sorted(room.stored.keys() - ours[room.room_id]) for room in filled
    }


async def check_plan(
    hs: HomeServer, reviewed: JsonDict, fill: Fill | None = None
) -> tuple[list[Room], JsonDict]:
    """Work out the plan again for its rooms, and refuse if it differs."""
    _check_format(reviewed)
    if "evidence" in reviewed and fill is None:
        raise RepairRefused("this plan needs `--gaps` and `--answers`")
    loaded, _ = await _load(hs, list(reviewed["rooms"]))
    rooms, found = await _fill(loaded, fill)
    computed = build_plan(rooms, found)
    refuse_unsupported(computed)
    if reviewed["state_only"]:
        computed = without_verdict_changes(computed)
    compare_plans(reviewed, computed)
    return rooms, computed


async def make_plan(hs: HomeServer, fill: Fill | None = None) -> JsonDict:
    loaded, unsupported = await _load(hs, None)
    for version, count in unsupported.items():
        logger.warning("Left out %d events in rooms of version %s", count, version)
    return build_plan(*await _fill(loaded, fill))


def summary(plan: JsonDict) -> JsonDict:
    changes = [change for room in plan["rooms"].values() for change in room]
    verdicts = Counter(tuple(change["rejected"]) for change in changes)
    return {
        "rooms": len(plan["rooms"]),
        "events": len(changes),
        "to accept": verdicts[True, False],
        "to reject": verdicts[False, True],
        "replaced event to correct": sum(
            len(set(change.get("replaces", ()))) == 2 for change in changes
        ),
    }


def refuse_if_running(config: HomeServerConfig) -> None:
    """Refuse if something else uses the database. Call this before we do."""
    if config.server.pid_file and os.path.exists(config.server.pid_file):
        with open(config.server.pid_file, encoding="utf-8") as f:
            pid = f.read().strip()
        if pid.isdecimal() and int(pid) > 0:
            try:
                os.kill(int(pid), 0)
            except ProcessLookupError:
                pass
            except PermissionError:
                raise RepairRefused(f"the server is running, as process {pid}")
            else:
                raise RepairRefused(f"the server is running, as process {pid}")

    for db_config in config.database.databases:
        engine = create_engine(db_config.config)
        if not isinstance(engine, PostgresEngine):
            continue
        conn = make_conn(
            db_config=db_config,
            engine=engine,
            default_txn_name="event_state_repair_running",
            server_name=config.server.server_name,
        )
        try:
            txn = conn.cursor()
            # The database's own processes have no user.
            txn.execute(
                "SELECT pid FROM pg_stat_activity WHERE datname = current_database()"
                " AND usesysid IS NOT NULL AND pid <> pg_backend_pid()"
            )
            pids = sorted(pid for (pid,) in txn)
            txn.close()
        finally:
            conn.close()
        if pids:
            raise RepairRefused(
                "the server, or something else, is connected to the database"
                f" {db_config.name!r}: Postgres processes {pids}"
            )


def write_plan(plan: JsonDict, path: str) -> None:
    """Write a new file which only this user can read."""
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8") as out:
        json.dump(plan, out, indent=1, sort_keys=True)
        out.write("\n")


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Repair events whose stored state is proven wrong."
    )
    parser.add_argument("--config", type=argparse.FileType("r"), required=True)
    parser.add_argument("command", choices=("plan", "check", "apply", "resume"))
    parser.add_argument("plan", help="The plan to write or use.")
    parser.add_argument(
        "--state-only",
        action="store_true",
        help="Leave events whose verdict changes out of the new plan.",
    )
    parser.add_argument("--homeserver-is-stopped", action="store_true")
    parser.add_argument("--gaps", help="The list which `event_gap_fill.py` wrote.")
    parser.add_argument("--answers", help="The answers which `event_gap_fill.py` got.")
    args = parser.parse_args()
    if bool(args.gaps) != bool(args.answers):
        parser.error("--gaps and --answers go together")
    if args.gaps and args.command == "resume":
        parser.error("`resume` does not need --gaps and --answers")
    if args.command in ("apply", "resume") and not args.homeserver_is_stopped:
        parser.error(
            "this requires --homeserver-is-stopped, and backups of SQL and mtxdb"
        )
    if args.state_only and args.command != "plan":
        parser.error("--state-only is for `plan`: the file says which kind it is")
    logging.basicConfig(level=logging.WARNING)
    logging.getLogger("synapse.state.v2").addHandler(ResolverErrors(logging.ERROR))

    config = HomeServerConfig()
    config.parse_config_dict(yaml.safe_load(args.config), "", "")
    if args.command in ("apply", "resume"):
        try:
            refuse_if_running(config)
        except RepairRefused as e:
            raise SystemExit(f"Refused, nothing was changed: {e}")
    hs = RepairHomeserver(config)
    hs.setup()

    failure: list[str] = []

    async def command() -> JsonDict:
        fill = None
        if args.gaps:
            # That module uses this one.
            from synapse._scripts.event_gap_fill import read_evidence

            fill = read_evidence(hs, args.gaps, args.answers)
        if args.command == "plan":
            plan = await make_plan(hs, fill)
            if args.state_only:
                plan = without_verdict_changes(plan)
            write_plan(plan, args.plan)
            return summary(plan)
        with open(args.plan, encoding="utf-8") as f:
            reviewed = json.load(f)
        if args.command == "check":
            return summary((await check_plan(hs, reviewed, fill))[1])
        if args.command == "resume":
            return await resume_plan(hs, reviewed)
        return await apply_plan(hs, reviewed, fill)

    async def run() -> None:
        try:
            print(json.dumps(await command(), indent=2))
        except RepairRefused as e:
            failure.append(f"Refused, nothing was changed: {e}")
        except RepairUnfinished as e:
            logger.exception("The command failed")
            failure.append(f"Unfinished, run `resume` with the same plan: {e}")
        except Exception as e:
            logger.exception("The command failed")
            failure.append(f"Failed: {e}")
        finally:
            reactor.stop()

    hs.get_clock().call_when_running(lambda: defer.ensureDeferred(run()))
    reactor.run()
    if failure:
        raise SystemExit(failure[0])


if __name__ == "__main__":
    main()
