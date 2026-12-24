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

"""The embedded engine's `event_to_state_groups`: event_id -> state_group.

When the embedded engine is configured, new writes are mtxdb-exclusive; SQL rows
are only legacy input for the one-time migration. See
`_store_event_state_mappings_txn` in `events.py` and the partial-state rewrite in
`state.py`.

The mapping is a State-pool collection of its own, kept in sorted runs and keyed
by the event record's id. State-group ids are unique within one store, so a
process that needs two independent stores must give each its own mtxdb root.

Mappings can change: a partial-state event (fast join) gets its state group
rewritten once resolution completes. See `state.py`'s
`_update_state_for_partial_state_event_txn`.

Purging also asks the reverse question, "does any event still reference state
group X" (`get_referenced_state_groups`). A list of events per state group would
grow with room activity, so there is only a count per state group. The mapping
and the counts change in one mtxdb transaction, and a count moves only when a
mapping really changes, so every write here can safely be repeated. See
`set_event_state_groups` in `rust/src/database/mtxdb_syn.rs`.
"""

from __future__ import annotations

import logging
import time
from typing import TYPE_CHECKING

from synapse.storage.databases.embedded_engine import get_embedded_engine
from synapse.storage.databases.main import state_group_trace
from synapse.storage.databases.main.embedded_common import (
    ffi_batch_size,
    ffi_count,
    ffi_timing,
    mirror_timing,
    retry_on_contention,
)

if TYPE_CHECKING:
    from synapse.synapse_rust.mtxdb_engine import MtxdbTransaction

logger = logging.getLogger(__name__)


def put_event_to_state_group_batch(
    engine_name: str | None,
    rows: list[tuple[str, int]],
    transaction: "MtxdbTransaction | None" = None,
) -> None:
    """Point each `(event_id, state_group)`'s event at that state group.

    An event that already had another state group moves to the new one.

    With a `transaction` the change is published, or dropped, with its other
    writes. No reader sees it until then, this caller included.

    Does not sync() the embedded engine itself: the caller must arrange
    durability for the State pool.
    """
    if not rows:
        return
    with mirror_timing("put_event_to_state_group"):
        _et = time.monotonic()
        if transaction is not None:
            transaction.set_event_state_groups(rows)
        else:
            get_embedded_engine(engine_name).set_event_state_groups(rows)
        ffi_timing("ffi_set_event_state_groups", time.monotonic() - _et)


def repoint_event_state_group(
    engine_name: str | None,
    event_id: str,
    state_group: int,
) -> None:
    """Rewrite one event's state group."""
    with mirror_timing("repoint_event_state_group"):
        get_embedded_engine(engine_name).set_event_state_groups(
            [(event_id, state_group)]
        )
    if state_group_trace.enabled:
        state_group_trace.trace_repoint(event_id, state_group)


def get_state_group_for_events_batch(
    engine_name: str | None,
    event_ids: list[str],
    purpose: str = "read_batch",
) -> dict[str, int]:
    """Returns `event_id -> state_group` for every id found in the embedded
    engine; a missing id is simply absent from the result.
    """
    if state_group_trace.enabled:
        state_group_trace.trace_lookup(purpose, event_ids)
    batch_started = time.monotonic()
    with mirror_timing("get_event_to_state_group"):
        ffi_count("event_to_state_group_event_ids_requested", len(event_ids))
        ffi_count(f"event_to_state_group_{purpose}_items_requested", len(event_ids))
        ffi_batch_size("event_to_state_group", len(event_ids))
        engine = get_embedded_engine(engine_name)
        _et = time.monotonic()
        found = retry_on_contention(
            lambda: engine.get_event_state_groups(event_ids),
            label="event_to_state_group",
        )
        ffi_timing("ffi_get_event_state_groups", time.monotonic() - _et)
        out = {
            event_id: state_group
            for event_id, state_group in zip(event_ids, found)
            if state_group is not None
        }
        ffi_count("event_to_state_group_records_returned", len(out))
        ffi_count("event_to_state_group_misses", len(event_ids) - len(out))
        ffi_count(f"event_to_state_group_{purpose}_items_returned", len(out))
        ffi_count(
            f"event_to_state_group_{purpose}_items_missed", len(event_ids) - len(out)
        )
    # This is the end-to-end time for the operation represented by the
    # event_to_state_group_* counters and batch-size samples. The lower-level
    # ffi_get_event_state_groups timing remains available separately.
    ffi_timing("event_to_state_group_batch", time.monotonic() - batch_started)
    return out


def delete_event_to_state_group_batch(
    engine_name: str | None, event_ids: list[str]
) -> None:
    """Remove the events' mappings, and their references to state groups.

    Does not sync() the embedded engine itself: the caller must arrange
    durability for the State pool.
    """
    if not event_ids:
        return
    with mirror_timing("delete_event_to_state_group"):
        get_embedded_engine(engine_name).set_event_state_groups(
            [(event_id, None) for event_id in event_ids]
        )


def get_referenced_state_groups_batch(
    engine_name: str | None, state_groups: list[int]
) -> set[int]:
    """The subset of `state_groups` that at least one event references."""
    if not state_groups:
        return set()
    with mirror_timing("get_referenced_state_groups"):
        engine = get_embedded_engine(engine_name)
        _et = time.monotonic()
        counts = retry_on_contention(
            lambda: engine.get_state_group_refcounts(state_groups),
            label="event_to_state_group",
        )
        ffi_timing("ffi_get_state_group_refcounts", time.monotonic() - _et)
    return {group for group, count in zip(state_groups, counts) if count > 0}
