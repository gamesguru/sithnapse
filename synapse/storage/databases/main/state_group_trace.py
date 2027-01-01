"""Opt-in trace of `event_to_state_group` writes and lookups, for comparing
data layouts with `scripts-dev/state_group_locality.py`.

Off unless `SYNAPSE_STATE_GROUP_TRACE` names a path; each process appends JSON
lines to `<path>.<pid>`. The file holds event and room ids, so treat it like a
server log. No event content is recorded.
"""

import json
import logging
import os
import threading
import time
from collections.abc import Iterable
from typing import Any, TextIO

_PATH = os.environ.get("SYNAPSE_STATE_GROUP_TRACE")
logger = logging.getLogger(__name__)
_lock = threading.Lock()
_handles: dict[int, TextIO] = {}

enabled = bool(_PATH)


def _write(records: Iterable[dict[str, Any]]) -> None:
    global enabled
    if not enabled:
        return
    text = "".join(json.dumps(record) + "\n" for record in records)
    if not text:
        return
    pid = os.getpid()
    with _lock:
        out = _handles.get(pid)
        try:
            if out is None:
                out = open(f"{_PATH}.{pid}", "a", encoding="utf-8")
                _handles[pid] = out
            out.write(text)
            # A container can be killed between writes; flush each line so the
            # trace does not lose its tail.
            out.flush()
        except Exception:
            enabled = False
            logger.exception("Failed writing state group trace; disabling tracing")


def trace_events(rows: Iterable[tuple[str, str, int, list[str], int]]) -> None:
    """`rows`: `(event_id, room_id, depth, prev_event_ids, state_group)`."""
    _write(
        {
            "t": "event",
            "id": event_id,
            "room": room_id,
            "depth": depth,
            "prev": prev,
            "sg": state_group,
        }
        for event_id, room_id, depth, prev, state_group in rows
    )


def trace_repoint(event_id: str, state_group: int) -> None:
    """An existing event's mapping was rewritten to a new state group."""
    _write([{"t": "repoint", "at": time.time(), "id": event_id, "sg": state_group}])


def trace_lookup(purpose: str, event_ids: list[str]) -> None:
    _write([{"t": "lookup", "at": time.time(), "why": purpose, "ids": event_ids}])
