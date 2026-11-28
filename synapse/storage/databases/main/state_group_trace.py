"""Opt-in trace of `event_to_state_group` writes and lookups, for comparing
data layouts with `scripts-dev/state_group_locality.py`.

Off unless `SYNAPSE_STATE_GROUP_TRACE` names a path; each process appends JSON
lines to `<path>.<pid>`. The file holds event and room ids, so treat it like a
server log. No event content is recorded.
"""

import json
import os
import threading
import time
from collections.abc import Iterable
from typing import Any

_PATH = os.environ.get("SYNAPSE_STATE_GROUP_TRACE")
_lock = threading.Lock()

enabled = bool(_PATH)


def _write(records: Iterable[dict[str, Any]]) -> None:
    text = "".join(json.dumps(record) + "\n" for record in records)
    with _lock, open(f"{_PATH}.{os.getpid()}", "a", encoding="utf-8") as out:
        out.write(text)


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


def trace_lookup(purpose: str, event_ids: list[str]) -> None:
    _write([{"t": "lookup", "at": time.time(), "why": purpose, "ids": event_ids}])
