"""Seed the export-data CI mtxdb with events and state groups from its SQLite fixture.

The checked-in database predates mtxdb and is at an old schema version, so this
reads it directly instead of starting a homeserver on it. The records go through
Synapse's own event-record writer and are read back. The format marker is
written last, so a store that was only partly seeded is refused.
"""

import argparse
import json
import sqlite3
from contextlib import closing

import yaml

from synapse.storage.databases.main.embedded_event_json import (
    get_event_json_batch,
    put_event_json_batch,
)
from synapse.storage.databases.main.embedded_event_status import get_event_statuses
from synapse.storage.databases.main.embedded_event_to_state_group import (
    get_state_group_for_events_batch,
    put_event_to_state_group_batch,
)
from synapse.synapse_rust import mtxdb_engine

_BATCH_SIZE = 1000

_SELECT_EVENTS = """
    SELECT e.event_id, e.room_id, ej.internal_metadata, ej.json,
           ej.format_version, e.outlier, r.event_id IS NOT NULL
    FROM events AS e
    LEFT JOIN event_json AS ej USING (event_id)
    LEFT JOIN rejections AS r USING (event_id)
    ORDER BY e.event_id
"""


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--config", required=True, help="Export config with mtxdb enabled."
    )
    args = parser.parse_args()
    with open(args.config, encoding="utf-8") as config_file:
        config = yaml.safe_load(config_file)

    mtxdb_engine.open_client(config["embedded_db"]["path"])
    count = 0
    with closing(sqlite3.connect(config["database"]["args"]["database"])) as db:
        cursor = db.execute(_SELECT_EVENTS)
        while rows := cursor.fetchmany(_BATCH_SIZE):
            missing = [row[0] for row in rows if row[2] is None or row[3] is None]
            if missing:
                raise RuntimeError(f"fixture events have no JSON: {missing[:10]}")

            # An event with no format version is in the original format.
            events = [
                (event_id, room_id, metadata, body, version or 1)
                for event_id, room_id, metadata, body, version, _, _ in rows
            ]
            statuses = {
                event_id: (
                    bool(outlier),
                    bool(rejected),
                    bool(json.loads(metadata).get("soft_failed", False)),
                )
                for event_id, _, metadata, _, _, outlier, rejected in rows
            }
            put_event_json_batch("mtxdb", events, statuses=statuses)

            event_ids = list(statuses)
            stored = get_event_json_batch("mtxdb", event_ids)
            stored_statuses = get_event_statuses(event_ids)
            for event_id, _, metadata, body, version in events:
                record = stored.get(event_id)
                if (
                    record is None
                    or json.loads(record[0]) != json.loads(metadata)
                    or tuple(record[1:]) != (body, version)
                    or stored_statuses.get(event_id) != statuses[event_id]
                ):
                    raise RuntimeError(f"{event_id} did not read back: {record}")
            count += len(rows)

        groups = db.execute(
            "SELECT event_id, state_group FROM event_to_state_groups"
        ).fetchall()
        put_event_to_state_group_batch("mtxdb", groups)
        event_ids = [event_id for event_id, _ in groups]
        if get_state_group_for_events_batch("mtxdb", event_ids) != dict(groups):
            raise RuntimeError("the event to state group mapping did not read back")

    # The records must be durable before the marker makes the store usable.
    mtxdb_engine.sync()
    mtxdb_engine.format_marker_put()
    print(
        f"Imported and verified {count} events and {len(groups)} state group mappings"
    )


if __name__ == "__main__":
    main()
