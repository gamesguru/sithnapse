#
# This file is licensed under the Affero General Public License (AGPL) version 3.
#
# Copyright (C) 2026 New Vector, Ltd
#
# This program is free software: you can redistribute it and/or modify
# it under the terms of the GNU Affero General Public License as
# published by the Free Software Foundation, either version 3 of the
# License, or (at your option) any later version.
#
# See the GNU Affero General Public License for more details:
# <https://www.gnu.org/licenses/agpl-3.0.html>.
#

"""Startup check that no data is left in the SQL tables mtxdb replaced.

With mtxdb on, event bodies, event-to-state-group mappings and room state are
read only from mtxdb. Anything still held only in SQL would silently look
missing, so the server must not start until it has been moved.

`synapse_port_db` does not run this check: it copies these tables with mtxdb off.
"""

from typing import TYPE_CHECKING

from synapse.storage.database import LoggingTransaction
from synapse.storage.databases.embedded_engine import get_embedded_engine
from synapse.storage.databases.main.embedded_event_to_state_group import (
    get_referenced_state_groups_batch,
)
from synapse.synapse_rust.mtxdb_engine import (
    refresh_state_hamt_collections_for_groups,
)

if TYPE_CHECKING:
    from synapse.server import HomeServer

MAIN_TABLES = ("event_json", "event_to_state_groups")
STATE_TABLES = ("state_groups_state", "state_hamt_roots", "state_hamt_nodes")

_TABLE_QUERIES = {
    "event_json": "SELECT 1 FROM event_json LIMIT 1",
    "event_to_state_groups": "SELECT 1 FROM event_to_state_groups LIMIT 1",
    "state_groups_state": "SELECT 1 FROM state_groups_state LIMIT 1",
    "state_hamt_roots": "SELECT 1 FROM state_hamt_roots LIMIT 1",
    "state_hamt_nodes": "SELECT 1 FROM state_hamt_nodes LIMIT 1",
}

_ROOT_CHECK_BATCH_SIZE = 1000


class LegacySqlDataError(Exception):
    """SQL still holds data which this version reads only from mtxdb."""


async def check_no_legacy_sql_data(hs: "HomeServer") -> None:
    """Refuse startup if any data has not been moved from SQL to mtxdb.

    Raises:
        LegacySqlDataError: if a replaced table has rows, or the room state
            backfill is pending and a state group which an event uses has no
            root in mtxdb.
    """

    def non_empty_tables_txn(
        txn: LoggingTransaction, tables: tuple[str, ...]
    ) -> list[str]:
        found = []
        for table in tables:
            txn.execute(_TABLE_QUERIES[table])
            if txn.fetchone() is not None:
                found.append(table)
        return found

    stores = hs.get_datastores()
    non_empty = await stores.main.db_pool.runInteraction(
        "check_legacy_main_tables", non_empty_tables_txn, MAIN_TABLES
    )
    non_empty += await stores.state.db_pool.runInteraction(
        "check_legacy_state_tables", non_empty_tables_txn, STATE_TABLES
    )
    if non_empty:
        message = (
            f"These SQL tables still have rows: {', '.join(non_empty)}. This version "
            "reads that data only from mtxdb and does not move it there. Refusing to "
            "start: upgrading this database is not supported. Do not empty these "
            "tables without first verifying that mtxdb has a complete copy."
        )
        if "state_groups_state" in non_empty:
            message += (
                " Rows in state_groups_state may instead be copies left behind when "
                "an earlier version purged room history. Delete those only after "
                "confirming that mtxdb has the room state for every state group they "
                "belong to."
            )
        raise LegacySqlDataError(message)

    # The backfill is also queued on every new database, and by
    # `synapse_port_db`, so being queued does not by itself mean that anything
    # is missing. Look for a state group it would have to build a root for.
    def next_groups_txn(txn: LoggingTransaction, last_group: int) -> list[int]:
        txn.execute(
            "SELECT id FROM state_groups WHERE id > ? ORDER BY id LIMIT ?",
            (last_group, _ROOT_CHECK_BATCH_SIZE),
        )
        return [group for (group,) in txn]

    backfill = await stores.state.db_pool.simple_select_one_onecol(
        table="background_updates",
        keyvalues={"update_name": stores.state.STATE_HAMT_BACKFILL_ROOTS_UPDATE_NAME},
        retcol="update_name",
        allow_none=True,
        desc="check_state_hamt_backfill_pending",
    )
    if backfill is None:
        return

    engine = get_embedded_engine(stores.state._embedded_db_engine)
    last_group = -1
    while groups := await stores.state.db_pool.runInteraction(
        "check_state_hamt_roots", next_groups_txn, last_group
    ):
        missing = [
            group
            for group, root in zip(groups, engine.get_state_hamt_roots_bulk(groups))
            if root is None
        ]
        # A group can be left without a root if its event was never sent, so only
        # a group which an event uses shows that state is missing.
        missing = sorted(
            get_referenced_state_groups_batch(stores.state._embedded_db_engine, missing)
        )
        if missing:
            # A worker's view of mtxdb can be behind the writer's, so look again
            # with an up to date view before deciding that a root is missing.
            refresh_state_hamt_collections_for_groups(missing)
            for group, root in zip(missing, engine.get_state_hamt_roots_bulk(missing)):
                if root is None:
                    raise LegacySqlDataError(
                        f"State group {group} has no room state in mtxdb, and the "
                        "background update that moves it there "
                        f"({stores.state.STATE_HAMT_BACKFILL_ROOTS_UPDATE_NAME}) has "
                        "not finished. Refusing to start: upgrading this database is "
                        "not supported. Do not delete any old data without first "
                        "verifying that mtxdb has a complete copy."
                    )
        last_group = groups[-1]
