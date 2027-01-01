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

if TYPE_CHECKING:
    from synapse.server import HomeServer

MAIN_TABLES = ("event_json", "event_to_state_groups")
STATE_TABLES = ("state_groups_state", "state_hamt_roots", "state_hamt_nodes")

_ROOT_CHECK_BATCH_SIZE = 1000


class LegacySqlDataError(Exception):
    """SQL still holds data which this version reads only from mtxdb."""


async def check_no_legacy_sql_data(hs: "HomeServer") -> None:
    """Refuse startup if any data has not been moved from SQL to mtxdb.

    Raises:
        LegacySqlDataError: if a replaced table has rows, or the room state
            backfill is pending and a state group has no root in mtxdb.
    """

    def non_empty_tables_txn(
        txn: LoggingTransaction, tables: tuple[str, ...]
    ) -> list[str]:
        found = []
        for table in tables:
            txn.execute(f"SELECT 1 FROM {table} LIMIT 1")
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
            "reads that data only from mtxdb. Refusing to start: move the data to "
            "mtxdb with an earlier version first."
        )
        if "state_groups_state" in non_empty:
            message += (
                " Rows in state_groups_state may instead be copies left behind when "
                "an earlier version purged room history. An earlier version will not "
                "remove those. Delete them only after confirming that mtxdb has the "
                "room state for every state group they belong to."
            )
        raise LegacySqlDataError(message)

    # A worker's view of mtxdb can be behind SQL, so only the process which
    # writes to mtxdb can tell whether a root is really missing.
    if not stores.state._embedded_db_is_writer:
        return

    # The backfill is also queued on every new database, and by
    # `synapse_port_db`, so being queued does not by itself mean that anything
    # is missing. Look for a state group it would have to build a root for.
    engine = get_embedded_engine(stores.state._embedded_db_engine)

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

    last_group = -1
    while groups := await stores.state.db_pool.runInteraction(
        "check_state_hamt_roots", next_groups_txn, last_group
    ):
        for group, root in zip(groups, engine.get_state_hamt_roots_bulk(groups)):
            if root is None:
                raise LegacySqlDataError(
                    f"State group {group} has no room state in mtxdb, and the "
                    "background update that moves it there "
                    f"({stores.state.STATE_HAMT_BACKFILL_ROOTS_UPDATE_NAME}) has not "
                    "finished. Refusing to start: finish it with an earlier version "
                    "first."
                )
        last_group = groups[-1]
