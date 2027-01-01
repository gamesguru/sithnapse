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

"""Mirrors `event_json` (the raw event blob: internal_metadata, json,
format_version, keyed by event_id) into the same embedded mtxdb keyspace the
state HAMT uses -- same rationale: write-once, immutable-ish, content-
addressed by event_id, pure point lookups (`get_event`), no
aggregation/joins needed against the blob itself (see
scripts-dev/benchmark_event_json_storage.py for the measurements: mtxdb
beat Postgres 23x at batch=1, 3.8x at batch=100).

Layout is room-aware (see `rust/src/database/mtxdb.rs`'s `event_json_*`
functions for the exact derivations):

- A single sharded room-only **locator** in the State pool maps event_id ->
  its room's EventDag collection (16-byte collection id): 256 deterministic
  bucket collections derived from the event's 128-bit BLAKE3 identity, so no
  single index accumulates the server's whole event history.
- The room's `EventDag` collection holds one record per event
  (`blake3(event_id)[..16]`): `format_version + metadata_len + metadata TLV +
  json body` (see `_encode_event_json_record`). The TLV carries status flags,
  the event id (for the offline migration), and the opaque application
  metadata JSON.

When the embedded engine is enabled it is the only store for new events'
`event_json`: `_persist_events_txn` does not insert into the SQL `event_json`
table (see events.py). The rows Synapse used to keep there are written here,
staged in the persist's mtxdb transaction and committed before the SQL COMMIT
so that a committed event row never points at JSON that is not yet visible.

Reads look here first. A miss falls back to a normal SQL `event_json` fetch,
but that fallback only finds rows written before the engine was enabled: for a
new event a miss means the id is absent, not that SQL will supply it. The read
path deliberately does not copy a SQL row back into mtxdb, because doing so
could race a concurrent censor/expiry and undo it (there is no version/CAS
scheme to prevent that). A row that predates the engine therefore keeps
coming from SQL until an explicit, serialised backfill moves it.

SQL still holds the event's index and metadata rows (`events`, `state_groups`,
edges and so on), and several code paths still query the SQL `event_json` table
directly with raw `JOIN`s (events_bg_updates.py, event_federation.py,
roommember.py, sticky_events.py, purge_events.py). Those are the reason the
table itself has not been dropped; they are not a sign that SQL is the source
of truth for new events.

Unlike the HAMT nodes/roots this shares a keyspace with, `event_json` rows are
NOT write-once in practice: censoring, expiry and re-signing replace a row's
`json` in place, and both paths write the new value here as part of the same
transaction that updates SQL (passing an empty prev list, so the write-once
edge record is preserved). Purge deletes the ids from here as well.

Reuses the same `embedded_db_engine`/`embedded_db_path` config and mtxdb
keyspace the state store already opens (one flat keyspace, prefixed keys --
`hamt:node:...`, `hamt:root:...`, `event_json:...` -- rather than a second
mtxdb directory/config knob), and is on whenever that is -- see
`open_embedded_event_json_engine`. Event ids are globally unique, so the
keys are unsalted.
"""

from __future__ import annotations

import logging
import os
import struct
import time
from typing import TYPE_CHECKING, Mapping

from synapse.storage.databases.main.embedded_common import (
    Pool,
    ffi_timing,
    mirror_timing,
    retry_on_contention,
    sync_event_dag_now,
    sync_now,
)

if TYPE_CHECKING:
    from synapse.server import HomeServer
    from synapse.synapse_rust.mtxdb_engine import MtxdbTransaction

logger = logging.getLogger(__name__)

# THROWAWAY DIAGNOSTIC -- remove once the publication-timing question is
# settled. Forces a synchronous EVENT_DAG fsync after every `event_json`
# write, i.e. the write becomes durable before the persist transaction
# returns instead of waiting for the flush coalescer. Wired from
# `SYNAPSE_TEST_MTXDB_FORCE_SYNC_EVENT_JSON` in scripts-dev/complement.sh so
# the forced-sync half of the experiment matrix needs no rebuild. Never
# enable outside a diagnostic run: it is a whole-device cache flush per
# persisted event.
_FORCE_SYNC_EVENT_JSON = os.environ.get(
    "SYNAPSE_MTXDB_FORCE_SYNC_EVENT_JSON", ""
).strip().lower() not in ("", "0", "false", "no", "off")


def open_embedded_event_json_engine(hs: "HomeServer") -> bool:
    """Return whether the optional embedded event-JSON backend is enabled --
    on whenever the embedded engine itself is (`embedded_db_engine` +
    `embedded_db_path` configured), same as every other embedded mirror.

    Event ids are globally unique, so the keys carry no namespace salt.
    """
    return bool(
        hs.config.database.embedded_db_engine and hs.config.database.embedded_db_path
    )


_EVENT_METADATA_VERSION = 1
_TAG_REJECTION = 0x01
_TAG_SOFT_FAIL = 0x02
_TAG_REDACTED_BY = 0x03
_TAG_OUTLIER = 0x04
_TAG_ARRIVAL_ORDERING = 0x05
_TAG_APPLICATION_METADATA = 0x10
_TAG_EVENT_ID = 0x11
# 0x12 is the auth closure of a state event, which only the engine reads and
# writes (see `embedded_event_auth_chains`).


def _encode_metadata_tlv(
    internal_metadata: str,
    event_id: str | None,
    *,
    outlier: bool,
    rejected: bool,
    soft_failed: bool,
    redacted_by: str | None,
) -> bytes:
    entries: list[tuple[int, bytes]] = []
    if rejected:
        entries.append((_TAG_REJECTION, b"\x01"))
    if soft_failed:
        entries.append((_TAG_SOFT_FAIL, b"\x01"))
    if redacted_by is not None:
        entries.append((_TAG_REDACTED_BY, redacted_by.encode("utf-8")))
    if outlier:
        entries.append((_TAG_OUTLIER, b""))
    entries.append((_TAG_APPLICATION_METADATA, internal_metadata.encode("utf-8")))
    if event_id is not None:
        entries.append((_TAG_EVENT_ID, event_id.encode("utf-8")))
    entries.sort(key=lambda item: item[0])
    out = bytearray([_EVENT_METADATA_VERSION])
    for tag, value in entries:
        out.append(tag)
        out.extend(struct.pack(">I", len(value)))
        out.extend(value)
    return bytes(out)


def _decode_metadata_tlv(block: bytes) -> tuple[str, dict[int, bytes]]:
    if not block or block[0] != _EVENT_METADATA_VERSION:
        raise RuntimeError("unsupported event record metadata version")
    tags: dict[int, bytes] = {}
    offset = 1
    previous = -1
    while offset < len(block):
        if offset + 5 > len(block):
            raise RuntimeError("truncated event record metadata TLV header")
        tag = block[offset]
        length = struct.unpack(">I", block[offset + 1 : offset + 5])[0]
        offset += 5
        if offset + length > len(block):
            raise RuntimeError("truncated event record metadata TLV value")
        if tag <= previous:
            raise RuntimeError("event record metadata tags out of order")
        previous = tag
        tags[tag] = block[offset : offset + length]
        offset += length
    try:
        internal_metadata = tags[_TAG_APPLICATION_METADATA].decode("utf-8")
    except KeyError as error:
        raise RuntimeError("event record has no application metadata") from error
    return internal_metadata, tags


def _encode_event_json_record(
    internal_metadata: str,
    json: str,
    format_version: int | None,
    *,
    event_id: str | None = None,
    outlier: bool = False,
    rejected: bool = False,
    soft_failed: bool = False,
    redacted_by: str | None = None,
) -> bytes:
    """Encode the single per-event binary record:
    `format_version(i32 BE, -1 = NULL) | metadata_len(u32 BE) | metadata TLV |
    body bytes`. The metadata TLV carries status flags, the redaction which
    redacted the event, the event id (for the standalone mtxdb-only rekey
    migration), unknown preserved tags, and the opaque application
    `internal_metadata` JSON."""
    metadata = _encode_metadata_tlv(
        internal_metadata,
        event_id,
        outlier=outlier,
        rejected=rejected,
        soft_failed=soft_failed,
        redacted_by=redacted_by,
    )
    # format_version is nullable in the schema (older rows); -1 stands in for
    # NULL rather than adding a presence flag byte.
    return (
        struct.pack(
            ">iI",
            -1 if format_version is None else format_version,
            len(metadata),
        )
        + metadata
        + json.encode("utf-8")
    )


def _parse_event_json_record(
    value: bytes,
) -> tuple[int, bytes, dict[int, bytes]]:
    if len(value) < 8:
        raise RuntimeError("truncated event record")
    format_version_raw, metadata_len = struct.unpack(">iI", value[0:8])
    if len(value) < 8 + metadata_len:
        raise RuntimeError("truncated event record")
    metadata = value[8 : 8 + metadata_len]
    body = value[8 + metadata_len :]
    _, tags = _decode_metadata_tlv(metadata)
    return format_version_raw, body, tags


def _decode_event_json_record(value: bytes) -> tuple[str, str, int | None]:
    """Decode a record from `event_json_get` into
    `(internal_metadata, json, format_version)`."""
    format_version_raw, body, tags = _parse_event_json_record(value)
    internal_metadata = tags[_TAG_APPLICATION_METADATA].decode("utf-8")
    json_str = body.decode("utf-8")
    format_version = None if format_version_raw == -1 else format_version_raw
    return internal_metadata, json_str, format_version


def put_event_json_batch(
    engine_name: str | None,
    rows: list[tuple[str, str, str, str, int | None]],
    *,
    sync: bool = False,
    transaction: MtxdbTransaction | None = None,
    statuses: dict[str, tuple[bool, bool, bool]] | None = None,
    redacted_by: Mapping[str, str] | None = None,
) -> None:
    """`rows`: `(event_id, room_id, internal_metadata, json, format_version)`.

    With `statuses`, this stores new events: a fresh record and its locator.
    `redacted_by` then names the redaction of each event that is already
    redacted. Without `statuses`, it replaces the body, format version and `internal_metadata` of
    events that are already stored, and keeps the rest of their records (status
    codes, its redaction, the auth closure). An event with no record is then skipped.

    With a `transaction`, the write is staged in it instead of applied: nothing
    is visible until the transaction commits, and it disappears if the
    transaction aborts. `sync` is then ignored (a staged write has nothing to
    fsync until it commits).
    Called from the event persister and from the censor/expiry paths,
    synchronously in the persisting transaction -- same reasoning as
    `_store_state_hamt_root_embedded_txn`: an mtxdb call is local, no
    network round-trip to justify deferring past commit.

    By default, does not call sync() after the write: this is the hottest
    embedded write path (one call per persisted event) and a synchronous
    fsync per event is a whole-device cache flush each time. The write
    becomes durable when the flush coalescer next syncs the EVENT_DAG pool
    (see `embedded_common._FlushCoalescer`).

    Visibility and durability are separate. A direct write is visible to
    readers as soon as it is journaled, and a staged write as soon as its
    transaction commits; the coalescer flush only makes it durable. In
    embedded-exclusive mode there is no SQL copy (`_persist_events_txn` skips
    the SQL `event_json` insert when `_embedded_event_json_enabled`), so a crash
    before the next flush can lose the writes made since the last one, and SQL
    cannot supply them. The SQL fallback in the read path only covers rows that
    predate the engine.

    Pass `sync=True` only at standalone barrier call sites (e.g. a purge
    that must be durable before returning). Censoring/expiry loops that
    replace one event's JSON per iteration should pass `sync=False` and
    let the flush coalescer fsync the EVENT_DAG pool once they finish;
    fsyncing per event is a whole-device cache flush each time.
    """
    with mirror_timing("event_json_put"):
        _et = time.monotonic()
        if statuses is None:
            updates = [
                (
                    room_id,
                    event_id,
                    -1 if format_version is None else format_version,
                    internal_metadata.encode("utf-8"),
                    json.encode("utf-8"),
                )
                for event_id, room_id, internal_metadata, json, format_version in rows
            ]
            if transaction is not None:
                transaction.event_json_update(updates)
            else:
                from synapse.synapse_rust.mtxdb_engine import event_json_update

                retry_on_contention(
                    lambda: event_json_update(updates), label="event_json"
                )
            ffi_timing("ffi_event_json_put", time.monotonic() - _et)
            if transaction is None and (sync or _FORCE_SYNC_EVENT_JSON):
                sync_event_dag_now()
            return

        from synapse.synapse_rust.mtxdb_engine import (
            event_json_body_put,
            event_locator_put,
        )

        tuples = []
        for event_id, room_id, internal_metadata, json, format_version in rows:
            outlier, rejected, soft_failed = statuses[event_id]
            tuples.append(
                (
                    room_id,
                    event_id,
                    _encode_event_json_record(
                        internal_metadata,
                        json,
                        format_version,
                        event_id=event_id,
                        outlier=outlier,
                        rejected=rejected,
                        soft_failed=soft_failed,
                        redacted_by=(redacted_by or {}).get(event_id),
                    ),
                )
            )
        locators = [(room_id, event_id) for event_id, room_id, *_ in rows]
        if transaction is not None:
            transaction.event_json_body_put(tuples)
            transaction.event_locator_put(locators)
            ffi_timing("ffi_event_json_put", time.monotonic() - _et)
            return
        event_json_body_put(tuples)
        event_locator_put(locators)
        ffi_timing("ffi_event_json_put", time.monotonic() - _et)

        if sync or _FORCE_SYNC_EVENT_JSON:
            sync_event_dag_now()


def get_event_json_body_batch(
    rows: list[tuple[str, str]],
) -> dict[str, tuple[str, str, int | None]]:
    """Read bodies by `(room_id, event_id)`, never through the locator.

    The offline status migration uses this because a pre-status store's
    EventDag locators carry only the room and the normal reader rejects them.
    """
    if not rows:
        return {}
    from synapse.synapse_rust.mtxdb_engine import event_json_body_get

    records = event_json_body_get(rows)
    result: dict[str, tuple[str, str, int | None]] = {}
    for (_, event_id), record in zip(rows, records):
        if record is not None:
            result[event_id] = _decode_event_json_record(record)
    return result


def get_event_json_batch(
    engine_name: str | None, event_ids: list[str]
) -> dict[str, tuple[str, str, int | None]]:
    """Returns `event_id -> (internal_metadata, json, format_version)` for
    every id found in the embedded engine; a missing id is simply absent
    from the result (the caller falls back to SQL for it). Each event is one
    mtxdb record holding `internal_metadata`, `json` and `format_version`
    together (see `_encode_event_json_record`), so a hit is always a
    consistent triple.
    """
    with mirror_timing("event_json_get"):
        from synapse.synapse_rust.mtxdb_engine import event_json_get

        _et = time.monotonic()
        found = event_json_get(event_ids)
        ffi_timing("ffi_event_json_get", time.monotonic() - _et)
        result: dict[str, tuple[str, str, int | None]] = {}
        for event_id, record in found:
            if record is None:
                continue
            result[event_id] = _decode_event_json_record(record)
    if logger.isEnabledFor(logging.DEBUG):
        logger.debug(
            "[mtxdb-trace] event-json read requested=%d returned=%d missing=%s",
            len(event_ids),
            len(result),
            [event_id for event_id in event_ids if event_id not in result],
        )
    return result


def delete_event_json_batch(engine_name: str | None, event_ids: list[str]) -> None:
    """Removes `event_id`s from the embedded mirror. Must be called wherever
    `event_json` rows are deleted from SQL (purge_events.py) so the mirror
    doesn't retain data the user asked to be purged -- see also
    `put_event_json_batch`, which is called wherever `event_json` is
    replaced in place (censor_events.py) rather than deleted.
    """
    if not event_ids:
        return
    from synapse.synapse_rust.mtxdb_engine import event_json_delete

    event_json_delete(event_ids)
    sync_now(pools=[Pool.EVENT_DAG])
