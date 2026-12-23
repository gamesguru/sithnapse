#
# This file is licensed under the Affero General Public License (AGPL) version 3.
#
# Copyright 2014-2016 OpenMarket Ltd
# Copyright (C) 2023 New Vector, Ltd
#
# This program is free software: you can redistribute it and/or modify
# it under the terms of the GNU Affero General Public License as
# published by the Free Software Foundation, either version 3 of the
# License, or (at your option) any later version.
#
# See the GNU Affero General Public License for more details:
# <https://www.gnu.org/licenses/agpl-3.0.html>.
#
# Originally licensed under the Apache License, Version 2.0:
# <http://www.apache.org/licenses/LICENSE-2.0>.
#
# [This file includes modifications made by New Vector Limited]
#
#

import hashlib
import itertools
import json
import logging
import time
from typing import TYPE_CHECKING, Iterable, Mapping, cast

import attr
from canonicaljson import encode_canonical_json
from signedjson.key import decode_verify_key_bytes
from signedjson.types import VerifyKey
from unpaddedbase64 import decode_base64

from synapse.storage.database import (
    DatabasePool,
    LoggingDatabaseConnection,
    LoggingTransaction,
)
from synapse.storage.databases.main.cache import CacheInvalidationWorkerStore
from synapse.storage.keys import (
    FetchKeyResult,
    FetchKeyResultForRemote,
    merge_fetch_key_results,
)
from synapse.storage.types import Cursor
from synapse.types import JsonDict
from synapse.util.caches.descriptors import cached, cachedList
from synapse.util.iterutils import batch_iter

if TYPE_CHECKING:
    from synapse.server import HomeServer

logger = logging.getLogger(__name__)


db_binary_type = memoryview

# MSC4499: keep a bounded number of retired keys per server. Evict keys first
# learned as already retired before those we previously saw active (whose
# signatures may still need verifying), then evict by earliest expiry within
# each tier.
MAX_RETIRED_SERVER_KEYS = 3000

# Bound the number of distinct public-key bodies accepted for one key ID. A
# server can keep reusing an ID, so retaining every collision forever would
# let a signed key endpoint grow this table without limit.
MAX_KEY_BODIES_PER_ID = 8

# MSC4499 §11 retention ceilings, independent of the retired-key ceiling.
# Eviction is deterministic: oldest first-seen observation, then key ID, then
# body digest. Reaching either ceiling is itself the anomaly signal.
MAX_KEY_BODIES_PER_SERVER = 24_000
MAX_KEY_BODIES = 200_000

# A `verify_keys` body is retained only if its document was still unexpired at
# reception, allowing for clock skew. A replayed expired document is not
# admitted: its asserted window cannot be distinguished from a fresh one.
MAX_KEY_RETENTION_SKEW_MS = 5 * 60 * 1000

# MSC4499: a cached key response must not be relied on for longer than this after
# it was fetched, whatever `valid_until_ts` it claims.
MAX_KEY_RESPONSE_LIFETIME_MS = 7 * 24 * 60 * 60 * 1000


@attr.s(slots=True, frozen=True, auto_attribs=True)
class ActiveKeyListing:
    """A retained key body which its server has listed in `verify_keys`."""

    key_id: str
    key_hash: str
    verify_key: VerifyKey
    active_until_ms: int  # greatest (capped) `valid_until_ts` of such a listing
    direct_ts_ms: int | None  # last such listing fetched from the server itself
    direct_active_until_ms: int | None  # `valid_until_ts` of that direct listing
    expired_ts_ms: int | None  # greatest `expired_ts`, if it was also retired


def _key_result_from_row(
    key_id: str, key_bytes: bytes | memoryview, window: int | None, retired: bool
) -> FetchKeyResult:
    verify_key = decode_verify_key_bytes(key_id, bytes(key_bytes))
    return FetchKeyResult(
        verify_key=verify_key,
        valid_until_ts=window or 0,
        retired_bodies=frozenset((verify_key.encode(),)) if retired else frozenset(),
    )


class KeyBackgroundUpdateStore(CacheInvalidationWorkerStore):
    """Background updates for the key stores.

    This is a separate class from `KeyStore` so that tools which build a
    reduced store (notably `synapse_port_db`) can register the handlers for
    the updates queued by schema deltas without pulling in the whole key
    store.
    """

    def __init__(
        self,
        database: DatabasePool,
        db_conn: LoggingDatabaseConnection,
        hs: "HomeServer",
    ):
        super().__init__(database, db_conn, hs)

        # `server_keys_json.response_id` is an existing column, so the index
        # cannot be created synchronously by the delta (see
        # `scripts-dev/check_schema_delta.py`). The delta only queues this
        # update; build the partial index here.
        self.db_pool.updates.register_background_index_update(
            update_name="server_keys_json_response_id_index",
            index_name="server_keys_json_response_id",
            table="server_keys_json",
            columns=["response_id"],
            where_clause="response_id IS NOT NULL",
        )


class KeyStore(KeyBackgroundUpdateStore):
    """Persistence for signature verification keys"""

    async def store_server_keys_response(
        self,
        server_name: str,
        from_server: str,
        ts_added_ms: int,
        verify_keys: dict[str, FetchKeyResult],
        response_json: JsonDict,
    ) -> dict[str, FetchKeyResult]:
        """Stores the keys for the given server that we got from `from_server`.

        Retains a bounded set of distinct, validated key bodies for historical
        event signature checks, together with the origin-signed response that
        carried each body. The preferred binding is the body with the greatest
        validity window; ties keep the first-seen body. It only affects ranking:
        events may use any retained body, and request authentication uses
        `get_live_server_keys`. Retired keys are bounded per server, not counting
        bodies which have verified an event.
        """
        key_json_bytes = encode_canonical_json(response_json)
        response_id = hashlib.sha256(key_json_bytes).hexdigest()
        interaction_started = time.perf_counter()

        def store_server_keys_response_txn(
            txn: LoggingTransaction,
        ) -> dict[str, FetchKeyResult]:
            txn_started = time.perf_counter()
            final_keys: dict[str, FetchKeyResult] = dict(verify_keys)
            keys_to_persist: dict[str, FetchKeyResult] = dict(verify_keys)
            per_key_started = time.perf_counter()

            old_key_ids = set(response_json.get("old_verify_keys", {}))
            active_key_ids = set(response_json.get("verify_keys", {}))
            document_valid_until = response_json.get("valid_until_ts")
            retained_any = False
            blob_inserted = False
            orphan_response_ids: set[str] = set()
            # key_id -> (window, retired) for the supplied body, after merging
            # with what was already retained for it.
            merged_windows: dict[str, tuple[int, bool]] = {}

            def ensure_blob() -> None:
                nonlocal blob_inserted
                if blob_inserted:
                    return
                txn.execute(
                    """
                    INSERT INTO server_key_response_blobs (response_id, key_json)
                    VALUES (?, ?)
                    ON CONFLICT (response_id) DO UPDATE
                    SET key_json = EXCLUDED.key_json
                    """,
                    (response_id, db_binary_type(key_json_bytes)),
                )
                blob_inserted = True

            for key_id, fetch_result in verify_keys.items():
                is_old = key_id in old_key_ids
                if not is_old:
                    if key_id not in active_key_ids:
                        continue
                    if (
                        not isinstance(document_valid_until, int)
                        or document_valid_until
                        < ts_added_ms - MAX_KEY_RETENTION_SKEW_MS
                    ):
                        continue
                retained_any = True
                ensure_blob()
                key_bytes = fetch_result.verify_key.encode()
                key_hash = hashlib.sha256(key_bytes).hexdigest()
                active_now = (not is_old) and fetch_result.valid_until_ts > ts_added_ms
                # A body can be listed in both maps, so this is separate from
                # `is_old`.
                active_until = None
                if key_id in active_key_ids and isinstance(document_valid_until, int):
                    active_until = min(
                        document_valid_until, ts_added_ms + MAX_KEY_RESPONSE_LIFETIME_MS
                    )

                txn.execute(
                    """
                    SELECT response_id FROM server_signature_key_candidates
                    WHERE server_name = ? AND key_id = ? AND key_hash = ?
                    """,
                    (server_name, key_id, key_hash),
                )
                existing_candidate = txn.fetchone()
                if (
                    existing_candidate is not None
                    and existing_candidate[0] is not None
                    and existing_candidate[0] != response_id
                ):
                    orphan_response_ids.add(existing_candidate[0])

                txn.execute(
                    """
                    INSERT INTO server_signature_key_candidates
                        (server_name, key_id, key_hash, from_server, ts_added_ms,
                         verify_key, ts_valid_until_ms, seen_active, response_id,
                         event_backed, retired, active_until_ms, direct_ts_ms,
                         direct_active_until_ms)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT (server_name, key_id, key_hash) DO UPDATE SET
                        ts_added_ms = CASE
                            WHEN server_signature_key_candidates.ts_added_ms
                                > EXCLUDED.ts_added_ms
                            THEN server_signature_key_candidates.ts_added_ms
                            ELSE EXCLUDED.ts_added_ms
                        END,
                        -- Retirement is sticky: a retired body keeps its
                        -- greatest `expired_ts` even if it is listed as active
                        -- again. Otherwise the greatest window wins.
                        ts_valid_until_ms = CASE
                            WHEN server_signature_key_candidates.retired
                                AND NOT EXCLUDED.retired
                            THEN server_signature_key_candidates.ts_valid_until_ms
                            WHEN EXCLUDED.retired
                                AND NOT server_signature_key_candidates.retired
                            THEN EXCLUDED.ts_valid_until_ms
                            WHEN server_signature_key_candidates.ts_valid_until_ms
                                > EXCLUDED.ts_valid_until_ms
                            THEN server_signature_key_candidates.ts_valid_until_ms
                            ELSE EXCLUDED.ts_valid_until_ms
                        END,
                        response_id = CASE
                            WHEN server_signature_key_candidates.retired
                                AND NOT EXCLUDED.retired
                            THEN server_signature_key_candidates.response_id
                            WHEN EXCLUDED.retired
                                AND NOT server_signature_key_candidates.retired
                            THEN EXCLUDED.response_id
                            WHEN server_signature_key_candidates.ts_valid_until_ms
                                > EXCLUDED.ts_valid_until_ms
                            THEN server_signature_key_candidates.response_id
                            ELSE EXCLUDED.response_id
                        END,
                        active_until_ms = CASE
                            WHEN server_signature_key_candidates.active_until_ms IS NULL
                                OR EXCLUDED.active_until_ms
                                    > server_signature_key_candidates.active_until_ms
                            THEN EXCLUDED.active_until_ms
                            ELSE server_signature_key_candidates.active_until_ms
                        END,
                        direct_ts_ms = CASE
                            WHEN server_signature_key_candidates.direct_ts_ms IS NULL
                                OR EXCLUDED.direct_ts_ms
                                    > server_signature_key_candidates.direct_ts_ms
                            THEN EXCLUDED.direct_ts_ms
                            ELSE server_signature_key_candidates.direct_ts_ms
                        END,
                        direct_active_until_ms = CASE
                            WHEN EXCLUDED.direct_ts_ms IS NOT NULL
                                AND (server_signature_key_candidates.direct_ts_ms IS NULL
                                    OR EXCLUDED.direct_ts_ms >=
                                        server_signature_key_candidates.direct_ts_ms)
                            THEN EXCLUDED.active_until_ms
                            ELSE server_signature_key_candidates.direct_active_until_ms
                        END,
                        seen_active = (
                            server_signature_key_candidates.seen_active
                            OR EXCLUDED.seen_active
                        ),
                        event_backed = (
                            server_signature_key_candidates.event_backed
                            OR EXCLUDED.event_backed
                        ),
                        retired = (
                            server_signature_key_candidates.retired
                            OR EXCLUDED.retired
                        )
                    """,
                    (
                        server_name,
                        key_id,
                        key_hash,
                        from_server,
                        ts_added_ms,
                        db_binary_type(key_bytes),
                        fetch_result.valid_until_ts,
                        active_now,
                        response_id,
                        False,
                        is_old,
                        active_until,
                        ts_added_ms
                        if active_until is not None and from_server == server_name
                        else None,
                        active_until
                        if active_until is not None and from_server == server_name
                        else None,
                    ),
                )

                # Read back the merged window: this body may already be retired.
                txn.execute(
                    """
                    SELECT ts_valid_until_ms, retired
                    FROM server_signature_key_candidates
                    WHERE server_name = ? AND key_id = ? AND key_hash = ?
                    """,
                    (server_name, key_id, key_hash),
                )
                merged_row = txn.fetchone()
                assert merged_row is not None
                merged_windows[key_id] = (merged_row[0], bool(merged_row[1]))

                txn.execute(
                    """
                    SELECT key_hash, response_id FROM server_signature_key_candidates
                    WHERE server_name = ? AND key_id = ? AND event_backed = ?
                    ORDER BY seen_active DESC, ts_added_ms DESC, key_hash ASC
                    """,
                    (server_name, key_id, False),
                )
                rows = txn.fetchall()
                excess_candidates = rows[MAX_KEY_BODIES_PER_ID:]
                if excess_candidates:
                    for _, old_resp in excess_candidates:
                        if old_resp:
                            orphan_response_ids.add(old_resp)
                    excess_hashes = [row[0] for row in excess_candidates]
                    placeholders = ", ".join("?" for _ in excess_hashes)
                    txn.execute(
                        f"DELETE FROM server_signature_key_candidates "
                        f"WHERE server_name = ? AND key_id = ? "
                        f"AND key_hash IN ({placeholders})",
                        (server_name, key_id, *excess_hashes),
                    )

            if retained_any:
                orphan_response_ids.update(
                    self._prune_key_candidates_txn(txn, server_name)
                )

            # Resolve the live binding in `server_signature_keys`. Bodies with a
            # strictly greater validity window are promoted; ties keep the
            # earlier binding (First Seen Wins).
            for key_id in list(keys_to_persist.keys()):
                fetch_result = keys_to_persist[key_id]
                window, is_old = merged_windows.get(
                    key_id, (fetch_result.valid_until_ts, key_id in old_key_ids)
                )
                active_now = (not is_old) and window > ts_added_ms

                txn.execute(
                    """
                    INSERT INTO server_signature_keys
                        (server_name, key_id, from_server, ts_added_ms,
                         verify_key, ts_valid_until_ms, seen_active, retired,
                         event_backed)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT (server_name, key_id) DO NOTHING
                    """,
                    (
                        server_name,
                        key_id,
                        from_server,
                        ts_added_ms,
                        db_binary_type(fetch_result.verify_key.encode()),
                        window,
                        active_now,
                        is_old,
                        False,
                    ),
                )

                txn.execute(
                    """
                    SELECT verify_key, ts_valid_until_ms, from_server, seen_active,
                        retired, event_backed
                    FROM server_signature_keys
                    WHERE server_name = ? AND key_id = ?
                    """,
                    (server_name, key_id),
                )
                row = cast(
                    tuple[bytes | memoryview, int | None, str, bool, bool, bool],
                    txn.fetchone(),
                )
                assert row is not None
                (
                    stored_key_raw,
                    stored_ts,
                    stored_from_server,
                    stored_seen_active,
                    stored_retired,
                    stored_event_backed,
                ) = row
                stored_ts = stored_ts if stored_ts is not None else 0
                stored_retired = bool(stored_retired)
                seen_active = bool(stored_seen_active) or active_now
                stored_key_bytes = bytes(stored_key_raw)
                candidate_bytes = fetch_result.verify_key.encode()

                if stored_key_bytes == candidate_bytes:
                    if is_old == stored_retired:
                        new_ts = max(stored_ts, window)
                    else:
                        # A retirement bound replaces an active window, never
                        # the other way round.
                        new_ts = window if is_old else stored_ts
                    new_retired = is_old or stored_retired

                    if (
                        new_ts != stored_ts
                        or new_retired != stored_retired
                        or (seen_active and not stored_seen_active)
                    ):
                        txn.execute(
                            """
                            UPDATE server_signature_keys
                            SET ts_valid_until_ms = ?, ts_added_ms = ?,
                                seen_active = ?, retired = ?
                            WHERE server_name = ? AND key_id = ?
                            """,
                            (
                                new_ts,
                                ts_added_ms,
                                seen_active,
                                new_retired,
                                server_name,
                                key_id,
                            ),
                        )
                    if not is_old and stored_ts > window:
                        final_keys[key_id] = FetchKeyResult(
                            verify_key=fetch_result.verify_key,
                            valid_until_ts=stored_ts,
                        )
                        keys_to_persist.pop(key_id, None)
                elif window > stored_ts:
                    logger.warning(
                        "MSC4499: promoting key binding for %s %s to higher-validity body. "
                        "old_from=%s cached_sha256=%s new_sha256=%s",
                        server_name,
                        key_id,
                        stored_from_server,
                        hashlib.sha256(stored_key_bytes).hexdigest(),
                        hashlib.sha256(candidate_bytes).hexdigest(),
                    )
                    txn.execute(
                        """
                        UPDATE server_signature_keys
                        SET from_server = ?, ts_added_ms = ?,
                            ts_valid_until_ms = ?, verify_key = ?,
                            seen_active = ?, retired = ?, event_backed = ?
                        WHERE server_name = ? AND key_id = ?
                        """,
                        (
                            from_server,
                            ts_added_ms,
                            window,
                            db_binary_type(candidate_bytes),
                            seen_active,
                            is_old,
                            False,
                            server_name,
                            key_id,
                        ),
                    )
                else:
                    logger.warning(
                        "MSC4499: key ID collision for %s %s -- retaining "
                        "preferred binding and caching alternate body. "
                        "cached_sha256=%s new_sha256=%s",
                        server_name,
                        key_id,
                        hashlib.sha256(stored_key_bytes).hexdigest(),
                        hashlib.sha256(candidate_bytes).hexdigest(),
                    )
                    final_keys[key_id] = FetchKeyResult(
                        verify_key=decode_verify_key_bytes(key_id, stored_key_bytes),
                        valid_until_ts=stored_ts,
                    )
                    keys_to_persist.pop(key_id, None)

            # Return all retained bodies to the caller so the signature checker
            # can try them against historical events signed with a reused ID.
            for key_id in verify_keys:
                txn.execute(
                    """
                    SELECT verify_key, ts_valid_until_ms, retired
                    FROM server_signature_key_candidates
                    WHERE server_name = ? AND key_id = ?
                    ORDER BY ts_added_ms, key_hash
                    """,
                    (server_name, key_id),
                )
                candidates = [
                    _key_result_from_row(key_id, row[0], row[1], row[2])
                    for row in txn.fetchall()
                ]
                txn.execute(
                    """
                    SELECT verify_key, ts_valid_until_ms, retired
                    FROM server_signature_keys
                    WHERE server_name = ? AND key_id = ?
                    """,
                    (server_name, key_id),
                )
                legacy_row = txn.fetchone()
                if legacy_row is not None:
                    authoritative = _key_result_from_row(
                        key_id, legacy_row[0], legacy_row[1], legacy_row[2]
                    )
                    final_keys[key_id] = merge_fetch_key_results(
                        authoritative, *candidates
                    )
                elif candidates:
                    final_keys[key_id] = merge_fetch_key_results(
                        candidates[0], *candidates[1:]
                    )

            per_key_seconds = time.perf_counter() - per_key_started
            post_key_started = time.perf_counter()
            phase_started = post_key_started
            phases: dict[str, float] = {}

            def mark(name: str) -> None:
                nonlocal phase_started
                now = time.perf_counter()
                phases[name] = now - phase_started
                phase_started = now

            if keys_to_persist:
                ensure_blob()
                mark("blob_insert")
                persist_key_ids = list(keys_to_persist)
                key_placeholders = ", ".join("?" for _ in persist_key_ids)
                txn.execute(
                    f"""
                    SELECT DISTINCT response_id FROM server_keys_json
                    WHERE server_name = ? AND key_id IN ({key_placeholders})
                        AND response_id IS NOT NULL
                    """,
                    (server_name, *persist_key_ids),
                )
                replaced_response_ids = {row[0] for row in txn} - {response_id}
                orphan_response_ids.update(replaced_response_ids)

                self.db_pool.simple_upsert_many_txn(
                    txn,
                    table="server_keys_json",
                    key_names=("server_name", "key_id", "from_server"),
                    key_values=[
                        (server_name, key_id, from_server) for key_id in keys_to_persist
                    ],
                    value_names=(
                        "ts_added_ms",
                        "ts_valid_until_ms",
                        "key_json",
                        "response_id",
                    ),
                    value_values=[
                        (
                            ts_added_ms,
                            fetch_result.valid_until_ts,
                            db_binary_type(b""),
                            response_id,
                        )
                        for fetch_result in keys_to_persist.values()
                    ],
                )

                mark("keys_json_upsert")
                for key_id in verify_keys:
                    txn.call_after(
                        self._get_server_keys_json.invalidate,
                        ((server_name, key_id),),
                    )
                self._send_invalidation_to_replication_bulk(
                    txn,
                    self._get_server_keys_json.__name__,
                    [(json.dumps([server_name, key_id]),) for key_id in verify_keys],
                )
                self._invalidate_cache_and_stream_bulk(
                    txn,
                    self.get_server_key_json_for_remote,
                    [(server_name, key_id) for key_id in verify_keys],
                )
                mark("persist_invalidation")
            elif verify_keys:
                for key_id in verify_keys:
                    txn.call_after(
                        self._get_server_keys_json.invalidate,
                        ((server_name, key_id),),
                    )
                self._send_invalidation_to_replication_bulk(
                    txn,
                    self._get_server_keys_json.__name__,
                    [(json.dumps([server_name, key_id]),) for key_id in verify_keys],
                )
                self._invalidate_cache_and_stream_bulk(
                    txn,
                    self.get_server_key_json_for_remote,
                    [(server_name, key_id) for key_id in verify_keys],
                )
            else:
                self._invalidate_cache_and_stream_bulk(
                    txn,
                    self.get_server_key_json_for_remote,
                    [(server_name, key_id) for key_id in verify_keys],
                )

            self._invalidate_cache_and_stream(
                txn, self.get_active_server_key_listings, (server_name,)
            )

            # MSC4499: bound the number of retired keys retained for a server.
            # Keys backed by events neither count towards the ceiling nor get
            # evicted; among the rest, evict the earliest-expiring.
            txn.execute(
                """
                SELECT s.key_id FROM server_signature_keys s
                WHERE s.server_name = ?
                    AND (
                        s.retired = ?
                        OR s.ts_valid_until_ms IS NULL
                        OR s.ts_valid_until_ms <= ?
                    )
                    AND s.event_backed = ?
                    AND NOT EXISTS (
                        SELECT 1 FROM server_signature_key_candidates c
                        WHERE c.server_name = s.server_name
                            AND c.key_id = s.key_id
                            AND c.event_backed = ?
                    )
                ORDER BY
                    s.ts_valid_until_ms ASC NULLS FIRST,
                    s.seen_active ASC
                """,
                (server_name, True, ts_added_ms, False, True),
            )
            retired_key_ids = [row[0] for row in txn]
            mark("retired_select")
            excess = len(retired_key_ids) - MAX_RETIRED_SERVER_KEYS
            if excess > 0:
                evicted_key_ids = retired_key_ids[:excess]
                placeholders = ", ".join("?" for _ in evicted_key_ids)

                txn.execute(
                    f"""
                    SELECT DISTINCT response_id FROM server_keys_json
                    WHERE server_name = ? AND key_id IN ({placeholders})
                        AND response_id IS NOT NULL
                    """,
                    (server_name, *evicted_key_ids),
                )
                orphan_response_ids.update(row[0] for row in txn)
                txn.execute(
                    f"""
                    SELECT DISTINCT response_id FROM server_signature_key_candidates
                    WHERE server_name = ? AND key_id IN ({placeholders})
                        AND response_id IS NOT NULL
                    """,
                    (server_name, *evicted_key_ids),
                )
                orphan_response_ids.update(row[0] for row in txn)

                txn.execute(
                    f"DELETE FROM server_signature_keys WHERE server_name = ? "
                    f"AND key_id IN ({placeholders})",
                    (server_name, *evicted_key_ids),
                )
                txn.execute(
                    f"DELETE FROM server_signature_key_candidates "
                    f"WHERE server_name = ? AND key_id IN ({placeholders})",
                    (server_name, *evicted_key_ids),
                )
                txn.execute(
                    f"DELETE FROM server_keys_json WHERE server_name = ? "
                    f"AND key_id IN ({placeholders})",
                    (server_name, *evicted_key_ids),
                )
                for key_id in evicted_key_ids:
                    txn.call_after(
                        self._get_server_keys_json.invalidate,
                        ((server_name, key_id),),
                    )
                self._send_invalidation_to_replication_bulk(
                    txn,
                    self._get_server_keys_json.__name__,
                    [
                        (json.dumps([server_name, key_id]),)
                        for key_id in evicted_key_ids
                    ],
                )
                self._invalidate_cache_and_stream_bulk(
                    txn,
                    self.get_server_key_json_for_remote,
                    [(server_name, key_id) for key_id in evicted_key_ids],
                )

            orphan_response_ids.add(response_id)
            self._delete_orphan_response_blobs_txn(txn, orphan_response_ids)

            mark("eviction")
            post_key_seconds = time.perf_counter() - post_key_started
            txn_seconds = time.perf_counter() - txn_started
            if txn_seconds >= 0.5:
                logger.info(
                    "Slow server-key response transaction for %s from %s: "
                    "input_keys=%d persisted_keys=%d retired_keys=%d "
                    "evicted_keys=%d per_key_sql=%.3fs post_key_sql=%.3fs "
                    "txn=%.3fs phases=%s",
                    server_name,
                    from_server,
                    len(verify_keys),
                    len(keys_to_persist),
                    len(retired_key_ids),
                    excess if excess > 0 else 0,
                    per_key_seconds,
                    post_key_seconds,
                    txn_seconds,
                    {k: round(v, 3) for k, v in phases.items()},
                )

            return final_keys

        result = await self.db_pool.runInteraction(
            "store_server_keys_response", store_server_keys_response_txn
        )
        interaction_seconds = time.perf_counter() - interaction_started
        if interaction_seconds >= 0.5:
            logger.info(
                "Slow server-key response store await for %s from %s: "
                "input_keys=%d interaction=%.3fs",
                server_name,
                from_server,
                len(verify_keys),
                interaction_seconds,
            )
        return result

    async def mark_server_key_event_backed(
        self,
        server_name: str,
        key_id: str,
        verify_key: VerifyKey,
    ) -> bool:
        """Exempt a key body that verified an event from retention limits.

        Returns whether the body is retained, and so could be marked.
        """
        key_bytes = verify_key.encode()
        key_hash = hashlib.sha256(key_bytes).hexdigest()

        def _mark(txn: LoggingTransaction) -> bool:
            txn.execute(
                """
                UPDATE server_signature_key_candidates
                SET event_backed = ?
                WHERE server_name = ? AND key_id = ? AND key_hash = ?
                """,
                (True, server_name, key_id, key_hash),
            )
            retained = txn.rowcount > 0
            txn.execute(
                """
                SELECT verify_key FROM server_signature_keys
                WHERE server_name = ? AND key_id = ?
                """,
                (server_name, key_id),
            )
            row = txn.fetchone()
            if row is not None and bytes(row[0]) == key_bytes:
                txn.execute(
                    """
                    UPDATE server_signature_keys
                    SET event_backed = ?
                    WHERE server_name = ? AND key_id = ?
                    """,
                    (True, server_name, key_id),
                )
            return retained

        return await self.db_pool.runInteraction("mark_server_key_event_backed", _mark)

    @cached()
    async def get_active_server_key_listings(
        self, server_name: str
    ) -> tuple[ActiveKeyListing, ...]:
        """Every retained body the server has listed in `verify_keys`."""
        rows = await self.db_pool.execute(
            "get_active_server_key_listings",
            """
            SELECT key_id, key_hash, verify_key, active_until_ms, direct_ts_ms,
                direct_active_until_ms,
                CASE WHEN retired THEN ts_valid_until_ms END
            FROM server_signature_key_candidates
            WHERE server_name = ? AND active_until_ms IS NOT NULL
            """,
            server_name,
        )
        return tuple(
            ActiveKeyListing(
                key_id=key_id,
                key_hash=key_hash,
                verify_key=decode_verify_key_bytes(key_id, bytes(verify_key)),
                active_until_ms=active_until_ms,
                direct_ts_ms=direct_ts_ms,
                direct_active_until_ms=direct_active_until_ms,
                expired_ts_ms=expired_ts_ms,
            )
            for (
                key_id,
                key_hash,
                verify_key,
                active_until_ms,
                direct_ts_ms,
                direct_active_until_ms,
                expired_ts_ms,
            ) in rows
        )

    async def get_live_server_keys(
        self, server_name: str, now_ms: int
    ) -> dict[str, FetchKeyResult]:
        """The only keys which may authenticate a request from this server (MSC4499).

        These are the `verify_keys` of the live payload: the unexpired one most
        recently fetched from the server itself or, failing that, the unexpired
        one from a notary with the greatest `valid_until_ts`. A listed key whose
        `expired_ts` has passed is left out.
        """
        all_listings = await self.get_active_server_key_listings(server_name)
        # (fetch time, expiry, listing) of each unexpired direct listing. The
        # expiry is that of the direct payload itself: a notary's later expiry
        # must not keep an expired direct payload alive.
        direct = [
            (li.direct_ts_ms, li.direct_active_until_ms, li)
            for li in all_listings
            if li.direct_ts_ms is not None
            and li.direct_active_until_ms is not None
            and li.direct_active_until_ms >= now_ms
        ]
        # The live payload's listings, each with its expiry.
        payload: list[tuple[int, ActiveKeyListing]]
        if direct:
            newest = max(ts for ts, _, _ in direct)
            payload = [(until, li) for ts, until, li in direct if ts == newest]
        else:
            payload = [
                (li.active_until_ms, li)
                for li in all_listings
                if li.active_until_ms >= now_ms
            ]
            furthest = max((until for until, _ in payload), default=0)
            payload = [(until, li) for until, li in payload if until == furthest]

        # Two payloads can tie; settle on one body in a stable way.
        payload.sort(key=lambda entry: (-entry[0], entry[1].key_hash))
        live: dict[str, FetchKeyResult] = {}
        for until, li in payload:
            # Drop retired keys only now. Dropping them before choosing the
            # payload would let an older payload's keys become live again.
            if li.expired_ts_ms is None or li.expired_ts_ms >= now_ms:
                live.setdefault(li.key_id, FetchKeyResult(li.verify_key, until))
        return live

    def _delete_orphan_response_blobs_txn(
        self, txn: LoggingTransaction, response_ids: Iterable[str]
    ) -> None:
        for old_response_id in response_ids:
            txn.execute(
                """
                DELETE FROM server_key_response_blobs
                WHERE response_id = ?
                    AND NOT EXISTS (
                        SELECT 1 FROM server_keys_json
                        WHERE response_id = ?
                    )
                    AND NOT EXISTS (
                        SELECT 1 FROM server_signature_key_candidates
                        WHERE response_id = ?
                    )
                """,
                (old_response_id, old_response_id, old_response_id),
            )

    def _prune_key_candidates_txn(
        self, txn: LoggingTransaction, server_name: str
    ) -> set[str]:
        """Evict retained key bodies beyond the per-origin/global ceilings.

        Event-backed bodies are never evicted, and don't count towards the
        per-origin ceiling.

        Returns the response IDs referenced by deleted candidate rows so the
        caller can clean up any blobs left unreferenced.
        """
        orphan_response_ids: set[str] = set()

        def _evict(count: int, where: str, args: tuple[object, ...]) -> None:
            txn.execute(
                "SELECT server_name, key_id, key_hash, response_id "
                "FROM server_signature_key_candidates "
                f"WHERE event_backed = ? {where} "
                "ORDER BY ts_added_ms, key_id, key_hash LIMIT ?",
                (False, *args, count),
            )
            rows = txn.fetchall()
            for row_server, key_id, key_hash, old_response_id in rows:
                if old_response_id:
                    orphan_response_ids.add(old_response_id)
                txn.execute(
                    "DELETE FROM server_signature_key_candidates "
                    "WHERE server_name = ? AND key_id = ? AND key_hash = ?",
                    (row_server, key_id, key_hash),
                )

        txn.execute(
            "SELECT COUNT(*) FROM server_signature_key_candidates "
            "WHERE server_name = ? AND event_backed = ?",
            (server_name, False),
        )
        server_count_row = txn.fetchone()
        assert server_count_row is not None
        (server_count,) = server_count_row
        excess = server_count - MAX_KEY_BODIES_PER_SERVER
        if excess > 0:
            _evict(excess, "AND server_name = ?", (server_name,))
            logger.warning(
                "MSC4499: evicting %d retained key bodies for %s beyond the "
                "per-origin ceiling of %d",
                excess,
                server_name,
                MAX_KEY_BODIES_PER_SERVER,
            )

        txn.execute("SELECT COUNT(*) FROM server_signature_key_candidates")
        total_count_row = txn.fetchone()
        assert total_count_row is not None
        (total_count,) = total_count_row
        excess = total_count - MAX_KEY_BODIES
        if excess > 0:
            _evict(excess, "", ())
            logger.warning(
                "MSC4499: evicting %d retained key bodies beyond the global "
                "ceiling of %d",
                excess,
                MAX_KEY_BODIES,
            )

        return orphan_response_ids

    @cached()
    def _get_server_keys_json(
        self, server_name_and_key_id: tuple[str, str]
    ) -> FetchKeyResult:
        raise NotImplementedError()

    @cachedList(
        cached_method_name="_get_server_keys_json", list_name="server_name_and_key_ids"
    )
    async def get_server_keys_json(
        self, server_name_and_key_ids: Iterable[tuple[str, str]]
    ) -> Mapping[tuple[str, str], FetchKeyResult]:
        """
        Args:
            server_name_and_key_ids:
                iterable of (server_name, key-id) tuples to fetch keys for

        Returns:
            A map from (server_name, key_id) -> FetchKeyResult, or None if the
            key is unknown
        """
        keys = {}

        def _get_keys(txn: Cursor, batch: tuple[tuple[str, str], ...]) -> None:
            """Processes a batch of keys to fetch, and adds the result to `keys`."""

            # batch_iter always returns tuples so it's safe to do len(batch)
            where_clause = " OR (r.server_name=? AND r.key_id=?)" * len(batch)

            # `server_keys_json` can have multiple entries per server (one per
            # remote server we fetched from, if using perspectives). Order by
            # `ts_added_ms` so the most recently fetched one always wins.
            #
            # Newer rows point at a shared, content-addressed response blob;
            # older rows still carry the full response inline, so fall back to
            # that when there is no blob reference.
            sql = f"""
                SELECT r.server_name, r.key_id,
                    COALESCE(b.key_json, r.key_json), r.ts_valid_until_ms
                FROM server_keys_json r
                LEFT JOIN server_key_response_blobs b
                    ON b.response_id = r.response_id
                WHERE 1=0
                {where_clause}
                ORDER BY r.ts_added_ms
            """

            txn.execute(sql, tuple(itertools.chain.from_iterable(batch)))

            for server_name, key_id, key_json_bytes, ts_valid_until_ms in txn:
                if ts_valid_until_ms is None:
                    # Old keys may be stored with a ts_valid_until_ms of null,
                    # in which case we treat this as if it was set to `0`, i.e.
                    # it won't match key requests that define a minimum
                    # `ts_valid_until_ms`.
                    ts_valid_until_ms = 0

                # The entire signed JSON response is stored in server_keys_json,
                # fetch out the bits needed. The key may live under either
                # `verify_keys` (current) or `old_verify_keys` (expired, per
                # MSC4499 historical event verification) -- check both.
                if not key_json_bytes:
                    # Missing response blob (e.g. mid-upgrade); nothing to use.
                    continue
                key_json = json.loads(bytes(key_json_bytes))
                key_entry = key_json.get("old_verify_keys", {}).get(key_id)
                retired = key_entry is not None
                if key_entry is None:
                    key_entry = key_json["verify_keys"].get(key_id)
                if key_entry is None:
                    # Not present in either section of the stored response
                    # (e.g. server_signature_keys and server_keys_json
                    # disagree). Skip rather than raise.
                    continue
                keys[(server_name, key_id)] = _key_result_from_row(
                    key_id,
                    decode_base64(key_entry["key"]),
                    ts_valid_until_ms,
                    retired,
                )

            candidate_where = " OR (server_name=? AND key_id=?)" * len(batch)
            params = tuple(itertools.chain.from_iterable(batch))
            txn.execute(
                f"""
                SELECT server_name, key_id, verify_key, ts_valid_until_ms, retired
                FROM server_signature_key_candidates
                WHERE 1=0 {candidate_where}
                """,
                params,
            )
            for server_name, key_id, key_bytes, valid_until_ts, retired in txn:
                candidate = _key_result_from_row(
                    key_id, key_bytes, valid_until_ts, retired
                )
                cache_key = (server_name, key_id)
                existing = keys.get(cache_key)
                keys[cache_key] = (
                    merge_fetch_key_results(existing, candidate)
                    if existing is not None
                    else candidate
                )

            txn.execute(
                f"""
                SELECT server_name, key_id, verify_key, ts_valid_until_ms, retired
                FROM server_signature_keys
                WHERE 1=0 {candidate_where}
                """,
                params,
            )
            for server_name, key_id, key_bytes, valid_until_ts, retired in txn:
                candidate = _key_result_from_row(
                    key_id, key_bytes, valid_until_ts, retired
                )
                cache_key = (server_name, key_id)
                existing = keys.get(cache_key)
                # `server_signature_keys` holds the preferred binding, so
                # it must stay the primary body even when a stored response
                # blob or a retained candidate carries a colliding one.
                keys[cache_key] = (
                    merge_fetch_key_results(candidate, existing)
                    if existing is not None
                    else candidate
                )

        def _txn(txn: Cursor) -> dict[tuple[str, str], FetchKeyResult]:
            for batch in batch_iter(server_name_and_key_ids, 50):
                _get_keys(txn, batch)
            return keys

        return await self.db_pool.runInteraction("get_server_keys_json", _txn)

    @cached()
    def get_server_key_json_for_remote(
        self,
        server_name: str,
        key_id: str,
    ) -> FetchKeyResultForRemote | None:
        raise NotImplementedError()

    def _select_server_keys_json_for_remote_txn(
        self,
        txn: LoggingTransaction,
        server_name: str,
        key_ids: Iterable[str] | None,
    ) -> list[tuple[str, str, int, int, bytes]]:
        """Read legacy remote-facing key rows, resolving the shared response blob.

        `key_ids=None` means "all keys for this server". Rows written before
        the blob table existed have no `response_id`, so the inline `key_json`
        is used as a fallback.
        """
        select = """
            SELECT r.key_id, r.from_server, r.ts_added_ms,
                r.ts_valid_until_ms, COALESCE(b.key_json, r.key_json)
            FROM server_keys_json r
            LEFT JOIN server_key_response_blobs b
                ON b.response_id = r.response_id
        """

        rows: list[tuple[str, str, int, int, bytes]] = []
        if key_ids is None:
            txn.execute(f"{select} WHERE r.server_name = ?", (server_name,))
            result_rows = txn.fetchall()
            rows.extend(
                (
                    key_id,
                    from_server,
                    ts_added_ms,
                    ts_valid_until_ms,
                    bytes(key_json),
                )
                for key_id, from_server, ts_added_ms, ts_valid_until_ms, key_json in result_rows
            )
            return rows

        for batch in batch_iter(key_ids, 50):
            placeholders = ", ".join("?" for _ in batch)
            txn.execute(
                f"{select} WHERE r.server_name = ? AND r.key_id IN ({placeholders})",
                (server_name, *batch),
            )
            for (
                key_id,
                from_server,
                ts_added_ms,
                ts_valid_until_ms,
                key_json,
            ) in txn.fetchall():
                rows.append(
                    (
                        key_id,
                        from_server,
                        ts_added_ms,
                        ts_valid_until_ms,
                        bytes(key_json),
                    )
                )

        return rows

    def _select_candidate_key_responses_txn(
        self,
        txn: LoggingTransaction,
        server_name: str,
        key_ids: Iterable[str] | None,
    ) -> list[tuple[str, str, int, int, bytes, bool]]:
        """Read per-body retained key responses with their response blobs."""
        select = """
            SELECT c.key_id, c.key_hash, c.ts_added_ms, c.ts_valid_until_ms,
                b.key_json, c.retired
            FROM server_signature_key_candidates c
            JOIN server_key_response_blobs b
                ON b.response_id = c.response_id
            WHERE c.server_name = ? AND c.response_id IS NOT NULL
        """
        rows: list[tuple[str, str, int, int, bytes, bool]] = []
        if key_ids is None:
            txn.execute(select, (server_name,))
            rows.extend(
                (
                    key_id,
                    key_hash,
                    ts_added_ms,
                    ts_valid_until_ms,
                    bytes(key_json),
                    bool(retired),
                )
                for key_id, key_hash, ts_added_ms, ts_valid_until_ms, key_json, retired in txn.fetchall()
                if key_json
            )
            return rows

        for batch in batch_iter(key_ids, 50):
            placeholders = ", ".join("?" for _ in batch)
            txn.execute(
                f"{select} AND c.key_id IN ({placeholders})",
                (server_name, *batch),
            )
            rows.extend(
                (
                    key_id,
                    key_hash,
                    ts_added_ms,
                    ts_valid_until_ms,
                    bytes(key_json),
                    bool(retired),
                )
                for key_id, key_hash, ts_added_ms, ts_valid_until_ms, key_json, retired in txn.fetchall()
                if key_json
            )
        return rows

    def _select_authoritative_key_hashes_txn(
        self,
        txn: LoggingTransaction,
        server_name: str,
        key_ids: Iterable[str] | None,
    ) -> dict[str, str]:
        select = """
            SELECT key_id, verify_key FROM server_signature_keys
            WHERE server_name = ?
        """
        result: dict[str, str] = {}
        if key_ids is None:
            txn.execute(select, (server_name,))
            for key_id, verify_key in txn.fetchall():
                result[key_id] = hashlib.sha256(bytes(verify_key)).hexdigest()
            return result

        for batch in batch_iter(key_ids, 50):
            placeholders = ", ".join("?" for _ in batch)
            txn.execute(
                f"{select} AND key_id IN ({placeholders})",
                (server_name, *batch),
            )
            for key_id, verify_key in txn.fetchall():
                result[key_id] = hashlib.sha256(bytes(verify_key)).hexdigest()
        return result

    def _select_remote_key_results_txn(
        self,
        txn: LoggingTransaction,
        server_name: str,
        key_ids: Iterable[str] | None,
    ) -> dict[str, FetchKeyResultForRemote]:
        key_ids_list = list(key_ids) if key_ids is not None else None
        candidate_rows = self._select_candidate_key_responses_txn(
            txn, server_name, key_ids_list
        )
        authority_hashes = self._select_authoritative_key_hashes_txn(
            txn, server_name, key_ids_list
        )
        legacy_rows = self._select_server_keys_json_for_remote_txn(
            txn, server_name, key_ids_list
        )

        best: dict[str, tuple[tuple[int, int], FetchKeyResultForRemote]] = {}
        # Pre-MSC4499 rows do not say whether the body was since retired, so they
        # may only compete with candidates which are all still active.
        retired_key_ids = {row[0] for row in candidate_rows if row[5]}
        for (
            key_id,
            key_hash,
            ts_added_ms,
            ts_valid_until_ms,
            key_json,
            _retired,
        ) in candidate_rows:
            authority = authority_hashes.get(key_id)
            rank = (
                ts_valid_until_ms,
                1 if authority is not None and key_hash == authority else 0,
            )
            existing = best.get(key_id)
            if existing is None or rank > existing[0]:
                best[key_id] = (
                    rank,
                    FetchKeyResultForRemote(
                        key_json=key_json,
                        valid_until_ts=ts_valid_until_ms,
                        added_ts=ts_added_ms,
                    ),
                )

        for (
            key_id,
            _from_server,
            ts_added_ms,
            ts_valid_until_ms,
            key_json,
        ) in legacy_rows:
            if key_id in retired_key_ids:
                continue
            # The greatest `valid_until_ts` wins; on a tie, a candidate or else
            # the most recently fetched legacy row.
            rank = (ts_valid_until_ms, -1)
            existing = best.get(key_id)
            if (
                existing is None
                or rank > existing[0]
                or (rank == existing[0] and ts_added_ms > existing[1].added_ts)
            ):
                best[key_id] = (
                    rank,
                    FetchKeyResultForRemote(
                        key_json=key_json,
                        valid_until_ts=ts_valid_until_ms,
                        added_ts=ts_added_ms,
                    ),
                )

        return {key_id: value for key_id, (_, value) in best.items()}

    def _select_historical_remote_key_results_txn(
        self,
        txn: LoggingTransaction,
        server_name: str,
        key_ids: Iterable[str] | None,
    ) -> dict[str, list[FetchKeyResultForRemote]]:
        key_ids_list = list(key_ids) if key_ids is not None else None
        candidate_rows = self._select_candidate_key_responses_txn(
            txn, server_name, key_ids_list
        )
        legacy_rows = self._select_server_keys_json_for_remote_txn(
            txn, server_name, key_ids_list
        )

        results: dict[str, list[FetchKeyResultForRemote]] = {}
        seen_json: dict[str, set[bytes]] = {}
        for (
            key_id,
            _key_hash,
            ts_added_ms,
            ts_valid_until_ms,
            key_json,
            _retired,
        ) in candidate_rows:
            seen = seen_json.setdefault(key_id, set())
            if key_json in seen:
                continue
            seen.add(key_json)
            results.setdefault(key_id, []).append(
                FetchKeyResultForRemote(
                    key_json=key_json,
                    valid_until_ts=ts_valid_until_ms,
                    added_ts=ts_added_ms,
                )
            )

        for (
            key_id,
            _from_server,
            ts_added_ms,
            ts_valid_until_ms,
            key_json,
        ) in legacy_rows:
            seen = seen_json.setdefault(key_id, set())
            if key_json in seen:
                continue
            seen.add(key_json)
            results.setdefault(key_id, []).append(
                FetchKeyResultForRemote(
                    key_json=key_json,
                    valid_until_ts=ts_valid_until_ms,
                    added_ts=ts_added_ms,
                )
            )

        return results

    @cachedList(
        cached_method_name="get_server_key_json_for_remote", list_name="key_ids"
    )
    async def get_server_keys_json_for_remote(
        self, server_name: str, key_ids: Iterable[str]
    ) -> Mapping[str, FetchKeyResultForRemote | None]:
        """Fetch the cached keys for the given server/key IDs.

        Selects the retained body with the greatest valid_until_ts (ties keep
        the authoritative first-seen body), returning its intact response.
        """
        return await self.db_pool.runInteraction(
            "get_server_keys_json_for_remote",
            self._select_remote_key_results_txn,
            server_name,
            key_ids,
        )

    async def get_server_keys_json_history_for_remote(
        self, server_name: str, key_ids: Iterable[str]
    ) -> Mapping[str, list[FetchKeyResultForRemote]]:
        """Fetch every distinct retained signed response for the key IDs."""
        return await self.db_pool.runInteraction(
            "get_server_keys_json_history_for_remote",
            self._select_historical_remote_key_results_txn,
            server_name,
            key_ids,
        )

    async def get_all_server_keys_json_for_remote(
        self,
        server_name: str,
    ) -> dict[str, FetchKeyResultForRemote]:
        """Fetch the cached keys for the given server.

        Selects the retained body with the greatest valid_until_ts for each ID.
        """
        return await self.db_pool.runInteraction(
            "get_all_server_keys_json_for_remote",
            self._select_remote_key_results_txn,
            server_name,
            None,
        )
