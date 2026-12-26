#
# This file is licensed under the Affero General Public License (AGPL) version 3.
#
# Copyright 2014-2021 The Matrix.org Foundation C.I.C.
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

import abc
import hashlib
import logging
import time
from contextlib import ExitStack
from http import HTTPStatus
from typing import TYPE_CHECKING, Callable, Iterable

import attr
from signedjson.key import (
    decode_verify_key_bytes,
    encode_verify_key_base64,
    get_verify_key,
    is_signing_algorithm_supported,
)
from signedjson.sign import SignatureVerifyException, signature_ids, verify_signed_json
from signedjson.types import VerifyKey
from unpaddedbase64 import decode_base64

from twisted.internet import defer

from synapse.api.errors import (
    Codes,
    HttpResponseException,
    RequestSendFailed,
    SynapseError,
)
from synapse.config.key import TrustedKeyServer
from synapse.events import EventBase
from synapse.http.matrixfederationclient import NotaryKeysParser, StrictJsonParser
from synapse.logging.context import (
    PreserveLoggingContext,
    make_deferred_yieldable,
    run_in_background,
)
from synapse.storage.databases.main.keys import MAX_KEY_RESPONSE_LIFETIME_MS
from synapse.storage.keys import FetchKeyResult, merge_fetch_key_results
from synapse.synapse_rust.events import redact_event
from synapse.types import JsonDict
from synapse.util import unwrapFirstError
from synapse.util.async_helpers import (
    concurrently_execute,
    stop_cancellation,
    timeout_deferred,
    yieldable_gather_results,
)
from synapse.util.batching_queue import BatchingQueue
from synapse.util.clock import Clock
from synapse.util.json import contains_duplicate_keys
from synapse.util.retryutils import NotRetryingDestination

if TYPE_CHECKING:
    from synapse.server import HomeServer

logger = logging.getLogger(__name__)

# MSC4499 per-response validation limits. A response beyond these is rejected as
# malformed rather than truncated.
MAX_ACTIVE_VERIFY_KEYS_PER_RESPONSE = 50
MAX_OLD_VERIFY_KEYS_PER_RESPONSE = 3000

# `Keyring.prefetch_keys` tuning. These are starting points to be tuned by
# benchmarking (see docs/development-gg/2026-11-20-join-key-prefetch-refactor.md):
# at most this many origins are looked up at once (which also caps how many
# origins end up in one notary query / are probed directly at the same time),
# and we stop waiting for the prefetch after this long.
PREFETCH_CONCURRENCY = 100
PREFETCH_TIMEOUT_SECONDS = 30.0

# How many key bodies we remember having marked as event-backed. Forgetting one
# only means that we mark it again.
MAX_EVENT_BACKED_MARKS = 10_000

# List of Unpadded Base64 server signing keys that are known to be vulnerable to attack.
# Incoming requests from homeservers using any of these keys should be refused.
# Events containing signatures using any of these keys should be refused.
BANNED_SERVER_SIGNING_KEYS = (
    # ELEMENTSEC-2025-1670
    "l/O9hxMVKB6Lg+3Hqf0FQQZhVESQcMzbPN1Cz2nM3og=",
)


@attr.s(slots=True, frozen=True, cmp=False, auto_attribs=True)
class VerifyJsonRequest:
    """
    A request to verify a JSON object.

    Attributes:
        server_name: The name of the server to verify against.

        get_json_object: A callback to fetch the JSON object to verify.
            A callback is used to allow deferring the creation of the JSON
            object to verify until needed, e.g. for events we can defer
            creating the redacted copy. This reduces the memory usage when
            there are large numbers of in flight requests.

        minimum_valid_until_ts: time at which we require the signing key to
            be valid. (0 implies we don't care)

        key_ids: The set of key_ids to that could be used to verify the JSON object

        event_id: The event being verified, when this request is for an event.
            Only used for diagnostics.

        room_id: The room of the event being verified, when known. Only used for
            diagnostics.

        allow_alternate_keys: Whether other retained key bodies for the same key
            ID may be tried when the live binding does not verify the object.
            Events and historical signed objects allow this; federation request
            authentication must use the live body only.
    """

    server_name: str
    get_json_object: Callable[[], JsonDict]
    minimum_valid_until_ts: int
    key_ids: list[str]
    event_id: str | None = None
    room_id: str | None = None
    allow_alternate_keys: bool = True

    @staticmethod
    def from_json_object(
        server_name: str,
        json_object: JsonDict,
        minimum_valid_until_ms: int,
        allow_alternate_keys: bool = True,
    ) -> "VerifyJsonRequest":
        """Create a VerifyJsonRequest to verify all signatures on a signed JSON
        object for the given server.
        """
        key_ids = signature_ids(json_object, server_name)
        return VerifyJsonRequest(
            server_name,
            lambda: json_object,
            minimum_valid_until_ms,
            key_ids=key_ids,
            allow_alternate_keys=allow_alternate_keys,
        )

    @staticmethod
    def from_event(
        server_name: str,
        event: EventBase,
        minimum_valid_until_ms: int,
    ) -> "VerifyJsonRequest":
        """Create a VerifyJsonRequest to verify all signatures on an event
        object for the given server.

        Raises immediately if the event doesn't have any signatures from the
        given server.
        """
        if server_name not in event.signatures:
            raise SynapseError(
                400,
                f"Not signed by {server_name}",
                Codes.UNAUTHORIZED,
            )

        key_ids = list(event.signatures[server_name])
        return VerifyJsonRequest(
            server_name,
            # We defer creating the redacted json object, as it uses a lot more
            # memory than the Event object itself.
            lambda: redact_event(event).get_pdu_json(),
            minimum_valid_until_ms,
            key_ids=key_ids,
            event_id=event.event_id,
            room_id=event.room_id,
        )


class KeyLookupError(ValueError):
    pass


class WrongSignatureError(SynapseError):
    """The signature does not match the server's key, rather than us having no key."""


class KeyRefreshLimiter:
    """Bounds the direct key fetches prompted by signatures which don't verify.

    Anyone can send us a bad signature in another server's name, so without a
    limit each one would become a request to that server. A small burst is
    allowed, so that a stray bad signature doesn't stop us from noticing that the
    server really has changed its key.
    """

    BURST = 10
    MAX_SERVERS = 10_000

    def __init__(self, clock: Clock, refill_interval_ms: int):
        self._clock = clock
        self._refill_interval_ms = max(1, refill_interval_ms)
        # server_name -> when its allowance will be full again. Servers with a
        # full allowance have no entry.
        self._full_at_ms: dict[str, int] = {}

    def try_acquire(self, server_name: str) -> bool:
        """Use up one refresh for this server, if it has any left."""
        now = self._clock.time_msec()
        full_at = max(now, self._full_at_ms.get(server_name, 0))
        full_at += self._refill_interval_ms
        if full_at - now > self.BURST * self._refill_interval_ms:
            return False

        # Keep the most recently used servers last, and forget the oldest.
        self._full_at_ms.pop(server_name, None)
        if len(self._full_at_ms) >= self.MAX_SERVERS:
            self._full_at_ms.pop(next(iter(self._full_at_ms)))
        self._full_at_ms[server_name] = full_at
        return True


class KeyFetchBackoffCache:
    """Per-remote-server negative cache and exponential backoff for failed
    direct signing-key fetches (MSC4499's "Negative caching and backoff").

    A dead or unreachable remote server would otherwise cause a fresh
    `/_matrix/key/v2/server` request every time we need one of its keys
    (`ServerKeyFetcher` bypasses the generic per-destination federation
    backoff for key lookups via `ignore_backoff=True`, since key fetches are
    often needed precisely to figure out *why* a destination is failing).
    This cache tracks, per `server_name`, whether we're still within a
    backoff window from a previous failure, so repeat callers fail fast
    against the cache instead of each triggering their own outbound probe.

    Concurrent callers for the same server are already coalesced onto a
    single in-flight fetch by `BatchingQueue` (see `KeyFetcher._queue`), so a
    failed fetch here only ever counts as one backoff increment no matter how
    many local waiters were coalesced onto it.
    """

    def __init__(self, clock: Clock, floor_ms: int, ceiling_ms: int):
        self._clock = clock
        self._floor_ms = floor_ms
        self._ceiling_ms = ceiling_ms
        # server_name -> (retry_at_ms, current_interval_ms)
        self._backoff: dict[str, tuple[int, int]] = {}
        self._next_prune_ms = 0

    def should_attempt(self, server_name: str) -> bool:
        """Whether we should make an outbound fetch attempt for this server
        right now, or fail fast against the negative cache instead."""
        entry = self._backoff.get(server_name)
        if entry is None:
            return True
        retry_at_ms, _ = entry
        now = self._clock.time_msec()
        if now >= retry_at_ms:
            # Backoff window has elapsed; allow the attempt, but retain the
            # current interval so that a subsequent record_failure() keeps
            # doubling from where it left off rather than resetting to
            # floor_ms. The entry is only ever cleared by record_success()
            # (on a successful fetch) or overwritten by record_failure()
            # (which recomputes retry_at_ms), so it doesn't linger forever.
            return True
        return False

    def record_failure(self, server_name: str) -> None:
        """Record a failed fetch attempt, advancing the backoff interval."""
        entry = self._backoff.get(server_name)
        prev_interval_ms = entry[1] if entry is not None else 0
        interval_ms = min(self._ceiling_ms, max(self._floor_ms, prev_interval_ms * 2))
        self._backoff[server_name] = (
            self._clock.time_msec() + interval_ms,
            interval_ms,
        )
        self._prune()

    def record_success(self, server_name: str) -> None:
        """Clear any backoff state after a successful, authenticated fetch."""
        self._backoff.pop(server_name, None)

    def _prune(self) -> None:
        """Remove entries whose retry window has long elapsed.

        Servers that have been permanently unreachable accumulate stale
        entries.  Evict any entry whose ``retry_at_ms`` is more than
        twice the maximum backoff interval in the past, i.e. we have
        given up retrying long ago.
        """
        now = self._clock.time_msec()
        if now < self._next_prune_ms:
            return

        # Sweeping is deliberately infrequent: this sits on the failed-fetch hot
        # path, where rebuilding the whole cache on every failure is needlessly
        # expensive. Entries may remain for at most one extra maximum-backoff
        # interval, which does not affect correctness.
        self._next_prune_ms = now + self._ceiling_ms
        max_backoff_ms = self._ceiling_ms
        stale_threshold_ms = now - max_backoff_ms * 2
        self._backoff = {
            name: entry
            for name, entry in self._backoff.items()
            if entry[0] >= stale_threshold_ms
        }


@attr.s(slots=True, frozen=True, auto_attribs=True)
class _FetchKeyRequest:
    """A request for keys for a given server.

    We will continue to try and fetch until we have all the keys listed under
    `key_ids` (with an appropriate `valid_until_ts` property) or we run out of
    places to fetch keys from.

    Attributes:
        server_name: The name of the server that owns the keys.
        minimum_valid_until_ts: The timestamp which the keys must be valid until.
        key_ids: The IDs of the keys to attempt to fetch
    """

    server_name: str
    minimum_valid_until_ts: int
    key_ids: list[str]


class Keyring:
    """Handles verifying signed JSON objects and fetching the keys needed to do
    so.
    """

    def __init__(
        self,
        hs: "HomeServer",
        test_only_key_fetchers: "list[KeyFetcher] | None" = None,
    ):
        """
        Args:
            hs: The HomeServer instance
            test_only_key_fetchers: Dependency injection for tests only. If provided,
                these key fetchers will be used instead of the default ones.
        """
        # Clean-up to avoid partial initialization leaving behind references.
        with ExitStack() as exit:
            self.server_name = hs.hostname
            self._clock = hs.get_clock()

            self._key_fetchers: list[KeyFetcher] = []
            if test_only_key_fetchers is None:
                # Always fetch keys from the database.
                store_key_fetcher = StoreKeyFetcher(hs)
                exit.callback(store_key_fetcher.shutdown)
                self._key_fetchers.append(store_key_fetcher)

                # Fetch keys from configured trusted key servers, if any exist.
                key_servers = hs.config.key.key_servers
                if key_servers:
                    perspectives_key_fetcher = PerspectivesKeyFetcher(hs)
                    exit.callback(perspectives_key_fetcher.shutdown)
                    self._key_fetchers.append(perspectives_key_fetcher)

                # Finally, fetch keys from the origin server directly.
                server_key_fetcher = ServerKeyFetcher(hs)
                exit.callback(server_key_fetcher.shutdown)
                self._key_fetchers.append(server_key_fetcher)
            else:
                self._key_fetchers = test_only_key_fetchers

            self._fetch_keys_queue: BatchingQueue[
                _FetchKeyRequest, dict[str, dict[str, FetchKeyResult]]
            ] = BatchingQueue(
                name="keyring_server",
                hs=hs,
                clock=hs.get_clock(),
                # The method called to fetch each key
                process_batch_callback=self._inner_fetch_key_requests,
            )
            exit.callback(self._fetch_keys_queue.shutdown)

            self._is_mine_server_name = hs.is_mine_server_name
            self._store = hs.get_datastores().main
            # (server_name, key_id, key hash), least recently used first.
            self._event_backed_marked: dict[tuple[str, str, str], None] = {}
            self._refresh_limiter = KeyRefreshLimiter(
                hs.get_clock(), hs.config.key.key_fetch_backoff_floor_ms
            )

            # build a FetchKeyResult for each of our own keys, to shortcircuit the
            # fetcher.
            self._local_verify_keys: dict[str, FetchKeyResult] = {}
            for key_id, key in hs.config.key.old_signing_keys.items():
                self._local_verify_keys[key_id] = FetchKeyResult(
                    verify_key=key, valid_until_ts=key.expired
                )

            vk = get_verify_key(hs.signing_key)
            self._local_verify_keys[f"{vk.alg}:{vk.version}"] = FetchKeyResult(
                verify_key=vk,
                valid_until_ts=2**63,  # fake future timestamp
            )

            # We reached the end of the block which means everything was successful, so
            # no exit handlers are needed (remove them all).
            exit.pop_all()

    def shutdown(self) -> None:
        """
        Prepares the KeyRing for garbage collection by shutting down it's queues.
        """
        self._fetch_keys_queue.shutdown()

        for key_fetcher in self._key_fetchers:
            key_fetcher.shutdown()
        self._key_fetchers.clear()

    async def verify_json_for_server(
        self,
        server_name: str,
        json_object: JsonDict,
        validity_time: int,
        allow_alternate_keys: bool = True,
    ) -> None:
        """Verify that a JSON object has been signed by a given server

        Completes if the the object was correctly signed, otherwise raises.

        Args:
            server_name: name of the server which must have signed this object

            json_object: object to be checked

            validity_time: timestamp at which we require the signing key to
                be valid. (0 implies we don't care)
        """

        request = VerifyJsonRequest.from_json_object(
            server_name,
            json_object,
            validity_time,
            allow_alternate_keys=allow_alternate_keys,
        )
        return await self.process_request(request)

    def verify_json_objects_for_server(
        self, server_and_json: Iterable[tuple[str, dict, int]]
    ) -> list["defer.Deferred[None]"]:
        """Bulk verifies signatures of json objects, bulk fetching keys as
        necessary.

        Args:
            server_and_json:
                Iterable of (server_name, json_object, validity_time)
                tuples.

                validity_time is a timestamp at which the signing key must be
                valid.

        Returns:
            For each input triplet, a deferred indicating success or failure to
            verify each json object's signature for the given server_name. The
            deferreds run their callbacks in the sentinel logcontext.
        """
        return [
            run_in_background(
                self.process_request,
                VerifyJsonRequest.from_json_object(
                    server_name,
                    json_object,
                    validity_time,
                ),
            )
            for server_name, json_object, validity_time in server_and_json
        ]

    async def verify_event_for_server(
        self,
        server_name: str,
        event: EventBase,
        validity_time: int,
    ) -> None:
        await self.process_request(
            VerifyJsonRequest.from_event(
                server_name,
                event,
                validity_time,
            )
        )

    async def prefetch_keys(
        self, requests: Iterable[tuple[str, Iterable[str], int]]
    ) -> None:
        """Best-effort warm-up of the key cache for a known batch of verifications.

        Callers that are about to verify many signed objects (e.g. the state and
        auth chain of a `/send_join` response) can pass the whole set of needed
        keys up front. We de-duplicate them, look each origin up through the
        normal fetcher chain (store, then notaries, then the origin itself) with
        bounded concurrency, and let the fetchers persist what they find. The
        verifications that follow then hit the store instead of the network.

        This never changes what is trusted: it only fills the store, and
        verification still goes through `process_request`. Failures and
        timeouts are swallowed (the later verification will report them), and a
        failed direct fetch is recorded once by the existing negative cache, so
        the later verification fails fast rather than counting it again.

        Args:
            requests: (server_name, key_ids, minimum_valid_until_ts) triples, as
                would be used for `VerifyJsonRequest`.
        """
        # The maximum validity requirement is tracked per (server, key id), so one
        # key's stricter requirement doesn't raise another key's.
        wanted: dict[str, dict[str, int]] = {}
        for server_name, key_ids, minimum_valid_until_ts in requests:
            if self._is_mine_server_name(server_name):
                continue
            by_key = wanted.setdefault(server_name, {})
            for key_id in key_ids:
                by_key[key_id] = max(by_key.get(key_id, 0), minimum_valid_until_ts)

        items = [(name, by_key) for name, by_key in wanted.items() if by_key]
        if not items:
            return

        async def _prefetch_one(item: tuple[str, dict[str, int]]) -> None:
            server_name, by_key = item
            # One request per distinct validity requirement for this origin.
            by_ts: dict[int, list[str]] = {}
            for key_id, ts in by_key.items():
                by_ts.setdefault(ts, []).append(key_id)

            async def _queue(ts: int) -> None:
                try:
                    await self._fetch_keys_queue.add_to_queue(
                        _FetchKeyRequest(
                            server_name=server_name,
                            minimum_valid_until_ts=ts,
                            key_ids=sorted(by_ts[ts]),
                        ),
                        key=server_name,
                    )
                except Exception as e:
                    logger.debug("Key prefetch for %s failed: %s", server_name, e)

            await yieldable_gather_results(_queue, list(by_ts))

        logger.info("Prefetching signing keys for %d servers", len(items))
        done = run_in_background(
            concurrently_execute, _prefetch_one, items, PREFETCH_CONCURRENCY
        )
        try:
            with PreserveLoggingContext():
                await timeout_deferred(
                    deferred=stop_cancellation(done),
                    timeout=PREFETCH_TIMEOUT_SECONDS,
                    clock=self._clock,
                )
        except defer.TimeoutError:
            # Don't cancel: the lookups keep warming the cache in the background.
            logger.info(
                "Key prefetch for %d servers still running after %.0fs; continuing",
                len(items),
                PREFETCH_TIMEOUT_SECONDS,
            )

    async def process_request(self, verify_request: VerifyJsonRequest) -> None:
        """Processes the `VerifyJsonRequest`. Raises if the object is not signed
        by the server, the signatures don't match or we failed to fetch the
        necessary keys.
        """

        if not verify_request.key_ids:
            raise SynapseError(
                400,
                f"Not signed by {verify_request.server_name}",
                Codes.UNAUTHORIZED,
            )

        found_keys: dict[str, FetchKeyResult] = {}

        # If we are the originating server, short-circuit the key-fetch for any keys
        # we already have
        if self._is_mine_server_name(verify_request.server_name):
            for key_id in verify_request.key_ids:
                if key_id in self._local_verify_keys:
                    found_keys[key_id] = self._local_verify_keys[key_id]

        key_ids_to_find = set(verify_request.key_ids) - found_keys.keys()
        if key_ids_to_find:
            # Add the keys we need to verify to the queue for retrieval. We queue
            # up requests for the same server so we don't end up with many in flight
            # requests for the same keys.
            key_request = _FetchKeyRequest(
                server_name=verify_request.server_name,
                minimum_valid_until_ts=verify_request.minimum_valid_until_ts,
                key_ids=list(key_ids_to_find),
            )
            found_keys_by_server = await self._fetch_keys_queue.add_to_queue(
                key_request, key=verify_request.server_name
            )

            # Since we batch up requests the returned set of keys may contain keys
            # from other servers, so we pull out only the ones we care about.
            found_keys.update(found_keys_by_server.get(verify_request.server_name, {}))

        async def try_verify(
            keys_by_id: dict[str, FetchKeyResult],
        ) -> tuple[bool, str | None, VerifyKey | None, SynapseError | None, bool]:
            # Refuse any object with a valid signature made by a banned key,
            # even if another signature on it also verifies.
            for key_id in verify_request.key_ids:
                key_result = keys_by_id.get(key_id)
                if not key_result:
                    continue
                for verify_key, valid_until_ts in key_result.candidates():
                    if valid_until_ts < verify_request.minimum_valid_until_ts:
                        continue
                    if (
                        encode_verify_key_base64(verify_key)
                        not in BANNED_SERVER_SIGNING_KEYS
                    ):
                        continue
                    try:
                        await self.process_json(verify_key, verify_request)
                    except SynapseError:
                        continue
                    raise SynapseError(
                        HTTPStatus.UNAUTHORIZED,
                        "Server signing key %s:%s for server %s has been banned by this server"
                        % (
                            verify_key.alg,
                            verify_key.version,
                            verify_request.server_name,
                        ),
                        Codes.UNAUTHORIZED,
                    )

            last_signature_error: SynapseError | None = None
            unresolved_key = False
            for key_id in verify_request.key_ids:
                key_result = keys_by_id.get(key_id)
                if not key_result:
                    if is_signing_algorithm_supported(key_id):
                        unresolved_key = True
                    continue
                usable_candidate = False
                for verify_key, valid_until_ts in key_result.candidates():
                    if valid_until_ts < verify_request.minimum_valid_until_ts:
                        continue

                    usable_candidate = True
                    if (
                        encode_verify_key_base64(verify_key)
                        in BANNED_SERVER_SIGNING_KEYS
                    ):
                        continue

                    if verify_key.encode() != key_result.verify_key.encode():
                        logger.warning(
                            "MSC4499: verifying %s in %s from %s with a retained "
                            "alternate key body for %s (sha256 %s)",
                            verify_request.event_id or "a signed object",
                            verify_request.room_id or "an unknown room",
                            verify_request.server_name,
                            key_id,
                            hashlib.sha256(verify_key.encode()).hexdigest(),
                        )

                    try:
                        await self.process_json(verify_key, verify_request)
                    except SynapseError as e:
                        last_signature_error = e
                        continue
                    return True, key_id, verify_key, None, False
                if not usable_candidate and is_signing_algorithm_supported(key_id):
                    unresolved_key = True
            return False, None, None, last_signature_error, unresolved_key

        # Requests may only be authenticated by the server's live keys, not by
        # every body retained for old events.
        live_keys_only = (
            not verify_request.allow_alternate_keys
            and not self._is_mine_server_name(verify_request.server_name)
        )

        async def usable_keys() -> dict[str, FetchKeyResult]:
            if live_keys_only:
                return await self._store.get_live_server_keys(
                    verify_request.server_name, self._clock.time_msec()
                )
            return found_keys

        keys = await usable_keys()
        (
            verified,
            verified_key_id,
            verified_verify_key,
            last_signature_error,
            unresolved_key,
        ) = await try_verify(keys)

        # We know the key ID, but it isn't live. If we don't know it at all, we
        # have already just asked for it.
        only_known_as_stale = live_keys_only and any(
            key_id in found_keys and key_id not in keys
            for key_id in verify_request.key_ids
        )

        # A failed signature under a known key ID may mean the origin rotated a
        # colliding key body without our cache expiring yet. Try a direct fetch
        # once before giving up.
        if (
            not verified
            and (last_signature_error is not None or only_known_as_stale)
            and not self._is_mine_server_name(verify_request.server_name)
        ):
            server_fetcher = next(
                (
                    fetcher
                    for fetcher in self._key_fetchers
                    if isinstance(fetcher, ServerKeyFetcher)
                ),
                None,
            )
            if server_fetcher is not None and self._refresh_limiter.try_acquire(
                verify_request.server_name
            ):
                try:
                    refreshed = await server_fetcher.get_keys(
                        verify_request.server_name,
                        verify_request.key_ids,
                        verify_request.minimum_valid_until_ts,
                    )
                except Exception as e:
                    logger.debug(
                        "Direct key refresh after failed signature for %s failed: %s",
                        verify_request.server_name,
                        e,
                    )
                    refreshed = {}
                if refreshed:
                    for key_id, key_result in refreshed.items():
                        if key_result is not None:
                            found_keys[key_id] = key_result
                    (
                        verified,
                        verified_key_id,
                        verified_verify_key,
                        last_signature_error,
                        unresolved_key,
                    ) = await try_verify(await usable_keys())

        if not verified:
            if last_signature_error is not None and not unresolved_key:
                raise last_signature_error
            raise SynapseError(
                401,
                "Failed to find any key to satisfy signature from %s"
                % verify_request.server_name,
                Codes.UNAUTHORIZED,
            )

        if (
            verify_request.event_id is not None
            and verified_key_id is not None
            and verified_verify_key is not None
            and not self._is_mine_server_name(verify_request.server_name)
        ):
            mark_key = (
                verify_request.server_name,
                verified_key_id,
                hashlib.sha256(verified_verify_key.encode()).hexdigest(),
            )
            if mark_key in self._event_backed_marked:
                # Keep the most recently used last.
                del self._event_backed_marked[mark_key]
                self._event_backed_marked[mark_key] = None
            else:
                try:
                    if await self._store.mark_server_key_event_backed(
                        verify_request.server_name,
                        verified_key_id,
                        verified_verify_key,
                    ):
                        self._event_backed_marked[mark_key] = None
                        if len(self._event_backed_marked) > MAX_EVENT_BACKED_MARKS:
                            del self._event_backed_marked[
                                next(iter(self._event_backed_marked))
                            ]
                except Exception as e:
                    logger.debug("Failed to mark event-backed signing key: %s", e)

    async def process_json(
        self, verify_key: VerifyKey, verify_request: VerifyJsonRequest
    ) -> None:
        """Processes the `VerifyJsonRequest`. Raises if the signature can't be
        verified.
        """
        try:
            verify_signed_json(
                verify_request.get_json_object(),
                verify_request.server_name,
                verify_key,
            )
        except SignatureVerifyException as e:
            logger.debug(
                "Error verifying signature for %s:%s:%s with key %s: %s",
                verify_request.server_name,
                verify_key.alg,
                verify_key.version,
                encode_verify_key_base64(verify_key),
                str(e),
            )
            raise WrongSignatureError(
                401,
                "Invalid signature for server %s with key %s:%s: %s"
                % (
                    verify_request.server_name,
                    verify_key.alg,
                    verify_key.version,
                    str(e),
                ),
                Codes.UNAUTHORIZED,
            )

    async def _inner_fetch_key_requests(
        self, requests: list[_FetchKeyRequest]
    ) -> dict[str, dict[str, FetchKeyResult]]:
        """Processing function for the queue of `_FetchKeyRequest`.

        Takes a list of key fetch requests, de-duplicates them and then carries out
        each request by invoking self._inner_fetch_key_request.

        Args:
            requests: A list of requests for homeserver verify keys.

        Returns:
            {server name: {key id: fetch key result}}
        """

        logger.debug("Starting fetch for %s", requests)

        # First we need to deduplicate requests for the same key. We do this by
        # taking the *maximum* requested `minimum_valid_until_ts` for each pair
        # of server name/key ID.
        server_to_key_to_ts: dict[str, dict[str, int]] = {}
        for request in requests:
            by_server = server_to_key_to_ts.setdefault(request.server_name, {})
            for key_id in request.key_ids:
                existing_ts = by_server.get(key_id, 0)
                by_server[key_id] = max(request.minimum_valid_until_ts, existing_ts)

        deduped_requests = [
            _FetchKeyRequest(server_name, minimum_valid_ts, [key_id])
            for server_name, by_server in server_to_key_to_ts.items()
            for key_id, minimum_valid_ts in by_server.items()
        ]

        logger.debug("Deduplicated key requests to %s", deduped_requests)

        # For each key we call `_inner_verify_request` which will handle
        # fetching each key. Note these shouldn't throw if we fail to contact
        # other servers etc.
        results_per_request = await yieldable_gather_results(
            self._inner_fetch_key_request,
            deduped_requests,
        )

        # We now convert the returned list of results into a map from server
        # name to key ID to FetchKeyResult, to return.
        to_return: dict[str, dict[str, FetchKeyResult]] = {}
        for request, results in zip(deduped_requests, results_per_request):
            to_return_by_server = to_return.setdefault(request.server_name, {})
            for key_id, key_result in results.items():
                existing = to_return_by_server.get(key_id)
                to_return_by_server[key_id] = (
                    merge_fetch_key_results(existing, key_result)
                    if existing is not None
                    else key_result
                )

        return to_return

    async def _inner_fetch_key_request(
        self, verify_request: _FetchKeyRequest
    ) -> dict[str, FetchKeyResult]:
        """Attempt to fetch the given key by calling each key fetcher one by one.

        If a key is found, check whether its `valid_until_ts` attribute satisfies the
        `minimum_valid_until_ts` attribute of the `verify_request`. If it does, we
        refrain from asking subsequent fetchers for that key.

        Even if the above check fails, we still return the found key - the caller may
        still find the invalid key result useful. In this case, we continue to ask
        subsequent fetchers for the invalid key, in case they return a valid result
        for it. This can happen when fetching a stale key result from the database,
        before querying the origin server for an up-to-date result.

        Args:
            verify_request: The request for a verify key. Can include multiple key IDs.

        Returns:
            A map of {key_id: the key fetch result}.
        """
        logger.debug("Starting fetch for %s", verify_request)

        found_keys: dict[str, FetchKeyResult] = {}
        missing_key_ids = set(verify_request.key_ids)

        for fetcher in self._key_fetchers:
            if not missing_key_ids:
                break

            logger.debug("Getting keys from %s for %s", fetcher, verify_request)
            keys = await fetcher.get_keys(
                verify_request.server_name,
                list(missing_key_ids),
                verify_request.minimum_valid_until_ts,
            )

            for key_id, key in keys.items():
                if not key:
                    continue

                # If we already have a result for the given key ID, we keep the
                # one with the highest `valid_until_ts`.
                existing_key = found_keys.get(key_id)
                if existing_key is not None:
                    key = merge_fetch_key_results(existing_key, key)

                # Check if any retained body covers the validity requirement.
                if any(
                    candidate_valid_until_ts >= verify_request.minimum_valid_until_ts
                    for _, candidate_valid_until_ts in key.candidates()
                ):
                    # Stop looking for this key from subsequent fetchers.
                    missing_key_ids.discard(key_id)

                # We always store the returned key even if it doesn't meet the
                # `minimum_valid_until_ts` requirement, as some verification
                # requests may still be able to be satisfied by it.
                found_keys[key_id] = key

        return found_keys


class KeyFetcher(metaclass=abc.ABCMeta):
    def __init__(self, hs: "HomeServer"):
        self.server_name = hs.hostname
        self._queue = BatchingQueue(
            name=self.__class__.__name__,
            hs=hs,
            clock=hs.get_clock(),
            process_batch_callback=self._fetch_keys,
        )

    def shutdown(self) -> None:
        """
        Prepares the KeyFetcher for garbage collection by shutting down it's queue.
        """
        self._queue.shutdown()

    async def get_keys(
        self, server_name: str, key_ids: list[str], minimum_valid_until_ts: int
    ) -> dict[str, FetchKeyResult]:
        results = await self._queue.add_to_queue(
            _FetchKeyRequest(
                server_name=server_name,
                key_ids=key_ids,
                minimum_valid_until_ts=minimum_valid_until_ts,
            )
        )
        return results.get(server_name, {})

    @abc.abstractmethod
    async def _fetch_keys(
        self, keys_to_fetch: list[_FetchKeyRequest]
    ) -> dict[str, dict[str, FetchKeyResult]]:
        pass


class StoreKeyFetcher(KeyFetcher):
    """KeyFetcher impl which fetches keys from our data store"""

    def __init__(self, hs: "HomeServer"):
        # Clean-up to avoid partial initialization leaving behind references.
        with ExitStack() as exit:
            super().__init__(hs)
            # `KeyFetcher` keeps a reference to `hs` which we need to clean up if
            # something goes wrong so we can cleanly shutdown the homeserver.
            exit.callback(super().shutdown)

            # An error can be raised here if someone tried to create a `StoreKeyFetcher`
            # before the homeserver is fully set up (`HomeServerNotSetupException:
            # HomeServer.setup must be called before getting datastores`).
            self.store = hs.get_datastores().main

            # We reached the end of the block which means everything was successful, so
            # no exit handlers are needed (remove them all).
            exit.pop_all()

    async def _fetch_keys(
        self, keys_to_fetch: list[_FetchKeyRequest]
    ) -> dict[str, dict[str, FetchKeyResult]]:
        key_ids_to_fetch = (
            (queue_value.server_name, key_id)
            for queue_value in keys_to_fetch
            for key_id in queue_value.key_ids
        )

        res = await self.store.get_server_keys_json(key_ids_to_fetch)
        keys: dict[str, dict[str, FetchKeyResult]] = {}
        for (server_name, key_id), key in res.items():
            keys.setdefault(server_name, {})[key_id] = key
        return keys


class BaseV2KeyFetcher(KeyFetcher):
    def __init__(self, hs: "HomeServer"):
        # Clean-up to avoid partial initialization leaving behind references.
        with ExitStack() as exit:
            super().__init__(hs)
            # `KeyFetcher` keeps a reference to `hs` which we need to clean up if
            # something goes wrong so we can cleanly shutdown the homeserver.
            exit.callback(super().shutdown)

            # An error can be raised here if someone tried to create a `StoreKeyFetcher`
            # before the homeserver is fully set up (`HomeServerNotSetupException:
            # HomeServer.setup must be called before getting datastores`).
            self.store = hs.get_datastores().main

            # We reached the end of the block which means everything was successful, so
            # no exit handlers are needed (remove them all).
            exit.pop_all()

    async def process_v2_response(
        self, from_server: str, response_json: JsonDict, time_added_ms: int
    ) -> dict[str, FetchKeyResult]:
        """Parse a 'Server Keys' structure from the result of a /key request

        This is used to parse either the entirety of the response from
        GET /_matrix/key/v2/server, or a single entry from the list returned by
        POST /_matrix/key/v2/query.

        Checks that every active key with a supported algorithm signed the response.
        Rejects responses with more than 50 active or 3,000 retired keys, or
        different active and retired key bodies for the same ID.

        Stores the json in server_keys_json so that it can be used for future responses
        to /_matrix/key/v2/query.

        Args:
            from_server: the name of the server producing this result: either
                the origin server for a /_matrix/key/v2/server request, or the notary
                for a /_matrix/key/v2/query.

            response_json: the json-decoded Server Keys response object

            time_added_ms: the timestamp in milliseconds since the Unix epoch
                to record in server_keys_json and use for retired-key expiry checks

        Returns:
            Map from key_id to result object, after storage conflict resolution.

        Raises:
            KeyLookupError: If key-count limits are exceeded, active and retired
                key bodies conflict, there are no supported active keys, or any
                of them did not validly sign the response.
            Exception: Errors from malformed fields, key decoding and storage also
                propagate.
        """
        processing_started = time.perf_counter()
        # MSC4499: cap how long we rely on this response. The response itself is
        # signed, so it is stored and served with its original `valid_until_ts`.
        ts_valid_until_ms = min(
            response_json["valid_until_ts"],
            time_added_ms + MAX_KEY_RESPONSE_LIFETIME_MS,
        )

        # MSC4499: reject a response that is oversized, or that gives two different
        # key bodies for one key ID, as malformed before looking at any of it.
        if len(response_json["verify_keys"]) > MAX_ACTIVE_VERIFY_KEYS_PER_RESPONSE:
            raise KeyLookupError(
                "Key response for %s has %i verify_keys, more than the limit of %i"
                % (
                    response_json.get("server_name"),
                    len(response_json["verify_keys"]),
                    MAX_ACTIVE_VERIFY_KEYS_PER_RESPONSE,
                )
            )
        old_verify_keys_json = response_json.get("old_verify_keys", {})
        if len(old_verify_keys_json) > MAX_OLD_VERIFY_KEYS_PER_RESPONSE:
            raise KeyLookupError(
                "Key response for %s has %i old_verify_keys, more than the limit of %i"
                % (
                    response_json.get("server_name"),
                    len(old_verify_keys_json),
                    MAX_OLD_VERIFY_KEYS_PER_RESPONSE,
                )
            )
        for key_id, old_key_data in old_verify_keys_json.items():
            active_key_data = response_json["verify_keys"].get(key_id)
            if active_key_data is not None and decode_base64(
                active_key_data["key"]
            ) != decode_base64(old_key_data["key"]):
                raise KeyLookupError(
                    "Key response for %s gives different keys for %s in verify_keys "
                    "and old_verify_keys" % (response_json.get("server_name"), key_id)
                )

        # start by extracting the keys from the response, since they may be required
        # to validate the signature on the response.
        verify_keys = {}
        for key_id, key_data in response_json["verify_keys"].items():
            if is_signing_algorithm_supported(key_id):
                key_base64 = key_data["key"]
                key_bytes = decode_base64(key_base64)
                verify_key = decode_verify_key_bytes(key_id, key_bytes)
                verify_keys[key_id] = FetchKeyResult(
                    verify_key=verify_key, valid_until_ts=ts_valid_until_ms
                )

        server_name = response_json["server_name"]
        if not verify_keys:
            raise KeyLookupError(
                "Key response for %s has no active keys we support" % (server_name,)
            )

        # MSC4499: every active key must sign the response, to prove that the origin
        # holds its private key. We can't check keys whose algorithm we don't
        # support, but nor do we use them, so they don't invalidate the others.
        #
        # Signatures by keys which aren't in `verify_keys` are ignored.
        for key_id, key in verify_keys.items():
            try:
                verify_signed_json(response_json, server_name, key.verify_key)
            except SignatureVerifyException as e:
                raise KeyLookupError(
                    "Key response for %s is not validly signed by its active key %s: %s"
                    % (server_name, key_id, e)
                ) from e

        for key_id, key_data in response_json.get("old_verify_keys", {}).items():
            if is_signing_algorithm_supported(key_id):
                key_base64 = key_data["key"]
                key_bytes = decode_base64(key_base64)
                verify_key = decode_verify_key_bytes(key_id, key_bytes)
                verify_keys[key_id] = FetchKeyResult(
                    verify_key=verify_key, valid_until_ts=key_data["expired_ts"]
                )

        # MSC4499: `store_server_keys_response` retains every body seen for a key
        # ID, merges the windows with those already stored, and returns them all.
        validation_seconds = time.perf_counter() - processing_started
        store_started = time.perf_counter()
        result = await self.store.store_server_keys_response(
            server_name=server_name,
            from_server=from_server,
            ts_added_ms=time_added_ms,
            verify_keys=verify_keys,
            response_json=response_json,
        )
        store_seconds = time.perf_counter() - store_started
        total_seconds = time.perf_counter() - processing_started
        if total_seconds >= 0.5:
            logger.info(
                "Slow server-key response processing for %s from %s: "
                "active_keys=%d retired_keys=%d validation=%.3fs "
                "store=%.3fs total=%.3fs",
                server_name,
                from_server,
                len(response_json["verify_keys"]),
                len(old_verify_keys_json),
                validation_seconds,
                store_seconds,
                total_seconds,
            )
        return result


class PerspectivesKeyFetcher(BaseV2KeyFetcher):
    """KeyFetcher impl which fetches keys from the "perspectives" servers"""

    def __init__(self, hs: "HomeServer"):
        super().__init__(hs)
        self.clock = hs.get_clock()
        self.client = hs.get_federation_http_client()
        self.key_servers = hs.config.key.key_servers

    async def _fetch_keys(
        self, keys_to_fetch: list[_FetchKeyRequest]
    ) -> dict[str, dict[str, FetchKeyResult]]:
        """see KeyFetcher._fetch_keys"""
        # Size of this batch, for the latency logging below. This is the number
        # of (origin server, key id) pairs being asked of every notary at once.
        requested_key_count = sum(len(request.key_ids) for request in keys_to_fetch)
        fanout_started = time.perf_counter()
        notary_elapsed: dict[str, float] = {}
        notary_failures: set[str] = set()
        # notary -> (origin server, key id) -> valid_until_ts, for diagnosing a
        # fan-out where no notary returned a key that covers the requested event.
        notary_windows: dict[str, dict[tuple[str, str], int]] = {}

        async def get_key(key_server: TrustedKeyServer) -> dict:
            notary_started = time.perf_counter()
            try:
                result = await self.get_server_verify_key_v2_indirect(
                    keys_to_fetch, key_server
                )
            except KeyLookupError as e:
                elapsed = time.perf_counter() - notary_started
                notary_elapsed[key_server.server_name] = elapsed
                notary_failures.add(key_server.server_name)
                logger.warning(
                    "Key lookup failed from %r after %.3fs: %s",
                    key_server.server_name,
                    elapsed,
                    e,
                )
                return {}
            except Exception as e:
                elapsed = time.perf_counter() - notary_started
                notary_elapsed[key_server.server_name] = elapsed
                notary_failures.add(key_server.server_name)
                logger.exception(
                    "Unable to get key from %r after %.3fs: %s %s",
                    key_server.server_name,
                    elapsed,
                    type(e).__name__,
                    str(e),
                )
                return {}

            elapsed = time.perf_counter() - notary_started
            notary_elapsed[key_server.server_name] = elapsed
            returned_key_count = sum(len(keys) for keys in result.values())
            windows = {
                (server_name, key_id): key.valid_until_ts
                for server_name, server_keys in result.items()
                for key_id, key in server_keys.items()
            }
            notary_windows[key_server.server_name] = windows
            window_parts = sorted(
                f"{server_name}/{key_id}={valid_until_ts}"
                for (server_name, key_id), valid_until_ts in windows.items()
            )
            windows_text = ", ".join(window_parts[:20])
            if len(window_parts) > 20:
                windows_text += f", … ({len(window_parts) - 20} more)"

            # Per-notary latency. A slow notary gates the whole fan-out
            # (we wait for all of them so the most lenient answer wins), so
            # surface the slow ones at INFO; the rest are debug-only.
            if elapsed >= 0.5:
                logger.info(
                    "Slow notary key response from %r: %.3fs for %d requested "
                    "key(s), returned %d; candidate windows: %s",
                    key_server.server_name,
                    elapsed,
                    requested_key_count,
                    returned_key_count,
                    windows_text or "none",
                )
            else:
                logger.debug(
                    "Notary key response from %r: %.3fs for %d requested "
                    "key(s), returned %d; candidate windows: %s",
                    key_server.server_name,
                    elapsed,
                    requested_key_count,
                    returned_key_count,
                    windows_text or "none",
                )

            return result

        results = await make_deferred_yieldable(
            defer.gatherResults(
                [run_in_background(get_key, server) for server in self.key_servers],
                consumeErrors=True,
            ).addErrback(unwrapFirstError)
        )

        union_of_keys: dict[str, dict[str, FetchKeyResult]] = {}
        for result in results:
            for server_name, keys in result.items():
                merged = union_of_keys.setdefault(server_name, {})
                for key_id, key in keys.items():
                    existing = merged.get(key_id)
                    if existing is None:
                        merged[key_id] = key
                    else:
                        # Notaries may return different bodies for a reused
                        # ID. Preserve each body and its validity window.
                        logger.debug(
                            "Merging notary key candidates for %s %s: %d vs %d",
                            server_name,
                            key_id,
                            existing.valid_until_ts,
                            key.valid_until_ts,
                        )
                        merged[key_id] = merge_fetch_key_results(existing, key)

        fanout_elapsed = time.perf_counter() - fanout_started
        if notary_elapsed:
            slowest_notary, slowest_elapsed = max(
                notary_elapsed.items(), key=lambda item: item[1]
            )
        else:
            slowest_notary, slowest_elapsed = None, 0.0

        def _format_windows(
            windows: dict[tuple[str, str], int],
            only: tuple[str, str] | None = None,
        ) -> str:
            parts = sorted(
                f"{server_name}/{key_id}={valid_until_ts}"
                for (server_name, key_id), valid_until_ts in windows.items()
                if only is None or (server_name, key_id) == only
            )
            text = ", ".join(parts[:20])
            if len(parts) > 20:
                text += f", … ({len(parts) - 20} more)"
            return text

        # A key that no notary can satisfy is the failure mode that used to be
        # silent: the fan-out succeeds as a request, but verification later
        # fails because every candidate window ends before the event. Report
        # the per-notary windows for exactly those keys so the disagreement is
        # visible in the log even when every notary answered 200.
        unsatisfied_count = 0
        unsatisfied: list[str] = []
        for request in keys_to_fetch:
            for key_id in request.key_ids:
                merged_key = union_of_keys.get(request.server_name, {}).get(key_id)
                if merged_key is not None and any(
                    valid_until_ts >= request.minimum_valid_until_ts
                    for _, valid_until_ts in merged_key.candidates()
                ):
                    continue
                unsatisfied_count += 1
                if len(unsatisfied) >= 20:
                    continue
                best = (
                    max(valid_until_ts for _, valid_until_ts in merged_key.candidates())
                    if merged_key is not None
                    else "none"
                )
                candidates = "; ".join(
                    f"{notary}: "
                    f"{_format_windows(windows, (request.server_name, key_id)) or 'missing'}"
                    for notary, windows in sorted(notary_windows.items())
                )
                unsatisfied.append(
                    f"{request.server_name}/{key_id} needs >= "
                    f"{request.minimum_valid_until_ts}, best merged {best}; "
                    f"candidates [{candidates}]"
                )

        if unsatisfied_count:
            shown = " | ".join(unsatisfied)
            if unsatisfied_count > len(unsatisfied):
                shown += f" | … ({unsatisfied_count - len(unsatisfied)} more)"
            logger.warning(
                "Notary key fan-out could not satisfy %d requested key(s): %s",
                unsatisfied_count,
                shown,
            )

        # The fan-out cost is the *slowest* notary, not the sum, because the
        # requests run concurrently. Logging both makes it obvious when one
        # notary is inflating join/verification latency.
        log = logger.info if fanout_elapsed >= 0.5 or notary_failures else logger.debug
        log(
            "Notary key fan-out for %d key(s) across %d notary(s) took %.3fs; "
            "slowest %s at %.3fs; %d notary(s) failed; candidate windows: %s",
            requested_key_count,
            len(self.key_servers),
            fanout_elapsed,
            slowest_notary,
            slowest_elapsed,
            len(notary_failures),
            "; ".join(
                f"{notary}: {_format_windows(windows)}"
                for notary, windows in sorted(notary_windows.items())
            )
            or "none",
        )

        return union_of_keys

    async def get_server_verify_key_v2_indirect(
        self, keys_to_fetch: list[_FetchKeyRequest], key_server: TrustedKeyServer
    ) -> dict[str, dict[str, FetchKeyResult]]:
        """
        Args:
            keys_to_fetch:
                the keys to be fetched.

            key_server: notary server to query for the keys

        Returns:
            Map from server_name -> key_id -> FetchKeyResult

        Raises:
            KeyLookupError if there was an error processing the entire response from
                the server
        """
        perspective_name = key_server.server_name
        logger.info(
            "Requesting keys %s from notary server %s",
            keys_to_fetch,
            perspective_name,
        )

        request: JsonDict = {}
        for queue_value in keys_to_fetch:
            # there may be multiple requests for each server, so we have to merge
            # them intelligently.
            request_for_server = {
                key_id: {
                    "minimum_valid_until_ts": queue_value.minimum_valid_until_ts,
                }
                for key_id in queue_value.key_ids
            }
            request.setdefault(queue_value.server_name, {}).update(request_for_server)

        logger.debug("Request to notary server %s: %s", perspective_name, request)

        try:
            query_response = await self.client.post_json(
                destination=perspective_name,
                path="/_matrix/key/v2/query",
                data={"server_keys": request},
                # MSC4499: duplicate JSON object keys make a payload malformed,
                # but must not affect the other payloads in the response.
                parser=NotaryKeysParser(),
            )
        except (NotRetryingDestination, RequestSendFailed) as e:
            # these both have str() representations which we can't really improve upon
            raise KeyLookupError(str(e))
        except HttpResponseException as e:
            raise KeyLookupError("Remote server returned an error: %s" % (e,))

        logger.debug(
            "Response from notary server %s: %s", perspective_name, query_response
        )

        keys: dict[str, dict[str, FetchKeyResult]] = {}
        added_keys: dict[tuple[str, str], FetchKeyResult] = {}

        time_now_ms = self.clock.time_msec()

        payloads = query_response.get("server_keys")
        if not isinstance(payloads, list):
            raise KeyLookupError(
                "Malformed response from key notary server %s: invalid server_keys"
                % (perspective_name,)
            )

        for response in payloads:
            # MSC4499: a malformed payload must not prevent the others in the same
            # response from being processed, so nothing may escape this block.
            server_name = None
            try:
                if not isinstance(response, dict):
                    raise KeyLookupError("payload is not an object")
                if contains_duplicate_keys(response):
                    raise KeyLookupError("payload contains duplicate JSON keys")

                server_name = response.get("server_name")
                if not isinstance(server_name, str):
                    raise KeyLookupError("invalid server_name")

                self._validate_perspectives_response(key_server, response)

                processed_response = await self.process_v2_response(
                    perspective_name, response, time_added_ms=time_now_ms
                )
            except (KeyLookupError, SignatureVerifyException) as e:
                logger.warning(
                    "Error processing response from key notary server %s for origin "
                    "server %s: %s",
                    perspective_name,
                    server_name,
                    e,
                )
                continue
            except Exception:
                # Either the payload is malformed in some other way, or we failed
                # to store it.
                logger.exception(
                    "Unexpected error processing response from key notary server %s "
                    "for origin server %s",
                    perspective_name,
                    server_name,
                )
                continue

            for key_id, key in processed_response.items():
                dict_key = (server_name, key_id)
                if dict_key in added_keys:
                    already_present_key = added_keys[dict_key]
                    logger.warning(
                        "Duplicate server keys for %s (%s) from perspective %s (%r, %r)",
                        server_name,
                        key_id,
                        perspective_name,
                        already_present_key,
                        key,
                    )

                    key = merge_fetch_key_results(already_present_key, key)

                added_keys[dict_key] = key
                keys.setdefault(server_name, {})[key_id] = key

        return keys

    def _validate_perspectives_response(
        self, key_server: TrustedKeyServer, response: JsonDict
    ) -> None:
        """Optionally check the signature on the result of a /key/query request

        Args:
            key_server: the notary server that produced this result

            response: the json-decoded Server Keys response object
        """
        perspective_name = key_server.server_name
        perspective_keys = key_server.verify_keys

        if perspective_keys is None:
            # signature checking is disabled on this server
            return

        if (
            "signatures" not in response
            or perspective_name not in response["signatures"]
        ):
            raise KeyLookupError("Response not signed by the notary server")

        verified = False
        for key_id in response["signatures"][perspective_name]:
            if key_id in perspective_keys:
                verify_signed_json(response, perspective_name, perspective_keys[key_id])
                verified = True

        if not verified:
            raise KeyLookupError(
                "Response not signed with a known key: signed with: %r, known keys: %r"
                % (
                    list(response["signatures"][perspective_name].keys()),
                    list(perspective_keys.keys()),
                )
            )


class ServerKeyFetcher(BaseV2KeyFetcher):
    """KeyFetcher impl which fetches keys from the origin servers"""

    def __init__(self, hs: "HomeServer"):
        super().__init__(hs)
        self.clock = hs.get_clock()
        self.client = hs.get_federation_http_client()
        self._backoff = KeyFetchBackoffCache(
            self.clock,
            floor_ms=hs.config.key.key_fetch_backoff_floor_ms,
            ceiling_ms=hs.config.key.key_fetch_backoff_ceiling_ms,
        )

    async def get_keys(
        self, server_name: str, key_ids: list[str], minimum_valid_until_ts: int
    ) -> dict[str, FetchKeyResult]:
        results = await self._queue.add_to_queue(
            _FetchKeyRequest(
                server_name=server_name,
                key_ids=key_ids,
                minimum_valid_until_ts=minimum_valid_until_ts,
            ),
            key=server_name,
        )
        return results.get(server_name, {})

    async def _fetch_keys(
        self, keys_to_fetch: list[_FetchKeyRequest]
    ) -> dict[str, dict[str, FetchKeyResult]]:
        """
        Args:
            keys_to_fetch:
                the keys to be fetched. server_name -> key_ids

        Returns:
            Map from server_name -> key_id -> FetchKeyResult
        """

        # We only need to do one request per server.
        servers_to_fetch = {k.server_name for k in keys_to_fetch}

        results = {}

        async def get_keys(server_name: str) -> None:
            try:
                keys = await self.get_server_verify_keys_v2_direct(server_name)
                results[server_name] = keys
            except KeyLookupError as e:
                logger.warning("Error looking up keys from %s: %s", server_name, e)
            except Exception:
                logger.exception("Error getting keys from %s", server_name)

        await yieldable_gather_results(get_keys, servers_to_fetch)
        return results

    async def get_server_verify_keys_v2_direct(
        self, server_name: str
    ) -> dict[str, FetchKeyResult]:
        """Fetch and store a server's keys directly, rejecting duplicate JSON keys.

        Args:
            server_name: Server to request keys from

        Returns:
            Map from key ID to lookup result

        Raises:
            KeyLookupError if there was a problem making the lookup, including
                if the server is currently within a MSC4499 negative-cache
                backoff window from a previous failed fetch.
        """
        # MSC4499 negative caching and backoff: a dead or unreachable server
        # would otherwise get a fresh outbound probe every time one of its
        # keys is needed. Fail fast against the cache instead. Note this is
        # deliberately separate from the generic per-destination federation
        # backoff (which the `ignore_backoff=True` below bypasses): key
        # fetches are often needed precisely to figure out *why* a
        # destination is failing, so they get their own, key-fetch-specific
        # backoff state rather than being gated on the general one.
        if not self._backoff.should_attempt(server_name):
            raise KeyLookupError(
                f"Not attempting to fetch keys for {server_name}: "
                "still within MSC4499 negative-cache backoff window"
            )

        time_now_ms = self.clock.time_msec()
        try:
            response = await self.client.get_json(
                destination=server_name,
                path="/_matrix/key/v2/server",
                ignore_backoff=True,
                # MSC4499: a key response containing duplicate JSON object keys,
                # at any depth, is malformed.
                parser=StrictJsonParser(),
                # we only give the remote server 10s to respond. It should be an
                # easy request to handle, so if it doesn't reply within 10s, it's
                # probably not going to.
                #
                # Furthermore, when we are acting as a notary server, we cannot
                # wait all day for all of the origin servers, as the requesting
                # server will otherwise time out before we can respond.
                #
                # (Note that get_json may make 4 attempts, so this can still take
                # almost 45 seconds to fetch the headers, plus up to another 60s to
                # read the response).
                timeout=10000,
            )
        except (NotRetryingDestination, RequestSendFailed) as e:
            # these both have str() representations which we can't really improve
            # upon
            self._backoff.record_failure(server_name)
            raise KeyLookupError(str(e))
        except HttpResponseException as e:
            self._backoff.record_failure(server_name)
            raise KeyLookupError("Remote server returned an error: %s" % (e,))

        if not isinstance(response, dict):
            # A malformed/malicious server can return any valid JSON here
            # (a list, string, null, ...), not just an object -- `get_json`'s
            # `JsonDict` return type is what we expect, not a runtime
            # guarantee about what actually came off the wire, hence mypy
            # (wrongly, for this purpose) considering this unreachable.
            # `assert` both crashes ungracefully on that and disappears
            # entirely under `python -O`, in which case `"server_name" not
            # in response` below would raise a different, less useful
            # exception (e.g. TypeError for a list). Handle it the same way
            # as the other failure modes here: a clean KeyLookupError with
            # the failure recorded for backoff.
            self._backoff.record_failure(server_name)  # type: ignore[unreachable]
            raise KeyLookupError(
                f"Expected an object response for server {server_name!r}, "
                f"got {type(response).__name__}"
            )
        if "server_name" not in response or response["server_name"] != server_name:
            self._backoff.record_failure(server_name)
            raise KeyLookupError(
                "Expected a response for server %r not %r"
                % (server_name, response.get("server_name"))
            )

        try:
            result = await self.process_v2_response(
                from_server=server_name,
                response_json=response,
                time_added_ms=time_now_ms,
            )
        except KeyLookupError:
            self._backoff.record_failure(server_name)
            raise
        except Exception as e:
            self._backoff.record_failure(server_name)
            raise KeyLookupError(
                f"Error processing key response from {server_name}: {e}"
            ) from e

        # The fetch succeeded and the response authenticated (process_v2_response
        # raises KeyLookupError above otherwise), so clear any backoff state.
        self._backoff.record_success(server_name)
        return result
